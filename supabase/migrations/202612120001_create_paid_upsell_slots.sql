-- Early Check-in / Late Check-out a pagamento.
-- Due zone (montefeltro, riviera), massimo 2 upsell attivi per zona per data,
-- e al massimo un upsell (early OPPURE late) per room_id + unit_id + data.
-- Le funzioni sono SECURITY DEFINER e le chiama solo il service role delle Netlify Functions.
-- La logica di preview è specchiata in netlify/functions/_lib/upsell-rules.js.

create extension if not exists pgcrypto;

create table if not exists public.upsell_zone_days (
  zone text not null check (zone in ('montefeltro', 'riviera')),
  target_date date not null,
  reserved_count integer not null default 0 check (reserved_count >= 0 and reserved_count <= 2),
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  primary key (zone, target_date)
);

create table if not exists public.upsell_reservations (
  id uuid primary key default gen_random_uuid(),
  zone text not null check (zone in ('montefeltro', 'riviera')),
  target_date date not null,
  room_id text not null,
  unit_id text not null,
  property_id text,
  property_name text,
  room_name text,
  beds24_booking_id text not null,
  offer_type text not null check (offer_type in ('early', 'late')),
  guest_name text,
  guest_email text,
  status text not null check (status in ('pending', 'paid', 'released', 'expired', 'paid_conflict')),
  amount_cents integer not null default 2500 check (amount_cents = 2500),
  currency text not null default 'EUR' check (currency = 'EUR'),
  hold_expires_at timestamptz,
  stripe_session_id text,
  stripe_payment_intent_id text,
  paid_at timestamptz,
  beds24_sync_status text,
  beds24_sync_detail jsonb,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique (beds24_booking_id, offer_type)
);

create unique index if not exists upsell_active_unit_date_idx
  on public.upsell_reservations (room_id, unit_id, target_date)
  where status in ('pending', 'paid');

create index if not exists upsell_reservations_zone_date_idx
  on public.upsell_reservations (zone, target_date, status);

create index if not exists upsell_reservations_stripe_session_idx
  on public.upsell_reservations (stripe_session_id)
  where stripe_session_id is not null;

create table if not exists public.upsell_offer_dispatches (
  id uuid primary key default gen_random_uuid(),
  beds24_booking_id text not null,
  offer_type text not null check (offer_type in ('early', 'late')),
  target_date date not null,
  zone text not null check (zone in ('montefeltro', 'riviera')),
  status text not null check (status in ('claimed', 'sent', 'failed')),
  attempt_count integer not null default 1 check (attempt_count >= 0),
  claimed_at timestamptz not null default now(),
  sent_at timestamptz,
  last_error text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique (beds24_booking_id, offer_type, target_date)
);

create index if not exists upsell_offer_dispatches_status_idx
  on public.upsell_offer_dispatches (status, claimed_at desc);

create table if not exists public.upsell_whatsapp_alerts (
  id uuid primary key default gen_random_uuid(),
  reservation_id uuid not null references public.upsell_reservations (id) on delete cascade,
  recipient text not null check (recipient in ('serena', 'vanessa')),
  phone text,
  message text not null,
  status text not null default 'pending' check (status in ('pending', 'claimed', 'sent', 'failed')),
  claim_token uuid,
  claimed_at timestamptz,
  sent_at timestamptz,
  failed_at timestamptz,
  error text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique (reservation_id, recipient)
);

create index if not exists upsell_whatsapp_alerts_pending_idx
  on public.upsell_whatsapp_alerts (created_at)
  where status in ('pending', 'claimed');

create table if not exists public.upsell_stripe_events (
  event_id text primary key,
  event_type text not null,
  reservation_id uuid,
  outcome text,
  created_at timestamptz not null default now()
);

create or replace function public.upsell_recount_zone_day(p_zone text, p_target_date date)
returns integer
language plpgsql
security definer
set search_path = public
as $$
declare
  v_count integer;
begin
  select count(*)::integer into v_count
  from public.upsell_reservations
  where zone = p_zone
    and target_date = p_target_date
    and status in ('pending', 'paid');

  update public.upsell_zone_days
  set reserved_count = v_count,
      updated_at = now()
  where zone = p_zone
    and target_date = p_target_date;

  return v_count;
end;
$$;

create or replace function public.reserve_upsell_slot(
  p_zone text,
  p_target_date date,
  p_room_id text,
  p_unit_id text,
  p_booking_id text,
  p_offer_type text,
  p_hold_minutes integer,
  p_guest_name text,
  p_guest_email text,
  p_property_id text,
  p_property_name text,
  p_room_name text
)
returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_own public.upsell_reservations%rowtype;
  v_old_zone text;
  v_old_date date;
  v_collision_id uuid;
  v_count integer;
  v_row public.upsell_reservations%rowtype;
  v_hold timestamptz;
begin
  if p_zone not in ('montefeltro', 'riviera') then
    return jsonb_build_object('ok', false, 'code', 'invalid_zone');
  end if;
  if p_offer_type not in ('early', 'late') then
    return jsonb_build_object('ok', false, 'code', 'invalid_type');
  end if;
  if coalesce(btrim(p_room_id), '') = '' or coalesce(btrim(p_unit_id), '') = '' or btrim(p_unit_id) = '0' then
    return jsonb_build_object('ok', false, 'code', 'unit_unassigned');
  end if;
  if coalesce(btrim(p_booking_id), '') = '' then
    return jsonb_build_object('ok', false, 'code', 'invalid_booking');
  end if;

  select * into v_own
  from public.upsell_reservations
  where beds24_booking_id = p_booking_id
    and offer_type = p_offer_type;

  v_old_zone := v_own.zone;
  v_old_date := v_own.target_date;

  insert into public.upsell_zone_days (zone, target_date, reserved_count)
  values (p_zone, p_target_date, 0)
  on conflict (zone, target_date) do nothing;

  if v_old_zone is not null and (v_old_zone <> p_zone or v_old_date <> p_target_date) then
    insert into public.upsell_zone_days (zone, target_date, reserved_count)
    values (v_old_zone, v_old_date, 0)
    on conflict (zone, target_date) do nothing;
  end if;

  perform 1
  from public.upsell_zone_days
  where (zone = p_zone and target_date = p_target_date)
     or (v_old_zone is not null and zone = v_old_zone and target_date = v_old_date)
  order by zone, target_date
  for update;

  if v_own.id is not null then
    select * into v_own
    from public.upsell_reservations
    where id = v_own.id
    for update;
  end if;

  update public.upsell_reservations
  set status = 'expired',
      updated_at = now()
  where status = 'pending'
    and hold_expires_at is not null
    and hold_expires_at <= now()
    and (
      (zone = p_zone and target_date = p_target_date)
      or (v_old_zone is not null and zone = v_old_zone and target_date = v_old_date)
    );

  if v_own.id is not null then
    select * into v_own
    from public.upsell_reservations
    where id = v_own.id;
  end if;

  if v_own.status = 'paid' then
    return jsonb_build_object(
      'ok', true,
      'code', 'already_paid',
      'reservation_id', v_own.id,
      'status', v_own.status,
      'stripe_session_id', v_own.stripe_session_id
    );
  end if;

  if v_own.status = 'paid_conflict' then
    return jsonb_build_object(
      'ok', false,
      'code', 'paid_conflict',
      'reservation_id', v_own.id,
      'status', v_own.status
    );
  end if;

  if v_own.status = 'pending'
     and v_own.zone = p_zone
     and v_own.target_date = p_target_date
     and v_own.room_id = p_room_id
     and v_own.unit_id = p_unit_id
     and v_own.hold_expires_at > now() then
    v_hold := now() + make_interval(mins => greatest(coalesce(p_hold_minutes, 35), 1));
    update public.upsell_reservations
    set hold_expires_at = v_hold,
        guest_name = coalesce(nullif(btrim(p_guest_name), ''), guest_name),
        guest_email = coalesce(nullif(btrim(p_guest_email), ''), guest_email),
        property_name = coalesce(nullif(btrim(p_property_name), ''), property_name),
        room_name = coalesce(nullif(btrim(p_room_name), ''), room_name),
        updated_at = now()
    where id = v_own.id
    returning * into v_row;

    return jsonb_build_object(
      'ok', true,
      'code', 'hold_refreshed',
      'reservation_id', v_row.id,
      'status', v_row.status,
      'stripe_session_id', v_row.stripe_session_id,
      'hold_expires_at', v_row.hold_expires_at
    );
  end if;

  if v_own.status = 'pending' then
    update public.upsell_reservations
    set status = 'expired',
        updated_at = now()
    where id = v_own.id;
    perform public.upsell_recount_zone_day(v_own.zone, v_own.target_date);
    select * into v_own from public.upsell_reservations where id = v_own.id;
  end if;

  select id into v_collision_id
  from public.upsell_reservations
  where room_id = p_room_id
    and unit_id = p_unit_id
    and target_date = p_target_date
    and status in ('pending', 'paid')
    and not (beds24_booking_id = p_booking_id and offer_type = p_offer_type)
  limit 1;

  if v_collision_id is not null then
    return jsonb_build_object('ok', false, 'code', 'unit_collision');
  end if;

  select count(*)::integer into v_count
  from public.upsell_reservations
  where zone = p_zone
    and target_date = p_target_date
    and status in ('pending', 'paid')
    and not (beds24_booking_id = p_booking_id and offer_type = p_offer_type);

  if v_count >= 2 then
    return jsonb_build_object('ok', false, 'code', 'zone_cap', 'zone_count', v_count);
  end if;

  v_hold := now() + make_interval(mins => greatest(coalesce(p_hold_minutes, 35), 1));

  begin
    if v_own.id is not null then
      update public.upsell_reservations
      set zone = p_zone,
          target_date = p_target_date,
          room_id = p_room_id,
          unit_id = p_unit_id,
          property_id = p_property_id,
          property_name = nullif(btrim(p_property_name), ''),
          room_name = nullif(btrim(p_room_name), ''),
          guest_name = nullif(btrim(p_guest_name), ''),
          guest_email = nullif(btrim(p_guest_email), ''),
          status = 'pending',
          hold_expires_at = v_hold,
          amount_cents = 2500,
          currency = 'EUR',
          updated_at = now()
      where id = v_own.id
      returning * into v_row;
    else
      insert into public.upsell_reservations (
        zone, target_date, room_id, unit_id, property_id, property_name, room_name,
        beds24_booking_id, offer_type, guest_name, guest_email, status, hold_expires_at
      ) values (
        p_zone, p_target_date, p_room_id, p_unit_id, p_property_id,
        nullif(btrim(p_property_name), ''), nullif(btrim(p_room_name), ''),
        p_booking_id, p_offer_type, nullif(btrim(p_guest_name), ''),
        nullif(btrim(p_guest_email), ''), 'pending', v_hold
      )
      returning * into v_row;
    end if;

    perform public.upsell_recount_zone_day(p_zone, p_target_date);
    if v_old_zone is not null and (v_old_zone <> p_zone or v_old_date <> p_target_date) then
      perform public.upsell_recount_zone_day(v_old_zone, v_old_date);
    end if;
  exception
    when unique_violation then
      return jsonb_build_object('ok', false, 'code', 'unit_collision');
    when check_violation then
      return jsonb_build_object('ok', false, 'code', 'zone_cap');
  end;

  return jsonb_build_object(
    'ok', true,
    'code', 'reserved',
    'reservation_id', v_row.id,
    'status', v_row.status,
    'stripe_session_id', v_row.stripe_session_id,
    'hold_expires_at', v_row.hold_expires_at
  );
end;
$$;

create or replace function public.confirm_upsell_payment(
  p_reservation_id uuid,
  p_stripe_session_id text,
  p_payment_intent_id text,
  p_amount_cents integer
)
returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_row public.upsell_reservations%rowtype;
  v_collision_id uuid;
  v_count integer;
begin
  if p_amount_cents is distinct from 2500 then
    return jsonb_build_object('ok', false, 'code', 'amount_mismatch');
  end if;

  select * into v_row
  from public.upsell_reservations
  where id = p_reservation_id;

  if v_row.id is null then
    return jsonb_build_object('ok', false, 'code', 'not_found');
  end if;

  insert into public.upsell_zone_days (zone, target_date, reserved_count)
  values (v_row.zone, v_row.target_date, 0)
  on conflict (zone, target_date) do nothing;

  perform 1
  from public.upsell_zone_days
  where zone = v_row.zone
    and target_date = v_row.target_date
  for update;

  select * into v_row
  from public.upsell_reservations
  where id = p_reservation_id
  for update;

  if v_row.status = 'paid' then
    return jsonb_build_object(
      'ok', true,
      'code', 'already_paid',
      'reservation_id', v_row.id,
      'status', 'paid'
    );
  end if;

  if v_row.status = 'paid_conflict' then
    return jsonb_build_object(
      'ok', true,
      'code', 'paid_conflict',
      'reservation_id', v_row.id,
      'status', 'paid_conflict'
    );
  end if;

  if v_row.status = 'pending' then
    update public.upsell_reservations
    set status = 'paid',
        paid_at = coalesce(paid_at, now()),
        stripe_session_id = coalesce(nullif(btrim(p_stripe_session_id), ''), stripe_session_id),
        stripe_payment_intent_id = coalesce(nullif(btrim(p_payment_intent_id), ''), stripe_payment_intent_id),
        updated_at = now()
    where id = v_row.id
    returning * into v_row;

    return jsonb_build_object(
      'ok', true,
      'code', 'paid',
      'reservation_id', v_row.id,
      'status', 'paid'
    );
  end if;

  select id into v_collision_id
  from public.upsell_reservations
  where room_id = v_row.room_id
    and unit_id = v_row.unit_id
    and target_date = v_row.target_date
    and status in ('pending', 'paid')
    and id <> v_row.id
  limit 1;

  select count(*)::integer into v_count
  from public.upsell_reservations
  where zone = v_row.zone
    and target_date = v_row.target_date
    and status in ('pending', 'paid')
    and id <> v_row.id;

  if v_collision_id is not null or v_count >= 2 then
    update public.upsell_reservations
    set status = 'paid_conflict',
        paid_at = coalesce(paid_at, now()),
        stripe_session_id = coalesce(nullif(btrim(p_stripe_session_id), ''), stripe_session_id),
        stripe_payment_intent_id = coalesce(nullif(btrim(p_payment_intent_id), ''), stripe_payment_intent_id),
        updated_at = now()
    where id = v_row.id;

    return jsonb_build_object(
      'ok', true,
      'code', 'paid_conflict',
      'reservation_id', v_row.id,
      'status', 'paid_conflict'
    );
  end if;

  begin
    update public.upsell_reservations
    set status = 'paid',
        paid_at = coalesce(paid_at, now()),
        stripe_session_id = coalesce(nullif(btrim(p_stripe_session_id), ''), stripe_session_id),
        stripe_payment_intent_id = coalesce(nullif(btrim(p_payment_intent_id), ''), stripe_payment_intent_id),
        hold_expires_at = null,
        updated_at = now()
    where id = v_row.id;
    perform public.upsell_recount_zone_day(v_row.zone, v_row.target_date);
  exception
    when unique_violation or check_violation then
      update public.upsell_reservations
      set status = 'paid_conflict',
          paid_at = coalesce(paid_at, now()),
          stripe_session_id = coalesce(nullif(btrim(p_stripe_session_id), ''), stripe_session_id),
          stripe_payment_intent_id = coalesce(nullif(btrim(p_payment_intent_id), ''), stripe_payment_intent_id),
          updated_at = now()
      where id = v_row.id;
      return jsonb_build_object(
        'ok', true,
        'code', 'paid_conflict',
        'reservation_id', v_row.id,
        'status', 'paid_conflict'
      );
  end;

  return jsonb_build_object(
    'ok', true,
    'code', 'paid',
    'reservation_id', v_row.id,
    'status', 'paid'
  );
end;
$$;

create or replace function public.release_upsell_hold(
  p_booking_id text,
  p_offer_type text
)
returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_row public.upsell_reservations%rowtype;
begin
  select * into v_row
  from public.upsell_reservations
  where beds24_booking_id = p_booking_id
    and offer_type = p_offer_type;

  if v_row.id is null then
    return jsonb_build_object('ok', true, 'code', 'missing');
  end if;

  perform 1
  from public.upsell_zone_days
  where zone = v_row.zone
    and target_date = v_row.target_date
  for update;

  select * into v_row
  from public.upsell_reservations
  where id = v_row.id
  for update;

  if v_row.status <> 'pending' then
    return jsonb_build_object('ok', true, 'code', 'kept', 'status', v_row.status, 'reservation_id', v_row.id);
  end if;

  update public.upsell_reservations
  set status = 'released',
      updated_at = now()
  where id = v_row.id;

  perform public.upsell_recount_zone_day(v_row.zone, v_row.target_date);
  return jsonb_build_object('ok', true, 'code', 'released', 'reservation_id', v_row.id);
end;
$$;

create or replace function public.expire_upsell_holds(
  p_zone text,
  p_target_date date
)
returns integer
language plpgsql
security definer
set search_path = public
as $$
declare
  v_count integer;
begin
  insert into public.upsell_zone_days (zone, target_date, reserved_count)
  values (p_zone, p_target_date, 0)
  on conflict (zone, target_date) do nothing;

  perform 1
  from public.upsell_zone_days
  where zone = p_zone
    and target_date = p_target_date
  for update;

  update public.upsell_reservations
  set status = 'expired',
      updated_at = now()
  where zone = p_zone
    and target_date = p_target_date
    and status = 'pending'
    and hold_expires_at is not null
    and hold_expires_at <= now();

  v_count := public.upsell_recount_zone_day(p_zone, p_target_date);
  return v_count;
end;
$$;

create or replace function public.attach_upsell_stripe_session(
  p_reservation_id uuid,
  p_stripe_session_id text
)
returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_row public.upsell_reservations%rowtype;
begin
  update public.upsell_reservations
  set stripe_session_id = nullif(btrim(p_stripe_session_id), ''),
      updated_at = now()
  where id = p_reservation_id
    and status = 'pending'
  returning * into v_row;

  if v_row.id is null then
    return jsonb_build_object('ok', false, 'code', 'not_pending');
  end if;

  return jsonb_build_object(
    'ok', true,
    'code', 'attached',
    'reservation_id', v_row.id,
    'stripe_session_id', v_row.stripe_session_id
  );
end;
$$;

create or replace function public.claim_upsell_dispatch(
  p_booking_id text,
  p_offer_type text,
  p_target_date date,
  p_zone text
)
returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_row public.upsell_offer_dispatches%rowtype;
begin
  insert into public.upsell_offer_dispatches (
    beds24_booking_id, offer_type, target_date, zone, status, attempt_count, claimed_at
  ) values (
    p_booking_id, p_offer_type, p_target_date, p_zone, 'claimed', 1, now()
  )
  on conflict (beds24_booking_id, offer_type, target_date)
  do update set
    status = 'claimed',
    attempt_count = public.upsell_offer_dispatches.attempt_count + 1,
    claimed_at = now(),
    updated_at = now(),
    last_error = null
  where (
    public.upsell_offer_dispatches.status = 'failed'
    and public.upsell_offer_dispatches.attempt_count < 3
  ) or (
    public.upsell_offer_dispatches.status = 'claimed'
    and public.upsell_offer_dispatches.claimed_at < now() - interval '2 hours'
  )
  returning * into v_row;

  if v_row.id is null then
    return jsonb_build_object('ok', false, 'code', 'already_claimed');
  end if;

  return jsonb_build_object(
    'ok', true,
    'code', 'claimed',
    'dispatch_id', v_row.id,
    'attempt_count', v_row.attempt_count
  );
end;
$$;

create or replace function public.complete_upsell_dispatch(
  p_dispatch_id uuid,
  p_status text,
  p_error text
)
returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_row public.upsell_offer_dispatches%rowtype;
begin
  if p_status not in ('sent', 'failed') then
    return jsonb_build_object('ok', false, 'code', 'invalid_status');
  end if;

  update public.upsell_offer_dispatches
  set status = p_status,
      last_error = nullif(btrim(p_error), ''),
      sent_at = case when p_status = 'sent' then now() else sent_at end,
      updated_at = now()
  where id = p_dispatch_id
    and status = 'claimed'
  returning * into v_row;

  if v_row.id is null then
    return jsonb_build_object('ok', false, 'code', 'not_claimed');
  end if;

  return jsonb_build_object('ok', true, 'code', v_row.status, 'dispatch_id', v_row.id);
end;
$$;

create or replace function public.claim_upsell_whatsapp_alerts(
  p_limit integer,
  p_claim_token uuid
)
returns setof public.upsell_whatsapp_alerts
language plpgsql
security definer
set search_path = public
as $$
begin
  return query
  with picked as (
    select id
    from public.upsell_whatsapp_alerts
    where status = 'pending'
       or (status = 'claimed' and claimed_at < now() - interval '30 minutes')
    order by created_at
    limit greatest(least(coalesce(p_limit, 10), 100), 1)
    for update skip locked
  )
  update public.upsell_whatsapp_alerts as alert
  set status = 'claimed',
      claim_token = p_claim_token,
      claimed_at = now(),
      updated_at = now(),
      error = null
  from picked
  where alert.id = picked.id
  returning alert.*;
end;
$$;

create or replace function public.complete_upsell_whatsapp_alert(
  p_id uuid,
  p_claim_token uuid,
  p_result text,
  p_error text
)
returns jsonb
language plpgsql
security definer
set search_path = public
as $$
declare
  v_row public.upsell_whatsapp_alerts%rowtype;
begin
  if p_result = 'requeue' then
    update public.upsell_whatsapp_alerts
    set status = 'pending',
        claim_token = null,
        claimed_at = null,
        error = nullif(btrim(p_error), ''),
        updated_at = now()
    where id = p_id
      and status in ('failed', 'claimed')
    returning * into v_row;
  elsif p_result in ('sent', 'failed') then
    update public.upsell_whatsapp_alerts
    set status = p_result,
        sent_at = case when p_result = 'sent' then now() else sent_at end,
        failed_at = case when p_result = 'failed' then now() else failed_at end,
        error = nullif(btrim(p_error), ''),
        updated_at = now()
    where id = p_id
      and claim_token = p_claim_token
      and status = 'claimed'
    returning * into v_row;
  else
    return jsonb_build_object('ok', false, 'code', 'invalid_result');
  end if;

  if v_row.id is null then
    return jsonb_build_object('ok', false, 'code', 'not_updated');
  end if;

  return jsonb_build_object('ok', true, 'code', v_row.status, 'id', v_row.id);
end;
$$;

alter table public.upsell_zone_days enable row level security;
alter table public.upsell_reservations enable row level security;
alter table public.upsell_offer_dispatches enable row level security;
alter table public.upsell_whatsapp_alerts enable row level security;
alter table public.upsell_stripe_events enable row level security;

revoke all on table public.upsell_zone_days from anon, authenticated;
revoke all on table public.upsell_reservations from anon, authenticated;
revoke all on table public.upsell_offer_dispatches from anon, authenticated;
revoke all on table public.upsell_whatsapp_alerts from anon, authenticated;
revoke all on table public.upsell_stripe_events from anon, authenticated;

grant select, insert, update, delete on table public.upsell_zone_days to service_role;
grant select, insert, update, delete on table public.upsell_reservations to service_role;
grant select, insert, update, delete on table public.upsell_offer_dispatches to service_role;
grant select, insert, update, delete on table public.upsell_whatsapp_alerts to service_role;
grant select, insert, update, delete on table public.upsell_stripe_events to service_role;

revoke all on function public.upsell_recount_zone_day(text, date) from public, anon, authenticated;
revoke all on function public.reserve_upsell_slot(text, date, text, text, text, text, integer, text, text, text, text, text) from public, anon, authenticated;
revoke all on function public.confirm_upsell_payment(uuid, text, text, integer) from public, anon, authenticated;
revoke all on function public.release_upsell_hold(text, text) from public, anon, authenticated;
revoke all on function public.expire_upsell_holds(text, date) from public, anon, authenticated;
revoke all on function public.attach_upsell_stripe_session(uuid, text) from public, anon, authenticated;
revoke all on function public.claim_upsell_dispatch(text, text, date, text) from public, anon, authenticated;
revoke all on function public.complete_upsell_dispatch(uuid, text, text) from public, anon, authenticated;
revoke all on function public.claim_upsell_whatsapp_alerts(integer, uuid) from public, anon, authenticated;
revoke all on function public.complete_upsell_whatsapp_alert(uuid, uuid, text, text) from public, anon, authenticated;

grant execute on function public.upsell_recount_zone_day(text, date) to service_role;
grant execute on function public.reserve_upsell_slot(text, date, text, text, text, text, integer, text, text, text, text, text) to service_role;
grant execute on function public.confirm_upsell_payment(uuid, text, text, integer) to service_role;
grant execute on function public.release_upsell_hold(text, text) to service_role;
grant execute on function public.expire_upsell_holds(text, date) to service_role;
grant execute on function public.attach_upsell_stripe_session(uuid, text) to service_role;
grant execute on function public.claim_upsell_dispatch(text, text, date, text) to service_role;
grant execute on function public.complete_upsell_dispatch(uuid, text, text) to service_role;
grant execute on function public.claim_upsell_whatsapp_alerts(integer, uuid) to service_role;
grant execute on function public.complete_upsell_whatsapp_alert(uuid, uuid, text, text) to service_role;
