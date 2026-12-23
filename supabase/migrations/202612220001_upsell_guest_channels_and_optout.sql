-- Opt-out singolo per prenotazioni/ospiti e coda WhatsApp per invio link sicuro upsell
-- (Booking.com riceve solo testo senza link finché upsell.illupoaffitta.com non è in whitelist)

create table if not exists public.upsell_guest_optouts (
  beds24_booking_id text primary key,
  reason text not null default '',
  created_by text not null default 'staff',
  created_at timestamptz not null default now()
);

alter table public.upsell_guest_optouts enable row level security;

create table if not exists public.upsell_guest_whatsapp_queue (
  id uuid primary key default gen_random_uuid(),
  dispatch_id uuid references public.upsell_offer_dispatches (id) on delete set null,
  beds24_booking_id text not null,
  offer_type text not null check (offer_type in ('early', 'late')),
  target_date date not null,
  phone text not null,
  guest_name text not null default '',
  message text not null,
  offer_url text not null,
  status text not null default 'pending' check (status in ('pending', 'claimed', 'sent', 'failed')),
  claim_token uuid,
  claimed_at timestamptz,
  sent_at timestamptz,
  failed_at timestamptz,
  error text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique (beds24_booking_id, offer_type, target_date)
);

create index if not exists upsell_guest_whatsapp_queue_pending_idx
  on public.upsell_guest_whatsapp_queue (created_at)
  where status in ('pending', 'claimed');

alter table public.upsell_guest_whatsapp_queue enable row level security;
