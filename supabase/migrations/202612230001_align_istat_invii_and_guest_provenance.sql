-- Align istat_invii with monthly ISTAT export/send logging.
-- The live table still carries leftover Alloggiati columns:
--   alloggiati_account_id NOT NULL, UNIQUE (apartment_id, mese, anno),
--   esito IN ('OK','ERRORE','DA_INVIARE').
-- Those constraints block the monthly ISTAT logger used by the app.

alter table public.istat_invii
  alter column alloggiati_account_id drop not null;

alter table public.istat_invii
  alter column mese drop not null;

alter table public.istat_invii
  alter column anno drop not null;

alter table public.istat_invii
  drop constraint if exists istat_invii_apartment_id_mese_anno_key;

alter table public.istat_invii
  drop constraint if exists istat_invii_esito_check;

alter table public.istat_invii
  add constraint istat_invii_esito_check check (
    esito in (
      'OK',
      'ERRORE',
      'DA_INVIARE',
      'EXPORT_OK',
      'SEND_OK',
      'PARZIALE',
      'DRAFT'
    )
  );

alter table public.istat_invii
  drop constraint if exists istat_invii_modalita_check;

alter table public.istat_invii
  add constraint istat_invii_modalita_check check (
    modalita is null
    or modalita in ('export', 'send', 'manual_confirmed', 'dry_run')
  );

create index if not exists idx_istat_invii_apartment_month_created
  on public.istat_invii (apartment_id, mese_riferimento desc, created_at desc);

comment on table public.istat_invii is
  'Log dedicato dei preview/export/send ISTAT mensili per appartamento. Piu tentativi per lo stesso mese sono ammessi.';

-- Guest provenance for ISTAT / ROSS1000 / Valle d''Aosta.
alter table public.ospiti_check_in
  add column if not exists provincia_residenza text,
  add column if not exists stato_residenza_estero text,
  add column if not exists comune_residenza text;

comment on column public.ospiti_check_in.provincia_residenza is
  'Provincia italiana di residenza (sigla), usata per provenienza ISTAT.';

comment on column public.ospiti_check_in.stato_residenza_estero is
  'Stato estero di residenza, usato per provenienza ISTAT quando paese_residenza non e Italia.';

comment on column public.ospiti_check_in.comune_residenza is
  'Comune italiano di residenza, usato per luogoresidenza ROSS1000.';
