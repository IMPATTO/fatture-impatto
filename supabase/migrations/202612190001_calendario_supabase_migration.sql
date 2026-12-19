-- ============================================================================
-- Migrazione additiva & idempotente Calendario Il Lupo Affitta (Supabase)
-- Progetto: tysxeikqbgebpfyblgeb
-- Data: 2026-12-19
--
-- Cosa fa (senza toccare struttura_nome, provincia, nome_appartamento o dati):
--   1. Aggiunge apartments.calendar_section (text) e calendar_sort_order (int)
--   2. Popola calendar_section replicando CALENDAR_SECTIONS + KNOWN_CITY_MAP,
--      accorpando TUTTA la Valle d'Aosta (Valtournenche, Châtillon/Casa Danile,
--      Torgnon, Antey/Cervino, Condominio Lisa, Grolla A) in 'Val d''Aosta'
--   3. Popola calendar_sort_order in base a CITY_PRIORITY (senza duplicati)
--   4. Crea public.pms_calendar_global_roles con RLS e seed delle 6 email
--      attualmente hardcoded in js/calendario/state.js e _lib/pms-calendar-access.js
--   5. Crea indice su calendar_days(date, apartment_unit_id) per letture veloci
--
-- Eseguire una volta nel Supabase SQL Editor (transazione singola).
-- ============================================================================

BEGIN;

-- 1. Colonne additive su public.apartments
ALTER TABLE public.apartments
  ADD COLUMN IF NOT EXISTS calendar_section text,
  ADD COLUMN IF NOT EXISTS calendar_sort_order integer;

COMMENT ON COLUMN public.apartments.calendar_section IS
  'Sezione/zona mostrata nel calendario backoffice (es. Val d''Aosta, Cattolica, Marco). Sostituisce le regex hardcoded in frontend.';
COMMENT ON COLUMN public.apartments.calendar_sort_order IS
  'Ordine della sezione nel calendario (più basso = più in alto).';

-- 2. Popolamento calendar_section
--    Priorità:
--      a) 7 UUID espliciti da CALENDAR_SECTIONS (Marco / Appartamenti a stanze)
--      b) Tutta la Valle d'Aosta unificata in 'Val d''Aosta'
--      c) Tutte le altre città mappate in KNOWN_CITY_MAP
--      d) Fallback identico a deriveCity() su struttura_nome / provincia / nome_appartamento
UPDATE public.apartments
SET calendar_section = CASE
  -- a) Sezioni esplicite CALENDAR_SECTIONS (js/calendario/data.js:712-720)
  WHEN id::text IN (
    'b4068a50-fed9-4bac-87a9-481d03ab3238',
    'ccacc018-11b6-4f4f-a437-79db3079c78a',
    'e8d0442b-09ea-4f5b-b408-1cbd79e6454c',
    'cab37239-3e4f-4ea7-830e-8ab1240510a2',
    '58365c4e-8c1f-4755-aac1-b0ab27cf2698'
  ) THEN 'Marco'
  WHEN id::text IN (
    'd73728a0-0987-4b62-95b0-b84338fcfbcd',
    '3adf36d3-60d1-42ed-b40b-4d31b915eef7'
  ) THEN 'Appartamenti a stanze'

  -- b) Tutta la Valle d'Aosta unificata in 'Val d''Aosta' (confermato da Marco 19/12/2026)
  WHEN upper(trim(coalesce(provincia, ''))) = 'AO'
    OR concat_ws(' · ', nome_appartamento, struttura_nome, provincia) ~*
       '(valle\s+d['' ]aosta|val\s+d['' ]aosta|valtournenche|ch[aâ]tillon|casa\s+danile|torgnon|antey|cervino|chaloz|grolla\s+a|condominio\s+lisa)'
    THEN 'Val d''Aosta'

  -- c) Altre città da KNOWN_CITY_MAP (js/calendario/state.js:36-51)
  WHEN concat_ws(' · ', nome_appartamento, struttura_nome, provincia) ~* 'cattolica' THEN 'Cattolica'
  WHEN concat_ws(' · ', nome_appartamento, struttura_nome, provincia) ~* 'rimini|viserbella|viserba|rivazzurra|miramare' THEN 'Rimini'
  WHEN concat_ws(' · ', nome_appartamento, struttura_nome, provincia) ~* 'savignano' THEN 'Savignano'
  WHEN concat_ws(' · ', nome_appartamento, struttura_nome, provincia) ~* 'riccione' THEN 'Riccione'
  WHEN concat_ws(' · ', nome_appartamento, struttura_nome, provincia) ~* 'misano' THEN 'Misano Adriatico'
  WHEN concat_ws(' · ', nome_appartamento, struttura_nome, provincia) ~* 'san giovanni in marignano' THEN 'San Giovanni in Marignano'
  WHEN concat_ws(' · ', nome_appartamento, struttura_nome, provincia) ~* 'pesaro' THEN 'Pesaro'
  WHEN concat_ws(' · ', nome_appartamento, struttura_nome, provincia) ~* 'gabicce' THEN 'Gabicce Mare'
  WHEN concat_ws(' · ', nome_appartamento, struttura_nome, provincia) ~* 'gradara' THEN 'Gradara'
  WHEN concat_ws(' · ', nome_appartamento, struttura_nome, provincia) ~* 'montelabbate|montellabbate' THEN 'Montelabbate'
  WHEN concat_ws(' · ', nome_appartamento, struttura_nome, provincia) ~* 'fanano' THEN 'Fanano'
  WHEN concat_ws(' · ', nome_appartamento, struttura_nome, provincia) ~* 'verona' THEN 'Verona'

  -- d) Fallback (primo token prima di '-' o ',' in struttura_nome / provincia / nome_appartamento)
  ELSE coalesce(
    nullif(
      initcap(
        trim(
          split_part(
            regexp_replace(
              trim(coalesce(nullif(struttura_nome, ''), nullif(provincia, ''), nullif(nome_appartamento, ''), '')),
              ',', '-', 'g'
            ),
            '-', 1
          )
        )
      ),
      ''
    ),
    'Altro'
  )
END;

-- 3. Popolamento calendar_sort_order (coerente con CITY_PRIORITY ripulito dai duplicati)
UPDATE public.apartments
SET calendar_sort_order = CASE calendar_section
  WHEN 'Marco' THEN 10
  WHEN 'Appartamenti a stanze' THEN 20
  WHEN 'Cattolica' THEN 30
  WHEN 'Rimini' THEN 40
  WHEN 'Savignano' THEN 50
  WHEN 'Riccione' THEN 60
  WHEN 'Misano Adriatico' THEN 70
  WHEN 'San Giovanni in Marignano' THEN 80
  WHEN 'Pesaro' THEN 90
  WHEN 'Gabicce Mare' THEN 100
  WHEN 'Gradara' THEN 110
  WHEN 'Montelabbate' THEN 120
  WHEN 'Fanano' THEN 130
  WHEN 'Val d''Aosta' THEN 140
  WHEN 'Verona' THEN 150
  ELSE 900
END;

CREATE INDEX IF NOT EXISTS idx_apartments_calendar_section_sort
  ON public.apartments (calendar_sort_order, calendar_section, nome_appartamento);

-- 4. Ruoli globali calendario su DB (elimina PMS_EDITOR_EMAILS / PMS_VIEWER_EMAILS hardcoded)
--    Nota: pms_calendar_access resta invariata per i permessi per-appartamento (proprietari / staff limitato).
CREATE TABLE IF NOT EXISTS public.pms_calendar_global_roles (
  login_email text PRIMARY KEY,
  role text NOT NULL CHECK (role IN ('global_editor', 'global_viewer')),
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);

ALTER TABLE public.pms_calendar_global_roles ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS pms_calendar_global_roles_self_select ON public.pms_calendar_global_roles;
CREATE POLICY pms_calendar_global_roles_self_select
  ON public.pms_calendar_global_roles
  FOR SELECT
  TO authenticated
  USING (
    lower(trim(login_email)) = lower(trim(coalesce(auth.jwt() ->> 'email', '')))
  );

REVOKE ALL ON public.pms_calendar_global_roles FROM anon;
GRANT SELECT ON public.pms_calendar_global_roles TO authenticated;
GRANT ALL ON public.pms_calendar_global_roles TO service_role;

INSERT INTO public.pms_calendar_global_roles (login_email, role)
VALUES
  ('fatturazione@illupoaffitta.com', 'global_editor'),
  ('contabilita@illupoaffitta.com', 'global_editor'),
  ('info@marcovenzon.com', 'global_editor'),
  ('veronica.dieta@gmail.com', 'global_editor'),
  ('cerulliserena@gmail.com', 'global_editor'),
  ('jessica.appartamenticaldari@gmail.com', 'global_viewer')
ON CONFLICT (login_email) DO UPDATE
SET role = EXCLUDED.role,
    updated_at = now();

-- 5. Indice performance su calendar_days per caricamento mese veloce senza chiamata live Beds24
DO $$
BEGIN
  IF to_regclass('public.calendar_days') IS NOT NULL THEN
    CREATE INDEX IF NOT EXISTS idx_calendar_days_date_unit
      ON public.calendar_days (date, apartment_unit_id);
  END IF;
END $$;

COMMIT;

-- ============================================================================
-- VERIFICA POST-MIGRAZIONE (eseguire separatamente dopo il COMMIT)
-- ============================================================================
-- SELECT calendar_sort_order, calendar_section, count(*) AS n_strutture,
--        array_agg(nome_appartamento ORDER BY nome_appartamento) AS appartamenti
-- FROM public.apartments
-- WHERE attivo = true
-- GROUP BY calendar_sort_order, calendar_section
-- ORDER BY calendar_sort_order, calendar_section;
--
-- SELECT * FROM public.pms_calendar_global_roles ORDER BY role, login_email;
