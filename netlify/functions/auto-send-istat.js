const { createClient } = require('@supabase/supabase-js');
const {
  isRoss1000Config,
  isAutoSendEnabled,
  previousMonthFromDate,
  jsonResponse,
} = require('./_lib/istat-ross1000');
const { sendRoss1000Month } = require('./send-istat-ross1000');

const DEFAULT_SUPABASE_URL = 'https://tysxeikqbgebpfyblgeb.supabase.co';
const SYSTEM_AUTO_SEND_ACTOR = 'system@auto-send-istat';

exports.config = {
  schedule: '0 8 2 * *',
};

function normalizeSupabaseUrl(value) {
  const normalized = String(value || '').trim();
  if (/^https?:\/\//i.test(normalized)) return normalized.replace(/\/+$/, '');
  return DEFAULT_SUPABASE_URL;
}

exports.handler = async () => {
  const supabaseUrl = normalizeSupabaseUrl(process.env.SUPABASE_URL);
  const serviceRoleKey = process.env.SUPABASE_SERVICE_ROLE_KEY || process.env.SUPABASE_SERVICE_KEY;
  if (!serviceRoleKey) {
    return jsonResponse(500, { ok: false, error: 'Configurazione server non valida: SUPABASE_SERVICE_ROLE_KEY mancante' });
  }

  const supabase = createClient(supabaseUrl, serviceRoleKey);
  const autoSendEnabled = isAutoSendEnabled(process.env);
  const dryRun = !autoSendEnabled;
  const target = previousMonthFromDate(new Date());

  try {
    const summary = await runAutoSendIstat(supabase, {
      year: target.year,
      month: target.month,
      dryRun,
      actorEmail: SYSTEM_AUTO_SEND_ACTOR,
    });
    return jsonResponse(200, summary);
  } catch (error) {
    console.error('[auto-send-istat] fatal', error);
    return jsonResponse(500, { ok: false, error: error.message });
  }
};

async function runAutoSendIstat(supabase, { year, month, dryRun, actorEmail, fetchImpl = fetch }) {
  const { data: configs, error } = await supabase
    .from('apartment_istat_config')
    .select('*')
    .eq('attivo', true);

  if (error) {
    throw new Error(`Load apartment_istat_config failed: ${error.message}`);
  }

  const rossConfigs = (configs || []).filter((config) => isRoss1000Config(config));
  const groups = groupConfigsByStructure(rossConfigs);
  const summary = {
    ok: true,
    dry_run: dryRun,
    autosend_enabled: !dryRun,
    year,
    month,
    processed: 0,
    sent: 0,
    skipped: 0,
    errors: [],
    results: [],
  };

  for (const group of groups) {
    const primary = group[0];
    summary.processed += 1;
    try {
      const result = await sendRoss1000Month(supabase, {
        apartmentId: primary.apartment_id,
        year,
        month,
        dryRun,
        force: false,
        actorEmail,
        fetchImpl,
      });

      if (result.statusCode === 409) {
        summary.skipped += 1;
        summary.results.push({
          apartment_id: primary.apartment_id,
          codice_struttura: primary.codice_struttura,
          skipped: true,
          reason: result.body?.error || 'already_sent',
        });
        continue;
      }

      if (result.body?.success && !dryRun) summary.sent += 1;
      if (!result.body?.success) {
        summary.errors.push({
          apartment_id: primary.apartment_id,
          codice_struttura: primary.codice_struttura,
          error: result.body?.error || 'Invio ISTAT fallito',
        });
      }

      summary.results.push({
        apartment_id: primary.apartment_id,
        codice_struttura: primary.codice_struttura,
        regione: primary.regione,
        dry_run: dryRun,
        esito: result.body?.esito || null,
        log_id: result.body?.log_id || null,
        error: result.body?.error || null,
      });
    } catch (groupError) {
      summary.errors.push({
        apartment_id: primary.apartment_id,
        codice_struttura: primary.codice_struttura,
        error: groupError.message,
      });
    }
  }

  return summary;
}

function groupConfigsByStructure(configs) {
  const groups = new Map();
  for (const config of configs || []) {
    const key = `${config.regione}|${config.codice_struttura || config.apartment_id}`;
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(config);
  }
  return Array.from(groups.values());
}

module.exports.runAutoSendIstat = runAutoSendIstat;
module.exports.groupConfigsByStructure = groupConfigsByStructure;
