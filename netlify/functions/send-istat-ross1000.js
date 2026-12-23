const { createClient } = require('@supabase/supabase-js');
const {
  isRoss1000Config,
  resolveRoss1000Endpoint,
  resolveRoss1000Portal,
  decryptSecret,
  resolveDryRunFlag,
  getMonthBounds,
  collectRoss1000Guests,
  buildRoss1000MovimentiXml,
  buildComuneIndex,
  inviaMovimentazione,
  logIstatInvio,
  insertAuditLog,
  alreadySentSuccessfully,
  jsonResponse,
} = require('./_lib/istat-ross1000');

const DEFAULT_SUPABASE_URL = 'https://tysxeikqbgebpfyblgeb.supabase.co';

function normalizeSupabaseUrl(value) {
  const normalized = String(value || '').trim();
  if (/^https?:\/\//i.test(normalized)) return normalized.replace(/\/+$/, '');
  return DEFAULT_SUPABASE_URL;
}

const rateLimits = {};
function checkRateLimit(userId, maxPerHour = 40) {
  const now = Date.now();
  if (!rateLimits[userId]) rateLimits[userId] = [];
  rateLimits[userId] = rateLimits[userId].filter((stamp) => now - stamp < 3600000);
  if (rateLimits[userId].length >= maxPerHour) return false;
  rateLimits[userId].push(now);
  return true;
}

exports.handler = async (event) => {
  if (event.httpMethod !== 'POST') {
    return jsonResponse(405, { error: 'Method not allowed' });
  }

  const supabaseUrl = normalizeSupabaseUrl(process.env.SUPABASE_URL);
  const serviceRoleKey = process.env.SUPABASE_SERVICE_ROLE_KEY || process.env.SUPABASE_SERVICE_KEY;
  if (!serviceRoleKey) {
    return jsonResponse(500, { error: 'Configurazione server non valida: SUPABASE_SERVICE_ROLE_KEY mancante' });
  }

  const supabase = createClient(supabaseUrl, serviceRoleKey);
  const authHeader = event.headers.authorization || event.headers.Authorization;
  if (!authHeader?.startsWith('Bearer ')) {
    return jsonResponse(401, { error: 'Unauthorized' });
  }
  const { data: { user }, error: userErr } = await supabase.auth.getUser(authHeader.replace('Bearer ', ''));
  if (userErr || !user) {
    return jsonResponse(401, { error: 'Unauthorized' });
  }
  if (!checkRateLimit(user.id, 40)) {
    return jsonResponse(429, { error: 'Troppe richieste. Riprova tra qualche minuto.' });
  }

  let body;
  try {
    body = JSON.parse(event.body || '{}');
  } catch {
    return jsonResponse(400, { error: 'Invalid JSON' });
  }

  const apartmentId = typeof body.apartment_id === 'string' ? body.apartment_id.trim() : '';
  const year = Number(body.year);
  const month = Number(body.month);
  if (!apartmentId) return jsonResponse(400, { error: 'apartment_id richiesto' });
  if (!Number.isInteger(year) || year < 2020 || year > 2100) return jsonResponse(400, { error: 'year non valido' });
  if (!Number.isInteger(month) || month < 1 || month > 12) return jsonResponse(400, { error: 'month non valido' });

  try {
    const result = await sendRoss1000Month(supabase, {
      apartmentId,
      year,
      month,
      dryRun: resolveDryRunFlag({ dryRun: body.dry_run, autoSendEnabled: false, scheduled: false }),
      force: body.force === true,
      actorEmail: user.email,
      fetchImpl: fetch,
    });
    return jsonResponse(result.statusCode || 200, result.body);
  } catch (err) {
    console.error('[send-istat-ross1000] error:', err);
    return jsonResponse(500, { error: 'Errore interno', detail: err.message });
  }
};

async function sendRoss1000Month(supabase, {
  apartmentId,
  year,
  month,
  dryRun,
  force = false,
  actorEmail,
  fetchImpl = fetch,
}) {
  const bounds = getMonthBounds(year, month);
  const { data: config, error: configErr } = await supabase
    .from('apartment_istat_config')
    .select('*')
    .eq('apartment_id', apartmentId)
    .eq('attivo', true)
    .maybeSingle();

  if (configErr) {
    return { statusCode: 500, body: { error: 'Errore caricamento configurazione ISTAT', detail: configErr.message } };
  }
  if (!config) {
    return { statusCode: 400, body: { error: 'Configurazione ISTAT attiva non trovata per questo appartamento' } };
  }
  if (!isRoss1000Config(config)) {
    return { statusCode: 400, body: { error: 'Invio WebService disponibile solo per sistemi ROSS1000' } };
  }

  if (!force && !dryRun) {
    const alreadySent = await alreadySentSuccessfully(supabase, {
      apartmentId,
      monthReferenceDate: bounds.monthReferenceDate,
    });
    if (alreadySent) {
      return {
        statusCode: 409,
        body: {
          error: 'Mese gia inviato con esito SEND_OK. Usare force=true solo dopo verifica sul portale.',
          already_sent: true,
        },
      };
    }
  }

  const apartmentIds = await loadStructureApartmentIds(supabase, config);
  const { data: rows, error: rowsErr } = await supabase
    .from('ospiti_check_in')
    .select('id,apartment_id,nome,cognome,sesso,data_nascita,luogo_nascita,luogo_nascita_codice,stato_nascita_codice,cittadinanza,cittadinanza_codice,tipo_alloggiato,capogruppo_id,data_checkin,data_checkout,stato,paese_residenza,provincia_residenza,stato_residenza_estero,comune_residenza,indirizzo_residenza')
    .in('apartment_id', apartmentIds)
    .lte('data_checkin', bounds.dateTo)
    .gte('data_checkout', bounds.dateFrom)
    .order('data_checkin', { ascending: true });

  if (rowsErr) {
    return { statusCode: 500, body: { error: 'Errore lettura ospiti', detail: rowsErr.message } };
  }

  const comuneIndex = await loadComuneIndex(supabase);
  const collected = collectRoss1000Guests(rows || [], comuneIndex);
  const units = await loadUnits(supabase, apartmentIds);
  const xml = buildRoss1000MovimentiXml({
    codiceStruttura: config.codice_struttura || '',
    dateFrom: bounds.dateFrom,
    dateTo: bounds.dateTo,
    guests: collected.guests,
    units,
  });

  const endpoint = resolveRoss1000Endpoint(config);
  const portalUrl = resolveRoss1000Portal(config);
  const username = String(config.username || '').trim();
  const password = decryptSecret(config.password_encrypted);
  const missingCredentials = !username || !password;
  const missingStructure = !String(config.codice_struttura || '').trim();

  let sendResult = {
    ok: false,
    error: null,
    httpStatus: 0,
    rawResponse: '',
  };

  if (missingStructure) {
    sendResult.error = 'codice_struttura mancante nella configurazione ISTAT';
  } else if (dryRun) {
    sendResult = { ok: true, error: null, httpStatus: 0, rawResponse: 'dry_run' };
  } else if (missingCredentials) {
    sendResult.error = `Credenziali ROSS1000 mancanti. Configurare username/password e, se il portale lo richiede, abilitare l'accesso WebService su ${portalUrl || 'portale regionale'}.`;
  } else {
    sendResult = await inviaMovimentazione({
      endpoint,
      username,
      password,
      xml,
      fetchImpl,
    });
  }

  const liveSuccess = !dryRun && sendResult.ok && !missingCredentials && !missingStructure;
  const esito = dryRun
    ? (missingStructure ? 'ERRORE' : 'DRAFT')
    : (liveSuccess ? 'SEND_OK' : 'ERRORE');
  const modalita = dryRun ? 'dry_run' : 'send';
  const errore = sendResult.error
    || (collected.warnings.length ? collected.warnings.join(' | ') : null);

  const logRow = await logIstatInvio(supabase, {
    apartment_id: apartmentId,
    config_id: config.id,
    mese_riferimento: bounds.monthReferenceDate,
    regione: config.regione,
    sistema: config.sistema,
    modalita,
    esito,
    num_arrivi: collected.guests.filter((guest) => guest.dataarrivo >= bounds.dateFrom && guest.dataarrivo <= bounds.dateTo).length,
    num_presenze: collected.guests.length,
    payload_json: {
      dry_run: dryRun,
      endpoint,
      apartment_ids: apartmentIds,
      valid_guests: collected.guests.length,
      skipped: collected.skipped,
    },
    risposta_portale: maskPortalResponse(sendResult.rawResponse),
    errore_dettaglio: errore,
    inviato_da: actorEmail,
  });

  await insertAuditLog(supabase, {
    user_email: actorEmail,
    action: dryRun ? 'ISTAT_SEND_DRY_RUN' : (liveSuccess ? 'ISTAT_SEND_OK' : 'ISTAT_SEND_ERRORE'),
    table_name: 'istat_invii',
    record_id: apartmentId,
  });

  return {
    statusCode: liveSuccess || dryRun ? 200 : 502,
    body: {
      success: dryRun ? !missingStructure : liveSuccess,
      dry_run: dryRun,
      esito,
      endpoint,
      portal_url: portalUrl,
      warnings: collected.warnings,
      xml,
      log_id: logRow?.id || null,
      error: sendResult.error || (missingStructure ? 'codice_struttura mancante' : null),
    },
  };
}

async function loadStructureApartmentIds(supabase, config) {
  if (!config.codice_struttura) return [config.apartment_id];
  const { data, error } = await supabase
    .from('apartment_istat_config')
    .select('apartment_id')
    .eq('attivo', true)
    .eq('regione', config.regione)
    .eq('codice_struttura', config.codice_struttura);
  if (error || !data?.length) return [config.apartment_id];
  return Array.from(new Set(data.map((row) => row.apartment_id).filter(Boolean)));
}

async function loadUnits(supabase, apartmentIds) {
  const { data, error } = await supabase
    .from('apartment_units')
    .select('apartment_id,max_guests,active')
    .in('apartment_id', apartmentIds);
  if (error) return [];
  return data || [];
}

async function loadComuneIndex(supabase) {
  const { data, error } = await supabase
    .from('codici_comuni')
    .select('codice,nome,provincia')
    .limit(20000);
  if (error) return new Map();
  return buildComuneIndex(data || []);
}

function maskPortalResponse(value) {
  return String(value || '').slice(0, 2000);
}

module.exports.sendRoss1000Month = sendRoss1000Month;
module.exports.checkRateLimit = checkRateLimit;
