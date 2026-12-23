const { createClient } = require('@supabase/supabase-js');
const {
  isRoss1000Config,
  getMonthBounds,
  collectRoss1000Guests,
  buildRoss1000MovimentiXml,
  buildComuneIndex,
  logIstatInvio,
  insertAuditLog,
  jsonResponse,
} = require('./_lib/istat-ross1000');

exports.handler = async (event) => {
  if (event.httpMethod !== 'POST') {
    return jsonResponse(405, { error: 'Method not allowed' });
  }

  const supabase = createClient(
    process.env.SUPABASE_URL,
    process.env.SUPABASE_SERVICE_ROLE_KEY
  );

  const authHeader = event.headers.authorization || event.headers.Authorization;
  if (!authHeader?.startsWith('Bearer ')) {
    return jsonResponse(401, { error: 'Unauthorized' });
  }

  const token = authHeader.replace('Bearer ', '');
  const { data: { user }, error: userErr } = await supabase.auth.getUser(token);
  if (userErr || !user) {
    return jsonResponse(401, { error: 'Unauthorized' });
  }

  let body;
  try {
    body = JSON.parse(event.body || '{}');
  } catch {
    return jsonResponse(400, { error: 'Invalid JSON' });
  }

  const validation = validateInput(body);
  if (validation.error) {
    return jsonResponse(400, { error: validation.error });
  }

  try {
    const result = await exportRoss1000Xml(supabase, {
      apartmentId: validation.apartment_id,
      dateFrom: validation.date_from,
      dateTo: validation.date_to,
      actorEmail: user.email,
    });
    if (result.error) {
      return jsonResponse(result.statusCode || 400, { error: result.error, detail: result.detail || null });
    }
    return jsonResponse(200, result);
  } catch (err) {
    console.error('[export-istat-ross1000-xml] error:', err);
    return jsonResponse(500, { error: 'Errore interno', detail: err.message });
  }
};

function validateInput(body) {
  const apartmentId = typeof body?.apartment_id === 'string' ? body.apartment_id.trim() : '';
  if (!apartmentId) return { error: 'apartment_id richiesto' };

  if (body.year && body.month) {
    const year = Number(body.year);
    const month = Number(body.month);
    if (!Number.isInteger(year) || year < 2020 || year > 2100) return { error: 'year non valido' };
    if (!Number.isInteger(month) || month < 1 || month > 12) return { error: 'month non valido' };
    const bounds = getMonthBounds(year, month);
    return { apartment_id: apartmentId, date_from: bounds.dateFrom, date_to: bounds.dateTo };
  }

  if (!isIsoDate(body.date_from)) return { error: 'date_from non valida' };
  if (!isIsoDate(body.date_to)) return { error: 'date_to non valida' };
  if (body.date_to < body.date_from) return { error: 'Intervallo date non valido' };
  return {
    apartment_id: apartmentId,
    date_from: body.date_from,
    date_to: body.date_to,
  };
}

function isIsoDate(value) {
  return /^\d{4}-\d{2}-\d{2}$/.test(String(value || ''));
}

async function exportRoss1000Xml(supabase, { apartmentId, dateFrom, dateTo, actorEmail }) {
  const { data: config, error: configErr } = await supabase
    .from('apartment_istat_config')
    .select('id,apartment_id,regione,sistema,codice_struttura,portal_url')
    .eq('apartment_id', apartmentId)
    .eq('attivo', true)
    .maybeSingle();

  if (configErr) {
    return { statusCode: 500, error: 'Errore caricamento configurazione ISTAT', detail: configErr.message };
  }
  if (!config) {
    return { statusCode: 400, error: 'Configurazione ISTAT attiva non trovata per questo appartamento' };
  }
  if (!isRoss1000Config(config)) {
    return { statusCode: 400, error: 'Export XML ROSS1000 disponibile solo per Emilia-Romagna, Marche e Veneto' };
  }

  const apartmentIds = await loadStructureApartmentIds(supabase, config);
  const { data: rows, error: rowsErr } = await supabase
    .from('ospiti_check_in')
    .select('id,apartment_id,nome,cognome,sesso,data_nascita,luogo_nascita,luogo_nascita_codice,stato_nascita_codice,cittadinanza,cittadinanza_codice,tipo_alloggiato,capogruppo_id,data_checkin,data_checkout,stato,paese_residenza,provincia_residenza,stato_residenza_estero,comune_residenza,indirizzo_residenza')
    .in('apartment_id', apartmentIds)
    .lte('data_checkin', dateTo)
    .gte('data_checkout', dateFrom)
    .order('data_checkin', { ascending: true });

  if (rowsErr) {
    return { statusCode: 500, error: 'Errore lettura ospiti', detail: rowsErr.message };
  }

  const comuneIndex = await loadComuneIndex(supabase);
  const collected = collectRoss1000Guests(rows || [], comuneIndex);
  const units = await loadUnits(supabase, apartmentIds);
  const xml = buildRoss1000MovimentiXml({
    codiceStruttura: config.codice_struttura || '',
    dateFrom,
    dateTo,
    guests: collected.guests,
    units,
  });

  const summary = {
    total: (rows || []).filter((row) => row.stato).length,
    valid: collected.guests.length,
    skipped: collected.skipped,
    apartment_ids: apartmentIds,
  };
  const esito = summary.skipped > 0 || summary.valid === 0 ? 'PARZIALE' : 'EXPORT_OK';
  const monthReferenceDate = `${dateFrom.slice(0, 7)}-01`;

  const logRow = await logIstatInvio(supabase, {
    apartment_id: apartmentId,
    config_id: config.id,
    mese_riferimento: monthReferenceDate,
    regione: config.regione,
    sistema: config.sistema,
    modalita: 'export',
    esito,
    num_arrivi: collected.guests.filter((guest) => guest.dataarrivo >= dateFrom && guest.dataarrivo <= dateTo).length,
    num_presenze: collected.guests.length,
    payload_json: { summary, date_from: dateFrom, date_to: dateTo },
    errore_dettaglio: collected.warnings.length ? collected.warnings.join(' | ') : null,
    inviato_da: actorEmail,
  });

  await insertAuditLog(supabase, {
    user_email: actorEmail,
    action: 'ISTAT_EXPORT_XML',
    table_name: 'istat_invii',
    record_id: apartmentId,
  });

  return {
    success: true,
    xml,
    summary,
    warnings: collected.warnings,
    log_id: logRow?.id || null,
    regione: config.regione,
    sistema: config.sistema,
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

module.exports.exportRoss1000Xml = exportRoss1000Xml;
module.exports.validateInput = validateInput;
