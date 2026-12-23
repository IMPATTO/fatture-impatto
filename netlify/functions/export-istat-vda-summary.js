const { createClient } = require('@supabase/supabase-js');
const {
  getMonthBounds,
  buildVdaMonthlySummary,
  vdaSummaryToCsv,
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

  const apartmentId = typeof body.apartment_id === 'string' ? body.apartment_id.trim() : '';
  const year = Number(body.year);
  const month = Number(body.month);
  const format = body.format === 'csv' ? 'csv' : 'json';
  if (!apartmentId) return jsonResponse(400, { error: 'apartment_id richiesto' });
  if (!Number.isInteger(year) || year < 2020 || year > 2100) return jsonResponse(400, { error: 'year non valido' });
  if (!Number.isInteger(month) || month < 1 || month > 12) return jsonResponse(400, { error: 'month non valido' });

  try {
    const bounds = getMonthBounds(year, month);
    const { data: apartment } = await supabase
      .from('apartments')
      .select('id,nome_appartamento,provincia')
      .eq('id', apartmentId)
      .maybeSingle();

    const { data: config } = await supabase
      .from('apartment_istat_config')
      .select('id,regione,sistema,codice_struttura')
      .eq('apartment_id', apartmentId)
      .eq('attivo', true)
      .maybeSingle();

    const isVda = config?.sistema === 'vit_albergatori'
      || config?.regione === 'valle-daosta'
      || String(apartment?.provincia || '').toUpperCase() === 'AO';
    if (!isVda) {
      return jsonResponse(400, { error: 'Export mensile disponibile per strutture Valle d\'Aosta / VIT Albergatori' });
    }

    const { data: rows, error: rowsErr } = await supabase
      .from('ospiti_check_in')
      .select('id,apartment_id,nome,cognome,data_checkin,data_checkout,stato,paese_residenza,provincia_residenza,stato_residenza_estero,comune_residenza,indirizzo_residenza,cittadinanza')
      .eq('apartment_id', apartmentId)
      .lt('data_checkin', bounds.monthEndExclusive.toISOString().slice(0, 10))
      .gt('data_checkout', bounds.monthStart.toISOString().slice(0, 10))
      .order('data_checkin', { ascending: true });

    if (rowsErr) {
      return jsonResponse(500, { error: 'Errore lettura soggiorni', detail: rowsErr.message });
    }

    const summary = buildVdaMonthlySummary({
      records: rows || [],
      monthStart: bounds.monthStart,
      monthEndExclusive: bounds.monthEndExclusive,
      monthKey: bounds.monthKey,
    });
    const csv = vdaSummaryToCsv(summary);

    if (config?.id) {
      await logIstatInvio(supabase, {
        apartment_id: apartmentId,
        config_id: config.id,
        mese_riferimento: bounds.monthReferenceDate,
        regione: config.regione || 'valle-daosta',
        sistema: config.sistema || 'vit_albergatori',
        modalita: 'export',
        esito: summary.warnings.length ? 'PARZIALE' : 'EXPORT_OK',
        num_arrivi: summary.summary.total_arrivi,
        num_presenze: summary.summary.total_presenze,
        payload_json: { summary: summary.summary, rows: summary.rows },
        errore_dettaglio: summary.warnings.length ? summary.warnings.join(' | ') : null,
        inviato_da: user.email,
      });
    }

    await insertAuditLog(supabase, {
      user_email: user.email,
      action: 'ISTAT_VDA_EXPORT',
      table_name: 'istat_invii',
      record_id: apartmentId,
    });

    return jsonResponse(200, {
      success: true,
      format,
      apartment_id: apartmentId,
      apartment_name: apartment?.nome_appartamento || null,
      month_key: bounds.monthKey,
      summary: summary.summary,
      rows: summary.rows,
      warnings: summary.warnings,
      csv,
    });
  } catch (err) {
    console.error('[export-istat-vda-summary] error:', err);
    return jsonResponse(500, { error: 'Errore interno', detail: err.message });
  }
};
