const { newClaimToken, requireSupabaseAdmin } = require('./_lib/upsell-db');
const { internalAuthorized, json, readJson } = require('./_lib/upsell-http');

const STATUSES = new Set(['pending', 'claimed', 'sent', 'failed']);

exports.handler = async (event) => {
  if (event.httpMethod === 'OPTIONS') return json(204, {});
  if (!['GET', 'POST'].includes(event.httpMethod)) return json(405, { ok: false, error: 'Method not allowed' });
  if (!internalAuthorized(event)) return json(401, { ok: false, error: 'Unauthorized' });

  try {
    const supabase = requireSupabaseAdmin();
    if (event.httpMethod === 'GET') return listAlerts(supabase, event.queryStringParameters || {});
    const body = readJson(event);
    const action = String(body.action || '').trim().toLowerCase();
    if (action === 'claim') return claimAlerts(supabase, body);
    if (action === 'complete' || action === 'mark') return completeAlert(supabase, body);
    if (action === 'requeue') return completeAlert(supabase, { ...body, result: 'requeue' });
    return json(400, { ok: false, error: 'Azione non valida. Usa claim, complete o requeue.' });
  } catch (error) {
    console.error('[upsell-whatsapp-alerts]', error.message);
    return json(error.statusCode || 500, { ok: false, error: 'Operazione non riuscita' });
  }
};

async function listAlerts(supabase, query) {
  const status = String(query.status || 'pending').trim().toLowerCase();
  if (!STATUSES.has(status)) return json(400, { ok: false, error: 'Stato non valido' });
  const limit = clampLimit(query.limit, 50);
  const { data, error } = await supabase
    .from('upsell_whatsapp_alerts')
    .select('id, reservation_id, recipient, phone, message, status, claim_token, claimed_at, sent_at, failed_at, error, created_at')
    .eq('status', status)
    .order('created_at', { ascending: true })
    .limit(limit);
  if (error) return json(500, { ok: false, error: error.message });
  return json(200, { ok: true, status, alerts: data || [] });
}

async function claimAlerts(supabase, body) {
  const claimToken = newClaimToken();
  const { data, error } = await supabase.rpc('claim_upsell_whatsapp_alerts', {
    p_limit: clampLimit(body.limit, 10),
    p_claim_token: claimToken,
  });
  if (error) return json(500, { ok: false, error: error.message });
  const alerts = (Array.isArray(data) ? data : []).map((row) => ({
    id: row.id,
    reservation_id: row.reservation_id,
    recipient: row.recipient,
    phone: row.phone,
    message: row.message,
    status: row.status,
    claim_token: row.claim_token,
    claimed_at: row.claimed_at,
  }));
  return json(200, { ok: true, claim_token: claimToken, alerts });
}

async function completeAlert(supabase, body) {
  const result = String(body.result || body.status || '').trim().toLowerCase();
  const { data, error } = await supabase.rpc('complete_upsell_whatsapp_alert', {
    p_id: body.id,
    p_claim_token: body.claim_token || null,
    p_result: result,
    p_error: String(body.error || ''),
  });
  if (error) return json(500, { ok: false, error: error.message });
  if (!data?.ok) return json(409, { ok: false, error: data?.code || 'not_updated' });
  return json(200, { ok: true, id: data.id, status: data.code });
}

function clampLimit(value, fallback) {
  const parsed = Number(value);
  if (!Number.isFinite(parsed)) return fallback;
  return Math.max(1, Math.min(100, Math.floor(parsed)));
}
