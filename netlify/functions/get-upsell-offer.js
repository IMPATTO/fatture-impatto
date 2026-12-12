const { requireSupabaseAdmin } = require('./_lib/upsell-db');
const { json, readJson } = require('./_lib/upsell-http');
const { loadOfferContext, publicOfferPayload } = require('./_lib/upsell-offer');

exports.handler = async (event) => {
  if (event.httpMethod === 'OPTIONS') return json(204, {});
  if (!['GET', 'POST'].includes(event.httpMethod)) return json(405, { ok: false, error: 'Method not allowed' });

  try {
    const body = event.httpMethod === 'POST' ? readJson(event) : {};
    const token = String(
      event.queryStringParameters?.t
      || event.queryStringParameters?.token
      || body.token
      || body.t
      || '',
    ).trim();
    if (!token) return json(400, { ok: false, state: 'invalid', message: 'Questo link non è valido.' });

    const supabase = requireSupabaseAdmin();
    const context = await loadOfferContext({ supabase, token });
    const status = context.state === 'invalid' ? 404 : 200;
    return json(status, publicOfferPayload(context));
  } catch (error) {
    console.error('[get-upsell-offer]', error.message);
    return json(error.statusCode || 500, {
      ok: false,
      state: 'unavailable',
      message: 'Non riesco a controllare la disponibilità in questo momento.',
    });
  }
};
