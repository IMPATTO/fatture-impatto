const { requireSupabaseAdmin } = require('./_lib/upsell-db');
const { json, readJson } = require('./_lib/upsell-http');
const { guestFacingMessage, readRequestLang, resolveGuestLanguage } = require('./_lib/upsell-i18n');
const { loadOfferContext, publicOfferPayload } = require('./_lib/upsell-offer');

exports.handler = async (event) => {
  if (event.httpMethod === 'OPTIONS') return json(204, {});
  if (!['GET', 'POST'].includes(event.httpMethod)) return json(405, { ok: false, error: 'Method not allowed' });

  let spoken = resolveGuestLanguage({});
  try {
    const body = event.httpMethod === 'POST' ? readJson(event) : {};
    const requested = readRequestLang(event, body);
    spoken = resolveGuestLanguage({ override: requested });
    const token = String(
      event.queryStringParameters?.t
      || event.queryStringParameters?.token
      || body.token
      || body.t
      || '',
    ).trim();
    if (!token) {
      return json(400, {
        ok: false,
        state: 'invalid',
        message: guestFacingMessage('invalid', '', spoken.lang),
        lang: spoken.lang,
        language_source: spoken.source,
      });
    }

    const supabase = requireSupabaseAdmin();
    const context = await loadOfferContext({ supabase, token, lang: requested });
    const status = context.state === 'invalid' ? 404 : 200;
    return json(status, publicOfferPayload(context));
  } catch (error) {
    console.error('[get-upsell-offer]', error.message);
    return json(error.statusCode || 500, {
      ok: false,
      state: 'unavailable',
      message: guestFacingMessage('availability_failed', '', spoken.lang),
      lang: spoken.lang,
      language_source: spoken.source,
    });
  }
};
