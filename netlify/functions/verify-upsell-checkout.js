const { fetchBooking } = require('./_lib/upsell-beds24');
const { requireSupabaseAdmin, releaseUpsellHold } = require('./_lib/upsell-db');
const { fulfillPaidUpsell } = require('./_lib/upsell-fulfill');
const { json, readJson } = require('./_lib/upsell-http');
const { guestFacingMessage, readRequestLang, resolveGuestLanguage } = require('./_lib/upsell-i18n');
const { loadOfferContext, publicOfferPayload } = require('./_lib/upsell-offer');
const { verifyUpsellToken } = require('./_lib/upsell-token');
const { evaluateUpsellCheckoutSession, retrieveUpsellCheckoutSession } = require('./_lib/upsell-stripe');

exports.handler = async (event) => {
  if (event.httpMethod === 'OPTIONS') return json(204, {});
  if (!['GET', 'POST'].includes(event.httpMethod)) return json(405, { ok: false, error: 'Method not allowed' });

  let spoken = resolveGuestLanguage({});
  try {
    const body = event.httpMethod === 'POST' ? readJson(event) : {};
    const query = event.queryStringParameters || {};
    const requested = readRequestLang(event, body);
    spoken = resolveGuestLanguage({ override: requested });
    const token = String(query.t || query.token || body.token || body.t || '').trim();
    const parsed = verifyUpsellToken(token);
    if (!parsed) {
      return json(404, {
        ok: false,
        state: 'invalid',
        message: guestFacingMessage('invalid', '', spoken.lang),
        lang: spoken.lang,
        language_source: spoken.source,
      });
    }

    const supabase = requireSupabaseAdmin();
    const action = String(body.action || query.action || '').trim().toLowerCase();
    const checkoutState = String(query.stripe_checkout || body.stripe_checkout || '').trim().toLowerCase();
    if (action === 'release' || checkoutState === 'cancelled') {
      await releaseUpsellHold(supabase, parsed.bookingId, parsed.offerType);
      const context = await loadOfferContext({ supabase, token, lang: requested });
      return json(200, publicOfferPayload(context));
    }

    const sessionId = String(query.stripe_session_id || query.session_id || body.session_id || body.stripe_session_id || '').trim();
    const language = await languageForBooking(parsed.bookingId, requested);
    if (!sessionId) {
      return json(400, {
        ok: false,
        message: guestFacingMessage('session_missing', parsed.offerType, language.lang),
        lang: language.lang,
        language_source: language.source,
      });
    }

    const session = await retrieveUpsellCheckoutSession({ sessionId });
    const evaluation = evaluateUpsellCheckoutSession(session, parsed, language.lang);
    if (!evaluation.ok) {
      return json(409, {
        ok: false,
        state: 'unavailable',
        message: evaluation.message,
        lang: language.lang,
        language_source: language.source,
      });
    }

    const result = await fulfillPaidUpsell({
      supabase,
      reservationId: evaluation.reservationId,
      bookingId: parsed.bookingId,
      offerType: parsed.offerType,
      sessionId: evaluation.sessionId,
      paymentIntentId: evaluation.paymentIntentId,
    });
    if (!result.ok) {
      return json(result.httpStatus || 409, {
        ok: false,
        state: 'unavailable',
        message: guestFacingMessage('payment_confirm_failed', parsed.offerType, language.lang),
        lang: language.lang,
        language_source: language.source,
      });
    }

    const state = result.code === 'paid_conflict' ? 'paid_conflict' : 'paid';
    return json(200, {
      ok: true,
      state,
      message: guestFacingMessage(state, parsed.offerType, language.lang),
      lang: language.lang,
      language_source: language.source,
    });
  } catch (error) {
    console.error('[verify-upsell-checkout]', error.message);
    return json(error.statusCode || 500, {
      ok: false,
      state: 'unavailable',
      message: guestFacingMessage('payment_verify_failed', '', spoken.lang),
      lang: spoken.lang,
      language_source: spoken.source,
    });
  }
};

async function languageForBooking(bookingId, override) {
  const forced = resolveGuestLanguage({ override });
  if (forced.source === 'override') return forced;
  try {
    const booking = await fetchBooking(bookingId);
    return resolveGuestLanguage({ booking, override });
  } catch (error) {
    console.error('[verify-upsell-checkout] lang', error.message);
    return forced;
  }
}
