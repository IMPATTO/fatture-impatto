const { requireSupabaseAdmin, releaseUpsellHold } = require('./_lib/upsell-db');
const { fulfillPaidUpsell } = require('./_lib/upsell-fulfill');
const { json, readJson } = require('./_lib/upsell-http');
const { loadOfferContext } = require('./_lib/upsell-offer');
const { guestFacingMessage } = require('./_lib/upsell-rules');
const { verifyUpsellToken } = require('./_lib/upsell-token');
const { evaluateUpsellCheckoutSession, retrieveUpsellCheckoutSession } = require('./_lib/upsell-stripe');

exports.handler = async (event) => {
  if (event.httpMethod === 'OPTIONS') return json(204, {});
  if (!['GET', 'POST'].includes(event.httpMethod)) return json(405, { ok: false, error: 'Method not allowed' });

  try {
    const body = event.httpMethod === 'POST' ? readJson(event) : {};
    const query = event.queryStringParameters || {};
    const token = String(query.t || query.token || body.token || body.t || '').trim();
    const parsed = verifyUpsellToken(token);
    if (!parsed) return json(404, { ok: false, state: 'invalid', message: guestFacingMessage('invalid') });

    const supabase = requireSupabaseAdmin();
    const action = String(body.action || query.action || '').trim().toLowerCase();
    const checkoutState = String(query.stripe_checkout || body.stripe_checkout || '').trim().toLowerCase();
    if (action === 'release' || checkoutState === 'cancelled') {
      await releaseUpsellHold(supabase, parsed.bookingId, parsed.offerType);
      const context = await loadOfferContext({ supabase, token });
      return json(200, {
        ok: context.state !== 'invalid',
        state: context.state,
        message: context.message || '',
        offer: context.offer || null,
      });
    }

    const sessionId = String(query.stripe_session_id || query.session_id || body.session_id || body.stripe_session_id || '').trim();
    if (!sessionId) return json(400, { ok: false, message: 'Sessione di pagamento mancante.' });

    const session = await retrieveUpsellCheckoutSession({ sessionId });
    const evaluation = evaluateUpsellCheckoutSession(session, parsed);
    if (!evaluation.ok) {
      return json(409, { ok: false, state: 'unavailable', message: evaluation.message });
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
        message: 'Pagamento ricevuto, ma non riesco a confermarlo. Ti contattiamo noi.',
      });
    }

    const state = result.code === 'paid_conflict' ? 'paid_conflict' : 'paid';
    return json(200, {
      ok: true,
      state,
      message: guestFacingMessage(state, parsed.offerType),
    });
  } catch (error) {
    console.error('[verify-upsell-checkout]', error.message);
    return json(error.statusCode || 500, {
      ok: false,
      state: 'unavailable',
      message: 'Non riesco a verificare il pagamento in questo momento.',
    });
  }
};
