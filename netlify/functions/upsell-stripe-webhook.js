const {
  getReservation,
  recordStripeEvent,
  releaseUpsellHold,
  requireSupabaseAdmin,
} = require('./_lib/upsell-db');
const { fulfillPaidUpsell } = require('./_lib/upsell-fulfill');
const { header, json, rawBody } = require('./_lib/upsell-http');
const {
  UPSELL_METADATA_KIND,
  evaluateUpsellCheckoutSession,
  verifyStripeWebhookSignature,
} = require('./_lib/upsell-stripe');

exports.handler = async (event) => {
  if (event.httpMethod === 'OPTIONS') return json(204, {});
  if (event.httpMethod !== 'POST') return json(405, { ok: false, error: 'Method not allowed' });

  const payload = rawBody(event);
  let stripeEvent;
  try {
    const valid = verifyStripeWebhookSignature(payload, header(event.headers, 'stripe-signature'));
    if (!valid) return json(400, { ok: false, error: 'invalid_signature' });
    stripeEvent = JSON.parse(payload);
  } catch (error) {
    console.error('[upsell-stripe-webhook] signature', error.message);
    return json(error.statusCode || 400, { ok: false, error: 'invalid_signature' });
  }

  const type = String(stripeEvent?.type || '');
  const session = stripeEvent?.data?.object || {};
  const metadata = session.metadata || {};
  if (metadata.kind && metadata.kind !== UPSELL_METADATA_KIND) {
    return json(200, { ok: true, ignored: true });
  }

  try {
    const supabase = requireSupabaseAdmin();
    if (type === 'checkout.session.expired') {
      await releaseExpiredSession(supabase, session);
      await recordStripeEvent(supabase, {
        eventId: stripeEvent.id,
        eventType: type,
        reservationId: metadata.reservation_id || null,
        outcome: 'expired',
      });
      return json(200, { ok: true, outcome: 'expired' });
    }

    if (type !== 'checkout.session.completed') {
      return json(200, { ok: true, ignored: true });
    }

    const evaluation = evaluateUpsellCheckoutSession(session, {
      bookingId: metadata.booking_id,
      offerType: metadata.offer_type,
    });
    if (!evaluation.ok) {
      await recordStripeEvent(supabase, {
        eventId: stripeEvent.id,
        eventType: type,
        reservationId: metadata.reservation_id || null,
        outcome: evaluation.code,
      });
      return json(200, { ok: true, outcome: evaluation.code });
    }

    const result = await fulfillPaidUpsell({
      supabase,
      reservationId: evaluation.reservationId,
      bookingId: metadata.booking_id,
      offerType: metadata.offer_type,
      sessionId: evaluation.sessionId,
      paymentIntentId: evaluation.paymentIntentId,
    });
    if (!result.ok) {
      return json(500, { ok: false, error: result.code || 'fulfill_failed' });
    }

    await recordStripeEvent(supabase, {
      eventId: stripeEvent.id,
      eventType: type,
      reservationId: result.reservationId,
      outcome: result.code,
    });
    return json(200, { ok: true, outcome: result.code });
  } catch (error) {
    console.error('[upsell-stripe-webhook]', error.message);
    return json(500, { ok: false, error: 'webhook_failed' });
  }
};

async function releaseExpiredSession(supabase, session) {
  const reservationId = String(session?.metadata?.reservation_id || '').trim();
  const bookingId = String(session?.metadata?.booking_id || '').trim();
  const offerType = String(session?.metadata?.offer_type || '').trim();
  if (!reservationId || !bookingId || !offerType) return;
  const reservation = await getReservation(supabase, reservationId);
  if (!reservation) return;
  if (reservation.status !== 'pending') return;
  if (reservation.stripe_session_id && reservation.stripe_session_id !== session.id) return;
  await releaseUpsellHold(supabase, bookingId, offerType);
}
