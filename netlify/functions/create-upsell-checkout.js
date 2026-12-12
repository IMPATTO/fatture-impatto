const { loadOfferContext } = require('./_lib/upsell-offer');
const {
  attachUpsellStripeSession,
  releaseUpsellHold,
  requireSupabaseAdmin,
  reserveUpsellSlot,
} = require('./_lib/upsell-db');
const { json, readJson, resolvePortalBaseUrl } = require('./_lib/upsell-http');
const {
  guestFacingMessage,
  readRequestLang,
  resolveGuestLanguage,
  stripeCheckoutLocale,
  upsellProductName,
} = require('./_lib/upsell-i18n');
const {
  createUpsellCheckoutSession,
  retrieveUpsellCheckoutSession,
  stripeSecretKey,
} = require('./_lib/upsell-stripe');

exports.handler = async (event) => {
  if (event.httpMethod === 'OPTIONS') return json(204, {});
  if (event.httpMethod !== 'POST') return json(405, { ok: false, error: 'Method not allowed' });

  let supabase;
  let releaseTarget = null;
  let sessionCreated = false;
  let spoken = resolveGuestLanguage({});
  try {
    const body = readJson(event);
    const requested = readRequestLang(event, body);
    spoken = resolveGuestLanguage({ override: requested });
    const token = String(body.token || body.t || '').trim();
    if (!token) {
      return json(400, {
        ok: false,
        state: 'invalid',
        message: guestFacingMessage('invalid', '', spoken.lang),
        lang: spoken.lang,
        language_source: spoken.source,
      });
    }
    if (!stripeSecretKey()) {
      return json(503, {
        ok: false,
        state: 'unavailable',
        message: guestFacingMessage('payment_unavailable', '', spoken.lang),
        lang: spoken.lang,
        language_source: spoken.source,
      });
    }

    const baseUrl = resolvePortalBaseUrl(event);
    if (!baseUrl) {
      return json(500, {
        ok: false,
        message: guestFacingMessage('portal_unconfigured', '', spoken.lang),
        lang: spoken.lang,
        language_source: spoken.source,
      });
    }

    supabase = requireSupabaseAdmin();
    const context = await loadOfferContext({ supabase, token, lang: requested });
    if (context.state === 'invalid') {
      return json(404, {
        ok: false,
        state: 'invalid',
        message: context.message,
        lang: context.lang,
        language_source: context.languageSource,
      });
    }
    if (context.state !== 'available') {
      return json(409, {
        ok: false,
        state: context.state,
        message: context.message,
        offer: context.offer,
        lang: context.lang,
        language_source: context.languageSource,
      });
    }

    const reserved = await reserveUpsellSlot(supabase, {
      zone: context.decision.zone,
      targetDate: context.decision.targetDate,
      roomId: context.decision.roomId,
      unitId: context.decision.unitId,
      bookingId: context.bookingId,
      offerType: context.offerType,
      guestName: context.offer.guest_name,
      guestEmail: context.guestEmail,
      propertyId: context.decision.propertyId,
      propertyName: context.offer.property_name,
      roomName: context.offer.room_name,
    });
    if (reserved?.code === 'already_paid') {
      return json(200, {
        ok: true,
        state: 'paid',
        message: guestFacingMessage('paid', context.offerType, context.lang),
        offer: context.offer,
        lang: context.lang,
        language_source: context.languageSource,
      });
    }
    if (reserved?.code === 'paid_conflict') {
      return json(409, {
        ok: false,
        state: 'paid_conflict',
        message: guestFacingMessage('paid_conflict', context.offerType, context.lang),
        lang: context.lang,
        language_source: context.languageSource,
      });
    }
    if (!reserved?.ok) {
      const state = reserved?.code === 'unit_collision' || reserved?.code === 'zone_cap' ? 'sold_out' : 'unavailable';
      return json(409, {
        ok: false,
        state,
        message: guestFacingMessage(state, context.offerType, context.lang),
        lang: context.lang,
        language_source: context.languageSource,
      });
    }

    const existingUrl = await reusableSessionUrl(reserved.stripe_session_id);
    if (existingUrl) {
      return json(200, {
        ok: true,
        state: 'checkout',
        url: existingUrl,
        lang: context.lang,
        language_source: context.languageSource,
      });
    }

    releaseTarget = { bookingId: context.bookingId, offerType: context.offerType };
    const urls = checkoutUrls(baseUrl, token, context.lang);
    const session = await createSessionWithFallback({
      reservationId: reserved.reservation_id,
      bookingId: context.bookingId,
      offerType: context.offerType,
      zone: context.decision.zone,
      targetDate: context.decision.targetDate,
      customerEmail: context.guestEmail,
      productName: upsellProductName(context.offerType, context.lang),
      productDescription: [context.offer.property_name, context.offer.target_date_label].filter(Boolean).join(' · '),
      locale: stripeCheckoutLocale(context.lang),
      idempotencyKey: `upsell-${reserved.reservation_id}-${reserved.stripe_session_id || 'new'}-${context.lang}`,
      successUrl: urls.successUrl,
      cancelUrl: urls.cancelUrl,
    });

    sessionCreated = true;
    await attachUpsellStripeSession(supabase, reserved.reservation_id, session.id);
    return json(200, {
      ok: true,
      state: 'checkout',
      url: session.url,
      lang: context.lang,
      language_source: context.languageSource,
    });
  } catch (error) {
    console.error('[create-upsell-checkout]', error.message);
    if (supabase && releaseTarget && !sessionCreated) {
      try {
        await releaseUpsellHold(supabase, releaseTarget.bookingId, releaseTarget.offerType);
      } catch (releaseError) {
        console.error('[create-upsell-checkout] release', releaseError.message);
      }
    }
    return json(error.statusCode || 500, {
      ok: false,
      state: 'unavailable',
      message: guestFacingMessage('payment_open_failed', '', spoken.lang),
      lang: spoken.lang,
      language_source: spoken.source,
    });
  }
};

async function reusableSessionUrl(sessionId) {
  if (!sessionId) return '';
  try {
    const session = await retrieveUpsellCheckoutSession({ sessionId });
    if (String(session.status || '') === 'open' && session.url) return session.url;
  } catch (error) {
    console.error('[create-upsell-checkout] session reuse', error.message);
  }
  return '';
}

async function createSessionWithFallback(input) {
  const expiresAt = Math.floor(Date.now() / 1000) + (31 * 60);
  try {
    return await createUpsellCheckoutSession({ ...input, expiresAt });
  } catch (error) {
    if (!String(error.message || '').toLowerCase().includes('expires')) throw error;
    return createUpsellCheckoutSession({
      ...input,
      expiresAt: undefined,
      idempotencyKey: `${input.idempotencyKey}-noexp`,
    });
  }
}

function checkoutUrls(baseUrl, token, lang) {
  const page = new URL('/upsell.html', `${baseUrl.replace(/\/+$/, '')}/`);
  page.searchParams.set('t', token);
  if (lang) page.searchParams.set('lang', lang);
  const cancel = new URL(page.toString());
  cancel.searchParams.set('stripe_checkout', 'cancelled');
  const success = new URL(page.toString());
  success.searchParams.set('stripe_checkout', 'success');
  return {
    cancelUrl: cancel.toString(),
    successUrl: `${success.toString()}&stripe_session_id={CHECKOUT_SESSION_ID}`,
  };
}
