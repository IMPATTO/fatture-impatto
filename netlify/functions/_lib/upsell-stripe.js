const crypto = require('crypto');
const { guestFacingMessage, normalizeSupportedLang } = require('./upsell-i18n');
const { UPSELL_PRICE_CENTS } = require('./upsell-rules');

const STRIPE_API_BASE_URL = 'https://api.stripe.com/v1';
const UPSELL_METADATA_KIND = 'illupo_paid_upsell';

function stripeSecretKey() {
  return String(process.env.STRIPE_SECRET_KEY || '').trim();
}

function stripeWebhookSecret() {
  return String(process.env.STRIPE_WEBHOOK_SECRET || process.env.UPSELL_STRIPE_WEBHOOK_SECRET || '').trim();
}

async function parseStripeResponse(response) {
  const text = await response.text();
  let payload = {};
  try {
    payload = text ? JSON.parse(text) : {};
  } catch (_error) {
    payload = { error: { message: text.slice(0, 400) } };
  }
  if (!response.ok) {
    const message = payload?.error?.message || `Stripe ha risposto ${response.status}`;
    const error = new Error(message);
    error.statusCode = response.status === 401 || response.status === 403 ? 503 : 502;
    error.stripe = payload;
    throw error;
  }
  return payload;
}

async function createUpsellCheckoutSession({
  secretKey = stripeSecretKey(),
  amountCents = UPSELL_PRICE_CENTS,
  successUrl,
  cancelUrl,
  customerEmail,
  reservationId,
  bookingId,
  offerType,
  zone,
  targetDate,
  productName,
  productDescription,
  locale,
  idempotencyKey,
  expiresAt,
}) {
  if (!secretKey) {
    throw Object.assign(new Error('STRIPE_SECRET_KEY mancante'), { statusCode: 503 });
  }
  if (!successUrl || !cancelUrl) {
    throw Object.assign(new Error('URL di ritorno Stripe non validi'), { statusCode: 400 });
  }

  const params = new URLSearchParams();
  params.set('mode', 'payment');
  params.set('success_url', successUrl);
  params.set('cancel_url', cancelUrl);
  params.set('payment_method_types[0]', 'card');
  params.set('locale', normalizeSupportedLang(locale) || 'it');
  params.set('line_items[0][quantity]', '1');
  params.set('line_items[0][price_data][currency]', 'eur');
  params.set('line_items[0][price_data][unit_amount]', String(amountCents));
  params.set('line_items[0][price_data][product_data][name]', productName);
  if (productDescription) {
    params.set('line_items[0][price_data][product_data][description]', productDescription);
  }
  params.set('client_reference_id', `upsell:${bookingId}:${offerType}`.slice(0, 200));

  const email = String(customerEmail || '').trim().toLowerCase();
  if (email && email.includes('@')) params.set('customer_email', email);
  if (expiresAt) params.set('expires_at', String(expiresAt));

  const metadata = {
    kind: UPSELL_METADATA_KIND,
    reservation_id: String(reservationId || ''),
    booking_id: String(bookingId || ''),
    offer_type: String(offerType || ''),
    zone: String(zone || ''),
    target_date: String(targetDate || ''),
    amount_cents: String(amountCents),
  };
  Object.keys(metadata).forEach((key) => {
    params.set(`metadata[${key}]`, metadata[key]);
    params.set(`payment_intent_data[metadata][${key}]`, metadata[key]);
  });

  const headers = {
    Authorization: `Bearer ${secretKey}`,
    'Content-Type': 'application/x-www-form-urlencoded',
  };
  if (idempotencyKey) headers['Idempotency-Key'] = String(idempotencyKey).slice(0, 255);

  const response = await fetch(`${STRIPE_API_BASE_URL}/checkout/sessions`, {
    method: 'POST',
    headers,
    body: params.toString(),
  });
  const session = await parseStripeResponse(response);
  if (!session.id || !session.url) {
    throw Object.assign(new Error('Stripe non ha restituito una sessione valida'), { statusCode: 502 });
  }
  return session;
}

async function retrieveUpsellCheckoutSession({ secretKey = stripeSecretKey(), sessionId }) {
  const id = String(sessionId || '').trim();
  if (!secretKey) {
    throw Object.assign(new Error('STRIPE_SECRET_KEY mancante'), { statusCode: 503 });
  }
  if (!id.startsWith('cs_')) {
    throw Object.assign(new Error('Sessione Stripe non valida'), { statusCode: 400 });
  }
  const response = await fetch(`${STRIPE_API_BASE_URL}/checkout/sessions/${encodeURIComponent(id)}`, {
    method: 'GET',
    headers: { Authorization: `Bearer ${secretKey}` },
  });
  return parseStripeResponse(response);
}

function isUpsellStripeSession(session) {
  const metadata = session?.metadata && typeof session.metadata === 'object' ? session.metadata : {};
  return String(metadata.kind || '') === UPSELL_METADATA_KIND;
}

function evaluateUpsellCheckoutSession(session, expected, lang) {
  const metadata = session?.metadata && typeof session.metadata === 'object' ? session.metadata : {};
  const currency = String(session?.currency || '').trim().toLowerCase();
  const amountTotal = Number(session?.amount_total);
  const paymentStatus = String(session?.payment_status || '').trim().toLowerCase();
  const sessionStatus = String(session?.status || '').trim().toLowerCase();
  const say = (key) => guestFacingMessage(key, expected?.offerType, lang);

  if (String(metadata.kind || '') !== UPSELL_METADATA_KIND) {
    return { ok: false, code: 'unexpected_session', message: say('unexpected_session') };
  }
  if (String(metadata.booking_id || '') !== String(expected.bookingId || '')) {
    return { ok: false, code: 'booking_mismatch', message: say('booking_mismatch') };
  }
  if (String(metadata.offer_type || '') !== String(expected.offerType || '')) {
    return { ok: false, code: 'type_mismatch', message: say('type_mismatch') };
  }
  if (currency !== 'eur' || amountTotal !== UPSELL_PRICE_CENTS) {
    return { ok: false, code: 'amount_mismatch', message: say('amount_mismatch') };
  }
  if (sessionStatus !== 'complete' || paymentStatus !== 'paid') {
    return { ok: false, code: 'payment_incomplete', message: say('payment_incomplete') };
  }
  return {
    ok: true,
    code: 'paid',
    reservationId: String(metadata.reservation_id || '').trim(),
    paymentIntentId: String(session.payment_intent || '').trim(),
    sessionId: String(session.id || '').trim(),
  };
}

function verifyStripeWebhookSignature(payload, header, secret = stripeWebhookSecret(), toleranceSeconds = 300) {
  if (!secret) {
    throw Object.assign(new Error('STRIPE_WEBHOOK_SECRET mancante'), { statusCode: 500 });
  }
  const parts = String(header || '').split(',').map((piece) => piece.trim()).filter(Boolean);
  const timestamp = parts.find((piece) => piece.startsWith('t='))?.slice(2);
  const signatures = parts.filter((piece) => piece.startsWith('v1=')).map((piece) => piece.slice(3));
  if (!timestamp || !signatures.length) return false;

  const age = Math.abs(Math.floor(Date.now() / 1000) - Number(timestamp));
  if (!Number.isFinite(age) || age > toleranceSeconds) return false;

  const expected = crypto
    .createHmac('sha256', secret)
    .update(`${timestamp}.${payload}`)
    .digest('hex');
  const expectedBuffer = Buffer.from(expected);
  return signatures.some((signature) => {
    const actual = Buffer.from(String(signature || ''));
    return actual.length === expectedBuffer.length && crypto.timingSafeEqual(actual, expectedBuffer);
  });
}

module.exports = {
  UPSELL_METADATA_KIND,
  createUpsellCheckoutSession,
  evaluateUpsellCheckoutSession,
  isUpsellStripeSession,
  retrieveUpsellCheckoutSession,
  stripeSecretKey,
  stripeWebhookSecret,
  verifyStripeWebhookSignature,
};
