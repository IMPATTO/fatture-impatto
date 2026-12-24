const STRIPE_API_BASE_URL = 'https://api.stripe.com/v1';
const DEFAULT_CURRENCY = 'EUR';
const STRIPE_CHECKOUT_METHOD = 'stripe_checkout';
const STRIPE_METADATA_KIND = 'booking_public_checkin_tourist_tax';
const DEFAULT_STRIPE_API_TIMEOUT_MS = 10000;
const ZERO_DECIMAL_CURRENCIES = new Set([
  'BIF', 'CLP', 'DJF', 'GNF', 'JPY', 'KMF', 'KRW', 'MGA',
  'PYG', 'RWF', 'UGX', 'VND', 'VUV', 'XAF', 'XOF', 'XPF',
]);

async function createStripeCheckoutSession(options) {
  const payload = options || {};
  const secretKey = String(payload.secretKey || '').trim();
  if (!secretKey) {
    throw createStripeConfigError('STRIPE_SECRET_KEY mancante');
  }
  const timeoutMs = normalizePositiveTimeoutMs(payload.timeoutMs, DEFAULT_STRIPE_API_TIMEOUT_MS);

  const amount = normalizeMoney(payload.amount);
  const currency = normalizeCurrency(payload.currency);
  if (!Number.isFinite(amount) || amount <= 0) {
    throw createStripeRequestError('Importo Stripe non valido.');
  }

  const successUrl = String(payload.successUrl || '').trim();
  const cancelUrl = String(payload.cancelUrl || '').trim();
  if (!successUrl || !cancelUrl) {
    throw createStripeRequestError('URL di ritorno Stripe non validi.');
  }

  const params = new URLSearchParams();
  params.set('mode', 'payment');
  params.set('success_url', successUrl);
  params.set('cancel_url', cancelUrl);
  params.set('payment_method_types[0]', 'card');
  params.set('line_items[0][quantity]', '1');
  params.set('line_items[0][price_data][currency]', currency.toLowerCase());
  params.set('line_items[0][price_data][unit_amount]', String(toMinorAmount(amount, currency)));
  params.set('line_items[0][price_data][product_data][name]', String(payload.productName || 'Tassa di soggiorno').trim() || 'Tassa di soggiorno');

  const productDescription = String(payload.productDescription || '').trim();
  if (productDescription) {
    params.set('line_items[0][price_data][product_data][description]', productDescription);
  }

  const clientReferenceId = String(payload.clientReferenceId || '').trim();
  if (clientReferenceId) {
    params.set('client_reference_id', clientReferenceId.slice(0, 200));
  }

  const customerEmail = String(payload.customerEmail || '').trim().toLowerCase();
  if (customerEmail) {
    params.set('customer_email', customerEmail);
  }

  const receiptEmail = String(payload.receiptEmail || customerEmail || '').trim().toLowerCase();
  if (receiptEmail && !isPlatformRelayEmail(receiptEmail)) {
    params.set('payment_intent_data[receipt_email]', receiptEmail);
  }

  if (payload.collectPhoneNumber === true) {
    params.set('phone_number_collection[enabled]', 'true');
  }

  if (payload.collectPromotionsConsent === true) {
    params.set('consent_collection[promotions]', 'auto');
  }

  const locale = normalizeStripeLocale(payload.locale);
  if (locale) {
    params.set('locale', locale);
  }

  const metadata = normalizeMetadata(payload.metadata);
  Object.keys(metadata).forEach((key) => {
    params.set(`metadata[${key}]`, metadata[key]);
  });

  const session = await fetchStripeApi(
    `${STRIPE_API_BASE_URL}/checkout/sessions`,
    {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${secretKey}`,
        'Content-Type': 'application/x-www-form-urlencoded',
        ...(payload.idempotencyKey ? {'Idempotency-Key': String(payload.idempotencyKey)} : {}),
      },
      body: params.toString(),
    },
    timeoutMs
  );

  if (!session.url || !session.id) {
    throw createStripeRequestError('Stripe non ha restituito una sessione valida.');
  }

  return session;
}

async function retrieveStripeCheckoutSession(options) {
  const payload = options || {};
  const secretKey = String(payload.secretKey || '').trim();
  const sessionId = normalizeStripeSessionId(payload.sessionId);
  const timeoutMs = normalizePositiveTimeoutMs(payload.timeoutMs, DEFAULT_STRIPE_API_TIMEOUT_MS);
  if (!secretKey) {
    throw createStripeConfigError('STRIPE_SECRET_KEY mancante');
  }
  if (!sessionId) {
    throw createStripeRequestError('Sessione Stripe non valida.');
  }

  const expand = payload.expandPaymentIntent ? '?expand%5B%5D=payment_intent.latest_charge' : '';
  return fetchStripeApi(
    `${STRIPE_API_BASE_URL}/checkout/sessions/${encodeURIComponent(sessionId)}${expand}`,
    {
      method: 'GET',
      headers: {
        Authorization: `Bearer ${secretKey}`,
      },
    },
    timeoutMs
  );

}

async function expireStripeCheckoutSession(options) {
  const payload = options || {};
  const secretKey = String(payload.secretKey || '').trim();
  const sessionId = normalizeStripeSessionId(payload.sessionId);
  if (!secretKey) throw createStripeConfigError('STRIPE_SECRET_KEY mancante');
  if (!sessionId) throw createStripeRequestError('Sessione Stripe non valida.');
  return fetchStripeApi(`${STRIPE_API_BASE_URL}/checkout/sessions/${encodeURIComponent(sessionId)}/expire`, {
    method: 'POST',
    headers: {Authorization: `Bearer ${secretKey}`, 'Content-Type': 'application/x-www-form-urlencoded',
      ...(payload.idempotencyKey ? {'Idempotency-Key': String(payload.idempotencyKey)} : {})},
    body: '',
  }, normalizePositiveTimeoutMs(payload.timeoutMs, DEFAULT_STRIPE_API_TIMEOUT_MS));
}

function evaluateStripeCheckoutSession(options) {
  const payload = options || {};
  const session = payload.session && typeof payload.session === 'object' ? payload.session : {};
  const currency = normalizeCurrency(session.currency || payload.expectedCurrency);
  const amountPaid = amountFromMinor(session.amount_total, currency);
  const metadata = session.metadata && typeof session.metadata === 'object' ? session.metadata : {};
  const expectedAmount = normalizeMoney(payload.expectedAmount);
  const metadataAmount = normalizeMoney(metadata.tourist_tax_amount);
  const effectiveExpectedAmount = Number.isFinite(expectedAmount) && expectedAmount > 0
    ? expectedAmount
    : (Number.isFinite(metadataAmount) && metadataAmount > 0 ? metadataAmount : amountPaid);
  const expectedApartmentRef = normalizeReference(payload.expectedApartmentRef);
  const metadataApartmentRef = normalizeReference(metadata.apartment_ref);
  const expectedChannelHint = normalizeChannelHint(payload.expectedChannelHint);
  const metadataChannelHint = normalizeChannelHint(metadata.channel_hint);
  const sessionStatus = String(session.status || '').trim().toLowerCase();
  const paymentStatus = String(session.payment_status || '').trim().toLowerCase();

  if (!normalizeStripeSessionId(session.id)) {
    return buildStripeVerificationResult({
      matched: false,
      status: 'session_missing',
      message: 'Sessione Stripe non valida.',
      session,
      amountPaid,
      expectedAmount: effectiveExpectedAmount,
      currency,
    });
  }

  if (String(metadata.kind || '').trim() !== STRIPE_METADATA_KIND) {
    return buildStripeVerificationResult({
      matched: false,
      status: 'session_unexpected',
      message: 'Pagamento Stripe non associato alla tassa di soggiorno.',
      session,
      amountPaid,
      expectedAmount: effectiveExpectedAmount,
      currency,
    });
  }

  if (!metadataApartmentRef || (expectedApartmentRef && expectedApartmentRef !== metadataApartmentRef)) {
    return buildStripeVerificationResult({
      matched: false,
      status: 'apartment_mismatch',
      message: 'Pagamento Stripe non associato a questa prenotazione.',
      session,
      amountPaid,
      expectedAmount: effectiveExpectedAmount,
      currency,
    });
  }

  if (expectedChannelHint && (!metadataChannelHint || expectedChannelHint !== metadataChannelHint)) {
    return buildStripeVerificationResult({
      matched: false,
      status: 'channel_mismatch',
      message: 'Pagamento Stripe non associato a una prenotazione Booking.',
      session,
      amountPaid,
      expectedAmount: effectiveExpectedAmount,
      currency,
    });
  }

  if (session.livemode !== true) {
    return buildStripeVerificationResult({matched:false,status:'test_payment',message:'Il pagamento deve essere effettivo, non una sessione di prova.',session,amountPaid,expectedAmount:effectiveExpectedAmount,currency});
  }
  if (!session.currency || currency !== normalizeCurrency(payload.expectedCurrency || DEFAULT_CURRENCY)) {
    return buildStripeVerificationResult({matched:false,status:'currency_mismatch',message:'La valuta del pagamento Stripe non coincide con la tassa di soggiorno richiesta.',session,amountPaid,expectedAmount:effectiveExpectedAmount,currency});
  }
  for (const [expected, stored] of [[payload.expectedCheckin, metadata.checkin], [payload.expectedCheckout, metadata.checkout], [payload.expectedEmail, metadata.guest_email]]) {
    if (expected && ((!stored && payload.allowLegacyBinding !== true) || (stored && String(expected).trim().toLowerCase() !== String(stored).trim().toLowerCase()))) {
      return buildStripeVerificationResult({matched:false,status:'stay_mismatch',message:'Pagamento Stripe non associato a questo soggiorno.',session,amountPaid,expectedAmount:effectiveExpectedAmount,currency});
    }
  }

  const paymentIntent = session.payment_intent && typeof session.payment_intent === 'object' ? session.payment_intent : null;
  const charge = paymentIntent?.latest_charge && typeof paymentIntent.latest_charge === 'object' ? paymentIntent.latest_charge : null;
  if ((payload.requireChargeDetails && (!charge || paymentIntent.status !== 'succeeded' || charge.paid !== true || charge.status !== 'succeeded'))
      || (charge && (charge.refunded === true || Number(charge.amount_refunded || 0) > 0 || charge.disputed === true))) {
    return buildStripeVerificationResult({matched:false,status:'payment_requires_review',message:'Il pagamento richiede una verifica. Contatta l’assistenza senza pagare nuovamente.',session,amountPaid,expectedAmount:effectiveExpectedAmount,currency});
  }

  if (sessionStatus !== 'complete' || paymentStatus !== 'paid') {
    return buildStripeVerificationResult({
      matched: false,
      status: 'payment_incomplete',
      message: 'Completa il pagamento Stripe prima di continuare.',
      session,
      amountPaid,
      expectedAmount: effectiveExpectedAmount,
      currency,
    });
  }

  if (!Number.isFinite(amountPaid) || amountPaid <= 0) {
    return buildStripeVerificationResult({
      matched: false,
      status: 'amount_missing',
      message: 'Importo Stripe non leggibile. Contatta Serena su WhatsApp.',
      session,
      amountPaid,
      expectedAmount: effectiveExpectedAmount,
      currency,
    });
  }

  if (Number.isFinite(effectiveExpectedAmount) && effectiveExpectedAmount > 0) {
    const difference = roundMoney(Math.abs(amountPaid - effectiveExpectedAmount));
    if (difference > 0) {
      return buildStripeVerificationResult({
        matched: false,
        status: 'amount_mismatch',
        message: `Pagamento Stripe completato, ma l importo pagato (${formatMoney(amountPaid, currency)}) non coincide con il totale inserito (${formatMoney(effectiveExpectedAmount, currency)}). Contatta Serena su WhatsApp.`,
        session,
        amountPaid,
        expectedAmount: effectiveExpectedAmount,
        currency,
      });
    }
  }

  return buildStripeVerificationResult({
    matched: true,
    status: 'paid',
    message: 'Pagamento Stripe verificato: puoi continuare.',
    session,
    amountPaid,
    expectedAmount: effectiveExpectedAmount,
    currency,
  });
}

function buildStripeVerificationResult({ matched, status, message, session, amountPaid, expectedAmount, currency }) {
  const amount = Number.isFinite(amountPaid) ? roundMoney(amountPaid) : null;
  const expected = Number.isFinite(expectedAmount) ? roundMoney(expectedAmount) : null;
  return {
    matched: matched === true,
    status: String(status || '').trim().toLowerCase(),
    message: String(message || '').trim(),
    session_id: normalizeStripeSessionId(session?.id),
    payment_status: String(session?.payment_status || '').trim().toLowerCase(),
    session_status: String(session?.status || '').trim().toLowerCase(),
    amount,
    amount_total: amount,
    expected_amount: expected,
    difference: Number.isFinite(amount) && Number.isFinite(expected)
      ? roundMoney(Math.abs(amount - expected))
      : null,
    currency: normalizeCurrency(currency || session?.currency),
    livemode: session?.livemode === true,
    customer_email: String(session?.customer_details?.email || session?.customer_email || '').trim().toLowerCase(),
    customer_phone: String(session?.customer_details?.phone || session?.metadata?.guest_phone || '').trim(),
    marketing_consent: resolveStripeSessionMarketingConsent(session),
    marketing_consent_at: resolveStripeSessionMarketingConsentAt(session),
    checked_at: new Date().toISOString(),
    provider: 'stripe',
    metadata: session?.metadata && typeof session.metadata === 'object' ? session.metadata : {},
  };
}

function normalizePositiveTimeoutMs(value, fallbackMs) {
  const parsed = Number.parseInt(value, 10);
  if (Number.isFinite(parsed) && parsed > 0) return parsed;
  return fallbackMs;
}

function isAbortTimeoutError(error) {
  return !!(error && (
    error.name === 'AbortError'
    || String(error.code || '').trim().toLowerCase() === 'aborterror'
  ));
}

function createStripeTimeoutError(timeoutMs) {
  const error = new Error(`Stripe API timed out after ${timeoutMs}ms`);
  error.code = 'stripe_timeout';
  return error;
}

async function fetchStripeApi(url, options, timeoutMs) {
  const normalizedTimeoutMs = normalizePositiveTimeoutMs(timeoutMs, DEFAULT_STRIPE_API_TIMEOUT_MS);
  const controller = typeof AbortController === 'function' ? new AbortController() : null;
  const requestOptions = {
    ...(options || {}),
    ...(controller ? {signal: controller.signal} : {}),
  };
  let timeoutId;
  try {
    // Keep the same deadline through body parsing. Header arrival alone does
    // not establish the outcome of a payment or expiration request.
    return await Promise.race([
      (async () => parseStripeResponse(await fetch(url, requestOptions)))(),
      new Promise((_, reject) => {timeoutId = setTimeout(() => {
        controller?.abort(); reject(createStripeTimeoutError(normalizedTimeoutMs));
      }, normalizedTimeoutMs);}),
    ]);
  } catch (error) {
    if (isAbortTimeoutError(error)) {
      throw createStripeTimeoutError(normalizedTimeoutMs);
    }
    throw error;
  } finally {
    clearTimeout(timeoutId);
  }
}

function buildStripeTouristTaxMetadata(payload) {
  const source = payload || {};
  const currency = normalizeCurrency(source.currency);
  const amount = normalizeMoney(source.amount);
  return normalizeMetadata({
    kind: STRIPE_METADATA_KIND,
    apartment_ref: normalizeReference(source.apartmentRef),
    channel_hint: normalizeChannelHint(source.channelHint),
    beds24_booking_id: String(source.bookingId || '').trim(),
    tourist_tax_amount: Number.isFinite(amount) ? String(amount.toFixed(2)) : '',
    tourist_tax_currency: currency,
    guest_email: String(source.email || '').trim().toLowerCase(),
    guest_phone: String(source.phone || '').trim(),
    guest_surname: String(source.surname || '').trim(),
    checkin: String(source.checkin || '').trim(),
    checkout: String(source.checkout || '').trim(),
    marketing_consent: normalizeMarketingConsentValue(source.marketingConsent),
    marketing_consent_at: normalizeMarketingConsentValue(source.marketingConsent) ? String(source.marketingConsentAt || '').trim() : '',
  });
}

function isPlatformRelayEmail(value) {
  const email = String(value || '').trim().toLowerCase();
  if (!email) return false;
  return /@(?:guest\.booking\.com|guest\.airbnb\.com|reply\.airbnb\.com|m\.expediapartnercentral\.com|messages\.homeaway\.com|vrbo\.com|guest\.tripadvisor\.com)$/i.test(email);
}

function normalizeMarketingConsentValue(value) {
  if (value === true) return 'granted';
  if (value === false) return 'denied';
  const s = String(value || '').trim().toLowerCase();
  if (s === 'true' || s === 'granted' || s === 'opt_in' || s === 'yes' || s === '1') return 'granted';
  if (s === 'false' || s === 'denied' || s === 'opt_out' || s === 'no' || s === '0') return 'denied';
  return '';
}

function resolveStripeSessionMarketingConsent(session) {
  const promo = String(session?.consent?.promotions || '').trim().toLowerCase();
  if (promo === 'opt_in') return 'granted';
  if (promo === 'opt_out') return 'denied';
  return normalizeMarketingConsentValue(session?.metadata?.marketing_consent) || 'unknown';
}

function resolveStripeSessionMarketingConsentAt(session) {
  const metaAt = String(session?.metadata?.marketing_consent_at || '').trim();
  if (metaAt) return metaAt;
  const promo = String(session?.consent?.promotions || '').trim().toLowerCase();
  if ((promo === 'opt_in' || promo === 'opt_out') && Number.isFinite(Number(session?.created))) {
    return new Date(Number(session.created) * 1000).toISOString();
  }
  return null;
}

function normalizeMetadata(value) {
  const source = value && typeof value === 'object' && !Array.isArray(value) ? value : {};
  const metadata = {};
  Object.keys(source).forEach((key) => {
    const normalizedKey = String(key || '').trim();
    const normalizedValue = String(source[key] || '').trim();
    if (!normalizedKey || !normalizedValue) return;
    metadata[normalizedKey.slice(0, 40)] = normalizedValue.slice(0, 500);
  });
  return metadata;
}

function normalizeStripeLocale(value) {
  const normalized = String(value || '').trim().toLowerCase();
  return ['auto', 'it', 'en', 'de', 'fr', 'es'].includes(normalized) ? normalized : '';
}

function normalizeStripeSessionId(value) {
  const normalized = String(value || '').trim();
  return /^cs_(test|live)_[A-Za-z0-9]+$/i.test(normalized) ? normalized : '';
}

function normalizeChannelHint(value) {
  const normalized = String(value || '').trim().toLowerCase();
  return normalized === 'booking' ? 'booking' : '';
}

function normalizeReference(value) {
  return String(value || '').trim().toLowerCase();
}

function normalizeCurrency(value) {
  const normalized = String(value || DEFAULT_CURRENCY).trim().toUpperCase();
  return normalized || DEFAULT_CURRENCY;
}

function normalizeMoney(value) {
  if (value == null || value === '') return null;
  const normalized = Number(String(value).replace(/[^0-9,.-]/g, '').replace(',', '.'));
  return Number.isFinite(normalized) ? roundMoney(normalized) : null;
}

function toMinorAmount(amount, currency) {
  const normalizedCurrency = normalizeCurrency(currency);
  if (ZERO_DECIMAL_CURRENCIES.has(normalizedCurrency)) {
    return Math.round(Number(amount));
  }
  return Math.round(Number(amount) * 100);
}

function amountFromMinor(value, currency) {
  const numeric = Number(value);
  if (!Number.isFinite(numeric)) return null;
  const normalizedCurrency = normalizeCurrency(currency);
  if (ZERO_DECIMAL_CURRENCIES.has(normalizedCurrency)) {
    return roundMoney(numeric);
  }
  return roundMoney(numeric / 100);
}

function roundMoney(value) {
  return Math.round(Number(value) * 100) / 100;
}

function formatMoney(value, currency) {
  const amount = normalizeMoney(value);
  if (!Number.isFinite(amount)) return '';
  return amount.toLocaleString('it-IT', {
    style: 'currency',
    currency: normalizeCurrency(currency),
  });
}

async function parseStripeResponse(response) {
  const rawText = await response.text();
  const payload = safeParseJson(rawText);
  if (!response.ok) {
    const message = String(
      payload?.error?.message
      || payload?.message
      || `Stripe error ${response.status}`
    ).trim();
    if (response.status === 401 || response.status === 403) {
      throw createStripeConfigError(message);
    }
    throw createStripeRequestError(message);
  }
  if (!payload || typeof payload !== 'object') {
    throw createStripeRequestError('Risposta Stripe non valida.');
  }
  return payload;
}

function safeParseJson(value) {
  try {
    return JSON.parse(String(value || '{}'));
  } catch (_error) {
    return null;
  }
}

function createStripeRequestError(message) {
  const error = new Error(message);
  error.statusCode = 400;
  return error;
}

function createStripeConfigError(message) {
  const error = new Error(message);
  error.statusCode = 503;
  return error;
}

module.exports = {
  DEFAULT_CURRENCY,
  STRIPE_CHECKOUT_METHOD,
  STRIPE_METADATA_KIND,
  buildStripeTouristTaxMetadata,
  createStripeCheckoutSession,
  expireStripeCheckoutSession,
  evaluateStripeCheckoutSession,
  isPlatformRelayEmail,
  normalizeMarketingConsentValue,
  normalizeMoney,
  normalizeStripeSessionId,
  retrieveStripeCheckoutSession,
  toMinorAmount,
  amountFromMinor,
  __test__: {
    amountFromMinor,
    buildStripeTouristTaxMetadata,
    evaluateStripeCheckoutSession,
    normalizeMoney,
    normalizeStripeSessionId,
    toMinorAmount,
  },
};
