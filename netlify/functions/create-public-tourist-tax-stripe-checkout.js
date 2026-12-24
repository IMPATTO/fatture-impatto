const { createOrReuseTouristTaxCheckout, resumeFlowForBooking } = require('./_lib/public-tourist-tax-checkout-ledger');
const { hasStrongBookingIdentityMatch } = require('./_lib/guest-access-policy');
const { createClient } = require('@supabase/supabase-js');
const { resolveActiveApartmentReference } = require('./_public-checkin-key-rotation');
const { resolvePublicTouristTaxQuote } = require('./_lib/public-tourist-tax-quote');
const { assertNoUnverifiedPreviousPayment } = require('./_lib/public-tourist-tax-previous-payment');
const { assertNoPreviousVerifiedStripePayment } = require('./_lib/public-tourist-tax-previous-stripe');
const {
  DEFAULT_CURRENCY,
  buildStripeTouristTaxMetadata,
  normalizeMoney,
} = require('./_lib/public-tourist-tax-stripe');

const STRIPE_SECRET_KEY = String(process.env.STRIPE_SECRET_KEY || '').trim();
const PUBLIC_PORTAL_BASE_URL = String(
  process.env.PUBLIC_PORTAL_BASE_URL
  || process.env.SITE_URL_PORTALE
  || ''
).trim();
const STRIPE_CHECKOUT_SESSION_PLACEHOLDER = '{CHECKOUT_SESSION_ID}';
const STRIPE_CHECKOUT_SESSION_SENTINEL = '__CHECKOUT_SESSION_ID__';
const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Headers': 'Content-Type',
  'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
  'Content-Type': 'application/json',
};

exports.handler = async (event) => {
  if (event.httpMethod === 'OPTIONS') {
    return { statusCode: 200, headers: CORS, body: '' };
  }

  if (event.httpMethod === 'GET') {
    return respond(200, {
      ok: true,
      enabled: !!STRIPE_SECRET_KEY,
    });
  }

  if (event.httpMethod !== 'POST') {
    return respond(405, { ok: false, error: 'Method not allowed' });
  }

  try {
    const body = JSON.parse(event.body || '{}');
    let amount = normalizeMoney(body.amount || body.expected_amount);
    const currency = String(body.currency || DEFAULT_CURRENCY).trim().toUpperCase() || DEFAULT_CURRENCY;
    const apartmentRef = normalizeReference(body.apartment_ref || body.apt);
    const channelHint = 'booking'; // Tax collection is decided by the server booking, not a URL hint.
    const returnPath = sanitizeReturnPath(body.return_path || body.returnPath || '');
    const baseUrl = resolveBaseUrl(event);

    if (!Number.isFinite(amount) || amount <= 0) {
      return respond(400, {
        ok: false,
        error: 'invalid_amount',
        message: 'Inserisci l importo della tassa di soggiorno prima di pagare con Stripe.',
      });
    }

    if (!apartmentRef) {
      return respond(400, {
        ok: false,
        error: 'invalid_apartment',
        message: 'Link Booking non valido. Riapri il link del check-in e riprova.',
      });
    }

    if (!/^\d{4}-\d{2}-\d{2}$/.test(String(body.data_checkin || '')) || !/^\d{4}-\d{2}-\d{2}$/.test(String(body.data_checkout || '')) || body.data_checkout <= body.data_checkin || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(String(body.email || '')) || !String(body.cognome || '').trim()) {
      return respond(400,{ok:false,error:'stay_details_required',message:'Prima del pagamento inserisci date del soggiorno, email e cognome nel modulo del check-in.'});
    }

    if (!STRIPE_SECRET_KEY) {
      return respond(503, buildStripeUnavailableResponse());
    }

    if (currency !== 'EUR') return respond(400, {ok:false,error:'invalid_currency',message:'La tassa di soggiorno deve essere pagata in euro.'});
    const supabase = createClient(process.env.SUPABASE_URL || 'https://tysxeikqbgebpfyblgeb.supabase.co', process.env.SUPABASE_SERVICE_ROLE_KEY, {auth:{autoRefreshToken:false,persistSession:false}});
    const apartmentResult = await resolveActiveApartmentReference(supabase, apartmentRef);
    const apartment = apartmentResult.apartment;
    if (!apartment || apartmentResult.error) return respond(400,{ok:false,error:'invalid_apartment',message:'Link appartamento non valido. Richiedi il link aggiornato.'});
    await assertNoUnverifiedPreviousPayment(supabase,{apartmentId:apartment.id,payload:body});
    await assertNoPreviousVerifiedStripePayment(supabase,{apartmentId:apartment.id,payload:body});
    const quote = await resolvePublicTouristTaxQuote(supabase,{apartmentId:apartment.id,payload:body});
    if (quote.taxCollectedByPlatform) return respond(409,{ok:false,error:'TAX_ALREADY_COLLECTED_BY_PLATFORM',message:'La tassa risulta gestita dalla piattaforma: non effettuare un altro pagamento.'});
    if (quote.explicitZero === true && quote.amount === 0) return respond(409,{ok:false,error:'TAX_NOT_DUE',message:'Per queste date non è dovuta l’imposta di soggiorno: non effettuare alcun pagamento.',tax_quote:{amount:0,currency:quote.currency}});
    if (amount !== quote.amount) return respond(409,{ok:false,error:'TAX_AMOUNT_CHANGED',message:'L’importo della tassa è stato aggiornato. Controlla il totale prima di pagare.',tax_quote:{amount:quote.amount,currency:quote.currency}});
    amount = quote.amount;
    const resumeFlow = resumeFlowForBooking(quote.booking.beds24_booking_id);
    const portalToken = await validatePortalReturnToken(supabase, returnPath, quote.booking, body);
    const safeReturnPath = buildCanonicalReturnPath({apartmentRef,bookingId:quote.booking.beds24_booking_id,checkin:body.data_checkin,checkout:body.data_checkout,resumeFlow,portalToken});
    const successUrl = buildReturnUrl(baseUrl, safeReturnPath, {
      stripe_checkout: 'success',
      stripe_session_id: STRIPE_CHECKOUT_SESSION_PLACEHOLDER,
    });
    const cancelUrl = buildReturnUrl(baseUrl, safeReturnPath, {
      stripe_checkout: 'cancelled',
    });

    const normalizedEmail = String(body.email || '').trim().toLowerCase();
    const normalizedPhone = String(body.telefono || body.phone || '').trim();
    const hasExplicitMarketingConsent = typeof body.marketing_consent === 'boolean';
    const marketingConsent = hasExplicitMarketingConsent ? body.marketing_consent : null;
    const marketingConsentAt = hasExplicitMarketingConsent
      ? (String(body.marketing_consent_at || '').trim() || new Date().toISOString())
      : '';

    const checkout = await createOrReuseTouristTaxCheckout({
      supabase, booking: quote.booking, payload: body, amount, currency, secretKey: STRIPE_SECRET_KEY,
      request: {
      amount,
      currency,
      successUrl,
      cancelUrl,
      clientReferenceId: `${apartmentRef}:${amount.toFixed(2)}`.slice(0, 200),
      customerEmail: normalizedEmail,
      receiptEmail: normalizedEmail,
      collectPhoneNumber: !normalizedPhone,
      collectPromotionsConsent: !hasExplicitMarketingConsent,
      locale: 'auto',
      productName: 'Tassa di soggiorno',
      productDescription: apartmentRef ? `Prenotazione Booking ${apartmentRef}` : 'Prenotazione Booking',
      metadata: buildStripeTouristTaxMetadata({
        apartmentRef,
        channelHint,
        amount,
        currency,
        email: normalizedEmail,
        phone: normalizedPhone,
        surname: String(body.cognome || body.surname || '').trim(),
        checkin: String(body.data_checkin || body.checkin || '').trim(),
        checkout: String(body.data_checkout || body.checkout || '').trim(),
        bookingId: String(quote.booking.beds24_booking_id),
        marketingConsent,
        marketingConsentAt,
      }),
      },
    });
    const session = checkout.session;
    const checkoutUrl = checkout.alreadyPaid ? buildReturnUrl(baseUrl,safeReturnPath,{stripe_checkout:'success',stripe_session_id:session.id}) : checkout.url;

    return respond(200, {
      ok: true,
      session_id: String(session.id || '').trim(),
      url: checkoutUrl,
      resume_flow: checkout.resumeFlow,
      already_paid: checkout.alreadyPaid,
      amount,
      currency,
      expires_at: session.expires_at || null,
      livemode: session.livemode === true,
    });
  } catch (error) {
    console.error('create-public-tourist-tax-stripe-checkout error:', error);
    const statusCode = Number(error.statusCode || 500);
    return respond(
      statusCode,
      statusCode === 503
        ? buildStripeUnavailableResponse()
        : {
            ok: false,
            error: error.code || 'stripe_checkout_error',
            message: String(error.message || '').trim() || 'Non riesco ad aprire il pagamento in questo momento. Riprova o contatta Serena su WhatsApp senza pagare nuovamente.',
          }
    );
  }
};

function respond(statusCode, payload) {
  return {
    statusCode,
    headers: CORS,
    body: JSON.stringify(payload),
  };
}

function buildStripeUnavailableResponse() {
  return {
    ok: false,
    error: 'stripe_unavailable',
    message: 'Pagamento con carta non disponibile al momento. Riprova o contatta Serena su WhatsApp senza pagare nuovamente.',
  };
}

function resolveBaseUrl(event) {
  if (PUBLIC_PORTAL_BASE_URL) return PUBLIC_PORTAL_BASE_URL.replace(/\/+$/, '');
  const origin = String(event.headers?.origin || '').trim();
  if (origin) return origin.replace(/\/+$/, '');
  const host = String(event.headers?.host || '').trim();
  if (host) return `https://${host}`.replace(/\/+$/, '');
  return '';
}

function sanitizeReturnPath(value) {
  const candidate = String(value || '').trim();
  if (!candidate.startsWith('/')) return '';
  if (candidate.startsWith('//')) return '';
  return candidate;
}

function buildDefaultReturnPath(apartmentRef, channelHint) {
  const params = new URLSearchParams();
  params.set('apt', apartmentRef);
  params.set('mode', 'checkin');
  if (channelHint) params.set('src', channelHint);
  return `/?${params.toString()}`;
}

function buildCanonicalReturnPath({ apartmentRef, bookingId, checkin, checkout, resumeFlow, portalToken }) {
  const params = new URLSearchParams({apt:apartmentRef,mode:'checkin',checkin,checkout,booking_id:String(bookingId),checkin_flow:resumeFlow,src:'booking'});
  if (portalToken) { params.set('token',portalToken); params.set('resume','1'); }
  return '/?' + params;
}

async function validatePortalReturnToken(supabase,returnPath,booking,payload) {
  const params = new URL(returnPath || '/', 'https://checkin.invalid').searchParams;
  const token = String(params.get('token') || params.get('portale_token') || '').trim();
  if (!token) return '';
  if (!/^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/i.test(token)) throw Object.assign(new Error('Link personale non valido.'),{statusCode:400,code:'INVALID_PORTAL_TOKEN'});
  const {data,error}=await supabase.from('ospiti_check_in').select('apartment_id,data_checkin,data_checkout,nome,cognome,email,telefono')
    .eq('portale_token',token).is('capogruppo_id',null).neq('stato','SCARTATA').maybeSingle();
  if(error)throw Object.assign(new Error('Verifica del link personale temporaneamente non disponibile.'),{statusCode:503});
  if(!data||String(data.apartment_id)!==String(booking.apartment_id)||data.data_checkin!==payload.data_checkin||data.data_checkout!==payload.data_checkout
    ||!hasStrongBookingIdentityMatch({guest_first_name:data.nome,guest_last_name:data.cognome,guest_email:data.email,guest_phone:data.telefono},payload)) throw Object.assign(new Error('Link personale non associato a questo soggiorno.'),{statusCode:409,code:'INVALID_PORTAL_TOKEN'});
  return token;
}

function buildReturnUrl(baseUrl, returnPath, extraParams) {
  const url = new URL(returnPath || '/', `${String(baseUrl || '').replace(/\/+$/, '')}/`);
  url.searchParams.delete('stripe_checkout');
  url.searchParams.delete('stripe_session_id');
  Object.keys(extraParams || {}).forEach((key) => {
    const value = String(extraParams[key] || '').trim();
    if (!value) return;
    url.searchParams.set(
      key,
      value === STRIPE_CHECKOUT_SESSION_PLACEHOLDER ? STRIPE_CHECKOUT_SESSION_SENTINEL : value
    );
  });
  return url.toString().replace(STRIPE_CHECKOUT_SESSION_SENTINEL, STRIPE_CHECKOUT_SESSION_PLACEHOLDER);
}

function normalizeReference(value) {
  return String(value || '').trim().toLowerCase();
}

function normalizeChannelHint(value) {
  return String(value || '').trim().toLowerCase() === 'booking' ? 'booking' : '';
}

function normalizeLocale(value) {
  const normalized = String(value || '').trim().toLowerCase();
  return ['it', 'en', 'de', 'fr', 'es'].includes(normalized) ? normalized : 'it';
}

exports.__test__ = {
  buildCanonicalReturnPath,
  buildDefaultReturnPath,
  buildReturnUrl,
  sanitizeReturnPath,
  STRIPE_CHECKOUT_SESSION_PLACEHOLDER,
};
