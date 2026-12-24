const assert = require('assert');
const { createHandler } = require('../authorize-public-checkin-documents');
const submitApi = require('../submit-public-checkin').__test__;
const { findPreviousVerifiedStripePayment } = require('../_lib/public-tourist-tax-previous-stripe');

const tests = [];
function test(name, fn) { tests.push({ name, fn }); }

function createSupabaseMock(handlers) {
  return {
    from(table) {
      const state = { table, filters: [] };
      const query = {
        select() { return query; },
        eq(column, value) { state.filters.push(['eq', column, value]); return query; },
        is(column, value) { state.filters.push(['is', column, value]); return query; },
        neq(column, value) { state.filters.push(['neq', column, value]); return query; },
        limit() { return query; },
        async maybeSingle() {
          const handler = handlers[table];
          if (!handler) return { data: null, error: null };
          const result = await handler(state, 'maybeSingle');
          const data = Array.isArray(result.data) ? result.data[0] || null : result.data;
          return { data, error: result.error || null };
        },
        then(resolve, reject) {
          const handler = handlers[table];
          Promise.resolve(handler ? handler(state, 'list') : { data: [], error: null }).then(resolve, reject);
        },
      };
      return query;
    },
  };
}

const apartment = { id: 'apt-uuid', public_checkin_key: 'apt-e2bfxf_hnqq' };
const stayPayload = {
  apartment_ref: 'apt-e2bfxf_hnqq',
  booking_id: '96527230',
  nome: 'Roberto',
  cognome: 'Cardone',
  email: 'fonico.papera9n@icloud.com',
  telefono: '3391029316',
  data_checkin: '2026-12-28',
  data_checkout: '2027-01-06',
  numero_persone: 1,
};

test('authorize handler hides the pay CTA requirements after a paid identity mismatch', async () => {
  const handler = createHandler({
    env: { SUPABASE_SERVICE_ROLE_KEY: 'service-role', SUPABASE_URL: 'https://example.supabase.co' },
    clientFactory: () => ({}),
    resolveApartment: async () => ({ apartment, error: null }),
    verifyPayment: async () => {
      throw Object.assign(new Error('mismatch'), {
        statusCode: 409,
        code: 'PAYMENT_IDENTITY_CHANGED',
        publicMessage: 'Usa l’email w***9@gmail.com inserita al pagamento. Non pagare di nuovo.',
        email_hint: 'w***9@gmail.com',
        tax_already_paid: true,
      });
    },
  });
  const response = await handler({
    httpMethod: 'POST',
    headers: {},
    body: JSON.stringify(stayPayload),
  });
  const body = JSON.parse(response.body);
  assert.strictEqual(response.statusCode, 409);
  assert.strictEqual(body.code, 'PAYMENT_IDENTITY_CHANGED');
  assert.strictEqual(body.email_hint, 'w***9@gmail.com');
  assert.strictEqual(body.requirements.tourist_tax_required, false);
  assert.doesNotMatch(body.error, /william\.ercolani99/);
});

test('existing paid check-in can resume without a portal token when identity matches', async () => {
  const existing = {
    id: 'checkin-1',
    portale_token: '11111111-1111-4111-8111-111111111111',
    apartment_id: apartment.id,
    data_checkin: stayPayload.data_checkin,
    data_checkout: stayPayload.data_checkout,
    nome: stayPayload.nome,
    cognome: stayPayload.cognome,
    email: stayPayload.email,
    telefono: stayPayload.telefono,
    numero_persone: 1,
    stato: 'CHECK_IN_COMPLETATO',
    documenti_caricati: [],
    tassa_soggiorno_pagamento: {
      status: 'stripe_paid_verified',
      method: 'stripe_checkout',
      amount: 14.4,
      currency: 'EUR',
      verification: {
        matched: true,
        checked_at: '2026-12-21T09:47:53.000Z',
        expected_amount: 14.4,
        extracted_amount: 14.4,
        provider: 'stripe',
        status: 'paid',
        session_id: 'cs_live_cardone',
        payment_status: 'paid',
        session_status: 'complete',
        livemode: true,
        amount_total: 14.4,
        currency: 'EUR',
      },
    },
  };
  const supabase = createSupabaseMock({
    ospiti_check_in: () => ({ data: [existing], error: null }),
  });
  const payload = { ...stayPayload, apartment_id: apartment.id };
  const attached = await submitApi.attachExistingCheckinResumeToken(supabase, payload);
  assert.strictEqual(attached, true);
  assert.strictEqual(payload.existing_portal_token, existing.portale_token);
  const verified = await submitApi.loadExistingVerifiedPayment(supabase, payload);
  assert.strictEqual(verified, true);
});

test('standard-link resume does not attach another guest check-in', async () => {
  const existing = {
    id: 'checkin-1',
    portale_token: '11111111-1111-4111-8111-111111111111',
    apartment_id: apartment.id,
    data_checkin: stayPayload.data_checkin,
    data_checkout: stayPayload.data_checkout,
    nome: 'Roberto',
    cognome: 'Cardone',
    email: 'fonico.papera9n@icloud.com',
    telefono: '3391029316',
    numero_persone: 1,
    stato: 'CHECK_IN_COMPLETATO',
    tassa_soggiorno_pagamento: { status: 'stripe_paid_verified' },
  };
  const supabase = createSupabaseMock({
    ospiti_check_in: () => ({ data: [existing], error: null }),
  });
  const payload = {
    ...stayPayload,
    apartment_id: apartment.id,
    email: 'someone.else@example.com',
    telefono: '3330000000',
  };
  const attached = await submitApi.attachExistingCheckinResumeToken(supabase, payload);
  assert.strictEqual(attached, false);
  assert.strictEqual(payload.existing_portal_token, undefined);
});

test('previous paid check-in matches surname plus phone even if the typed email changed', async () => {
  const supabase = createSupabaseMock({
    ospiti_check_in: () => ({
      data: [{
        apartment_id: apartment.id,
        data_checkin: stayPayload.data_checkin,
        data_checkout: stayPayload.data_checkout,
        nome: 'Roberto',
        cognome: 'Cardone',
        email: 'fonico.papera9n@icloud.com',
        telefono: '3391029316',
        stato: 'CHECK_IN_COMPLETATO',
        tassa_soggiorno_pagamento: {
          status: 'stripe_paid_verified',
          verification: { session_id: 'cs_live_cardone' },
        },
      }],
      error: null,
    }),
  });
  const found = await findPreviousVerifiedStripePayment(supabase, {
    apartmentId: apartment.id,
    payload: { ...stayPayload, email: 'rcardo.666111@guest.booking.com' },
  });
  assert.ok(found);
  assert.strictEqual(found.email, 'fonico.papera9n@icloud.com');
});

test('previous paid check-in does not match on surname alone', async () => {
  const supabase = createSupabaseMock({
    ospiti_check_in: () => ({
      data: [{
        apartment_id: apartment.id,
        data_checkin: stayPayload.data_checkin,
        data_checkout: stayPayload.data_checkout,
        nome: 'Roberto',
        cognome: 'Cardone',
        email: 'fonico.papera9n@icloud.com',
        telefono: '3391029316',
        stato: 'CHECK_IN_COMPLETATO',
        tassa_soggiorno_pagamento: {
          status: 'stripe_paid_verified',
          verification: { session_id: 'cs_live_cardone' },
        },
      }],
      error: null,
    }),
  });
  const found = await findPreviousVerifiedStripePayment(supabase, {
    apartmentId: apartment.id,
    payload: {
      ...stayPayload,
      email: 'stranger@example.com',
      telefono: '3330000000',
    },
  });
  assert.strictEqual(found, null);
});

const tassoApartment = {
  id: 'e770df54-a9f2-4299-b710-c335bc05e833',
  public_checkin_key: 'riccione-tasso-18',
};
const tassoPayload = {
  apartment_ref: 'riccione-tasso-18',
  booking_id: '97040846',
  nome: 'William',
  cognome: 'Ercolani',
  email: 'william.ercolani99@gmail.com',
  telefono: '+393714532646',
  data_checkin: '2026-12-26',
  data_checkout: '2026-12-28',
  numero_persone: 6,
};
const tassoBooking = {
  beds24_booking_id: '97040846',
  beds24_property_id: '369126',
  beds24_room_id: '759929',
  apartment_id: tassoApartment.id,
  check_in: '2026-12-26',
  check_out: '2026-12-28',
  channel: 'airbnb',
  channel_normalized: 'airbnb',
  guest_first_name: 'William',
  guest_last_name: 'Ercolani',
  guest_email: 'william.ercolani99@gmail.com',
  guest_phone: '+393714532646',
  status: 'confirmed',
  num_adults: 6,
  num_children: 0,
};
const tassoLiveBooking = {
  id: '97040846',
  propertyId: '369126',
  roomId: '759929',
  unitId: 1,
  status: 'confirmed',
  arrival: '2026-12-26',
  departure: '2026-12-28',
  firstName: 'William',
  lastName: 'Ercolani',
  email: 'william.ercolani99@gmail.com',
  phone: '+393714532646',
  numAdult: 6,
  numChild: 0,
  channel: 'airbnb',
  invoiceItems: [],
};
const tassoPaidRow = {
  booking_id: '97040846',
  apartment_id: tassoApartment.id,
  check_in: '2026-12-26',
  check_out: '2026-12-28',
  identity_email: 'william.ercolani99@gmail.com',
  amount_cents: 1440,
  currency: 'EUR',
  state: 'paid',
  generation: 1,
  stripe_session_id: 'cs_live_tasso18',
  request_json: { metadata: { apartment_ref: 'riccione-tasso-18' } },
};
const tassoPaidSession = {
  id: 'cs_live_tasso18',
  status: 'complete',
  payment_status: 'paid',
  livemode: true,
  amount_total: 1440,
  currency: 'eur',
  metadata: {
    kind: 'booking_public_checkin_tourist_tax',
    apartment_ref: 'riccione-tasso-18',
    channel_hint: 'booking',
    checkin: '2026-12-26',
    checkout: '2026-12-28',
    guest_email: 'william.ercolani99@gmail.com',
    tourist_tax_amount: '14.40',
    tourist_tax_currency: 'EUR',
    beds24_booking_id: '97040846',
  },
  payment_intent: {
    status: 'succeeded',
    latest_charge: { paid: true, status: 'succeeded', refunded: false, amount_refunded: 0, disputed: false },
  },
};

function createTassoSupabase({ checkins = [], ledger = tassoPaidRow } = {}) {
  return {
    from(table) {
      const query = {
        select() { return query; },
        eq() { return query; },
        is() { return query; },
        neq() { return query; },
        limit() { return query; },
        update() { return query; },
        async maybeSingle() {
          if (table === 'public_checkin_payment_sessions') return { data: ledger, error: null };
          if (table === 'ospiti_check_in') return { data: checkins[0] || null, error: null };
          return { data: null, error: null };
        },
        then(resolve, reject) {
          let data = [];
          if (table === 'bookings') data = [tassoBooking];
          if (table === 'ospiti_check_in') data = checkins;
          Promise.resolve({ data, error: null }).then(resolve, reject);
        },
      };
      return query;
    },
  };
}

function tassoAuthorizeOptions(supabase) {
  return {
    fetchImpl: async () => ({
      ok: true,
      json: async () => ({ success: true, data: [tassoLiveBooking], pages: { nextPageExists: false } }),
    }),
    rawKey: 'beds24-test-key',
    retrieveStripeSession: async () => tassoPaidSession,
  };
}

test('Airbnb authorization for Viale Tasso 18 quotes EUR 14.40 when the stay is unpaid', async () => {
  const previousKey = process.env.STRIPE_SECRET_KEY;
  process.env.STRIPE_SECRET_KEY = 'sk_test_tasso';
  try {
    const supabase = createTassoSupabase({ ledger: null });
    const verified = await submitApi.authorizeDocumentPayment(supabase, tassoPayload, tassoApartment, tassoAuthorizeOptions(supabase));
    assert.strictEqual(verified.ok, false);
    assert.strictEqual(verified.taxQuote.amount, 14.4);
    assert.strictEqual(verified.requirements.tourist_tax_required, true);
  } finally {
    if (previousKey == null) delete process.env.STRIPE_SECRET_KEY;
    else process.env.STRIPE_SECRET_KEY = previousKey;
  }
});

test('paid re-entry for Viale Tasso 18 recovers the Stripe session after the municipal quote', async () => {
  const previousKey = process.env.STRIPE_SECRET_KEY;
  process.env.STRIPE_SECRET_KEY = 'sk_test_tasso';
  try {
    const supabase = createTassoSupabase();
    const verified = await submitApi.authorizeDocumentPayment(supabase, tassoPayload, tassoApartment, tassoAuthorizeOptions(supabase));
    assert.strictEqual(verified.ok, true);
    assert.strictEqual(verified.evidence.kind, 'stripe');
    assert.strictEqual(verified.evidence.payment.verification.session_id, 'cs_live_tasso18');
    assert.strictEqual(verified.taxQuote.amount, 14.4);
    assert.strictEqual(verified.requirements.documents_authorized, true);
  } finally {
    if (previousKey == null) delete process.env.STRIPE_SECRET_KEY;
    else process.env.STRIPE_SECRET_KEY = previousKey;
  }
});

test('paid Viale Tasso 18 check-in can resume from the existing verified payment', async () => {
  const existing = {
    id: 'checkin-tasso',
    portale_token: '22222222-2222-4222-8222-222222222222',
    apartment_id: tassoApartment.id,
    data_checkin: tassoPayload.data_checkin,
    data_checkout: tassoPayload.data_checkout,
    nome: tassoPayload.nome,
    cognome: tassoPayload.cognome,
    email: tassoPayload.email,
    telefono: tassoPayload.telefono,
    numero_persone: 6,
    stato: 'CHECK_IN_COMPLETATO',
    tassa_soggiorno_pagamento: {
      status: 'stripe_paid_verified',
      method: 'stripe_checkout',
      amount: 14.4,
      currency: 'EUR',
      verification: {
        matched: true,
        checked_at: '2026-12-01T15:40:00.000Z',
        expected_amount: 14.4,
        extracted_amount: 14.4,
        provider: 'stripe',
        status: 'paid',
        session_id: 'cs_live_tasso18',
        payment_status: 'paid',
        session_status: 'complete',
        livemode: true,
        amount_total: 14.4,
        currency: 'EUR',
      },
    },
  };
  const supabase = createTassoSupabase({ checkins: [existing] });
  const verified = await submitApi.authorizeDocumentPayment(supabase, tassoPayload, tassoApartment, {
    resolveTaxQuote: async () => {
      throw new Error('existing verified payment must skip a new tax quote');
    },
  });
  assert.strictEqual(verified.ok, true);
  assert.strictEqual(verified.evidence.kind, 'existing_payment');
  assert.strictEqual(verified.requirements.documents_authorized, true);
});

test('stripe payment reuse allows the same stay when the guest email changed', async () => {
  const supabase = createSupabaseMock({
    ospiti_check_in: () => ({
      data: [{
        apartment_id: apartment.id,
        data_checkin: stayPayload.data_checkin,
        data_checkout: stayPayload.data_checkout,
        email: 'fonico.papera9n@icloud.com',
        cognome: 'Cardone',
      }],
      error: null,
    }),
  });
  const errors = await submitApi.validateStripePaymentReuse(supabase, {
    ...stayPayload,
    apartment_id: apartment.id,
    email: 'rcardo.666111@guest.booking.com',
  }, 'cs_live_cardone');
  assert.deepStrictEqual(errors, []);
});

(async () => {
  let passed = 0;
  let failed = 0;
  for (const current of tests) {
    try {
      await current.fn();
      console.log(`[PASS] ${current.name}`);
      passed += 1;
    } catch (error) {
      console.error(`[FAIL] ${current.name}`);
      console.error(error.stack || error.message);
      failed += 1;
    }
  }
  console.log(`\n${passed} passati, ${failed} falliti`);
  process.exit(failed ? 1 : 0);
})();
