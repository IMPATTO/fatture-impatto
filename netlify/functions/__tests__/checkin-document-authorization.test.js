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
