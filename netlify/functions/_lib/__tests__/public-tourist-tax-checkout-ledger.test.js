const assert = require('assert');
const {
  findPaidTouristTaxCheckout,
  maskEmailHint,
} = require('../public-tourist-tax-checkout-ledger');

const tests = [];
function test(name, fn) { tests.push({ name, fn }); }

function createLedgerClient(row) {
  return {
    from(table) {
      assert.strictEqual(table, 'public_checkin_payment_sessions');
      const query = {
        select() { return query; },
        eq() { return query; },
        async maybeSingle() { return { data: row, error: null }; },
        update() { return query; },
      };
      return query;
    },
  };
}

const booking = {
  beds24_booking_id: '97040846',
  apartment_id: 'apt-1',
};
const paidRow = {
  booking_id: '97040846',
  apartment_id: 'apt-1',
  check_in: '2026-12-26',
  check_out: '2026-12-28',
  identity_email: 'william.ercolani99@gmail.com',
  amount_cents: 1440,
  currency: 'EUR',
  state: 'paid',
  generation: 1,
  stripe_session_id: 'cs_live_paid',
  request_json: { metadata: { apartment_ref: 'riccione-tasso-18' } },
};
const payload = {
  email: 'william.ercolani99@gmail.com',
  data_checkin: '2026-12-26',
  data_checkout: '2026-12-28',
  tourist_tax_payment: { amount: 14.4, currency: 'EUR' },
};

test('masks a payment email without exposing the full local part', () => {
  assert.strictEqual(maskEmailHint('william.ercolani99@gmail.com'), 'w***9@gmail.com');
  assert.strictEqual(maskEmailHint('a.caselli95@hotmail.it'), 'a***5@hotmail.it');
  assert.strictEqual(maskEmailHint(''), '');
});

test('recovers a paid checkout when the payment email matches', async () => {
  const session = {
    id: 'cs_live_paid',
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
  const result = await findPaidTouristTaxCheckout({
    supabase: createLedgerClient(paidRow),
    booking,
    payload,
    secretKey: 'sk_test',
    retrieveSession: async () => session,
  });
  assert.strictEqual(result.sessionId, 'cs_live_paid');
  assert.strictEqual(result.email, 'william.ercolani99@gmail.com');
});

test('paid re-entry with a different email returns a masked hint and does not authorize', async () => {
  await assert.rejects(
    () => findPaidTouristTaxCheckout({
      supabase: createLedgerClient(paidRow),
      booking,
      payload: { ...payload, email: 'williamilanista@gmail.com' },
      secretKey: 'sk_test',
      retrieveSession: async () => {
        throw new Error('paid mismatch must not retrieve Stripe');
      },
    }),
    (error) => {
      assert.strictEqual(error.statusCode, 409);
      assert.strictEqual(error.code, 'PAYMENT_IDENTITY_CHANGED');
      assert.strictEqual(error.email_hint, 'w***9@gmail.com');
      assert.strictEqual(error.tax_already_paid, true);
      assert.match(error.publicMessage, /w\*\*\*9@gmail\.com/);
      assert.doesNotMatch(error.publicMessage, /william\.ercolani99@gmail\.com/);
      return true;
    }
  );
});

test('does not reveal a payment email when the stay binding does not match', async () => {
  await assert.rejects(
    () => findPaidTouristTaxCheckout({
      supabase: createLedgerClient(paidRow),
      booking,
      payload: { ...payload, data_checkout: '2026-12-29', email: 'stranger@example.com' },
      secretKey: 'sk_test',
      retrieveSession: async () => {
        throw new Error('binding mismatch must fail before Stripe');
      },
    }),
    (error) => {
      assert.strictEqual(error.code, 'PAYMENT_IDENTITY_CHANGED');
      assert.strictEqual(error.email_hint, undefined);
      assert.doesNotMatch(String(error.publicMessage || error.message), /gmail\.com/);
      return true;
    }
  );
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
