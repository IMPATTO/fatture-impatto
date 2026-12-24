'use strict';

const assert = require('assert');
const { reviewedMunicipalTaxFallback, resolvePublicTouristTaxQuote } = require('../public-tourist-tax-quote');
const { hostCollectsTouristTaxOnAirbnb, resolveReviewedPropertyId } = require('../host-collected-tourist-tax-properties');

const tests = [];
function test(name, fn) { tests.push({ name, fn }); }

const TORGNON_APARTMENT_ID = '8de0a4e2-61ca-4b08-836d-342311b4ac60';
const TASSO_APARTMENT_ID = 'e770df54-a9f2-4299-b710-c335bc05e833';

function stay(overrides) {
  return {
    numAdult: 2,
    numChild: 0,
    ...overrides,
  };
}

test('maps Torgnon and Viale Tasso apartment IDs to the reviewed Beds24 properties', () => {
  assert.strictEqual(resolveReviewedPropertyId(TORGNON_APARTMENT_ID, {}), '374244');
  assert.strictEqual(resolveReviewedPropertyId(TASSO_APARTMENT_ID, {}), '369126');
  assert.strictEqual(hostCollectsTouristTaxOnAirbnb('374244'), true);
  assert.strictEqual(hostCollectsTouristTaxOnAirbnb('369126'), true);
});

test('Torgnon high season charges EUR 1.00 per person per night', () => {
  const quote = reviewedMunicipalTaxFallback(TORGNON_APARTMENT_ID, stay({
    propertyId: '374244',
    arrival: '2026-12-29',
    departure: '2027-01-01',
  }));
  assert.ok(quote);
  assert.strictEqual(quote.amount, 6);
  assert.strictEqual(quote.source, 'reviewed_torgnon_municipal_rate_2026');
});

test('Torgnon low season charges EUR 0.50 from 1 May to 15 June and from 1 October to 30 November', () => {
  const may = reviewedMunicipalTaxFallback('apt-torgnon', stay({
    propertyId: '374244',
    arrival: '2026-05-10',
    departure: '2026-05-12',
  }));
  const october = reviewedMunicipalTaxFallback('apt-torgnon', stay({
    propertyId: '374244',
    arrival: '2026-10-01',
    departure: '2026-10-03',
  }));
  assert.strictEqual(may.amount, 2);
  assert.strictEqual(october.amount, 2);
});

test('Torgnon stay across the 15 June shoulder uses both seasonal rates', () => {
  const quote = reviewedMunicipalTaxFallback('apt-torgnon', stay({
    propertyId: '374244',
    arrival: '2026-06-15',
    departure: '2026-06-17',
    numAdult: 1,
  }));
  // 15 June is low season (0.50); 16 June is high season (1.00).
  assert.strictEqual(quote.amount, 1.5);
});

test('Torgnon exempts children under 15 when ages are known and caps the stay at seven nights', () => {
  const withChild = reviewedMunicipalTaxFallback('apt-torgnon', stay({
    propertyId: '374244',
    arrival: '2026-12-29',
    departure: '2027-01-01',
    numAdult: 2,
    numChild: 1,
    childrenAges: [10],
  }));
  const longStay = reviewedMunicipalTaxFallback('apt-torgnon', stay({
    propertyId: '374244',
    arrival: '2026-12-20',
    departure: '2026-12-30',
    numAdult: 1,
  }));
  assert.strictEqual(withChild.amount, 6);
  assert.strictEqual(longStay.amount, 7);
});

test('Antey-Saint-Andre keeps the same EUR 1.00 / 0.50 seasonal pattern as Torgnon', () => {
  const high = reviewedMunicipalTaxFallback('apt-antey', stay({
    propertyId: '336124',
    arrival: '2026-12-29',
    departure: '2027-01-01',
  }));
  const low = reviewedMunicipalTaxFallback('apt-antey', stay({
    propertyId: '360340',
    arrival: '2026-05-10',
    departure: '2026-05-12',
  }));
  assert.strictEqual(high.amount, 6);
  assert.strictEqual(low.amount, 2);
});

test('Viale Tasso 18 uses the Riccione locazioni brevi rate of EUR 1.20', () => {
  const quote = reviewedMunicipalTaxFallback(TASSO_APARTMENT_ID, stay({
    propertyId: '369126',
    arrival: '2026-12-26',
    departure: '2026-12-28',
    numAdult: 6,
  }));
  assert.ok(quote);
  assert.strictEqual(quote.amount, 14.4);
  assert.strictEqual(quote.source, 'reviewed_riccione_locazioni_brevi_2026');
});

test('Viale Tasso 18 matches the other EUR 1.20 Riccione properties and stays below Dante 7', () => {
  const tasso = reviewedMunicipalTaxFallback('apt-tasso', stay({
    propertyId: '369126',
    arrival: '2026-12-26',
    departure: '2026-12-28',
    numAdult: 6,
  }));
  const panzini = reviewedMunicipalTaxFallback('apt-panzini', stay({
    propertyId: '324653',
    arrival: '2026-12-26',
    departure: '2026-12-28',
    numAdult: 6,
  }));
  const dante = reviewedMunicipalTaxFallback('apt-dante', stay({
    propertyId: '357429',
    arrival: '2026-12-26',
    departure: '2026-12-28',
    numAdult: 6,
  }));
  assert.strictEqual(tasso.amount, panzini.amount);
  assert.strictEqual(dante.amount, 24);
});

function createQuoteSupabase(booking) {
  return {
    from(table) {
      const query = {
        select() { return query; },
        eq() { return query; },
        limit() { return query; },
        then(resolve, reject) {
          const data = table === 'bookings' ? [booking] : [];
          Promise.resolve({ data, error: null }).then(resolve, reject);
        },
      };
      return query;
    },
  };
}

function airbnbLiveBooking(overrides) {
  return {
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
    ...overrides,
  };
}

test('Airbnb quote for Viale Tasso 18 uses the municipal fallback when Beds24 has no tax line', async () => {
  const live = airbnbLiveBooking();
  const booking = {
    beds24_booking_id: '97040846',
    beds24_property_id: '369126',
    beds24_room_id: '759929',
    apartment_id: TASSO_APARTMENT_ID,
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
  const quote = await resolvePublicTouristTaxQuote(createQuoteSupabase(booking), {
    apartmentId: TASSO_APARTMENT_ID,
    payload: {
      booking_id: '97040846',
      nome: 'William',
      cognome: 'Ercolani',
      email: 'william.ercolani99@gmail.com',
      telefono: '+393714532646',
      data_checkin: '2026-12-26',
      data_checkout: '2026-12-28',
    },
    rawKey: 'beds24-test-key',
    fetchImpl: async () => ({
      ok: true,
      json: async () => ({ success: true, data: [live], pages: { nextPageExists: false } }),
    }),
  });
  assert.strictEqual(quote.amount, 14.4);
  assert.strictEqual(quote.taxCollectedByPlatform, false);
  assert.strictEqual(quote.source, 'reviewed_riccione_locazioni_brevi_2026');
  assert.strictEqual(quote.booking.beds24_booking_id, '97040846');
});

test('Airbnb quote for Torgnon uses the high-season municipal fallback', async () => {
  const live = airbnbLiveBooking({
    id: '97791412',
    propertyId: '374244',
    roomId: '770378',
    arrival: '2026-12-29',
    departure: '2027-01-01',
    firstName: 'Arnaud',
    lastName: 'Ledergerber',
    email: 'arnaud.ledergerber@gmail.com',
    numAdult: 2,
  });
  const booking = {
    beds24_booking_id: '97791412',
    beds24_property_id: '374244',
    beds24_room_id: '770378',
    apartment_id: TORGNON_APARTMENT_ID,
    check_in: '2026-12-29',
    check_out: '2027-01-01',
    channel: 'airbnb',
    channel_normalized: 'airbnb',
    guest_first_name: 'Arnaud',
    guest_last_name: 'Ledergerber',
    guest_email: 'arnaud.ledergerber@gmail.com',
    guest_phone: '0750803442',
    status: 'confirmed',
    num_adults: 2,
    num_children: 0,
  };
  const quote = await resolvePublicTouristTaxQuote(createQuoteSupabase(booking), {
    apartmentId: TORGNON_APARTMENT_ID,
    payload: {
      booking_id: '97791412',
      nome: 'Arnaud',
      cognome: 'Ledergerber',
      email: 'arnaud.ledergerber@gmail.com',
      telefono: '0750803442',
      data_checkin: '2026-12-29',
      data_checkout: '2027-01-01',
    },
    rawKey: 'beds24-test-key',
    fetchImpl: async () => ({
      ok: true,
      json: async () => ({ success: true, data: [live], pages: { nextPageExists: false } }),
    }),
  });
  assert.strictEqual(quote.amount, 6);
  assert.strictEqual(quote.source, 'reviewed_torgnon_municipal_rate_2026');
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
