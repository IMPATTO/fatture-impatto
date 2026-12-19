const assert = require('assert');

const {
  buildLocalRowFromSources,
} = require('../beds24-push-calendar').__test__;

const tests = [];

function test(name, fn) {
  tests.push({ name, fn });
}

test('mantiene il min stay richiesto anche se lo snapshot Beds24 torna ancora stantio', () => {
  const row = buildLocalRowFromSources({
    change: {
      apartment_unit_id: 324746,
      min_stay: 1,
    },
    date: '2026-06-27',
    calendarEntry: {
      price: 326,
      minStay: 3,
      closed: false,
    },
    availability: true,
    timestamp: '2026-06-27T10:00:00.000Z',
  });

  assert.equal(row.apartment_unit_id, 324746);
  assert.equal(row.date, '2026-06-27');
  assert.equal(row.min_stay, 1);
  assert.equal(row.price, 326);
});

test('mantiene la disponibilita richiesta anche se il read-back availability e ancora vecchio', () => {
  const row = buildLocalRowFromSources({
    change: {
      apartment_unit_id: 324746,
      closed: false,
    },
    date: '2026-06-28',
    calendarEntry: {
      price: 326,
      minStay: 3,
      closed: true,
    },
    availability: false,
    timestamp: '2026-06-27T10:00:00.000Z',
  });

  assert.equal(row.apartment_unit_id, 324746);
  assert.equal(row.closed, false);
  assert.equal(row.available, true);
  assert.equal(row.raw_payload?.unit_scoped_override?.availability, true);
});

test('mantiene il price richiesto anche se lo snapshot Beds24 torna ancora stantio', () => {
  const row = buildLocalRowFromSources({
    change: {
      apartment_unit_id: 324746,
      price: 150,
    },
    date: '2026-06-29',
    calendarEntry: {
      price: 200,
      minStay: 3,
      closed: false,
    },
    availability: true,
    timestamp: '2026-06-27T10:00:00.000Z',
  });

  assert.equal(row.price, 150);
  assert.equal(row.min_stay, undefined);
});

test('usa lo snapshot per i campi NON presenti nella request', () => {
  const row = buildLocalRowFromSources({
    change: {
      apartment_unit_id: 324746,
      // solo closed — price e min_stay assenti dalla request
      closed: true,
    },
    date: '2026-06-30',
    calendarEntry: {
      price: 99,
      minStay: 2,
      closed: false,
    },
    availability: true,
    timestamp: '2026-06-27T10:00:00.000Z',
  });

  assert.equal(row.price, 99);
  assert.equal(row.min_stay, undefined);
  assert.equal(row.closed, true);
  assert.equal(row.available, false);
});

(async () => {
  let passed = 0;
  let failed = 0;

  for (const currentTest of tests) {
    try {
      await currentTest.fn();
      console.log(`[PASS] ${currentTest.name}`);
      passed += 1;
    } catch (error) {
      console.error(`[FAIL] ${currentTest.name}`);
      console.error(error.stack || error.message);
      failed += 1;
    }
  }

  console.log(`\n${passed} passati, ${failed} falliti`);
  process.exit(failed ? 1 : 0);
})();
