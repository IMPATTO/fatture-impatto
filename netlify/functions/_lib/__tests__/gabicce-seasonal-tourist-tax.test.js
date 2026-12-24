const assert = require('assert');
const {
  gabicceTaxableNights,
  isSeasonalTouristTaxProperty,
  touristTaxNotDue,
} = require('../host-collected-tourist-tax-properties');
const { reviewedMunicipalTaxFallback } = require('../public-tourist-tax-quote');

const tests = [];
function test(name, fn) { tests.push({ name, fn }); }

const BELLAVISTA_PROPERTIES = [
  { id: '375781', label: 'Via Bellavista 5 Piano Primo' },
  { id: '375782', label: 'Via Bellavista 5 Piano Rialzato' },
];

function decemberStay(propertyId) {
  return {
    propertyId,
    arrival: '2026-12-20',
    departure: '2026-12-24',
    numAdult: 2,
    numChild: 0,
  };
}

test('includes the Via Bellavista 5 properties in the Gabicce Mare seasonal rule', () => {
  assert.strictEqual(isSeasonalTouristTaxProperty('329766'), true);
  assert.strictEqual(isSeasonalTouristTaxProperty('329762'), true);
  for (const property of BELLAVISTA_PROPERTIES) {
    assert.strictEqual(isSeasonalTouristTaxProperty(property.id), true, property.label);
  }
});

test('December stays at Via Bellavista 5 have no taxable nights', () => {
  assert.strictEqual(gabicceTaxableNights('2026-12-20', '2026-12-24'), 0);
  for (const property of BELLAVISTA_PROPERTIES) {
    assert.strictEqual(
      touristTaxNotDue(property.id, '2026-12-20', '2026-12-24'),
      true,
      property.label
    );
  }
});

test('December returns 0 EUR for both Via Bellavista 5 property IDs', () => {
  for (const property of BELLAVISTA_PROPERTIES) {
    const quote = reviewedMunicipalTaxFallback('apt-bellavista', decemberStay(property.id));
    assert.ok(quote, property.label);
    assert.strictEqual(quote.amount, 0, property.label);
    assert.strictEqual(quote.currency, 'EUR', property.label);
    assert.strictEqual(quote.explicitZero, true, property.label);
  }
});

test('summer stays at Via Bellavista 5 still charge the municipal rate', () => {
  for (const property of BELLAVISTA_PROPERTIES) {
    const quote = reviewedMunicipalTaxFallback('apt-bellavista', {
      propertyId: property.id,
      arrival: '2026-07-10',
      departure: '2026-07-13',
      numAdult: 2,
      numChild: 0,
    });
    assert.ok(quote, property.label);
    assert.strictEqual(quote.amount, 7.2, property.label);
    assert.strictEqual(quote.explicitZero, false, property.label);
  }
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
