const assert = require('assert');
const fs = require('fs');
const path = require('path');

const source = fs.readFileSync(path.join(__dirname, '../../../js/checkin-payment-gate.js'), 'utf8');

const tests = [];
function test(name, fn) { tests.push({ name, fn }); }

test('does not show the tourist-tax pay card before the server confirms it is unpaid', () => {
  assert.match(source, /taxOutstanding:false/);
  assert.match(source, /var tax=document\.getElementById\('touristTaxCard'\);if\(tax\)tax\.style\.display=gate\.taxOutstanding\?'':'none';/);
});

test('keeps the pay card hidden after a paid 409 identity or review response', () => {
  assert.match(source, /response\.status===409/);
  assert.match(source, /PAYMENT_IDENTITY_CHANGED/);
  assert.match(source, /PREVIOUS_PAYMENT_REVIEW_REQUIRED/);
  assert.match(source, /if\(paidOrReview\)gate\.taxOutstanding=false/);
  assert.match(source, /data\.requirements\?\.tourist_tax_required===true\|\|response\.status===402\)gate\.taxOutstanding=true/);
});

test('shows the masked payment email hint returned by the server', () => {
  assert.match(source, /data\.email_hint/);
  assert.match(source, /Email del pagamento/);
});

test('retries authorization on a standard booking link once stay details are present', () => {
  assert.match(source, /params\.get\('booking_id'\)&&canResumeQuietly/);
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
