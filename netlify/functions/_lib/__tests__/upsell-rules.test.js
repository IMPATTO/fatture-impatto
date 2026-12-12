const assert = require('assert');
const crypto = require('crypto');
const { signUpsellToken, verifyUpsellToken } = require('../upsell-token');
const { verifyStripeWebhookSignature } = require('../upsell-stripe');
const {
  EXCLUDED_UPSELL_PROPERTIES,
  MONTEFELTRO_PROPERTY_ID,
  VILLA_MARGHERITA_PROPERTY_ID,
  addIsoDays,
  assessUpsellBooking,
  beds24FlagText,
  beds24TimePatch,
  buildGuestOfferMessage,
  buildStaffWhatsAppMessage,
  classifyUpsellZone,
  cutoffInstant,
  evaluateSlot,
  guestFacingMessage,
  guestFacingState,
  isEarlySendDay,
  isLateSendDay,
  isOfferOpen,
  romeIsoDate,
} = require('../upsell-rules');

const tests = [];

function test(name, fn) {
  tests.push({ name, fn });
}

function atUtc(iso) {
  return new Date(iso);
}

function booking(overrides = {}) {
  return {
    id: '900',
    propertyId: VILLA_MARGHERITA_PROPERTY_ID,
    roomId: '674172',
    unitId: 2,
    status: 'confirmed',
    roomQty: 1,
    arrival: '2026-07-16',
    departure: '2026-07-18',
    firstName: 'Mario',
    lastName: 'Rossi',
    ...overrides,
  };
}

test('Montefeltro è la zona 1, Villa Margherita e le altre property sono Riviera', () => {
  assert.strictEqual(classifyUpsellZone(MONTEFELTRO_PROPERTY_ID), 'montefeltro');
  assert.strictEqual(classifyUpsellZone(324755), 'montefeltro');
  assert.strictEqual(classifyUpsellZone(VILLA_MARGHERITA_PROPERTY_ID), 'riviera');
  assert.strictEqual(classifyUpsellZone('324751'), 'riviera');
  assert.strictEqual(classifyUpsellZone(''), null);
  assert.strictEqual(classifyUpsellZone('abc'), null);
});

test('Valle d\'Aosta, Verona e Brasile sono esclusi', () => {
  Object.entries(EXCLUDED_UPSELL_PROPERTIES).forEach(([region, ids]) => {
    assert.ok(ids.length > 0, region);
    ids.forEach((id) => {
      assert.strictEqual(classifyUpsellZone(id), null, `${region} ${id}`);
    });
  });
  assert.strictEqual(classifyUpsellZone('324735'), null);
  assert.strictEqual(classifyUpsellZone('329763'), null);
  assert.strictEqual(classifyUpsellZone('371635'), null);
});

test('il cut-off è le 18:00 Europe/Rome del giorno prima, anche intorno all\'ora legale', () => {
  assert.strictEqual(cutoffInstant('2026-01-15').toISOString(), '2026-01-14T17:00:00.000Z');
  assert.strictEqual(cutoffInstant('2026-07-15').toISOString(), '2026-07-14T16:00:00.000Z');
  assert.strictEqual(cutoffInstant('2026-03-29').toISOString(), '2026-03-28T17:00:00.000Z');
  assert.strictEqual(cutoffInstant('2026-03-30').toISOString(), '2026-03-29T16:00:00.000Z');
  assert.strictEqual(cutoffInstant('2026-10-25').toISOString(), '2026-10-24T16:00:00.000Z');
  assert.strictEqual(cutoffInstant('2026-10-26').toISOString(), '2026-10-25T17:00:00.000Z');

  const summerCutoff = cutoffInstant('2026-07-15');
  assert.strictEqual(isOfferOpen(new Date(summerCutoff.getTime() - 1000), '2026-07-15'), true);
  assert.strictEqual(isOfferOpen(summerCutoff, '2026-07-15'), false);
  assert.strictEqual(isOfferOpen(new Date(summerCutoff.getTime() + 1000), '2026-07-15'), false);

  const winterCutoff = cutoffInstant('2026-01-15');
  assert.strictEqual(isOfferOpen(new Date(winterCutoff.getTime() - 1), '2026-01-15'), true);
  assert.strictEqual(isOfferOpen(winterCutoff, '2026-01-15'), false);
});

test('la data di Roma non segue la mezzanotte UTC', () => {
  assert.strictEqual(romeIsoDate(atUtc('2026-01-14T23:30:00.000Z')), '2026-01-15');
  assert.strictEqual(romeIsoDate(atUtc('2026-07-14T21:30:00.000Z')), '2026-07-14');
  assert.strictEqual(romeIsoDate(atUtc('2026-07-14T22:30:00.000Z')), '2026-07-15');
  assert.strictEqual(romeIsoDate(atUtc('2026-03-28T23:30:00.000Z')), '2026-03-29');
});

test('early si propone circa 48 ore prima, late la mattina del giorno prima', () => {
  assert.strictEqual(isEarlySendDay('2026-07-17', '2026-07-15'), true);
  assert.strictEqual(isEarlySendDay('2026-07-16', '2026-07-15'), true);
  assert.strictEqual(isEarlySendDay('2026-07-18', '2026-07-15'), false);
  assert.strictEqual(isLateSendDay('2026-07-16', '2026-07-15'), true);
  assert.strictEqual(isLateSendDay('2026-07-17', '2026-07-15'), false);
  assert.strictEqual(addIsoDays('2026-12-31', 1), '2027-01-01');
});

test('early e late sulla stessa unità e data si escludono, il primo che paga tiene lo slot', () => {
  const latePaid = [{
    zone: 'riviera',
    targetDate: '2026-07-16',
    roomId: '10',
    unitId: '2',
    bookingId: '1',
    offerType: 'late',
    status: 'paid',
  }];
  const early = evaluateSlot({
    zone: 'riviera',
    targetDate: '2026-07-16',
    roomId: '10',
    unitId: '2',
    bookingId: '2',
    offerType: 'early',
    now: atUtc('2026-07-14T10:00:00.000Z'),
    reservations: latePaid,
  });
  assert.strictEqual(early.ok, false);
  assert.strictEqual(early.code, 'unit_collision');

  const otherUnit = evaluateSlot({
    zone: 'riviera',
    targetDate: '2026-07-16',
    roomId: '10',
    unitId: '3',
    bookingId: '3',
    offerType: 'early',
    now: atUtc('2026-07-14T10:00:00.000Z'),
    reservations: latePaid,
  });
  assert.strictEqual(otherUnit.ok, true);
  assert.strictEqual(otherUnit.code, 'available');
});

test('un hold scaduto non blocca l\'altra prenotazione', () => {
  const result = evaluateSlot({
    zone: 'montefeltro',
    targetDate: '2026-08-02',
    roomId: '20',
    unitId: '1',
    bookingId: '8',
    offerType: 'early',
    now: atUtc('2026-08-01T12:00:00.000Z'),
    reservations: [{
      zone: 'montefeltro',
      targetDate: '2026-08-02',
      roomId: '20',
      unitId: '1',
      bookingId: '7',
      offerType: 'late',
      status: 'pending',
      holdExpiresAt: '2026-08-01T11:00:00.000Z',
    }],
  });
  assert.strictEqual(result.code, 'available');
});

test('il tetto è 2 upsell pagati o in hold per zona e per data', () => {
  const now = atUtc('2026-07-14T08:00:00.000Z');
  const reservations = [
    { zone: 'riviera', targetDate: '2026-07-16', roomId: '1', unitId: '1', bookingId: 'a', offerType: 'early', status: 'paid' },
    { zone: 'riviera', targetDate: '2026-07-16', roomId: '1', unitId: '2', bookingId: 'b', offerType: 'late', status: 'pending', holdExpiresAt: '2026-07-14T09:00:00.000Z' },
    { zone: 'montefeltro', targetDate: '2026-07-16', roomId: '9', unitId: '1', bookingId: 'c', offerType: 'early', status: 'paid' },
    { zone: 'montefeltro', targetDate: '2026-07-16', roomId: '9', unitId: '2', bookingId: 'd', offerType: 'early', status: 'paid' },
  ];
  const thirdRiviera = evaluateSlot({
    zone: 'riviera',
    targetDate: '2026-07-16',
    roomId: '1',
    unitId: '4',
    bookingId: 'e',
    offerType: 'early',
    now,
    reservations,
  });
  assert.strictEqual(thirdRiviera.code, 'zone_cap');

  const montefeltroStillOpen = evaluateSlot({
    zone: 'montefeltro',
    targetDate: '2026-07-16',
    roomId: '9',
    unitId: '3',
    bookingId: 'f',
    offerType: 'late',
    now,
    reservations: reservations.slice(0, 3),
  });
  assert.strictEqual(montefeltroStillOpen.code, 'available');

  const ownHold = evaluateSlot({
    zone: 'riviera',
    targetDate: '2026-07-16',
    roomId: '1',
    unitId: '2',
    bookingId: 'b',
    offerType: 'late',
    now,
    reservations,
  });
  assert.strictEqual(ownHold.code, 'hold_exists');
});

test('dopo le 18:00 l\'offerta è chiusa e le zone escluse non passano', () => {
  const closed = assessUpsellBooking({
    booking: booking(),
    offerType: 'early',
    now: cutoffInstant('2026-07-16'),
    romeToday: '2026-07-15',
    reservations: [],
    ignoreWindow: true,
  });
  assert.strictEqual(closed.code, 'cutoff');
  assert.strictEqual(guestFacingState({ ownStatus: '', availabilityCode: closed.code }), 'cutoff');
  assert.strictEqual(guestFacingMessage('cutoff'), 'Tempo scaduto');
  assert.strictEqual(guestFacingMessage('sold_out'), 'Posti esauriti per questa data');

  const excluded = assessUpsellBooking({
    booking: booking({ propertyId: '324726' }),
    offerType: 'late',
    now: atUtc('2026-07-15T08:00:00.000Z'),
    romeToday: '2026-07-15',
    reservations: [],
  });
  assert.strictEqual(excluded.code, 'zone_excluded');

  const unassigned = assessUpsellBooking({
    booking: booking({ unitId: 0 }),
    offerType: 'early',
    now: atUtc('2026-07-15T08:00:00.000Z'),
    romeToday: '2026-07-15',
    reservations: [],
    ignoreWindow: true,
  });
  assert.strictEqual(unassigned.code, 'unit_unassigned');
});

test('un pagamento già registrato resta confermato anche dopo il cut-off', () => {
  assert.strictEqual(guestFacingState({ ownStatus: 'paid', availabilityCode: 'cutoff' }), 'paid');
  assert.strictEqual(guestFacingState({ ownStatus: '', availabilityCode: 'unit_collision' }), 'sold_out');
  assert.strictEqual(guestFacingState({ ownStatus: '', availabilityCode: 'zone_cap' }), 'sold_out');
});

test('flag, orario e messaggi usano i testi operativi', () => {
  assert.strictEqual(beds24FlagText('early'), 'IMPORTANTE: EARLY CHECK-IN 13:00');
  assert.strictEqual(beds24FlagText('late'), 'IMPORTANTE: LATE CHECK-OUT 12:00');
  assert.deepStrictEqual(beds24TimePatch('early'), { arrivalTime: '13:00' });
  assert.deepStrictEqual(beds24TimePatch('late'), { departureTime: '12:00' });

  const guest = buildGuestOfferMessage({
    firstName: 'Ada',
    offerType: 'early',
    targetDate: '2026-07-16',
    offerUrl: 'https://example.test/upsell.html?t=abc',
  });
  assert.ok(guest.includes('13:00'));
  assert.ok(guest.includes('€25'));
  assert.ok(guest.includes('https://example.test/upsell.html?t=abc'));

  const alert = buildStaffWhatsAppMessage({
    offerType: 'late',
    propertyName: 'Pesaro - Residence Montefeltro',
    roomName: '20 · Stanza',
    targetDate: '2026-08-02',
    guestName: 'Ada Lovelace',
    bookingId: '445566',
  });
  assert.ok(alert.startsWith('IMPORTANTE:'));
  assert.ok(alert.includes('Late Check-out 12:00'));
  assert.ok(alert.includes('Pesaro - Residence Montefeltro'));
  assert.ok(alert.includes('20 · Stanza'));
  assert.ok(alert.includes('Ada Lovelace'));
  assert.ok(alert.includes('445566'));
  assert.ok(!/mail|email/i.test(alert));
});

test('il token dell\'offerta è firmato e non si può alterare', () => {
  const secret = 'test-secret';
  const token = signUpsellToken({ bookingId: '445566', offerType: 'early', secret });
  assert.deepStrictEqual(verifyUpsellToken(token, secret), { bookingId: '445566', offerType: 'early' });
  assert.strictEqual(verifyUpsellToken(token, 'altro-secret'), null);
  const [body, signature] = token.split('.');
  assert.strictEqual(verifyUpsellToken(`${body}.${signature.slice(0, -1)}a`, secret), null);
  assert.strictEqual(verifyUpsellToken('non-un-token', secret), null);
});

test('la firma del webhook Stripe accetta solo il payload originale', () => {
  const secret = 'whsec_test';
  const payload = JSON.stringify({ id: 'evt_1', type: 'checkout.session.completed' });
  const timestamp = Math.floor(Date.now() / 1000);
  const signature = crypto.createHmac('sha256', secret).update(`${timestamp}.${payload}`).digest('hex');
  const header = `t=${timestamp},v1=${signature}`;
  assert.strictEqual(verifyStripeWebhookSignature(payload, header, secret), true);
  assert.strictEqual(verifyStripeWebhookSignature(`${payload} `, header, secret), false);
  assert.strictEqual(verifyStripeWebhookSignature(payload, `t=${timestamp},v1=00`, secret), false);
  assert.strictEqual(verifyStripeWebhookSignature(payload, `t=${timestamp - 3600},v1=${signature}`, secret), false);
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
