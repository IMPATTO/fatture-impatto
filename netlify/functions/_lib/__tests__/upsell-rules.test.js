const assert = require('assert');
const crypto = require('crypto');
const {
  formatBeds24DeliveryError,
  paidUpsellAttempts,
  paidUpsellInvoiceBody,
  postSucceeded,
} = require('../upsell-beds24');
const { bookingLinksAllowed } = require('../upsell-http');
const {
  SUPPORTED_LANGS,
  appendOfferLang,
  detectGuestLanguage,
  readRequestLang,
  resolveGuestLanguage,
  stripeCheckoutLocale,
  upsellProductName,
} = require('../upsell-i18n');
const { signUpsellToken, verifyUpsellToken } = require('../upsell-token');
const {
  UPSELL_METADATA_KIND,
  createUpsellCheckoutSession,
  evaluateUpsellCheckoutSession,
  isUpsellStripeSession,
  verifyStripeWebhookSignature,
} = require('../upsell-stripe');
const {
  EXCLUDED_UPSELL_PROPERTIES,
  MONTEFELTRO_PROPERTY_ID,
  VILLA_MARGHERITA_PROPERTY_ID,
  addIsoDays,
  assessUpsellBooking,
  beds24FlagText,
  beds24TimePatch,
  buildGuestOfferEmailSubject,
  buildGuestOfferMessage,
  hasSameDayTurnover,
  isBookingComChannel,
  isDirectChannel,
  isUpsellOptedOut,
  buildStaffWhatsAppMessage,
  classifyUpsellZone,
  cutoffInstant,
  evaluateSlot,
  flagAlreadyApplied,
  guestFacingMessage,
  guestFacingState,
  isEarlySendDay,
  isLateSendDay,
  isOfferOpen,
  romeIsoDate,
  timeAlreadyApplied,
} = require('../upsell-rules');
const { isRealGuestEmail } = require('../upsell-email');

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
  assert.deepStrictEqual(beds24TimePatch('late'), {});

  const guest = buildGuestOfferMessage({
    firstName: 'Ada',
    offerType: 'early',
    targetDate: '2026-07-16',
    offerUrl: 'https://example.test/upsell.html?t=abc',
  });
  assert.ok(guest.startsWith('Ciao Ada,'));
  assert.ok(guest.includes('13:00'));
  assert.ok(guest.includes('€25'));
  assert.ok(guest.includes('https://example.test/upsell.html?t=abc&lang=it'));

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

test('la lingua ospite esce da lang, country e country2, altrimenti è inglese', () => {
  const cases = [
    [{ lang: 'it' }, 'it', 'booking'],
    [{ lang: 'IT' }, 'it', 'booking'],
    [{ lang: 'it-IT' }, 'it', 'booking'],
    [{ lang: 'italiano' }, 'it', 'booking'],
    [{ country: 'IT' }, 'it', 'booking'],
    [{ country: 'Italy' }, 'it', 'booking'],
    [{ country: 'Italia' }, 'it', 'booking'],
    [{ country2: 'SM' }, 'it', 'booking'],
    [{ country: 'VA' }, 'it', 'booking'],
    [{ lang: 'de' }, 'de', 'booking'],
    [{ lang: 'de-AT' }, 'de', 'booking'],
    [{ lang: 'deutsch' }, 'de', 'booking'],
    [{ country: 'DE' }, 'de', 'booking'],
    [{ country: 'AT' }, 'de', 'booking'],
    [{ country2: 'LI' }, 'de', 'booking'],
    [{ country: 'Germany' }, 'de', 'booking'],
    [{ country: 'Austria' }, 'de', 'booking'],
    [{ lang: 'fr' }, 'fr', 'booking'],
    [{ lang: 'fr-FR' }, 'fr', 'booking'],
    [{ lang: 'français' }, 'fr', 'booking'],
    [{ country: 'FR' }, 'fr', 'booking'],
    [{ country: 'MC' }, 'fr', 'booking'],
    [{ country: 'LU' }, 'fr', 'booking'],
    [{ country: 'France' }, 'fr', 'booking'],
    [{ lang: 'es' }, 'es', 'booking'],
    [{ lang: 'es-MX' }, 'es', 'booking'],
    [{ lang: 'español' }, 'es', 'booking'],
    [{ country: 'ES' }, 'es', 'booking'],
    [{ country: 'MX' }, 'es', 'booking'],
    [{ country: 'AR' }, 'es', 'booking'],
    [{ country: 'CO' }, 'es', 'booking'],
    [{ country: 'CL' }, 'es', 'booking'],
    [{ country: 'PE' }, 'es', 'booking'],
    [{ country: 'Spain' }, 'es', 'booking'],
    [{ country: 'España' }, 'es', 'booking'],
    [{ country: 'Espana' }, 'es', 'booking'],
    [{ lang: 'en', country: 'IT' }, 'en', 'booking'],
    [{ lang: 'en-GB' }, 'en', 'booking'],
    [{ lang: 'nl', country: 'DE' }, 'de', 'booking'],
    [{ lang: 'pt', country: 'ES' }, 'es', 'booking'],
    [{ country: 'US' }, 'en', 'default'],
    [{ lang: 'nl', country: 'NL' }, 'en', 'default'],
    [{ country: 'United States', country2: 'IT' }, 'it', 'booking'],
    [{}, 'en', 'default'],
  ];
  cases.forEach(([booking, lang, source]) => {
    assert.deepStrictEqual(detectGuestLanguage(booking), { lang, source }, JSON.stringify(booking));
  });

  assert.deepStrictEqual(
    resolveGuestLanguage({ booking: { country: 'IT' }, override: 'de' }),
    { lang: 'de', source: 'override' },
  );
  assert.deepStrictEqual(
    resolveGuestLanguage({ booking: { country: 'IT' }, override: 'de-AT' }),
    { lang: 'de', source: 'override' },
  );
  assert.deepStrictEqual(
    resolveGuestLanguage({ booking: { country: 'IT' }, override: 'xx' }),
    { lang: 'it', source: 'booking' },
  );
  assert.strictEqual(readRequestLang({ queryStringParameters: { lang: 'fr' } }, {}), 'fr');
  assert.strictEqual(readRequestLang({ queryStringParameters: {} }, { lang: 'es' }), 'es');
  assert.strictEqual(readRequestLang({ queryStringParameters: { lang: 'nope' } }, { lang: 'es' }), '');
  assert.deepStrictEqual(SUPPORTED_LANGS, ['it', 'en', 'de', 'fr', 'es']);
});

test('il messaggio ospite è tradotto e il link tiene il token con &lang=', () => {
  const token = 'aaa.bbb-ccc_ddd';
  const offerUrl = `https://example.test/upsell.html?t=${token}`;
  const markers = {
    it: ['Ciao Ada,', '16 luglio 2026', '15 luglio 2026', 'appartamento'],
    en: ['Hello Ada,', '16 July 2026', '15 July 2026', 'apartment'],
    de: ['Hallo Ada,', '16. Juli 2026', '15. Juli 2026', 'Wohnung'],
    fr: ['Bonjour Ada,', '16 juillet 2026', '15 juillet 2026', 'appartement'],
    es: ['Hola Ada,', '16 de julio de 2026', '15 de julio de 2026', 'apartamento'],
  };
  const greetings = ['Ciao ', 'Hello ', 'Hallo ', 'Bonjour ', 'Hola '];
  SUPPORTED_LANGS.forEach((lang) => {
    ['early', 'late'].forEach((offerType) => {
      const message = buildGuestOfferMessage({
        firstName: 'Ada',
        offerType,
        targetDate: '2026-07-16',
        offerUrl,
        lang,
      });
      markers[lang].forEach((piece) => assert.ok(message.includes(piece), `${lang} ${piece}`));
      assert.ok(message.includes('€25'));
      assert.ok(message.includes('18:00'));
      assert.ok(message.includes(offerType === 'late' ? '12:00' : '13:00'));
      assert.ok(message.includes(offerType === 'late' ? '10:00' : '15:00'));
      assert.ok(message.includes(`${offerUrl}&lang=${lang}`));
      assert.ok(message.endsWith('Il Lupo Affitta'));
      greetings.forEach((greeting) => {
        if (!markers[lang][0].startsWith(greeting)) assert.ok(!message.includes(greeting));
      });
    });
  });

  const retargeted = appendOfferLang(`${offerUrl}&lang=it#piano`, 'es');
  assert.strictEqual(retargeted, `${offerUrl}&lang=es#piano`);
  assert.strictEqual(appendOfferLang(retargeted, 'es'), retargeted);

  const lateDe = buildGuestOfferMessage({
    firstName: '',
    offerType: 'late',
    targetDate: '2026-08-02',
    offerUrl,
    lang: 'de',
  });
  assert.ok(lateDe.startsWith('Hallo Gast,'));
  assert.ok(lateDe.includes('2. August 2026'));
  assert.ok(lateDe.includes('1. August 2026'));
});

test('i messaggi verso l\'ospite esistono in tutte e cinque le lingue', () => {
  assert.strictEqual(guestFacingMessage('cutoff'), 'Tempo scaduto');
  assert.strictEqual(guestFacingMessage('sold_out'), 'Posti esauriti per questa data');
  assert.strictEqual(guestFacingMessage('paid', 'early', 'it'), 'Pagamento ricevuto. Early Check-in delle 13:00 è confermato.');
  assert.strictEqual(guestFacingMessage('paid', 'late', 'it'), 'Pagamento ricevuto. Late Check-out delle 12:00 è confermato.');
  assert.strictEqual(guestFacingMessage('paid_conflict', 'early', 'it'), 'Pagamento ricevuto, ma il posto non è più disponibile. Ti contattiamo noi.');
  assert.strictEqual(guestFacingMessage('invalid', '', 'it'), 'Questo link non è valido.');

  const keys = ['sold_out', 'cutoff', 'invalid', 'unavailable', 'paid_conflict', 'availability_failed', 'payment_open_failed', 'payment_confirm_failed', 'session_missing', 'amount_mismatch'];
  const seen = {};
  SUPPORTED_LANGS.forEach((lang) => {
    keys.forEach((key) => {
      const message = guestFacingMessage(key, 'early', lang);
      assert.ok(message && message.length > 8, `${lang} ${key}`);
      seen[key] = seen[key] || new Set();
      seen[key].add(message);
    });
    assert.ok(guestFacingMessage('paid', 'early', lang).includes('13:00'));
    assert.ok(guestFacingMessage('paid', 'late', lang).includes('12:00'));
  });
  keys.forEach((key) => assert.strictEqual(seen[key].size, 5, key));

  const alert = buildStaffWhatsAppMessage({
    offerType: 'late',
    propertyName: 'Pesaro',
    roomName: '20',
    targetDate: '2026-08-02',
    guestName: 'Ada',
    bookingId: '1',
  });
  assert.ok(alert.startsWith('IMPORTANTE:'));
  assert.ok(alert.includes('2 agosto 2026'));
  assert.ok(!alert.includes('Zahlung'));
  assert.strictEqual(beds24FlagText('late'), 'IMPORTANTE: LATE CHECK-OUT 12:00');
});

test('Beds24 v2 non manda departureTime e non riscrive il late già segnato', () => {
  const lateBooking = {
    id: 44,
    notes: 'nota',
    departureTime: '10:00',
    flagText: 'IMPORTANTE: LATE CHECK-OUT 12:00',
    flagColor: 'ff0000',
  };
  assert.strictEqual(timeAlreadyApplied(lateBooking, 'late'), true);
  assert.strictEqual(timeAlreadyApplied({ departureTime: '12:00' }, 'late'), true);
  assert.strictEqual(timeAlreadyApplied({ departureTime: '' }, 'late'), true);
  assert.strictEqual(flagAlreadyApplied(lateBooking, 'late'), true);
  assert.strictEqual(timeAlreadyApplied({ arrivalTime: '15:00' }, 'early'), false);
  assert.strictEqual(timeAlreadyApplied({ arrivalTime: '13:00' }, 'early'), true);

  const attempts = paidUpsellAttempts({ id: '44', notes: '' }, 'late');
  assert.strictEqual(attempts.length, 3);
  attempts.forEach((attempt) => {
    assert.strictEqual(Object.prototype.hasOwnProperty.call(attempt.body, 'departureTime'), false);
    assert.strictEqual(attempt.body.flagColor, 'ff0000');
    assert.strictEqual(attempt.body.flagText, 'IMPORTANTE: LATE CHECK-OUT 12:00');
  });
  assert.ok(attempts[0].body.notes.includes('IMPORTANTE: LATE CHECK-OUT 12:00 — pagato 25.00 EUR'));

  const early = paidUpsellAttempts({ id: 7, notes: '' }, 'early');
  assert.strictEqual(early[0].body.arrivalTime, '13:00');
  assert.strictEqual(Object.prototype.hasOwnProperty.call(early[0].body, 'departureTime'), false);

  const invoice = paidUpsellInvoiceBody({ id: 44 }, 'late');
  assert.strictEqual(invoice.invoiceItems[0].description, 'IMPORTANTE: LATE CHECK-OUT 12:00');
  assert.strictEqual(invoice.invoiceItems[0].amount, 25);
  assert.strictEqual(Object.prototype.hasOwnProperty.call(invoice, 'departureTime'), false);
});

test('Stripe Checkout usa locale e nomi prodotto della lingua ospite', async () => {
  const originalFetch = global.fetch;
  const lateNames = {
    it: 'Late check-out ore 12:00',
    en: 'Late check-out at 12:00',
    de: 'Late Check-out um 12:00 Uhr',
    fr: 'Late check-out à 12:00',
    es: 'Late check-out a las 12:00',
  };
  try {
    for (const lang of SUPPORTED_LANGS) {
      let body = '';
      global.fetch = async (_url, options) => {
        body = options.body;
        return {
          ok: true,
          text: async () => JSON.stringify({
            id: `cs_test_${lang}`,
            url: `https://checkout.stripe.com/pay/${lang}`,
          }),
        };
      };
      const productName = upsellProductName('early', lang);
      const session = await createUpsellCheckoutSession({
        secretKey: 'sk_test',
        successUrl: 'https://example.test/upsell.html?stripe_checkout=success',
        cancelUrl: 'https://example.test/upsell.html?stripe_checkout=cancelled',
        bookingId: '9',
        offerType: 'early',
        productName,
        productDescription: `Villa · ${lang}`,
        locale: stripeCheckoutLocale(lang),
      });
      const params = new URLSearchParams(body);
      assert.strictEqual(session.id, `cs_test_${lang}`);
      assert.strictEqual(params.get('locale'), lang);
      assert.strictEqual(params.get('line_items[0][price_data][product_data][name]'), productName);
      assert.strictEqual(params.get('line_items[0][price_data][product_data][description]'), `Villa · ${lang}`);
      assert.strictEqual(upsellProductName('late', lang), lateNames[lang]);
    }
  } finally {
    global.fetch = originalFetch;
  }

  assert.strictEqual(upsellProductName('early', 'it'), 'Early check-in ore 13:00');
  assert.strictEqual(stripeCheckoutLocale(''), 'it');
  assert.strictEqual(stripeCheckoutLocale('de-DE'), 'de');

  const italian = evaluateUpsellCheckoutSession({
    metadata: { kind: 'other' },
    currency: 'eur',
    amount_total: 2500,
    payment_status: 'paid',
    status: 'complete',
  }, { bookingId: '1', offerType: 'early' });
  assert.strictEqual(italian.message, 'Pagamento non associato a questo servizio.');

  const german = evaluateUpsellCheckoutSession({
    metadata: { kind: 'other' },
    currency: 'eur',
    amount_total: 2500,
    payment_status: 'paid',
    status: 'complete',
  }, { bookingId: '1', offerType: 'late' }, 'de');
  assert.strictEqual(german.message, guestFacingMessage('unexpected_session', 'late', 'de'));
  assert.ok(german.message.includes('Zahlung'));
});

test('send-upsell-offers-run è il wrapper HTTP non schedulato', () => {
  const fs = require('fs');
  const path = require('path');
  const wrapper = fs.readFileSync(path.join(__dirname, '../../send-upsell-offers-run.js'), 'utf8');
  const scheduled = fs.readFileSync(path.join(__dirname, '../../send-upsell-offers.js'), 'utf8');
  const toml = fs.readFileSync(path.join(__dirname, '../../../../netlify.toml'), 'utf8');
  assert.ok(wrapper.includes("require('./send-upsell-offers')"));
  assert.ok(wrapper.includes('exports.handler'));
  assert.ok(wrapper.includes('x-internal-key'));
  assert.ok(!/schedule\s*:/.test(wrapper));
  assert.ok(!/exports\.config/.test(wrapper));
  assert.ok(scheduled.includes('internalAuthorized'));
  assert.ok(/exports\.config\s*=/.test(scheduled));
  assert.ok(scheduled.includes('schedule: SCHEDULE'));
  assert.ok(scheduled.includes("const SCHEDULE = '0 6 * * *'"));
  assert.ok(toml.includes('[functions."send-upsell-offers"]'));
  assert.ok(/\[functions\."send-upsell-offers"\][\s\S]*schedule\s*=\s*"0 6 \* \* \*"/.test(toml));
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

test('Booking.com senza link: zero URL, prezzo €25 in prima riga e stile Borzacchiello in 5 lingue', () => {
  const offerUrl = 'https://upsell.illupoaffitta.com/upsell.html?t=abc.def';
  const forbiddenBorzacchiello = /(mi scusi|scusa|mi dispiace|purtroppo|spiacente|disturbo|non esiti|non si preoccupi)/i;
  SUPPORTED_LANGS.forEach((lang) => {
    ['early', 'late'].forEach((offerType) => {
      const msg = buildGuestOfferMessage({
        firstName: 'Inna',
        offerType,
        targetDate: '2026-12-23',
        offerUrl,
        lang,
        includeLink: false,
      });
      assert.ok(!/https?:\/\//i.test(msg), `nessun URL consentito (${lang} ${offerType})`);
      assert.ok(!msg.includes('upsell.illupoaffitta.com'), `nessun dominio consentito (${lang} ${offerType})`);
      assert.ok(!msg.includes('buy.stripe.com'), `nessun link Stripe consentito (${lang} ${offerType})`);
      const firstBodyLine = msg.split('\n').filter((line) => line.trim())[1] || '';
      assert.ok(firstBodyLine.includes('€25'), `prezzo €25 nella prima riga utile (${lang} ${offerType}): ${firstBodyLine}`);
      assert.ok(firstBodyLine.includes(offerType === 'late' ? '10:00' : '15:00'));
      assert.ok(firstBodyLine.includes(offerType === 'late' ? '12:00' : '13:00'));
      assert.ok(msg.includes('WhatsApp'), `riferimento WhatsApp presente (${lang} ${offerType})`);
      assert.ok(msg.includes('18:00'), `cut-off 18:00 presente (${lang} ${offerType})`);
      if (lang === 'it') {
        assert.ok(!forbiddenBorzacchiello.test(msg), `rispetta regole Borzacchiello: ${msg}`);
      }
      const subject = buildGuestOfferEmailSubject({ offerType, lang });
      assert.ok(subject.includes('€25'));
    });
  });
});

test('riconoscimento canale Booking.com vs Diretta/API e filtro email alias', () => {
  assert.strictEqual(isBookingComChannel({ channel: 'Booking.com' }), true);
  assert.strictEqual(isBookingComChannel({ referer: 'Booking.com' }), true);
  assert.strictEqual(isBookingComChannel({ channel: 'Airbnb' }), false);
  assert.strictEqual(isDirectChannel({ channel: 'API' }), true);
  assert.strictEqual(isDirectChannel({ referer: 'API' }), true);
  assert.strictEqual(isDirectChannel({ channel: 'API', referer: 'API' }), true);
  assert.strictEqual(isDirectChannel({ apiSource: 'API' }), true);
  assert.strictEqual(isDirectChannel({ referer: 'Diretta' }), true);
  assert.strictEqual(isDirectChannel({}), true);
  assert.strictEqual(isDirectChannel({ channel: '', referer: '', apiSource: '' }), true);
  assert.strictEqual(isDirectChannel({ channel: 'unknown-pms' }), true);
  assert.strictEqual(isDirectChannel({ channel: 'Booking.com' }), false);
  assert.strictEqual(isDirectChannel({ channel: 'Airbnb' }), false);
  assert.strictEqual(isDirectChannel({ referer: 'Expedia' }), false);

  assert.strictEqual(isRealGuestEmail('innafilina@gmail.com'), true);
  assert.strictEqual(isRealGuestEmail('ifilin.792943@guest.booking.com'), false);
  assert.strictEqual(isRealGuestEmail('abc@guest.airbnb.com'), false);
  assert.strictEqual(isRealGuestEmail(''), false);
});

test('opt-out singolo da nota Beds24 (#no-upsell / flagText) o lista esclusi', () => {
  const baseBooking = {
    id: '97586671',
    propertyId: '324764',
    roomId: '674231',
    unitId: '1',
    status: 'new',
    arrival: '2026-12-14',
    departure: '2026-12-23',
  };
  const now = new Date('2026-12-22T06:01:00Z');

  assert.strictEqual(isUpsellOptedOut({ ...baseBooking, notes: 'Ospite VIP #no-upsell' }), true);
  assert.strictEqual(isUpsellOptedOut({ ...baseBooking, flagText: 'NO_UPSELL' }), true);
  assert.strictEqual(isUpsellOptedOut(baseBooking, new Set(['97586671'])), true);
  assert.strictEqual(isUpsellOptedOut(baseBooking, new Set(['11111111'])), false);

  const optedOutByNote = assessUpsellBooking({
    booking: { ...baseBooking, notes: 'Non proporre: #no-upsell' },
    offerType: 'late',
    now,
    romeToday: '2026-12-22',
    reservations: [],
  });
  assert.strictEqual(optedOutByNote.ok, false);
  assert.strictEqual(optedOutByNote.code, 'opted_out');

  const optedOutBySet = assessUpsellBooking({
    booking: baseBooking,
    offerType: 'late',
    now,
    romeToday: '2026-12-22',
    reservations: [],
    optedOutBookingIds: new Set(['97586671']),
  });
  assert.strictEqual(optedOutBySet.ok, false);
  assert.strictEqual(optedOutBySet.code, 'opted_out');
});

test('turnover in giornata sulla stessa unità blocca late check-out ed early check-in', () => {
  const departing = {
    id: '1001',
    propertyId: '324764',
    roomId: '674231',
    unitId: '1',
    status: 'new',
    arrival: '2026-12-20',
    departure: '2026-12-23',
  };
  const arrivingSameUnit = {
    id: '1002',
    propertyId: '324764',
    roomId: '674231',
    unitId: '1',
    status: 'confirmed',
    arrival: '2026-12-23',
    departure: '2026-12-26',
  };
  const arrivingOtherUnit = {
    id: '1003',
    propertyId: '324764',
    roomId: '674231',
    unitId: '2',
    status: 'confirmed',
    arrival: '2026-12-23',
    departure: '2026-12-26',
  };
  const now = new Date('2026-12-22T06:01:00Z');

  assert.strictEqual(
    hasSameDayTurnover({ booking: departing, offerType: 'late', targetDate: '2026-12-23', allBookings: [departing, arrivingSameUnit] }),
    true,
  );
  assert.strictEqual(
    hasSameDayTurnover({ booking: departing, offerType: 'late', targetDate: '2026-12-23', allBookings: [departing, arrivingOtherUnit] }),
    false,
  );

  const blockedLate = assessUpsellBooking({
    booking: departing,
    offerType: 'late',
    now,
    romeToday: '2026-12-22',
    reservations: [],
    allBookings: [departing, arrivingSameUnit],
  });
  assert.strictEqual(blockedLate.ok, false);
  assert.strictEqual(blockedLate.code, 'same_day_turnover');

  const blockedEarly = assessUpsellBooking({
    booking: arrivingSameUnit,
    offerType: 'early',
    now,
    romeToday: '2026-12-22',
    reservations: [],
    allBookings: [departing, arrivingSameUnit],
  });
  assert.strictEqual(blockedEarly.ok, false);
  assert.strictEqual(blockedEarly.code, 'same_day_turnover');

  const allowedLate = assessUpsellBooking({
    booking: departing,
    offerType: 'late',
    now,
    romeToday: '2026-12-22',
    reservations: [],
    allBookings: [departing, arrivingOtherUnit],
  });
  assert.strictEqual(allowedLate.ok, true);
  assert.strictEqual(allowedLate.code, 'available');
});

test('UPSELL_BOOKING_LINKS_ENABLED resta spento di default', () => {
  const previous = process.env.UPSELL_BOOKING_LINKS_ENABLED;
  delete process.env.UPSELL_BOOKING_LINKS_ENABLED;
  assert.strictEqual(bookingLinksAllowed(), false);
  process.env.UPSELL_BOOKING_LINKS_ENABLED = '';
  assert.strictEqual(bookingLinksAllowed(), false);
  process.env.UPSELL_BOOKING_LINKS_ENABLED = 'false';
  assert.strictEqual(bookingLinksAllowed(), false);
  process.env.UPSELL_BOOKING_LINKS_ENABLED = 'true';
  assert.strictEqual(bookingLinksAllowed(), true);
  if (previous == null) delete process.env.UPSELL_BOOKING_LINKS_ENABLED;
  else process.env.UPSELL_BOOKING_LINKS_ENABLED = previous;
});

test('Beds24 HTTP 201 con success:false espone gli errori reali, non solo lo status', () => {
  const payload = [{
    success: false,
    errors: [{ message: 'This booking has no message thread' }],
  }];
  assert.strictEqual(postSucceeded({ ok: true, status: 201 }, payload), false);
  const formatted = formatBeds24DeliveryError({ ok: false, status: 201, payload });
  assert.ok(formatted.includes('This booking has no message thread'), formatted);
  assert.ok(formatted.includes('201'), formatted);
  assert.notStrictEqual(formatted, 'HTTP 201');

  const nested = formatBeds24DeliveryError({
    status: 201,
    payload: { errors: ['No OTA messaging channel'] },
  });
  assert.ok(nested.includes('No OTA messaging channel'), nested);

  const sender = require('fs').readFileSync(
    require('path').join(__dirname, '../../send-upsell-offers.js'),
    'utf8',
  );
  assert.ok(sender.includes('formatBeds24DeliveryError'));
  assert.ok(sender.includes('isDirectChannel'));
  assert.ok(!sender.includes('errors.push(`ota:HTTP ${delivery.status}`)'));
});

test('il webhook Stripe ignora sessioni non upsell anche senza metadata.kind', async () => {
  assert.strictEqual(isUpsellStripeSession({ metadata: { kind: UPSELL_METADATA_KIND } }), true);
  assert.strictEqual(isUpsellStripeSession({ metadata: {} }), false);
  assert.strictEqual(isUpsellStripeSession({}), false);
  assert.strictEqual(isUpsellStripeSession({ metadata: { kind: 'tourist_tax' } }), false);

  const previousSecret = process.env.STRIPE_WEBHOOK_SECRET;
  process.env.STRIPE_WEBHOOK_SECRET = 'whsec_upsell_test';
  const webhook = require('../../upsell-stripe-webhook');
  const source = require('fs').readFileSync(
    require('path').join(__dirname, '../../upsell-stripe-webhook.js'),
    'utf8',
  );
  assert.ok(source.includes('isUpsellStripeSession'));
  assert.ok(!source.includes('metadata.kind && metadata.kind !== UPSELL_METADATA_KIND'));

  async function postEvent(session) {
    const payload = JSON.stringify({
      id: `evt_${Math.random().toString(16).slice(2)}`,
      type: 'checkout.session.completed',
      data: { object: session },
    });
    const timestamp = Math.floor(Date.now() / 1000);
    const signature = crypto
      .createHmac('sha256', 'whsec_upsell_test')
      .update(`${timestamp}.${payload}`)
      .digest('hex');
    return webhook.handler({
      httpMethod: 'POST',
      headers: { 'stripe-signature': `t=${timestamp},v1=${signature}` },
      body: payload,
    });
  }

  const missingKind = await postEvent({
    id: 'cs_tax',
    metadata: { booking_id: '1' },
    payment_status: 'paid',
    status: 'complete',
  });
  assert.strictEqual(missingKind.statusCode, 200);
  assert.deepStrictEqual(JSON.parse(missingKind.body), { ok: true, ignored: true });

  const otherKind = await postEvent({
    id: 'cs_other',
    metadata: { kind: 'public_tourist_tax' },
  });
  assert.strictEqual(otherKind.statusCode, 200);
  assert.deepStrictEqual(JSON.parse(otherKind.body), { ok: true, ignored: true });

  if (previousSecret == null) delete process.env.STRIPE_WEBHOOK_SECRET;
  else process.env.STRIPE_WEBHOOK_SECRET = previousSecret;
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

