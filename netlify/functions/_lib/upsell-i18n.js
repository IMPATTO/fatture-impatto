/**
 * Lingua ospite per Early Check-in / Late Check-out.
 * Il portale check-in non legge lang/country da Beds24: usa ?lingua= / ?lang=
 * e la lingua salvata sull'ospite. Qui la prenotazione Beds24 (lang, country,
 * country2) sceglie it/en/de/fr/es, con inglese se il dato non basta.
 * I testi per Serena e Vanessa restano in italiano, fuori da questo modulo.
 */

const SUPPORTED_LANGS = Object.freeze(['it', 'en', 'de', 'fr', 'es']);
const SUPPORTED = new Set(SUPPORTED_LANGS);

const DATE_LOCALES = Object.freeze({
  it: 'it-IT',
  en: 'en-GB',
  de: 'de-DE',
  fr: 'fr-FR',
  es: 'es-ES',
});

const LANGUAGE_NAMES = Object.freeze({
  it: 'it',
  italian: 'it',
  italiano: 'it',
  en: 'en',
  english: 'en',
  inglese: 'en',
  de: 'de',
  german: 'de',
  deutsch: 'de',
  tedesco: 'de',
  fr: 'fr',
  french: 'fr',
  francais: 'fr',
  francese: 'fr',
  es: 'es',
  spanish: 'es',
  espanol: 'es',
  spagnolo: 'es',
});

const COUNTRY_LANG = Object.freeze({
  IT: 'it',
  SM: 'it',
  VA: 'it',
  ITALY: 'it',
  ITALIA: 'it',
  DE: 'de',
  AT: 'de',
  LI: 'de',
  GERMANY: 'de',
  AUSTRIA: 'de',
  FR: 'fr',
  MC: 'fr',
  LU: 'fr',
  FRANCE: 'fr',
  ES: 'es',
  MX: 'es',
  AR: 'es',
  CO: 'es',
  CL: 'es',
  PE: 'es',
  SPAIN: 'es',
  ESPANA: 'es',
});

const FALLBACK_GUEST_NAME = Object.freeze({
  it: 'Ospite',
  en: 'Guest',
  de: 'Gast',
  fr: 'Voyageur',
  es: 'Huésped',
});

const PLACE_LABELS = Object.freeze({
  it: { property: 'Struttura', room: 'Camera' },
  en: { property: 'Property', room: 'Room' },
  de: { property: 'Unterkunft', room: 'Zimmer' },
  fr: { property: 'Logement', room: 'Chambre' },
  es: { property: 'Alojamiento', room: 'Habitación' },
});

const PRODUCT_NAMES = Object.freeze({
  it: {
    early: 'Early check-in ore 13:00',
    late: 'Late check-out ore 12:00',
  },
  en: {
    early: 'Early check-in at 13:00',
    late: 'Late check-out at 12:00',
  },
  de: {
    early: 'Early Check-in um 13:00 Uhr',
    late: 'Late Check-out um 12:00 Uhr',
  },
  fr: {
    early: 'Early check-in à 13:00',
    late: 'Late check-out à 12:00',
  },
  es: {
    early: 'Early check-in a las 13:00',
    late: 'Late check-out a las 12:00',
  },
});

const OFFER_COPY = Object.freeze({
  it: {
    fallbackName: 'ospite',
    greeting: (name) => `Ciao ${name},`,
    early: (when) => `il check-in standard del ${when} è alle 15:00. Vuoi entrare dalle 13:00? L'Early Check-in è un servizio extra da €25 (2 ore in più).`,
    late: (when) => `il check-out standard del ${when} è alle 10:00. Vuoi restare fino alle 12:00? Il Late Check-out è un servizio extra da €25 (2 ore in più).`,
    price: 'Costo del servizio extra: €25 per 2 ore in più.',
    limit: 'Posti limitati: massimo 2 al giorno e solo quando l\'appartamento è libero.',
    confirm: (cutoff) => `Conferma e paga entro le 18:00 del ${cutoff} da questo link sicuro:`,
    confirmNoLink: (cutoff, type) => (
      type === 'late'
        ? `Per confermare entro le 18:00 del ${cutoff}, usa il link sicuro che ti abbiamo inviato su WhatsApp e via email. Senza conferma entro le 18:00 resta confermato il check-out standard alle 10:00.`
        : `Per confermare entro le 18:00 del ${cutoff}, usa il link sicuro che ti abbiamo inviato su WhatsApp e via email. Senza conferma entro le 18:00 resta confermato il check-in standard alle 15:00.`
    ),
    afterCutoffNote: (type) => (
      type === 'late'
        ? 'Senza conferma entro le 18:00 resta confermato automaticamente il check-out standard alle 10:00.'
        : 'Senza conferma entro le 18:00 resta confermato automaticamente il check-in standard alle 15:00.'
    ),
    emailSubject: (type) => (
      type === 'late'
        ? 'Late Check-out fino alle 12:00 (€25) – Il Lupo Affitta'
        : 'Early Check-in dalle 13:00 (€25) – Il Lupo Affitta'
    ),
    signoff: 'Il Lupo Affitta',
  },
  en: {
    fallbackName: 'guest',
    greeting: (name) => `Hello ${name},`,
    early: (when) => `standard check-in on ${when} is at 15:00. Want to arrive from 13:00? Early Check-in is an optional €25 extra service (2 extra hours).`,
    late: (when) => `standard check-out on ${when} is at 10:00. Want to stay until 12:00? Late Check-out is an optional €25 extra service (2 extra hours).`,
    price: 'Extra service fee: €25 for 2 extra hours.',
    limit: 'Limited availability: at most 2 spots a day, only when the apartment is free.',
    confirm: (cutoff) => `Confirm and pay by 18:00 on ${cutoff} via this secure link:`,
    confirmNoLink: (cutoff, type) => (
      type === 'late'
        ? `To confirm by 18:00 on ${cutoff}, use the secure link we sent you on WhatsApp and by email. Without confirmation by 18:00, standard check-out stays at 10:00.`
        : `To confirm by 18:00 on ${cutoff}, use the secure link we sent you on WhatsApp and by email. Without confirmation by 18:00, standard check-in stays at 15:00.`
    ),
    afterCutoffNote: (type) => (
      type === 'late'
        ? 'Without confirmation by 18:00, standard check-out automatically stays at 10:00.'
        : 'Without confirmation by 18:00, standard check-in automatically stays at 15:00.'
    ),
    emailSubject: (type) => (
      type === 'late'
        ? 'Late Check-out until 12:00 (€25) – Il Lupo Affitta'
        : 'Early Check-in from 13:00 (€25) – Il Lupo Affitta'
    ),
    signoff: 'Il Lupo Affitta',
  },
  de: {
    fallbackName: 'Gast',
    greeting: (name) => `Hallo ${name},`,
    early: (when) => `der reguläre Check-in am ${when} ist um 15:00 Uhr. Möchten Sie ab 13:00 Uhr einchecken? Early Check-in ist ein optionaler Zusatzservice für €25 (2 zusätzliche Stunden).`,
    late: (when) => `der reguläre Check-out am ${when} ist um 10:00 Uhr. Möchten Sie bis 12:00 Uhr bleiben? Late Check-out ist ein optionaler Zusatzservice für €25 (2 zusätzliche Stunden).`,
    price: 'Preis für den Zusatzservice: €25 für 2 zusätzliche Stunden.',
    limit: 'Begrenzte Plätze: maximal 2 pro Tag und nur, wenn die Wohnung frei ist.',
    confirm: (cutoff) => `Bestätigen und bezahlen Sie bis 18:00 Uhr am ${cutoff} über diesen sicheren Link:`,
    confirmNoLink: (cutoff, type) => (
      type === 'late'
        ? `Zur Bestätigung bis 18:00 Uhr am ${cutoff} nutzen Sie den sicheren Link, den wir Ihnen per WhatsApp und E-Mail gesendet haben. Ohne Bestätigung bis 18:00 Uhr bleibt der reguläre Check-out um 10:00 Uhr.`
        : `Zur Bestätigung bis 18:00 Uhr am ${cutoff} nutzen Sie den sicheren Link, den wir Ihnen per WhatsApp und E-Mail gesendet haben. Ohne Bestätigung bis 18:00 Uhr bleibt der reguläre Check-in um 15:00 Uhr.`
    ),
    afterCutoffNote: (type) => (
      type === 'late'
        ? 'Ohne Bestätigung bis 18:00 Uhr bleibt automatisch der reguläre Check-out um 10:00 Uhr.'
        : 'Ohne Bestätigung bis 18:00 Uhr bleibt automatisch der reguläre Check-in um 15:00 Uhr.'
    ),
    emailSubject: (type) => (
      type === 'late'
        ? 'Late Check-out bis 12:00 Uhr (€25) – Il Lupo Affitta'
        : 'Early Check-in ab 13:00 Uhr (€25) – Il Lupo Affitta'
    ),
    signoff: 'Il Lupo Affitta',
  },
  fr: {
    fallbackName: 'voyageur',
    greeting: (name) => `Bonjour ${name},`,
    early: (when) => `le check-in standard du ${when} est à 15:00. Vous souhaitez arriver dès 13:00 ? L'Early Check-in est un service en option à €25 (2 heures de plus).`,
    late: (when) => `le check-out standard du ${when} est à 10:00. Vous souhaitez rester jusqu'à 12:00 ? Le Late Check-out est un service en option à €25 (2 heures de plus).`,
    price: 'Tarif du service en option : €25 pour 2 heures de plus.',
    limit: 'Places limitées : 2 maximum par jour et uniquement lorsque l\'appartement est libre.',
    confirm: (cutoff) => `Confirmez et payez avant 18:00 le ${cutoff} via ce lien sécurisé :`,
    confirmNoLink: (cutoff, type) => (
      type === 'late'
        ? `Pour confirmer avant 18:00 le ${cutoff}, utilisez le lien sécurisé envoyé sur WhatsApp et par e-mail. Sans confirmation avant 18:00, le check-out standard reste fixé à 10:00.`
        : `Pour confirmer avant 18:00 le ${cutoff}, utilisez le lien sécurisé envoyé sur WhatsApp et par e-mail. Sans confirmation avant 18:00, le check-in standard reste fixé à 15:00.`
    ),
    afterCutoffNote: (type) => (
      type === 'late'
        ? 'Sans confirmation avant 18:00, le check-out standard reste automatiquement fixé à 10:00.'
        : 'Sans confirmation avant 18:00, le check-in standard reste automatiquement fixé à 15:00.'
    ),
    emailSubject: (type) => (
      type === 'late'
        ? 'Late Check-out jusqu\'à 12:00 (€25) – Il Lupo Affitta'
        : 'Early Check-in dès 13:00 (€25) – Il Lupo Affitta'
    ),
    signoff: 'Il Lupo Affitta',
  },
  es: {
    fallbackName: 'huésped',
    greeting: (name) => `Hola ${name},`,
    early: (when) => `el check-in estándar del ${when} es a las 15:00. ¿Quiere entrar desde las 13:00? El Early Check-in es un servicio extra de €25 (2 horas más).`,
    late: (when) => `el check-out estándar del ${when} es a las 10:00. ¿Quiere quedarse hasta las 12:00? El Late Check-out es un servicio extra de €25 (2 horas más).`,
    price: 'Tarifa del servicio extra: €25 por 2 horas más.',
    limit: 'Plazas limitadas: máximo 2 al día y solo cuando el apartamento está libre.',
    confirm: (cutoff) => `Confirme y pague antes de las 18:00 del ${cutoff} desde este enlace seguro:`,
    confirmNoLink: (cutoff, type) => (
      type === 'late'
        ? `Para confirmar antes de las 18:00 del ${cutoff}, use el enlace seguro que le enviamos por WhatsApp y correo electrónico. Sin confirmación antes de las 18:00 se mantiene el check-out estándar a las 10:00.`
        : `Para confirmar antes de las 18:00 del ${cutoff}, use el enlace seguro que le enviamos por WhatsApp y correo electrónico. Sin confirmación antes de las 18:00 se mantiene el check-in estándar a las 15:00.`
    ),
    afterCutoffNote: (type) => (
      type === 'late'
        ? 'Sin confirmación antes de las 18:00 se mantiene automáticamente el check-out estándar a las 10:00.'
        : 'Sin confirmación antes de las 18:00 se mantiene automáticamente el check-in estándar a las 15:00.'
    ),
    emailSubject: (type) => (
      type === 'late'
        ? 'Late Check-out hasta las 12:00 (€25) – Il Lupo Affitta'
        : 'Early Check-in desde las 13:00 (€25) – Il Lupo Affitta'
    ),
    signoff: 'Il Lupo Affitta',
  },
});

const GUEST_MESSAGES = Object.freeze({
  it: {
    sold_out: 'Posti esauriti per questa data',
    cutoff: 'Tempo scaduto',
    paid_early: 'Pagamento ricevuto. Early Check-in delle 13:00 è confermato.',
    paid_late: 'Pagamento ricevuto. Late Check-out delle 12:00 è confermato.',
    paid_conflict: 'Pagamento ricevuto, ma il posto non è più disponibile. Ti contattiamo noi.',
    invalid: 'Questo link non è valido.',
    unavailable: 'Questa offerta non è disponibile per la prenotazione.',
    availability_failed: 'Non riesco a controllare la disponibilità in questo momento.',
    payment_unavailable: 'Pagamento non disponibile in questo momento.',
    portal_unconfigured: 'URL del portale non configurato.',
    payment_open_failed: 'Non riesco ad aprire il pagamento in questo momento.',
    payment_confirm_failed: 'Pagamento ricevuto, ma non riesco a confermarlo. Ti contattiamo noi.',
    payment_verify_failed: 'Non riesco a verificare il pagamento in questo momento.',
    session_missing: 'Sessione di pagamento mancante.',
    unexpected_session: 'Pagamento non associato a questo servizio.',
    booking_mismatch: 'Pagamento non associato a questa prenotazione.',
    type_mismatch: 'Pagamento non associato a questo orario.',
    amount_mismatch: 'Importo del pagamento non valido.',
    payment_incomplete: 'Pagamento non completato.',
  },
  en: {
    sold_out: 'No places left for this date',
    cutoff: 'This offer has closed',
    paid_early: 'Payment received. Your early check-in at 13:00 is confirmed.',
    paid_late: 'Payment received. Your late check-out at 12:00 is confirmed.',
    paid_conflict: 'Payment received, but the place is no longer available. We will contact you.',
    invalid: 'This link is not valid.',
    unavailable: 'This offer is not available for the booking.',
    availability_failed: 'We cannot check availability just now.',
    payment_unavailable: 'Payment is not available just now.',
    portal_unconfigured: 'The portal address is not configured.',
    payment_open_failed: 'We cannot open the payment just now.',
    payment_confirm_failed: 'Payment received, but we cannot confirm it yet. We will contact you.',
    payment_verify_failed: 'We cannot verify the payment just now.',
    session_missing: 'The payment session is missing.',
    unexpected_session: 'This payment is not linked to this service.',
    booking_mismatch: 'This payment is not linked to this booking.',
    type_mismatch: 'This payment is not linked to this time.',
    amount_mismatch: 'The payment amount is not valid.',
    payment_incomplete: 'The payment is not complete.',
  },
  de: {
    sold_out: 'Für dieses Datum sind keine Plätze mehr frei',
    cutoff: 'Die Frist ist abgelaufen',
    paid_early: 'Zahlung erhalten. Ihr Early Check-in um 13:00 Uhr ist bestätigt.',
    paid_late: 'Zahlung erhalten. Ihr Late Check-out um 12:00 Uhr ist bestätigt.',
    paid_conflict: 'Zahlung erhalten, aber der Platz ist nicht mehr frei. Wir melden uns bei Ihnen.',
    invalid: 'Dieser Link ist ungültig.',
    unavailable: 'Dieses Angebot ist für die Buchung nicht verfügbar.',
    availability_failed: 'Die Verfügbarkeit lässt sich gerade nicht prüfen.',
    payment_unavailable: 'Die Zahlung ist gerade nicht verfügbar.',
    portal_unconfigured: 'Die Portaladresse ist nicht konfiguriert.',
    payment_open_failed: 'Die Zahlung lässt sich gerade nicht öffnen.',
    payment_confirm_failed: 'Zahlung erhalten, aber wir können sie noch nicht bestätigen. Wir melden uns bei Ihnen.',
    payment_verify_failed: 'Die Zahlung lässt sich gerade nicht prüfen.',
    session_missing: 'Die Zahlungssitzung fehlt.',
    unexpected_session: 'Diese Zahlung gehört nicht zu diesem Service.',
    booking_mismatch: 'Diese Zahlung gehört nicht zu dieser Buchung.',
    type_mismatch: 'Diese Zahlung gehört nicht zu dieser Uhrzeit.',
    amount_mismatch: 'Der Zahlungsbetrag ist ungültig.',
    payment_incomplete: 'Die Zahlung ist nicht abgeschlossen.',
  },
  fr: {
    sold_out: 'Plus de places pour cette date',
    cutoff: 'Le délai est dépassé',
    paid_early: 'Paiement reçu. Votre Early Check-in à 13:00 est confirmé.',
    paid_late: 'Paiement reçu. Votre Late Check-out à 12:00 est confirmé.',
    paid_conflict: 'Paiement reçu, mais la place n\'est plus disponible. Nous vous contactons.',
    invalid: 'Ce lien n\'est pas valide.',
    unavailable: 'Cette offre n\'est pas disponible pour la réservation.',
    availability_failed: 'Nous ne pouvons pas vérifier la disponibilité pour le moment.',
    payment_unavailable: 'Le paiement n\'est pas disponible pour le moment.',
    portal_unconfigured: 'L\'adresse du portail n\'est pas configurée.',
    payment_open_failed: 'Nous ne pouvons pas ouvrir le paiement pour le moment.',
    payment_confirm_failed: 'Paiement reçu, mais nous ne pouvons pas encore le confirmer. Nous vous contactons.',
    payment_verify_failed: 'Nous ne pouvons pas vérifier le paiement pour le moment.',
    session_missing: 'La session de paiement est manquante.',
    unexpected_session: 'Ce paiement n\'est pas lié à ce service.',
    booking_mismatch: 'Ce paiement n\'est pas lié à cette réservation.',
    type_mismatch: 'Ce paiement n\'est pas lié à cet horaire.',
    amount_mismatch: 'Le montant du paiement n\'est pas valide.',
    payment_incomplete: 'Le paiement n\'est pas terminé.',
  },
  es: {
    sold_out: 'No quedan plazas para esta fecha',
    cutoff: 'El plazo ha terminado',
    paid_early: 'Pago recibido. Su Early Check-in a las 13:00 está confirmado.',
    paid_late: 'Pago recibido. Su Late Check-out a las 12:00 está confirmado.',
    paid_conflict: 'Pago recibido, pero la plaza ya no está disponible. Nos pondremos en contacto con usted.',
    invalid: 'Este enlace no es válido.',
    unavailable: 'Esta oferta no está disponible para la reserva.',
    availability_failed: 'No podemos comprobar la disponibilidad en este momento.',
    payment_unavailable: 'El pago no está disponible en este momento.',
    portal_unconfigured: 'La dirección del portal no está configurada.',
    payment_open_failed: 'No podemos abrir el pago en este momento.',
    payment_confirm_failed: 'Pago recibido, pero no podemos confirmarlo todavía. Nos pondremos en contacto con usted.',
    payment_verify_failed: 'No podemos verificar el pago en este momento.',
    session_missing: 'Falta la sesión de pago.',
    unexpected_session: 'Este pago no está vinculado a este servicio.',
    booking_mismatch: 'Este pago no está vinculado a esta reserva.',
    type_mismatch: 'Este pago no está vinculado a este horario.',
    amount_mismatch: 'El importe del pago no es válido.',
    payment_incomplete: 'El pago no se ha completado.',
  },
});

function normalizeSupportedLang(value) {
  const raw = String(value ?? '').trim().toLowerCase().replace(/_/g, '-');
  if (!raw) return '';
  if (SUPPORTED.has(raw)) return raw;
  const primary = raw.split('-')[0];
  if (SUPPORTED.has(primary) && raw.startsWith(`${primary}-`)) return primary;
  return '';
}

function explicitBookingLanguage(value) {
  const fromTag = normalizeSupportedLang(value);
  if (fromTag) return fromTag;
  const folded = String(value ?? '')
    .trim()
    .toLowerCase()
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '')
    .replace(/[^a-z]/g, '');
  return LANGUAGE_NAMES[folded] || '';
}

function countryLanguage(value) {
  const folded = String(value ?? '')
    .trim()
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '')
    .replace(/[^A-Za-z]/g, '')
    .toUpperCase();
  if (!folded) return '';
  return COUNTRY_LANG[folded] || '';
}

function detectGuestLanguage(booking) {
  const fromLang = explicitBookingLanguage(booking?.lang);
  if (fromLang) return { lang: fromLang, source: 'booking' };
  const fromCountry = countryLanguage(booking?.country) || countryLanguage(booking?.country2);
  if (fromCountry) return { lang: fromCountry, source: 'booking' };
  return { lang: 'en', source: 'default' };
}

function resolveGuestLanguage({ booking, override } = {}) {
  const forced = normalizeSupportedLang(override);
  if (forced) return { lang: forced, source: 'override' };
  return detectGuestLanguage(booking);
}

function readRequestLang(event, body) {
  const query = event?.queryStringParameters || {};
  return normalizeSupportedLang(query.lang || body?.lang);
}

function appendOfferLang(offerUrl, lang) {
  const url = String(offerUrl || '').trim();
  if (!url) return '';
  const code = normalizeSupportedLang(lang) || 'en';
  if (/[?&]lang=/i.test(url)) {
    return url.replace(/([?&]lang=)[^&#]*/i, `$1${code}`);
  }
  const hashIndex = url.indexOf('#');
  const base = hashIndex >= 0 ? url.slice(0, hashIndex) : url;
  const hash = hashIndex >= 0 ? url.slice(hashIndex) : '';
  const joiner = base.includes('?') ? '&' : '?';
  return `${base}${joiner}lang=${code}${hash}`;
}

function formatGuestDate(isoDate, lang) {
  const match = String(isoDate ?? '').trim().match(/^(\d{4}-\d{2}-\d{2})/);
  if (!match) return '';
  const [year, month, day] = match[1].split('-').map(Number);
  const code = normalizeSupportedLang(lang) || 'it';
  return new Intl.DateTimeFormat(DATE_LOCALES[code], {
    day: 'numeric',
    month: 'long',
    year: 'numeric',
    timeZone: 'UTC',
  }).format(new Date(Date.UTC(year, month - 1, day)));
}

function isLateOffer(offerType) {
  const text = String(offerType ?? '').trim().toLowerCase();
  return text === 'late' || text === 'late_checkout' || text === 'late-checkout';
}

function offerCopy(lang) {
  return OFFER_COPY[normalizeSupportedLang(lang) || 'it'];
}

function guestFacingMessage(state, offerType, lang) {
  const pack = GUEST_MESSAGES[normalizeSupportedLang(lang) || 'it'];
  if (state === 'paid') return isLateOffer(offerType) ? pack.paid_late : pack.paid_early;
  return pack[state] || pack.unavailable;
}

function guestFallbackName(lang) {
  return FALLBACK_GUEST_NAME[normalizeSupportedLang(lang) || 'it'];
}

function guestPlaceFallback(kind, id, lang) {
  const labels = PLACE_LABELS[normalizeSupportedLang(lang) || 'it'];
  const name = kind === 'room' ? labels.room : labels.property;
  return `${name} ${String(id || '').trim()}`.trim();
}

function upsellProductName(offerType, lang) {
  const pack = PRODUCT_NAMES[normalizeSupportedLang(lang) || 'it'];
  return pack[isLateOffer(offerType) ? 'late' : 'early'];
}

function stripeCheckoutLocale(lang) {
  return normalizeSupportedLang(lang) || 'it';
}

module.exports = {
  SUPPORTED_LANGS,
  appendOfferLang,
  countryLanguage,
  detectGuestLanguage,
  explicitBookingLanguage,
  formatGuestDate,
  guestFacingMessage,
  guestFallbackName,
  guestPlaceFallback,
  normalizeSupportedLang,
  offerCopy,
  readRequestLang,
  resolveGuestLanguage,
  stripeCheckoutLocale,
  upsellProductName,
};
