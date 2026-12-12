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
    early: (when) => `puoi arrivare prima: Early Check-in dalle 13:00 (invece delle 15:00) per il ${when}.`,
    late: (when) => `puoi uscire più tardi: Late Check-out fino alle 12:00 (invece delle 10:00) per il ${when}.`,
    price: 'Costo: €25 per 2 ore in più.',
    limit: 'I posti sono limitati: massimo 2 al giorno e solo se l\'appartamento è libero.',
    confirm: (cutoff) => `Conferma e paga entro le 18:00 del ${cutoff}:`,
    signoff: 'Il Lupo Affitta',
  },
  en: {
    fallbackName: 'guest',
    greeting: (name) => `Hello ${name},`,
    early: (when) => `you can arrive earlier: Early Check-in from 13:00 (instead of 15:00) on ${when}.`,
    late: (when) => `you can leave later: Late Check-out until 12:00 (instead of 10:00) on ${when}.`,
    price: 'Price: €25 for 2 extra hours.',
    limit: 'Places are limited: at most 2 a day, and only when the apartment is free.',
    confirm: (cutoff) => `Confirm and pay by 18:00 on ${cutoff}:`,
    signoff: 'Il Lupo Affitta',
  },
  de: {
    fallbackName: 'Gast',
    greeting: (name) => `Hallo ${name},`,
    early: (when) => `Sie können früher ankommen: Early Check-in ab 13:00 Uhr (statt 15:00 Uhr) am ${when}.`,
    late: (when) => `Sie können später abreisen: Late Check-out bis 12:00 Uhr (statt 10:00 Uhr) am ${when}.`,
    price: 'Preis: €25 für 2 zusätzliche Stunden.',
    limit: 'Die Plätze sind begrenzt: höchstens 2 pro Tag und nur, wenn die Wohnung frei ist.',
    confirm: (cutoff) => `Bitte bestätigen und bezahlen Sie bis 18:00 Uhr am ${cutoff}:`,
    signoff: 'Il Lupo Affitta',
  },
  fr: {
    fallbackName: 'voyageur',
    greeting: (name) => `Bonjour ${name},`,
    early: (when) => `vous pouvez arriver plus tôt : Early Check-in dès 13:00 (au lieu de 15:00) le ${when}.`,
    late: (when) => `vous pouvez partir plus tard : Late Check-out jusqu'à 12:00 (au lieu de 10:00) le ${when}.`,
    price: 'Tarif : €25 pour 2 heures de plus.',
    limit: 'Les places sont limitées : 2 maximum par jour, et seulement si l\'appartement est libre.',
    confirm: (cutoff) => `Confirmez et payez avant 18:00 le ${cutoff} :`,
    signoff: 'Il Lupo Affitta',
  },
  es: {
    fallbackName: 'huésped',
    greeting: (name) => `Hola ${name},`,
    early: (when) => `puede llegar antes: Early Check-in desde las 13:00 (en lugar de las 15:00) el ${when}.`,
    late: (when) => `puede salir más tarde: Late Check-out hasta las 12:00 (en lugar de las 10:00) el ${when}.`,
    price: 'Precio: €25 por 2 horas más.',
    limit: 'Las plazas son limitadas: máximo 2 al día y solo si el apartamento está libre.',
    confirm: (cutoff) => `Confirme y pague antes de las 18:00 del ${cutoff}:`,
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
