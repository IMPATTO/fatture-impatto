/**
 * Regole pure di Early Check-in / Late Check-out.
 * Lo slot vero è riservato in Supabase (reserve_upsell_slot): queste funzioni
 * devono restare allineate a quella RPC e coprono i test senza database.
 */

const {
  appendOfferLang,
  formatGuestDate,
  guestFacingMessage: translateGuestMessage,
  normalizeSupportedLang,
  offerCopy,
} = require('./upsell-i18n');

const ROME_TZ = 'Europe/Rome';
const UPSELL_PRICE_CENTS = 2500;
const UPSELL_PRICE_EUR = 25;
const UPSELL_ZONE_DAILY_CAP = 2;
const UPSELL_HOLD_MINUTES = 35;
const UPSELL_CUTOFF_HOUR = 18;
const UPSELL_CUTOFF_MINUTE = 0;
const EARLY_TIME = '13:00';
const LATE_TIME = '12:00';
const STANDARD_ARRIVAL_TIME = '15:00';
const STANDARD_DEPARTURE_TIME = '10:00';
const MONTEFELTRO_PROPERTY_ID = '324755';
const VILLA_MARGHERITA_PROPERTY_ID = '324753';

const EXCLUDED_UPSELL_PROPERTIES = Object.freeze({
  valle_daosta: Object.freeze(['324726', '324735', '336124', '360340', '369583', '374244']),
  verona: Object.freeze(['329763', '356685']),
  brazil: Object.freeze(['371635', '371636', '372180']),
});

const EXCLUDED_UPSELL_PROPERTY_IDS = new Set(
  Object.values(EXCLUDED_UPSELL_PROPERTIES).flat(),
);

const ELIGIBLE_BOOKING_STATUSES = new Set(['confirmed', 'new']);
const ACTIVE_RESERVATION_STATUSES = new Set(['pending', 'paid']);

function normalizePropertyId(value) {
  return String(value ?? '').trim();
}

function normalizeIsoDate(value) {
  const match = String(value ?? '').trim().match(/^(\d{4}-\d{2}-\d{2})/);
  return match ? match[1] : '';
}

function normalizeUnitId(value) {
  const text = String(value ?? '').trim();
  if (!text || text === '0') return '';
  return text;
}

function normalizeOfferType(value) {
  const text = String(value ?? '').trim().toLowerCase();
  if (text === 'early' || text === 'early_checkin' || text === 'early-checkin') return 'early';
  if (text === 'late' || text === 'late_checkout' || text === 'late-checkout') return 'late';
  return '';
}

function classifyUpsellZone(propertyId) {
  const id = normalizePropertyId(propertyId);
  if (!/^\d+$/.test(id)) return null;
  if (id === MONTEFELTRO_PROPERTY_ID) return 'montefeltro';
  if (EXCLUDED_UPSELL_PROPERTY_IDS.has(id)) return null;
  return 'riviera';
}

function addIsoDays(isoDate, days) {
  const iso = normalizeIsoDate(isoDate);
  if (!iso) return '';
  const [year, month, day] = iso.split('-').map(Number);
  const shifted = new Date(Date.UTC(year, month - 1, day + Number(days || 0)));
  return shifted.toISOString().slice(0, 10);
}

function previousIsoDate(isoDate) {
  return addIsoDays(isoDate, -1);
}

function readZonedParts(date, timeZone) {
  const formatter = new Intl.DateTimeFormat('en-US', {
    timeZone,
    hourCycle: 'h23',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
  });
  const parts = {};
  formatter.formatToParts(date).forEach((part) => {
    if (part.type !== 'literal') parts[part.type] = part.value;
  });
  let hour = Number(parts.hour);
  let day = Number(parts.day);
  if (hour === 24) {
    hour = 0;
    day += 1;
  }
  return {
    year: Number(parts.year),
    month: Number(parts.month),
    day,
    hour,
    minute: Number(parts.minute),
    second: Number(parts.second),
  };
}

function romeIsoDate(date) {
  const parts = readZonedParts(date instanceof Date ? date : new Date(date), ROME_TZ);
  const shifted = new Date(Date.UTC(parts.year, parts.month - 1, parts.day));
  return shifted.toISOString().slice(0, 10);
}

function zonedWallTimeToUtc(isoDate, hour, minute, timeZone = ROME_TZ) {
  const iso = normalizeIsoDate(isoDate);
  if (!iso) return null;
  const [year, month, day] = iso.split('-').map(Number);
  const wallUtc = Date.UTC(year, month - 1, day, hour, minute, 0);
  let utc = wallUtc;
  for (let attempt = 0; attempt < 4; attempt += 1) {
    const parts = readZonedParts(new Date(utc), timeZone);
    const zonedAsUtc = Date.UTC(parts.year, parts.month - 1, parts.day, parts.hour, parts.minute, parts.second);
    const drift = zonedAsUtc - wallUtc;
    if (drift === 0) break;
    utc -= drift;
  }
  return new Date(utc);
}

function cutoffInstant(targetDate) {
  const dayBefore = previousIsoDate(targetDate);
  if (!dayBefore) return null;
  return zonedWallTimeToUtc(dayBefore, UPSELL_CUTOFF_HOUR, UPSELL_CUTOFF_MINUTE, ROME_TZ);
}

function isOfferOpen(now, targetDate) {
  const cutoff = cutoffInstant(targetDate);
  if (!cutoff) return false;
  const moment = now instanceof Date ? now : new Date(now);
  return moment.getTime() < cutoff.getTime();
}

function targetDateForOffer(booking, offerType) {
  const type = normalizeOfferType(offerType);
  if (type === 'early') return normalizeIsoDate(booking?.arrival || booking?.checkIn || booking?.check_in);
  if (type === 'late') return normalizeIsoDate(booking?.departure || booking?.checkOut || booking?.check_out);
  return '';
}

function isEarlySendDay(arrival, romeToday) {
  const date = normalizeIsoDate(arrival);
  const today = normalizeIsoDate(romeToday);
  if (!date || !today) return false;
  return date === addIsoDays(today, 2) || date === addIsoDays(today, 1);
}

function isLateSendDay(departure, romeToday) {
  const date = normalizeIsoDate(departure);
  const today = normalizeIsoDate(romeToday);
  if (!date || !today) return false;
  return date === addIsoDays(today, 1);
}

function isActiveReservation(row, now) {
  if (!row) return false;
  const status = String(row.status || '').trim().toLowerCase();
  if (status === 'paid') return true;
  if (status !== 'pending') return false;
  if (!row.holdExpiresAt) return true;
  const expires = new Date(row.holdExpiresAt);
  if (Number.isNaN(expires.getTime())) return true;
  const moment = now instanceof Date ? now : new Date(now);
  return expires.getTime() > moment.getTime();
}

function reservationKey(row) {
  return {
    zone: String(row?.zone || '').trim(),
    targetDate: normalizeIsoDate(row?.targetDate || row?.target_date),
    roomId: String(row?.roomId || row?.room_id || '').trim(),
    unitId: normalizeUnitId(row?.unitId ?? row?.unit_id),
    bookingId: String(row?.bookingId || row?.booking_id || row?.beds24_booking_id || '').trim(),
    offerType: normalizeOfferType(row?.offerType || row?.offer_type),
    status: String(row?.status || '').trim().toLowerCase(),
    holdExpiresAt: row?.holdExpiresAt || row?.hold_expires_at || null,
  };
}

function evaluateSlot({
  zone,
  targetDate,
  roomId,
  unitId,
  bookingId,
  offerType,
  now,
  reservations,
}) {
  const moment = now instanceof Date ? now : new Date(now);
  const slotDate = normalizeIsoDate(targetDate);
  const slotUnit = normalizeUnitId(unitId);
  const slotRoom = String(roomId || '').trim();
  const slotBooking = String(bookingId || '').trim();
  const slotType = normalizeOfferType(offerType);
  const active = (reservations || [])
    .map(reservationKey)
    .filter((row) => isActiveReservation(row, moment));

  const own = active.find((row) => row.bookingId === slotBooking && row.offerType === slotType);
  if (own?.status === 'paid') {
    return { ok: true, code: 'already_paid', zoneCount: countZone(active, zone, slotDate, slotBooking, slotType) };
  }
  if (own?.status === 'pending') {
    return { ok: true, code: 'hold_exists', zoneCount: countZone(active, zone, slotDate, slotBooking, slotType) };
  }

  const collision = active.find((row) => (
    row.roomId === slotRoom
    && row.unitId === slotUnit
    && row.targetDate === slotDate
    && !(row.bookingId === slotBooking && row.offerType === slotType)
  ));
  if (collision) {
    return { ok: false, code: 'unit_collision', blockingType: collision.offerType };
  }

  const zoneCount = countZone(active, zone, slotDate, slotBooking, slotType);
  if (zoneCount >= UPSELL_ZONE_DAILY_CAP) {
    return { ok: false, code: 'zone_cap', zoneCount };
  }
  return { ok: true, code: 'available', zoneCount };
}

function countZone(active, zone, targetDate, bookingId, offerType) {
  return active.filter((row) => (
    row.zone === zone
    && row.targetDate === targetDate
    && !(row.bookingId === bookingId && row.offerType === offerType)
  )).length;
}

function bookingStatus(booking) {
  return String(booking?.status || '').trim().toLowerCase();
}

function bookingRoomQty(booking) {
  const qty = Number(booking?.roomQty ?? booking?.room_qty ?? 1);
  return Number.isFinite(qty) && qty > 0 ? qty : 1;
}

const NO_UPSELL_TAG_RE = /(?:#no[-_]?upsell\b|\bno[-_\s]?upsell\b)/i;

function bookingChannelText(booking) {
  return [
    booking?.channel,
    booking?.channel_normalized,
    booking?.referer,
    booking?.apiSource,
    booking?.source,
  ]
    .map((value) => String(value ?? '').trim().toLowerCase())
    .filter(Boolean)
    .join(' ');
}

function isBookingComChannel(booking) {
  return bookingChannelText(booking).includes('booking');
}

const OTA_MESSAGING_CHANNEL_RE = /(booking|airbnb|vrbo|expedia|agoda|tripadvisor|holidu|homeaway)/;

function isDirectChannel(booking) {
  const text = bookingChannelText(booking);
  // Prenotazioni API/Diretta, canale vuoto/sconosciuto o senza chat OTA:
  // niente POST /bookings/messages (Beds24 risponde 201 con success:false).
  if (!text) return true;
  if (OTA_MESSAGING_CHANNEL_RE.test(text)) return false;
  return true;
}

function isUpsellOptedOut(booking, optedOutBookingIds) {
  const id = String(booking?.id ?? booking?.bookId ?? booking?.bookingId ?? '').trim();
  if (id && optedOutBookingIds && typeof optedOutBookingIds.has === 'function' && optedOutBookingIds.has(id)) {
    return true;
  }
  const fields = [
    booking?.notes,
    booking?.flagText,
    booking?.comments,
    booking?.infoItemsText,
  ];
  if (Array.isArray(booking?.infoItems)) {
    booking.infoItems.forEach((item) => {
      if (item && typeof item === 'object') {
        fields.push(item.code, item.text);
      }
    });
  }
  return fields.some((value) => NO_UPSELL_TAG_RE.test(String(value || '')));
}

function hasSameDayTurnover({ booking, offerType, targetDate, allBookings }) {
  if (!Array.isArray(allBookings) || !allBookings.length) return false;
  const type = normalizeOfferType(offerType);
  const slotDate = normalizeIsoDate(targetDate);
  const slotRoom = String(booking?.roomId ?? booking?.room_id ?? '').trim();
  const slotUnit = normalizeUnitId(booking?.unitId ?? booking?.unit_id);
  const ownId = String(booking?.id ?? booking?.bookId ?? booking?.bookingId ?? '').trim();
  if (!type || !slotDate || !slotRoom || !slotUnit) return false;

  return allBookings.some((other) => {
    if (!other) return false;
    const otherId = String(other.id ?? other.bookId ?? other.bookingId ?? '').trim();
    if (ownId && otherId === ownId) return false;
    if (!ELIGIBLE_BOOKING_STATUSES.has(bookingStatus(other))) return false;
    const otherRoom = String(other.roomId ?? other.room_id ?? '').trim();
    const otherUnit = normalizeUnitId(other.unitId ?? other.unit_id);
    if (otherRoom !== slotRoom || otherUnit !== slotUnit) return false;
    if (type === 'late') {
      // Un altro ospite arriva lo stesso giorno della partenza: appartamento non libero
      return normalizeIsoDate(other.arrival || other.checkIn || other.check_in) === slotDate;
    }
    // type === 'early': un altro ospite parte lo stesso giorno dell'arrivo
    return normalizeIsoDate(other.departure || other.checkOut || other.check_out) === slotDate;
  });
}

function assessUpsellBooking({
  booking,
  offerType,
  now,
  romeToday,
  reservations,
  allBookings = null,
  optedOutBookingIds = null,
  ignoreWindow = false,
}) {
  const type = normalizeOfferType(offerType);
  if (!type) return { ok: false, code: 'invalid_type' };

  const propertyId = normalizePropertyId(booking?.propertyId ?? booking?.property_id);
  const zone = classifyUpsellZone(propertyId);
  if (!zone) return { ok: false, code: 'zone_excluded', propertyId };

  const roomId = String(booking?.roomId ?? booking?.room_id ?? '').trim();
  const unitId = normalizeUnitId(booking?.unitId ?? booking?.unit_id);
  if (!roomId || !unitId) return { ok: false, code: 'unit_unassigned', zone, propertyId };

  if (bookingRoomQty(booking) > 1) {
    return { ok: false, code: 'multi_unit', zone, propertyId, roomId, unitId };
  }

  const status = bookingStatus(booking);
  if (!ELIGIBLE_BOOKING_STATUSES.has(status)) {
    return { ok: false, code: 'status', zone, propertyId, status };
  }

  if (isUpsellOptedOut(booking, optedOutBookingIds)) {
    return { ok: false, code: 'opted_out', zone, propertyId, roomId, unitId };
  }

  const targetDate = targetDateForOffer(booking, type);
  if (!targetDate) return { ok: false, code: 'missing_date', zone, propertyId };

  const arrival = normalizeIsoDate(booking?.arrival || booking?.checkIn || booking?.check_in);
  const departure = normalizeIsoDate(booking?.departure || booking?.checkOut || booking?.check_out);
  if (arrival && departure && arrival > departure) {
    return { ok: false, code: 'invalid_stay', zone, propertyId, targetDate };
  }

  if (!ignoreWindow) {
    const today = normalizeIsoDate(romeToday) || romeIsoDate(now || new Date());
    const inWindow = type === 'early'
      ? isEarlySendDay(arrival, today)
      : isLateSendDay(departure, today);
    if (!inWindow) {
      return { ok: false, code: 'outside_window', zone, propertyId, targetDate };
    }
  }

  const moment = now instanceof Date ? now : new Date(now || Date.now());
  if (!isOfferOpen(moment, targetDate)) {
    return { ok: false, code: 'cutoff', zone, propertyId, roomId, unitId, targetDate };
  }

  if (hasSameDayTurnover({ booking, offerType: type, targetDate, allBookings })) {
    return { ok: false, code: 'same_day_turnover', zone, propertyId, roomId, unitId, targetDate };
  }

  const slot = evaluateSlot({
    zone,
    targetDate,
    roomId,
    unitId,
    bookingId: booking?.id ?? booking?.bookId ?? booking?.bookingId,
    offerType: type,
    now: moment,
    reservations,
  });

  return {
    ...slot,
    zone,
    propertyId,
    roomId,
    unitId,
    targetDate,
    offerType: type,
  };
}

function guestFacingState({ ownStatus, availabilityCode }) {
  const status = String(ownStatus || '').trim().toLowerCase();
  if (status === 'paid') return 'paid';
  if (status === 'paid_conflict') return 'paid_conflict';
  if (availabilityCode === 'cutoff') return 'cutoff';
  if (availabilityCode === 'unit_collision' || availabilityCode === 'zone_cap') return 'sold_out';
  if (availabilityCode === 'available' || availabilityCode === 'hold_exists' || availabilityCode === 'already_paid') {
    return availabilityCode === 'already_paid' ? 'paid' : 'available';
  }
  return 'unavailable';
}

function guestFacingMessage(state, offerType, lang) {
  return translateGuestMessage(state, offerType, lang);
}

function beds24FlagText(offerType) {
  const type = normalizeOfferType(offerType);
  if (type === 'early') return 'IMPORTANTE: EARLY CHECK-IN 13:00';
  if (type === 'late') return 'IMPORTANTE: LATE CHECK-OUT 12:00';
  return '';
}

function beds24TimePatch(offerType) {
  const type = normalizeOfferType(offerType);
  if (type === 'early') return { arrivalTime: EARLY_TIME };
  // Beds24 v2 ignora departureTime su POST /bookings. Il late check-out
  // resta sul flag rosso, sulla nota e sulla riga fattura da €25.
  return {};
}

function beds24PaidNote(offerType) {
  const flag = beds24FlagText(offerType);
  if (!flag) return '';
  return `${flag} — pagato 25.00 EUR`;
}

function formatItalianDate(isoDate) {
  return formatGuestDate(isoDate, 'it');
}

function buildGuestOfferMessage({ firstName, offerType, targetDate, offerUrl, lang, includeLink = true }) {
  const type = normalizeOfferType(offerType) === 'late' ? 'late' : 'early';
  const code = normalizeSupportedLang(lang) || 'it';
  const copy = offerCopy(code);
  const name = String(firstName || '').trim() || copy.fallbackName;
  const when = formatGuestDate(targetDate, code);
  const cutoff = formatGuestDate(previousIsoDate(targetDate), code);
  if (!includeLink) {
    return [
      copy.greeting(name),
      '',
      copy[type](when),
      copy.limit,
      '',
      copy.confirmNoLink(cutoff, type),
      '',
      copy.signoff,
    ].join('\n');
  }
  const url = appendOfferLang(offerUrl, code);
  return [
    copy.greeting(name),
    '',
    copy[type](when),
    copy.limit,
    '',
    copy.confirm(cutoff),
    url,
    '',
    copy.afterCutoffNote(type),
    '',
    copy.signoff,
  ].join('\n');
}

function buildGuestOfferEmailSubject({ offerType, lang }) {
  const type = normalizeOfferType(offerType) === 'late' ? 'late' : 'early';
  const code = normalizeSupportedLang(lang) || 'it';
  return offerCopy(code).emailSubject(type);
}

function buildStaffWhatsAppMessage({
  offerType,
  propertyName,
  roomName,
  targetDate,
  guestName,
  bookingId,
  beds24Outcome,
}) {
  const type = normalizeOfferType(offerType);
  const label = type === 'late' ? 'Late Check-out 12:00' : 'Early Check-in 13:00';
  const lines = [
    `IMPORTANTE: ${label} pagato (€25).`,
    `Struttura: ${String(propertyName || '').trim() || 'n/d'}`,
    `Camera: ${String(roomName || '').trim() || 'n/d'}`,
    `Data: ${formatItalianDate(targetDate)}`,
    `Ospite: ${String(guestName || '').trim() || 'Ospite'}`,
    `Prenotazione Beds24: ${String(bookingId || '').trim()}`,
  ];
  if (beds24Outcome === 'skipped_locked') {
    lines.push('Beds24: scrittura bloccata su questa struttura. Segna il flag rosso e l\'orario a mano.');
  } else if (beds24Outcome === 'failed') {
    lines.push('Beds24: aggiornamento non riuscito. Segna il flag rosso e l\'orario a mano.');
  } else if (beds24Outcome === 'partial') {
    lines.push('Beds24: flag rosso impostato. Controlla orario e riga da €25.');
  } else if (beds24Outcome === 'paid_conflict') {
    lines.push('ATTENZIONE: il pagamento è arrivato ma il posto non era più libero. Gestire rimborso o spostamento.');
  }
  return lines.join('\n');
}

function appendUniqueLine(existing, line) {
  const note = String(line || '').trim();
  const current = String(existing || '').trim();
  if (!note) return current;
  if (current.includes(note)) return current;
  return current ? `${current}\n${note}` : note;
}

function invoiceAlreadyHasUpsell(items, offerType) {
  const marker = beds24FlagText(offerType);
  return (items || []).some((item) => String(item?.description || '').includes(marker));
}

function timeAlreadyApplied(booking, offerType) {
  const type = normalizeOfferType(offerType);
  // Il late non rilegge departureTime: Beds24 v2 non lo salva. Se il flag
  // c'è già, la nota e la riga da €25 evitano una seconda scrittura.
  if (type === 'late') return true;
  if (type !== 'early') return false;
  return String(booking?.arrivalTime || '').trim().startsWith(EARLY_TIME);
}

function flagAlreadyApplied(booking, offerType) {
  const expected = beds24FlagText(offerType);
  return expected && String(booking?.flagText || '').trim().startsWith(expected);
}

module.exports = {
  ACTIVE_RESERVATION_STATUSES,
  EARLY_TIME,
  ELIGIBLE_BOOKING_STATUSES,
  EXCLUDED_UPSELL_PROPERTIES,
  EXCLUDED_UPSELL_PROPERTY_IDS,
  LATE_TIME,
  MONTEFELTRO_PROPERTY_ID,
  ROME_TZ,
  STANDARD_ARRIVAL_TIME,
  STANDARD_DEPARTURE_TIME,
  UPSELL_CUTOFF_HOUR,
  UPSELL_HOLD_MINUTES,
  UPSELL_PRICE_CENTS,
  UPSELL_PRICE_EUR,
  UPSELL_ZONE_DAILY_CAP,
  VILLA_MARGHERITA_PROPERTY_ID,
  addIsoDays,
  appendOfferLang,
  appendUniqueLine,
  assessUpsellBooking,
  beds24FlagText,
  beds24PaidNote,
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
  formatItalianDate,
  guestFacingMessage,
  guestFacingState,
  invoiceAlreadyHasUpsell,
  isActiveReservation,
  isEarlySendDay,
  isLateSendDay,
  isOfferOpen,
  normalizeIsoDate,
  normalizeOfferType,
  normalizeUnitId,
  previousIsoDate,
  romeIsoDate,
  targetDateForOffer,
  timeAlreadyApplied,
  zonedWallTimeToUtc,
};
