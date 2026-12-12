const { fetchBooking, fetchProperties } = require('./upsell-beds24');
const {
  expireUpsellHolds,
  listReservationsForDates,
} = require('./upsell-db');
const { verifyUpsellToken } = require('./upsell-token');
const {
  assessUpsellBooking,
  formatItalianDate,
  guestFacingMessage,
  guestFacingState,
  normalizeIsoDate,
  normalizeOfferType,
  EARLY_TIME,
  LATE_TIME,
  STANDARD_ARRIVAL_TIME,
  STANDARD_DEPARTURE_TIME,
  UPSELL_PRICE_CENTS,
  UPSELL_PRICE_EUR,
} = require('./upsell-rules');

function guestName(booking, reservation) {
  const fromBooking = [booking?.firstName, booking?.lastName].filter(Boolean).join(' ').trim();
  return fromBooking || String(reservation?.guest_name || '').trim() || 'Ospite';
}

function mapReservation(row) {
  return {
    id: row.id,
    zone: row.zone,
    targetDate: normalizeIsoDate(row.target_date),
    roomId: row.room_id,
    unitId: row.unit_id,
    bookingId: row.beds24_booking_id,
    offerType: row.offer_type,
    status: row.status,
    holdExpiresAt: row.hold_expires_at,
    stripeSessionId: row.stripe_session_id,
    propertyName: row.property_name,
    roomName: row.room_name,
    beds24SyncStatus: row.beds24_sync_status,
  };
}

async function propertyNames(propertyId, roomId) {
  try {
    const indexed = await fetchProperties();
    return {
      propertyName: indexed.properties.get(String(propertyId || '')) || '',
      roomName: indexed.rooms.get(String(roomId || '')) || '',
    };
  } catch (error) {
    console.error('[upsell] property names', error.message);
    return { propertyName: '', roomName: '' };
  }
}

async function loadOfferContext({ supabase, token, now = new Date() }) {
  const parsed = verifyUpsellToken(token);
  if (!parsed) {
    return { state: 'invalid', message: guestFacingMessage('invalid') };
  }

  const booking = await fetchBooking(parsed.bookingId);
  if (!booking) {
    return {
      state: 'unavailable',
      message: guestFacingMessage('unavailable', parsed.offerType),
      bookingId: parsed.bookingId,
      offerType: parsed.offerType,
    };
  }

  const names = await propertyNames(booking.propertyId, booking.roomId);
  const preview = assessUpsellBooking({
    booking,
    offerType: parsed.offerType,
    now,
    reservations: [],
    ignoreWindow: true,
  });

  let reservations = [];
  let own = null;
  if (preview.targetDate && preview.zone) {
    await expireUpsellHolds(supabase, preview.zone, preview.targetDate);
    const rows = await listReservationsForDates(supabase, [preview.targetDate]);
    reservations = rows.map(mapReservation);
    own = reservations.find((row) => (
      row.bookingId === String(booking.id)
      && row.offerType === parsed.offerType
      && ['pending', 'paid', 'paid_conflict'].includes(row.status)
    )) || null;
  }

  const decision = assessUpsellBooking({
    booking,
    offerType: parsed.offerType,
    now,
    reservations,
    ignoreWindow: true,
  });
  const state = guestFacingState({
    ownStatus: own?.status,
    availabilityCode: decision.code,
  });

  const propertyName = names.propertyName || own?.propertyName || `Struttura ${booking.propertyId || ''}`.trim();
  const roomName = names.roomName || own?.roomName || `Camera ${booking.roomId || ''}`.trim();
  const offer = {
    type: parsed.offerType,
    label: parsed.offerType === 'late' ? 'Late Check-out' : 'Early Check-in',
    time: parsed.offerType === 'late' ? LATE_TIME : EARLY_TIME,
    standard_time: parsed.offerType === 'late' ? STANDARD_DEPARTURE_TIME : STANDARD_ARRIVAL_TIME,
    price_cents: UPSELL_PRICE_CENTS,
    price_label: `€${UPSELL_PRICE_EUR}`,
    target_date: decision.targetDate || preview.targetDate || '',
    target_date_label: formatItalianDate(decision.targetDate || preview.targetDate || ''),
    property_name: propertyName,
    room_name: roomName,
    guest_name: guestName(booking, own),
    zone: decision.zone || preview.zone || null,
  };

  return {
    state,
    message: state === 'available' ? '' : guestFacingMessage(state, parsed.offerType),
    offer,
    booking,
    bookingId: String(booking.id),
    offerType: parsed.offerType,
    decision,
    own,
    guestEmail: String(booking.email || '').trim(),
  };
}

function publicOfferPayload(context) {
  return {
    ok: context.state !== 'invalid',
    state: context.state,
    message: context.message || '',
    offer: context.offer || null,
  };
}

module.exports = {
  guestName,
  loadOfferContext,
  mapReservation,
  normalizeOfferType,
  publicOfferPayload,
};
