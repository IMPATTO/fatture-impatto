const { applyPaidUpsell, fetchBooking } = require('./upsell-beds24');
const {
  confirmUpsellPayment,
  countWhatsAppAlerts,
  enqueueWhatsAppAlerts,
  getReservation,
  getReservationByBooking,
  markBeds24Sync,
  whatsAppPhones,
} = require('./upsell-db');
const {
  buildStaffWhatsAppMessage,
  formatItalianDate,
  UPSELL_PRICE_CENTS,
} = require('./upsell-rules');

function beds24Done(status) {
  return ['applied', 'partial', 'skipped_locked'].includes(String(status || ''));
}

async function fulfillPaidUpsell({
  supabase,
  reservationId,
  bookingId,
  offerType,
  sessionId,
  paymentIntentId,
}) {
  let reservation = reservationId
    ? await getReservation(supabase, reservationId)
    : await getReservationByBooking(supabase, bookingId, offerType);
  if (!reservation) {
    return { ok: false, code: 'not_found', httpStatus: 404 };
  }

  const confirmation = await confirmUpsellPayment(supabase, {
    reservationId: reservation.id,
    sessionId,
    paymentIntentId,
    amountCents: UPSELL_PRICE_CENTS,
  });
  if (!confirmation?.ok) {
    return { ok: false, code: confirmation?.code || 'confirm_failed', httpStatus: 409 };
  }

  reservation = await getReservation(supabase, reservation.id);
  const outcomeCode = confirmation.code === 'paid_conflict' ? 'paid_conflict' : confirmation.code;
  let beds24Outcome = reservation.beds24_sync_status || '';

  if (outcomeCode === 'paid_conflict') {
    beds24Outcome = 'paid_conflict';
    await markBeds24Sync(supabase, reservation.id, 'paid_conflict', { reason: 'slot_lost' });
  } else if (!beds24Done(beds24Outcome)) {
    try {
      const booking = await fetchBooking(reservation.beds24_booking_id);
      if (!booking) throw new Error('Prenotazione Beds24 non trovata');
      const applied = await applyPaidUpsell({ booking, offerType: reservation.offer_type });
      beds24Outcome = applied.status;
      await markBeds24Sync(supabase, reservation.id, applied.status, applied.detail);
    } catch (error) {
      beds24Outcome = 'failed';
      await markBeds24Sync(supabase, reservation.id, 'failed', { message: error.message });
      console.error('[upsell] beds24 apply', error.message);
    }
  }

  const alertCount = await countWhatsAppAlerts(supabase, reservation.id);
  if (alertCount < 2) {
    const message = buildStaffWhatsAppMessage({
      offerType: reservation.offer_type,
      propertyName: reservation.property_name,
      roomName: reservation.room_name,
      targetDate: reservation.target_date,
      guestName: reservation.guest_name,
      bookingId: reservation.beds24_booking_id,
      beds24Outcome,
    });
    await enqueueWhatsAppAlerts(supabase, {
      reservationId: reservation.id,
      message,
      phones: whatsAppPhones(),
    });
  }

  return {
    ok: true,
    code: outcomeCode === 'already_paid' ? 'paid' : outcomeCode,
    reservationId: reservation.id,
    beds24Outcome,
    targetDateLabel: formatItalianDate(reservation.target_date),
  };
}

module.exports = {
  fulfillPaidUpsell,
};
