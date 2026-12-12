/**
 * Invio programmato delle offerte Early Check-in (~48h prima, con recupero
 * il giorno prima) e Late Check-out (mattina del giorno prima della partenza).
 * Resta fermo finché UPSELL_AUTOSEND_ENABLED non è true.
 * Un invio di prova di una sola prenotazione richiede x-internal-key e confirm=1.
 */

const { fetchBooking, fetchBookingsInWindow, fetchProperties, sendBookingMessage } = require('./_lib/upsell-beds24');
const {
  claimUpsellDispatch,
  completeUpsellDispatch,
  expireUpsellHolds,
  listReservationsForDates,
  requireSupabaseAdmin,
} = require('./_lib/upsell-db');
const {
  autosendEnabled,
  internalAuthorized,
  isPlatformSchedule,
  json,
  readBoolean,
  resolvePortalBaseUrl,
} = require('./_lib/upsell-http');
const { mapReservation } = require('./_lib/upsell-offer');
const { appendOfferLang, detectGuestLanguage } = require('./_lib/upsell-i18n');
const {
  addIsoDays,
  assessUpsellBooking,
  buildGuestOfferMessage,
  romeIsoDate,
} = require('./_lib/upsell-rules');
const { signUpsellToken } = require('./_lib/upsell-token');

const SCHEDULE = '0 6 * * *';
const MAX_SENDS = 100;

exports.config = {
  schedule: SCHEDULE,
};

exports.handler = async (event) => {
  if (event.httpMethod === 'OPTIONS') return json(204, {});
  const scheduled = isPlatformSchedule(event);
  const internal = internalAuthorized(event);
  if (event.httpMethod && !scheduled && !internal) return json(401, { ok: false, error: 'Unauthorized' });
  if (event.httpMethod && scheduled && !internal && !autosendEnabled()) {
    return json(200, { ok: true, skipped: true, reason: 'UPSELL_AUTOSEND_ENABLED non è true' });
  }
  if (!event.httpMethod && !autosendEnabled()) {
    return json(200, { ok: true, skipped: true, reason: 'UPSELL_AUTOSEND_ENABLED non è true' });
  }

  const query = event.queryStringParameters || {};
  const confirm = readBoolean(query.confirm);
  const manual = Boolean(event.httpMethod) && internal;
  const dryRun = manual ? !confirm : false;
  const singleBookingId = internal ? String(query.bookingId || '').trim() : '';
  const singleType = internal ? String(query.type || '').trim().toLowerCase() : '';
  const ignoreWindow = internal && readBoolean(query.ignoreWindow);

  if (event.httpMethod && confirm && !autosendEnabled() && !singleBookingId) {
    return json(409, {
      ok: false,
      error: 'Invio di massa disattivato. Imposta UPSELL_AUTOSEND_ENABLED=true oppure passa bookingId per una prova singola.',
    });
  }
  if (event.httpMethod && confirm && singleBookingId && !singleType) {
    return json(400, { ok: false, error: 'Per la prova singola indica type=early oppure type=late.' });
  }

  try {
    const supabase = requireSupabaseAdmin();
    const now = new Date();
    const today = romeIsoDate(now);
    const baseUrl = resolvePortalBaseUrl(event);
    const indexed = await fetchProperties();
    const bookings = await loadCandidateBookings({ today, singleBookingId });
    const types = singleType ? [singleType] : ['early', 'late'];
    const dates = collectDates(bookings, types);
    await expireKnownHolds(supabase, dates);
    const reservations = (await listReservationsForDates(supabase, dates)).map(mapReservation);

    const preview = [];
    let sent = 0;
    let failed = 0;
    for (const booking of bookings) {
      for (const offerType of types) {
        if (sent >= MAX_SENDS) break;
        const decision = assessUpsellBooking({
          booking,
          offerType,
          now,
          romeToday: today,
          reservations,
          ignoreWindow: ignoreWindow && singleBookingId === String(booking.id),
        });
        const propertyName = indexed.properties.get(String(booking.propertyId || '')) || '';
        const roomName = indexed.rooms.get(String(booking.roomId || '')) || '';
        const item = {
          booking_id: String(booking.id || ''),
          offer_type: offerType,
          guest: [booking.firstName, booking.lastName].filter(Boolean).join(' ').trim(),
          property_name: propertyName,
          room_name: roomName,
          target_date: decision.targetDate || '',
          code: decision.code,
        };

        if (!['available', 'hold_exists'].includes(decision.code)) {
          preview.push(item);
          continue;
        }
        if (!baseUrl) {
          item.code = 'missing_base_url';
          preview.push(item);
          failed += 1;
          continue;
        }

        let token = '';
        try {
          token = signUpsellToken({ bookingId: booking.id, offerType });
        } catch (error) {
          item.code = 'missing_token_secret';
          item.error = error.message;
          preview.push(item);
          failed += 1;
          continue;
        }
        const guestLang = detectGuestLanguage(booking).lang;
        const offerUrl = appendOfferLang(
          `${baseUrl}/upsell.html?t=${encodeURIComponent(token)}`,
          guestLang,
        );
        item.offer_url = offerUrl;
        item.guest_lang = guestLang;
        if (dryRun) {
          item.code = 'would_send';
          preview.push(item);
          continue;
        }

        const claim = await claimUpsellDispatch(supabase, {
          bookingId: String(booking.id),
          offerType,
          targetDate: decision.targetDate,
          zone: decision.zone,
        });
        if (!claim?.ok) {
          item.code = 'already_sent';
          preview.push(item);
          continue;
        }

        const message = buildGuestOfferMessage({
          firstName: booking.firstName,
          offerType,
          targetDate: decision.targetDate,
          offerUrl,
          lang: guestLang,
        });
        const delivery = await sendBookingMessage(booking.id, message);
        if (delivery.ok) {
          await completeUpsellDispatch(supabase, claim.dispatch_id, 'sent', '');
          item.code = 'sent';
          sent += 1;
        } else {
          await completeUpsellDispatch(supabase, claim.dispatch_id, 'failed', `HTTP ${delivery.status}`);
          item.code = 'send_failed';
          failed += 1;
        }
        preview.push(item);
      }
    }

    const payload = {
      ok: true,
      dry_run: dryRun,
      autosend_enabled: autosendEnabled(),
      schedule_utc: SCHEDULE,
      rome_today: today,
      considered: preview.length,
      sent,
      failed,
    };
    if (internal) payload.results = preview.slice(0, 200);
    return json(200, payload);
  } catch (error) {
    console.error('[send-upsell-offers]', error.message);
    return json(error.statusCode || 500, { ok: false, error: error.message || 'Invio offerte non riuscito' });
  }
};

async function loadCandidateBookings({ today, singleBookingId }) {
  if (singleBookingId) {
    const booking = await fetchBooking(singleBookingId);
    return booking ? [booking] : [];
  }
  const earlyFrom = addIsoDays(today, 1);
  const earlyTo = addIsoDays(today, 2);
  const lateDay = addIsoDays(today, 1);
  const [arrivals, departures] = await Promise.all([
    fetchBookingsInWindow({ arrivalFrom: earlyFrom, arrivalTo: earlyTo }),
    fetchBookingsInWindow({ departureFrom: lateDay, departureTo: lateDay }),
  ]);
  const byId = new Map();
  [...arrivals, ...departures].forEach((booking) => {
    if (booking?.id != null) byId.set(String(booking.id), booking);
  });
  return [...byId.values()];
}

function collectDates(bookings, types) {
  const dates = new Set();
  bookings.forEach((booking) => {
    if (types.includes('early') && booking.arrival) dates.add(String(booking.arrival).slice(0, 10));
    if (types.includes('late') && booking.departure) dates.add(String(booking.departure).slice(0, 10));
  });
  return [...dates].filter((date) => /^\d{4}-\d{2}-\d{2}$/.test(date));
}

async function expireKnownHolds(supabase, dates) {
  for (const targetDate of dates) {
    await expireUpsellHolds(supabase, 'montefeltro', targetDate);
    await expireUpsellHolds(supabase, 'riviera', targetDate);
  }
}
