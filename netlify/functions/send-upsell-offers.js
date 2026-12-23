/**
 * Invio programmato delle offerte Early Check-in (~48h prima, con recupero
 * il giorno prima) e Late Check-out (mattina del giorno prima della partenza).
 *
 * Regole operative (approvate 22/12/2026):
 * - Link sicuro solo su WhatsApp ed email (zero URL in chat Booking.com finché
 *   UPSELL_BOOKING_LINKS_ENABLED non è true dopo whitelist dominio su Extranet).
 * - Su Booking.com testo pulito con prezzo €25 e orario standard in prima riga.
 * - Un solo invio per prenotazione/tipo/data, solo se l'appartamento è libero
 *   (nessun turnover in giornata sulla stessa unità), zero solleciti dopo le 18:00.
 * - Opt-out singolo via nota Beds24 (#no-upsell), tabella upsell_guest_optouts
 *   o env UPSELL_EXCLUDED_BOOKING_IDS.
 */

const {
  fetchBooking,
  fetchBookingsInWindow,
  fetchProperties,
  formatBeds24DeliveryError,
  sendBookingMessage,
} = require('./_lib/upsell-beds24');
const {
  claimUpsellDispatch,
  completeUpsellDispatch,
  enqueueGuestWhatsAppOffer,
  expireUpsellHolds,
  listOptedOutBookingIds,
  listReservationsForDates,
  lookupGuestContacts,
  requireSupabaseAdmin,
} = require('./_lib/upsell-db');
const { isRealGuestEmail, sendUpsellOfferEmail } = require('./_lib/upsell-email');
const {
  autosendEnabled,
  bookingLinksAllowed,
  excludedBookingIds,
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
  buildGuestOfferEmailSubject,
  buildGuestOfferMessage,
  isBookingComChannel,
  isDirectChannel,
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
    const allowBookingLinks = bookingLinksAllowed();
    const [indexed, { candidates: bookings, allBookings }, dbOptOuts] = await Promise.all([
      fetchProperties(),
      loadCandidateBookings({ today, singleBookingId }),
      listOptedOutBookingIds(supabase),
    ]);
    const optedOutBookingIds = new Set([...dbOptOuts, ...excludedBookingIds()]);
    const types = singleType ? [singleType] : ['early', 'late'];
    const dates = collectDates(bookings, types);
    await expireKnownHolds(supabase, dates);
    const [reservationsRaw, guestContacts] = await Promise.all([
      listReservationsForDates(supabase, dates),
      lookupGuestContacts(supabase, bookings.map((b) => b.id)),
    ]);
    const reservations = reservationsRaw.map(mapReservation);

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
          allBookings,
          optedOutBookingIds,
          ignoreWindow: ignoreWindow && singleBookingId === String(booking.id),
        });
        const propertyName = indexed.properties.get(String(booking.propertyId || '')) || '';
        const roomName = indexed.rooms.get(String(booking.roomId || '')) || '';
        const guestName = [booking.firstName, booking.lastName].filter(Boolean).join(' ').trim();
        const bookingCom = isBookingComChannel(booking);
        const direct = isDirectChannel(booking);
        const includeOtaLink = !bookingCom || allowBookingLinks;
        const contact = resolveGuestContact(booking, guestContacts.get(String(booking.id || '')));

        const item = {
          booking_id: String(booking.id || ''),
          offer_type: offerType,
          guest: guestName,
          property_name: propertyName,
          room_name: roomName,
          target_date: decision.targetDate || '',
          code: decision.code,
          booking_com: bookingCom,
          ota_include_link: !direct && includeOtaLink,
          has_whatsapp_phone: Boolean(contact.phone),
          has_real_email: Boolean(contact.email),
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

        const linkMessage = buildGuestOfferMessage({
          firstName: booking.firstName,
          offerType,
          targetDate: decision.targetDate,
          offerUrl,
          lang: guestLang,
          includeLink: true,
        });
        const otaMessage = buildGuestOfferMessage({
          firstName: booking.firstName,
          offerType,
          targetDate: decision.targetDate,
          offerUrl,
          lang: guestLang,
          includeLink: includeOtaLink,
        });

        const channels = {};
        const errors = [];

        // 1. WhatsApp (link sicuro, accodato per invio da aiutante)
        if (contact.phone) {
          const wa = await enqueueGuestWhatsAppOffer(supabase, {
            dispatchId: claim.dispatch_id,
            bookingId: String(booking.id),
            offerType,
            targetDate: decision.targetDate,
            phone: contact.phone,
            guestName,
            message: linkMessage,
            offerUrl,
          });
          channels.whatsapp = wa.ok ? 'queued' : (wa.reason || wa.error || 'failed');
          if (!wa.ok && !wa.skipped) errors.push(`wa:${wa.error || 'failed'}`);
        } else {
          channels.whatsapp = 'no_phone';
        }

        // 2. Email diretta (link sicuro, solo email reale non alias OTA)
        if (contact.email) {
          const email = await sendUpsellOfferEmail({
            to: contact.email,
            subject: buildGuestOfferEmailSubject({ offerType, lang: guestLang }),
            text: linkMessage,
          });
          channels.email = email.ok ? 'sent' : (email.reason || email.error || 'failed');
          if (!email.ok && !email.skipped) errors.push(`email:${email.error || email.status}`);
        } else {
          channels.email = 'no_real_email';
        }

        // 3. Chat Beds24/OTA (su Booking.com testo pulito senza link finché non è in whitelist; saltato su API/Diretta)
        let otaOk = false;
        if (direct) {
          channels.ota = 'skipped_direct';
        } else {
          const delivery = await sendBookingMessage(booking.id, otaMessage);
          otaOk = delivery.ok;
          const otaError = delivery.ok ? '' : formatBeds24DeliveryError(delivery);
          channels.ota = delivery.ok
            ? (includeOtaLink ? 'sent_with_link' : 'sent_text_only')
            : `failed:${otaError}`;
          if (!delivery.ok) errors.push(`ota:${otaError}`);
        }

        item.channels = channels;
        const anyDelivered = otaOk || channels.whatsapp === 'queued' || channels.email === 'sent';
        if (anyDelivered) {
          await completeUpsellDispatch(supabase, claim.dispatch_id, 'sent', errors.join('; '));
          item.code = 'sent';
          sent += 1;
        } else {
          await completeUpsellDispatch(supabase, claim.dispatch_id, 'failed', errors.join('; ') || 'no_channel_delivered');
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
      booking_links_enabled: allowBookingLinks,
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

function resolveGuestContact(booking, registryContact) {
  const phone = String(registryContact?.phone || booking?.mobile || booking?.phone || '').trim();
  const registryEmail = String(registryContact?.email || '').trim();
  const bookingEmail = String(booking?.email || '').trim();
  const email = isRealGuestEmail(registryEmail)
    ? registryEmail
    : (isRealGuestEmail(bookingEmail) ? bookingEmail : '');
  return { phone, email };
}

async function loadCandidateBookings({ today, singleBookingId }) {
  const earlyFrom = addIsoDays(today, 1);
  const earlyTo = addIsoDays(today, 2);
  const lateDay = addIsoDays(today, 1);
  const [arrivals, departures] = await Promise.all([
    fetchBookingsInWindow({ arrivalFrom: earlyFrom, arrivalTo: earlyTo }),
    fetchBookingsInWindow({ departureFrom: lateDay, departureTo: earlyTo }),
  ]);
  const byId = new Map();
  [...arrivals, ...departures].forEach((booking) => {
    if (booking?.id != null) byId.set(String(booking.id), booking);
  });
  const allBookings = [...byId.values()];
  if (singleBookingId) {
    const single = byId.get(String(singleBookingId)) || await fetchBooking(singleBookingId);
    if (single && !byId.has(String(single.id))) allBookings.push(single);
    return { candidates: single ? [single] : [], allBookings };
  }
  return { candidates: allBookings, allBookings };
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
