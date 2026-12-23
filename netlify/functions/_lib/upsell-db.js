const crypto = require('crypto');
const { createClient } = require('@supabase/supabase-js');
const { normalizeSupabaseUrl } = require('./shared-auth');
const { UPSELL_HOLD_MINUTES } = require('./upsell-rules');

function getSupabaseAdmin() {
  const rawUrl = String(process.env.SUPABASE_RUNTIME_URL || process.env.SUPABASE_URL || '').trim();
  const key = String(process.env.SUPABASE_SERVICE_ROLE_KEY || process.env.SUPABASE_SERVICE_KEY || '').trim();
  if (!rawUrl || !key) return null;
  return createClient(normalizeSupabaseUrl(rawUrl), key, {
    auth: { autoRefreshToken: false, persistSession: false },
  });
}

function requireSupabaseAdmin() {
  const supabase = getSupabaseAdmin();
  if (!supabase) {
    throw Object.assign(new Error('Configurazione Supabase mancante'), { statusCode: 500 });
  }
  return supabase;
}

function unwrapRpc(data) {
  if (Array.isArray(data)) return data[0] || null;
  return data || null;
}

async function rpc(supabase, name, args) {
  const { data, error } = await supabase.rpc(name, args);
  if (error) {
    const wrapped = new Error(error.message || `RPC ${name} fallita`);
    wrapped.statusCode = 500;
    throw wrapped;
  }
  return unwrapRpc(data);
}

async function reserveUpsellSlot(supabase, input) {
  return rpc(supabase, 'reserve_upsell_slot', {
    p_zone: input.zone,
    p_target_date: input.targetDate,
    p_room_id: input.roomId,
    p_unit_id: input.unitId,
    p_booking_id: input.bookingId,
    p_offer_type: input.offerType,
    p_hold_minutes: input.holdMinutes || UPSELL_HOLD_MINUTES,
    p_guest_name: input.guestName || '',
    p_guest_email: input.guestEmail || '',
    p_property_id: input.propertyId || '',
    p_property_name: input.propertyName || '',
    p_room_name: input.roomName || '',
  });
}

async function confirmUpsellPayment(supabase, input) {
  return rpc(supabase, 'confirm_upsell_payment', {
    p_reservation_id: input.reservationId,
    p_stripe_session_id: input.sessionId || '',
    p_payment_intent_id: input.paymentIntentId || '',
    p_amount_cents: input.amountCents,
  });
}

async function releaseUpsellHold(supabase, bookingId, offerType) {
  return rpc(supabase, 'release_upsell_hold', {
    p_booking_id: String(bookingId),
    p_offer_type: offerType,
  });
}

async function expireUpsellHolds(supabase, zone, targetDate) {
  return rpc(supabase, 'expire_upsell_holds', {
    p_zone: zone,
    p_target_date: targetDate,
  });
}

async function attachUpsellStripeSession(supabase, reservationId, sessionId) {
  return rpc(supabase, 'attach_upsell_stripe_session', {
    p_reservation_id: reservationId,
    p_stripe_session_id: sessionId,
  });
}

async function claimUpsellDispatch(supabase, input) {
  return rpc(supabase, 'claim_upsell_dispatch', {
    p_booking_id: input.bookingId,
    p_offer_type: input.offerType,
    p_target_date: input.targetDate,
    p_zone: input.zone,
  });
}

async function completeUpsellDispatch(supabase, dispatchId, status, error) {
  return rpc(supabase, 'complete_upsell_dispatch', {
    p_dispatch_id: dispatchId,
    p_status: status,
    p_error: error || '',
  });
}

async function listReservationsForDates(supabase, dates) {
  const uniqueDates = [...new Set((dates || []).filter(Boolean))];
  if (!uniqueDates.length) return [];
  const { data, error } = await supabase
    .from('upsell_reservations')
    .select('id, zone, target_date, room_id, unit_id, beds24_booking_id, offer_type, status, hold_expires_at, guest_name, property_name, room_name, property_id, beds24_sync_status, stripe_session_id, paid_at')
    .in('target_date', uniqueDates)
    .in('status', ['pending', 'paid', 'paid_conflict', 'released', 'expired']);
  if (error) throw Object.assign(new Error(error.message), { statusCode: 500 });
  return data || [];
}

async function getReservation(supabase, reservationId) {
  const { data, error } = await supabase
    .from('upsell_reservations')
    .select('*')
    .eq('id', reservationId)
    .maybeSingle();
  if (error) throw Object.assign(new Error(error.message), { statusCode: 500 });
  return data || null;
}

async function getReservationByBooking(supabase, bookingId, offerType) {
  const { data, error } = await supabase
    .from('upsell_reservations')
    .select('*')
    .eq('beds24_booking_id', String(bookingId))
    .eq('offer_type', offerType)
    .maybeSingle();
  if (error) throw Object.assign(new Error(error.message), { statusCode: 500 });
  return data || null;
}

async function markBeds24Sync(supabase, reservationId, status, detail) {
  const { error } = await supabase
    .from('upsell_reservations')
    .update({
      beds24_sync_status: status,
      beds24_sync_detail: detail || null,
      updated_at: new Date().toISOString(),
    })
    .eq('id', reservationId);
  if (error) throw Object.assign(new Error(error.message), { statusCode: 500 });
}

async function enqueueWhatsAppAlerts(supabase, { reservationId, message, phones }) {
  const rows = ['serena', 'vanessa'].map((recipient) => ({
    reservation_id: reservationId,
    recipient,
    phone: String(phones?.[recipient] || '').trim() || null,
    message,
    status: 'pending',
  }));
  const { error } = await supabase
    .from('upsell_whatsapp_alerts')
    .upsert(rows, { onConflict: 'reservation_id,recipient', ignoreDuplicates: true });
  if (error) throw Object.assign(new Error(error.message), { statusCode: 500 });
}

async function countWhatsAppAlerts(supabase, reservationId) {
  const { count, error } = await supabase
    .from('upsell_whatsapp_alerts')
    .select('id', { count: 'exact', head: true })
    .eq('reservation_id', reservationId);
  if (error) throw Object.assign(new Error(error.message), { statusCode: 500 });
  return count || 0;
}

async function recordStripeEvent(supabase, { eventId, eventType, reservationId, outcome }) {
  const { error } = await supabase
    .from('upsell_stripe_events')
    .upsert({
      event_id: eventId,
      event_type: eventType,
      reservation_id: reservationId || null,
      outcome: outcome || null,
    }, { onConflict: 'event_id' });
  if (error) {
    console.error('[upsell] stripe event log', error.message);
  }
}

function whatsAppPhones() {
  return {
    serena: String(process.env.UPSELL_WHATSAPP_SERENA || '').trim(),
    vanessa: String(process.env.UPSELL_WHATSAPP_VANESSA || '').trim(),
  };
}

function newClaimToken() {
  return crypto.randomUUID();
}


async function listOptedOutBookingIds(supabase) {
  try {
    const { data, error } = await supabase
      .from('upsell_guest_optouts')
      .select('beds24_booking_id');
    if (error) {
      if (/does not exist|schema cache/i.test(String(error.message || ''))) return new Set();
      throw error;
    }
    return new Set((data || []).map((row) => String(row.beds24_booking_id || '').trim()).filter(Boolean));
  } catch (error) {
    console.warn('[upsell-db] listOptedOutBookingIds fallback:', error.message);
    return new Set();
  }
}

async function lookupGuestContacts(supabase, bookingIds) {
  const ids = [...new Set((bookingIds || []).map((id) => String(id || '').trim()).filter(Boolean))];
  const map = new Map();
  if (!ids.length) return map;
  try {
    const { data, error } = await supabase
      .from('guest_registry')
      .select('beds24_booking_id, phone, email, email_is_platform_alias')
      .in('beds24_booking_id', ids);
    if (error) {
      console.warn('[upsell-db] lookupGuestContacts fallback:', error.message);
      return map;
    }
    (data || []).forEach((row) => {
      const id = String(row.beds24_booking_id || '').trim();
      if (!id) return;
      map.set(id, {
        phone: String(row.phone || '').trim(),
        email: row.email_is_platform_alias ? '' : String(row.email || '').trim(),
      });
    });
  } catch (error) {
    console.warn('[upsell-db] lookupGuestContacts error:', error.message);
  }
  return map;
}

async function enqueueGuestWhatsAppOffer(supabase, input) {
  try {
    const { data, error } = await supabase
      .from('upsell_guest_whatsapp_queue')
      .upsert(
        {
          dispatch_id: input.dispatchId || null,
          beds24_booking_id: String(input.bookingId || ''),
          offer_type: input.offerType,
          target_date: input.targetDate,
          phone: String(input.phone || '').trim(),
          guest_name: String(input.guestName || '').trim(),
          message: String(input.message || ''),
          offer_url: String(input.offerUrl || ''),
          status: 'pending',
        },
        { onConflict: 'beds24_booking_id,offer_type,target_date', ignoreDuplicates: true },
      )
      .select('id')
      .maybeSingle();
    if (error) {
      if (/does not exist|schema cache/i.test(String(error.message || ''))) {
        return { ok: false, skipped: true, reason: 'whatsapp_queue_table_missing' };
      }
      return { ok: false, skipped: false, error: error.message };
    }
    return { ok: true, id: data?.id || null };
  } catch (error) {
    return { ok: false, skipped: false, error: error.message };
  }
}

module.exports = {
  attachUpsellStripeSession,
  claimUpsellDispatch,
  completeUpsellDispatch,
  enqueueGuestWhatsAppOffer,
  listOptedOutBookingIds,
  lookupGuestContacts,
  confirmUpsellPayment,
  countWhatsAppAlerts,
  enqueueWhatsAppAlerts,
  expireUpsellHolds,
  getReservation,
  getReservationByBooking,
  getSupabaseAdmin,
  listReservationsForDates,
  markBeds24Sync,
  newClaimToken,
  recordStripeEvent,
  releaseUpsellHold,
  requireSupabaseAdmin,
  reserveUpsellSlot,
  whatsAppPhones,
};
