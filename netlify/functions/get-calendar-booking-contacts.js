const {
  getBearerToken,
  getSupabaseUserFromToken,
  normalizeSupabaseUrl,
} = require('./_lib/shared-auth');
const { resolvePmsCalendarScope, canViewApartment } = require('./_lib/pms-calendar-access');

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Headers': 'Content-Type, Authorization',
  'Access-Control-Allow-Methods': 'POST, OPTIONS',
  'Cache-Control': 'private, no-store',
  'Content-Type': 'application/json; charset=utf-8',
};

function respond(statusCode, payload) {
  return {
    statusCode,
    headers: CORS,
    body: JSON.stringify(payload),
  };
}

function normalizeText(value) {
  return String(value || '').normalize('NFKC').trim().toLowerCase().replace(/\s+/g, ' ');
}

function phoneDialTarget(phone) {
  const value = String(phone || '').trim();
  if (!/^\+?[\d\s()./-]+$/.test(value)) return '';
  const dial = value.replace(/[^+\d]/g, '');
  return dial.replace(/\D/g, '').length >= 5 ? dial : '';
}

function contactKey(apartmentId, arrival, departure, first, last) {
  const parts = [apartmentId, arrival, departure, first, last].map(normalizeText);
  return parts.every(Boolean) ? JSON.stringify(parts) : '';
}

exports.handler = async (event) => {
  if (event.httpMethod === 'OPTIONS') {
    return { statusCode: 204, headers: CORS, body: '' };
  }
  if (event.httpMethod !== 'POST') {
    return respond(405, { error: 'Method not allowed' });
  }

  const token = getBearerToken(event.headers || {});
  if (!token) return respond(401, { error: 'Accesso richiesto' });

  const user = await getSupabaseUserFromToken(token);
  if (!user?.id) return respond(401, { error: 'Accesso richiesto' });

  if (user?.app_metadata?.calendar_hide_guests === true) {
    return respond(200, { contacts: [] });
  }

  let payload = {};
  try {
    payload = JSON.parse(event.body || '{}');
  } catch (_error) {
    return respond(400, { error: 'Payload non valido' });
  }

  const bookingIds = [...new Set((payload.bookingIds || []).map((value) => String(value || '').trim()).filter(Boolean))].slice(0, 200);
  if (!bookingIds.length) {
    return respond(200, { contacts: [] });
  }

  const supabaseUrl = normalizeSupabaseUrl(
    process.env.SUPABASE_RUNTIME_URL || process.env.SUPABASE_URL,
    'https://tysxeikqbgebpfyblgeb.supabase.co',
  );
  const serviceKey = process.env.SUPABASE_SERVICE_KEY || process.env.SUPABASE_SERVICE_ROLE_KEY;
  if (!serviceKey) {
    return respond(500, { error: 'SUPABASE_SERVICE_KEY mancante' });
  }

  const supabase = require('@supabase/supabase-js').createClient(supabaseUrl, serviceKey, {
    auth: { autoRefreshToken: false, persistSession: false },
  });

  try {
    const scope = await resolvePmsCalendarScope(supabase, user.email || '');
    if (!scope.canViewAny) {
      return respond(403, { error: 'Forbidden: no calendar access configured' });
    }

    const { data: bookings, error: bookingsError } = await supabase
      .from('bookings')
      .select('beds24_booking_id,apartment_id,guest_first_name,guest_last_name,guest_phone,check_in,check_out')
      .in('beds24_booking_id', bookingIds);

    if (bookingsError) {
      throw new Error(bookingsError.message);
    }

    const visibleBookings = (bookings || []).filter((booking) => canViewApartment(scope, booking.apartment_id));
    const missing = visibleBookings.filter((booking) => !phoneDialTarget(booking.guest_phone));
    const apartmentIds = [...new Set(missing.map((booking) => booking.apartment_id).filter(Boolean))];
    if (!apartmentIds.length) {
      return respond(200, { contacts: [] });
    }

    const starts = missing.map((booking) => String(booking.check_in || '').slice(0, 10)).filter(Boolean).sort();
    const ends = missing.map((booking) => String(booking.check_out || '').slice(0, 10)).filter(Boolean).sort();
    const { data: checkins, error: checkinsError } = await supabase
      .from('ospiti_check_in')
      .select('apartment_id,data_checkin,data_checkout,nome,cognome,telefono,capogruppo_id')
      .in('apartment_id', apartmentIds)
      .lte('data_checkin', ends[ends.length - 1] || '9999-12-31')
      .gt('data_checkout', starts[0] || '0001-01-01')
      .is('capogruppo_id', null)
      .not('telefono', 'is', null);

    if (checkinsError) {
      throw new Error(checkinsError.message);
    }

    const contactsByKey = new Map();
    for (const guest of checkins || []) {
      if (guest.capogruppo_id) continue;
      const phone = String(guest.telefono || '').trim();
      if (!phoneDialTarget(phone)) continue;
      const key = contactKey(guest.apartment_id, guest.data_checkin, guest.data_checkout, guest.nome, guest.cognome);
      if (!key) continue;
      const list = contactsByKey.get(key) || [];
      list.push(phone);
      contactsByKey.set(key, list);
    }

    const bookingCounts = new Map();
    for (const booking of missing) {
      const key = contactKey(
        booking.apartment_id,
        booking.check_in,
        booking.check_out,
        booking.guest_first_name,
        booking.guest_last_name,
      );
      if (!key) continue;
      bookingCounts.set(key, (bookingCounts.get(key) || 0) + 1);
    }

    const contacts = [];
    for (const booking of missing) {
      const key = contactKey(
        booking.apartment_id,
        booking.check_in,
        booking.check_out,
        booking.guest_first_name,
        booking.guest_last_name,
      );
      const phones = contactsByKey.get(key) || [];
      if (!key || bookingCounts.get(key) !== 1 || phones.length !== 1) continue;
      contacts.push({
        bookingId: String(booking.beds24_booking_id),
        phone: phones[0],
        source: 'checkin',
      });
    }

    return respond(200, { contacts });
  } catch (error) {
    console.error('[get-calendar-booking-contacts]', error.message);
    return respond(500, { error: 'Contact lookup unavailable' });
  }
};
