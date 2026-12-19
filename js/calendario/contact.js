// Only explicit guest-contact fields belonging to this booking are eligible.
// Never infer numbers from notes, addresses, booking IDs or other guests.
export function getBookingPhone(booking) {
  const raw = booking?.raw_payload || {};
  const sources = [booking, raw, raw.beds24_request, raw.manual_request];
  for (const source of sources) {
    if (!source || typeof source !== 'object') continue;
    for (const key of ['guest_phone', 'phone', 'mobile', 'guestPhone']) {
      const value = source[key];
      if (typeof value !== 'string' && typeof value !== 'number') continue;
      const phone = String(value).trim();
      if (phone && /\d/.test(phone)) return phone;
    }
  }
  return '';
}

export function phoneDialTarget(phone) {
  const value = String(phone || '').trim();
  // Keep nonstandard source text visible, but never turn it into an unsafe URL.
  if (!/^\+?[\d\s()./-]+$/.test(value)) return '';
  const dial = value.replace(/[^+\d]/g, '');
  return dial.replace(/\D/g, '').length >= 5 ? 'tel:' + dial : '';
}

// Match the lead guest only; a room/date match alone can select another person.
export function mergeCheckinPhones(bookings, checkins) {
  const normalize = value => String(value || '').normalize('NFKC').trim().toLowerCase().replace(/\s+/g, ' ');
  const key = (apartment, arrival, departure, first, last) => {
    const parts = [apartment, arrival, departure, first, last].map(normalize);
    return parts.every(Boolean) ? JSON.stringify(parts) : '';
  };
  const bookingKey = b => key(b.apartment_id, b.check_in, b.check_out, b.guest_first_name, b.guest_last_name);
  const counts = new Map();
  for (const b of bookings) {
    const k = bookingKey(b);
    if (k) counts.set(k, (counts.get(k) || 0) + 1);
  }
  const contacts = new Map();
  for (const guest of checkins) {
    if (guest.capogruppo_id) continue;
    const phone = String(guest.telefono || '').trim();
    if (!phoneDialTarget(phone)) continue;
    const k = key(guest.apartment_id, guest.data_checkin, guest.data_checkout, guest.nome, guest.cognome);
    if (!k) continue;
    const candidates = contacts.get(k) || [];
    candidates.push(phone);
    contacts.set(k, candidates);
  }
  return bookings.map(b => {
    if (getBookingPhone(b)) return b;
    const k = bookingKey(b);
    const phones = contacts.get(k) || [];
    if (counts.get(k) !== 1 || phones.length !== 1) return b;
    return { ...b, guest_phone: phones[0], guest_phone_source: 'checkin' };
  });
}
