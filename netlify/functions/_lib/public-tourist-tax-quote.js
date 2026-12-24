'use strict';
const { beds24Fetch } = require('./shared-auth');
const { hostCollectsTouristTaxOnAirbnb, resolveReviewedPropertyId, gabicceTaxableNights, isSeasonalTouristTaxProperty } = require('./host-collected-tourist-tax-properties');
const { resolveAuthoritativeBooking, hasStrongBookingIdentityMatch, selectAuthoritativeBooking, normalizeSourceChannelHint } = require('./guest-access-policy');
const text = value => String(value ?? '').trim();
const taxDescription = value => /^(?:tassa\s+(?:di\s+)?soggiorno|imposta\s+(?:di\s+)?soggiorno|city\s+tax|tourist\s+tax)$/i.test(text(value));
function quoteError(code, message, statusCode = 409) { return Object.assign(new Error(message), { code, statusCode, publicMessage: message }); }
const positiveId = value => /^\d+$/.test(text(value)) && Number(value) > 0 ? text(value) : '';
const noBooking = () => quoteError('BOOKING_MATCH_REQUIRED', 'Non riesco ad abbinare i dati alla prenotazione. Controlla nome, cognome e date oppure contatta l’assistenza.');
const unavailable = () => quoteError('TAX_QUOTE_UNAVAILABLE', 'Non riesco a verificare la prenotazione in questo momento. Riprova tra poco: nessun pagamento è stato richiesto.', 503);

async function fetchLiveBookings(params, {fetchImpl, rawKey} = {}) {
  const key = rawKey || process.env.BEDS24_REFRESH_TOKEN || process.env.BEDS24_API_KEY;
  if (!key) throw unavailable();
  const signal = AbortSignal.timeout(9000);
  const boundedFetch = (url, options = {}) => (fetchImpl || fetch)(url, {...options, signal});
  const rows = [];
  try {
    // Never accept a unique match from an incomplete first page, and never
    // follow a provider-supplied URL outside this fixed endpoint and scope.
    for (let page = 1; page <= 3; page++) {
      const query = new URLSearchParams(params);
      query.set('page', String(page));
      query.set('includeInvoiceItems', 'true'); query.set('includeInfoItems', 'true'); query.set('includeGuests', 'false');
      const response = await beds24Fetch('/bookings?' + query, key, {method: 'GET'}, {fetchImpl: boundedFetch});
      if (!response.ok) throw Error('Unavailable');
      const result = await response.json();
      if (result.success === false || !Array.isArray(result.data)) throw Error('Invalid response');
      rows.push(...result.data);
      if (rows.length > 300) throw Error('Result limit');
      if (result.pages?.nextPageExists !== true) return rows;
    }
  } catch (_) { throw unavailable(); }
  throw unavailable();
}

async function resolveLivePublicBooking(supabase, {apartmentId, payload = {}, fetchImpl, rawKey} = {}) {
  if (!apartmentId || !/^\d{4}-\d{2}-\d{2}$/.test(text(payload.data_checkin))
      || !/^\d{4}-\d{2}-\d{2}$/.test(text(payload.data_checkout)) || payload.data_checkout <= payload.data_checkin) throw noBooking();
  const [apartmentResult, unitResult] = await Promise.all([
    supabase.from('apartments').select('id,attivo,beds24_property_id,beds24_calendar_room_id,beds24_room_id')
      .eq('id', apartmentId).eq('attivo', true).maybeSingle(),
    supabase.from('apartment_units').select('apartment_id,beds24_room_id,beds24_unit_index,active')
      .eq('apartment_id', apartmentId).eq('active', true).limit(101),
  ]);
  if (apartmentResult.error || unitResult.error || !Array.isArray(unitResult.data) || unitResult.data.length > 100) throw unavailable();
  const apartment = apartmentResult.data;
  if (!apartment || apartment.attivo !== true || text(apartment.id) !== text(apartmentId)) throw noBooking();
  const propertyId = positiveId(apartment.beds24_property_id);
  if (!propertyId) throw noBooking();
  const rooms = new Map();
  for (const unit of unitResult.data) {
    if (unit.active !== true || text(unit.apartment_id) !== text(apartmentId)) continue;
    const roomId = positiveId(unit.beds24_room_id), unitId = positiveId(unit.beds24_unit_index);
    if (!roomId || !unitId) continue;
    if (!rooms.has(roomId)) rooms.set(roomId, new Set());
    rooms.get(roomId).add(Number(unitId));
  }
  // Historical beds24_room_id often contains the property ID. It is not a
  // valid substitute for the inventory room in that case.
  const canonicalRoom = positiveId(apartment.beds24_calendar_room_id)
    || (text(apartment.beds24_room_id) !== propertyId ? positiveId(apartment.beds24_room_id) : '');
  if (canonicalRoom && !rooms.has(canonicalRoom)) rooms.set(canonicalRoom, new Set([1]));
  if (!rooms.size) throw noBooking();
  const params = new URLSearchParams({propertyId, arrival: payload.data_checkin, departure: payload.data_checkout});
  for (const roomId of rooms.keys()) params.append('roomId', roomId);
  const rows = await fetchLiveBookings(params, {fetchImpl, rawKey});
  const matches = rows.filter(row => {
    const unitId = row.unitId == null || Number(row.unitId) === 0 ? 1 : Number(row.unitId);
    return positiveId(row.id) && text(row.propertyId) === propertyId && rooms.get(text(row.roomId))?.has(unitId)
      && ['new', 'confirmed'].includes(text(row.status))
      && text(row.arrival) === text(payload.data_checkin) && text(row.departure) === text(payload.data_checkout);
  });
  const selected = selectAuthoritativeBooking(matches.map(row => ({...row,
    beds24_booking_id: text(row.id), apartment_id: apartmentId, check_in: row.arrival, check_out: row.departure,
    guest_first_name: row.firstName, guest_last_name: row.lastName, guest_email: row.email,
    guest_phone: text(row.phone) || text(row.mobile)})), {...payload, apartment_id: apartmentId});
  if (!selected) throw noBooking();
  const live = matches.find(row => text(row.id) === text(selected.id));
  const adults = Number(live.numAdult), children = Number(live.numChild ?? 0);
  if (!Number.isInteger(adults) || adults < 1 || !Number.isInteger(children) || children < 0 || adults + children > 1000) throw unavailable();
  const channel = normalizeSourceChannelHint(live.channel || live.apiSource || live.referer);
  const booking = {beds24_booking_id: text(live.id), beds24_property_id: propertyId, beds24_room_id: text(live.roomId),
    beds24_unit_id: Number(live.unitId) || 1, apartment_id: apartmentId,
    check_in: text(live.arrival), check_out: text(live.departure), status: text(live.status),
    guest_first_name: live.firstName, guest_last_name: live.lastName, guest_email: live.email,
    guest_phone: text(live.phone) || text(live.mobile), num_adults: adults, num_children: children,
    channel, channel_normalized: channel};
  return {booking, live};
}
function extractTouristTaxCharge(booking) {
  // The top-level Beds24 tax field also means VAT; zero there is not an exemption.
  const items = (Array.isArray(booking?.invoiceItems) ? booking.invoiceItems : []).filter(i => taxDescription(i.description));
  if (items.length !== 1) throw quoteError('TAX_QUOTE_UNAVAILABLE', 'Importo della tassa non ancora confermato per questa prenotazione. Contatta l’assistenza prima di pagare.');
  const item = items[0], amount = Number(item.lineTotal), computed = Number(item.qty) * Number(item.amount);
  if (item.type !== 'charge' || text(item.status) || !Number.isFinite(amount) || amount <= 0 || !Number.isFinite(computed) || Math.abs(amount - computed) > 0.011 || Math.round(amount * 100) <= 0) {
    throw quoteError('TAX_QUOTE_UNAVAILABLE', 'La tassa di questa prenotazione richiede una verifica dell’assistenza. Non effettuare un nuovo pagamento.');
  }
  return { amount: Math.round(amount * 100) / 100, currency: 'EUR', source: 'beds24_invoice_items', taxItemIds: [text(item.id)] };
}
function eachNightUtc(arrival, departure, visit) {
  const start = Date.parse(text(arrival) + 'T00:00:00Z'), end = Date.parse(text(departure) + 'T00:00:00Z');
  if (!Number.isFinite(start) || !Number.isFinite(end) || end <= start) return null;
  const nights = Math.ceil((end - start) / 86400000);
  if (nights < 1 || nights > 400) return null;
  for (let night = start; night < end; night += 86400000) visit(night);
  return nights;
}
function taxablePeople(live, minAge) {
  const adults = Number(live?.numAdult), children = Number(live?.numChild || 0);
  if (!Number.isInteger(adults) || adults < 1 || adults > 1000 || !Number.isInteger(children) || children < 0 || children > 1000) return null;
  if (!minAge || !children) return adults + children;
  const childAges = Array.isArray(live.childrenAges) ? live.childrenAges : [];
  if (childAges.length !== children || childAges.some(age => !Number.isInteger(Number(age)) || Number(age) < 0 || Number(age) > 17)) {
    // Missing ages: count every booked person so the portal can still collect.
    // Exemptions are applied when ages are present (VdA/Verona 15, Negrar 12).
    return adults + children;
  }
  return adults + childAges.filter(age => Number(age) >= minAge).length;
}
function nightsWithMonthlyCap(arrival, departure, maxPerMonth) {
  const perMonth = new Map();
  if (eachNightUtc(arrival, departure, night => {
    const key = new Date(night).toISOString().slice(0, 7);
    perMonth.set(key, (perMonth.get(key) || 0) + 1);
  }) == null) return null;
  let total = 0;
  for (const n of perMonth.values()) total += Math.min(n, maxPerMonth);
  return total;
}
function isVdaLowSeason(md) {
  return (md >= '05-01' && md <= '06-15') || (md >= '10-01' && md <= '11-30');
}
function vdaSeasonalCents(arrival, departure, highCents, lowCents, maxNights) {
  let cents = 0, counted = 0, outside = false;
  if (eachNightUtc(arrival, departure, night => {
    const iso = new Date(night).toISOString().slice(0, 10);
    if (iso < '2026-05-01' || iso > '2027-04-30') outside = true;
    if (counted >= maxNights) return;
    cents += isVdaLowSeason(iso.slice(5, 10)) ? lowCents : highCents;
    counted += 1;
  }) == null || outside) return null;
  return cents;
}
// Reviewed municipal fallbacks when Beds24 has no usable "Tassa di soggiorno" line.
// Gabicce 329766 stays as before. Verona / Negrar / VdA added 2026-11-27 after Marco confirmed
// Airbnb does not collect there. No client amount/count is used.
function reviewedMunicipalTaxFallback(apartmentId, live) {
  const propertyId = resolveReviewedPropertyId(apartmentId, live);
  // Gabicce Mare properties: EUR 1.20 per person per night, only nights from 1 April to 30 September
  // (Marco 28/11/2026; Comune di Gabicce Mare), first seven nights of the stay. Off-season stays owe nothing.
  if (isSeasonalTouristTaxProperty(propertyId)) {
    const taxable = gabicceTaxableNights(live.arrival, live.departure);
    if (taxable == null) return null;
    const people = taxablePeople(live, 0);
    if (people == null) return null;
    if (taxable === 0) return {amount: 0, currency:'EUR', explicitZero:true, source:'reviewed_gabicce_off_season_2026', taxItemIds:[]};
    return {amount: people * taxable * 120 / 100, currency:'EUR', explicitZero:false, source:'reviewed_gabicce_municipal_rate_2026', taxItemIds:[]};
  }
  // Riccione (Airbnb does not collect there): locazioni brevi EUR 1.20 (Panzini, Catullo, Viale Tasso 18)
  // or EUR 2.00 (Dante 7), matching the tax lines Booking applies; first seven consecutive nights;
  // under 14 exempt when ages are known. Viale Tasso 18 (369126) uses the municipal locazioni-brevi
  // rate of EUR 1.20: Comune di Riccione, categoria unica for immobili in locazione breve.
  // Misano Adriatico: EUR 1.00 (GC 91/2024, in force from 1/4/2025, all year), first seven nights, under 13 exempt.
  {
    const rate = {'324653':{c:120,age:14,s:'riccione'}, '329487':{c:120,age:14,s:'riccione'}, '369126':{c:120,age:14,s:'riccione'},
      '357429':{c:200,age:14,s:'riccione'}, '357430':{c:200,age:14,s:'riccione'},
      '324544':{c:100,age:13,s:'misano'}, '324585':{c:100,age:13,s:'misano'}}[propertyId];
    if (rate) {
      const nights = eachNightUtc(live.arrival, live.departure, () => {});
      const people = taxablePeople(live, rate.age);
      if (nights == null || people == null) return null;
      return {amount: people * Math.min(7, nights) * rate.c / 100, currency:'EUR', explicitZero:false, source:'reviewed_' + rate.s + '_locazioni_brevi_2026', taxItemIds:[]};
    }
  }
  if (propertyId === '329763') {
    // Comune di Verona, locazioni turistiche unclassified: 3.50 EUR, max 4 nights per person per calendar month.
    // Tariffs from 01/07/2024, confirmed for 2026. Minors until the day before the 15th birthday are exempt.
    const nights = nightsWithMonthlyCap(live.arrival, live.departure, 4);
    const people = taxablePeople(live, 15);
    if (nights == null || people == null) return null;
    return {amount: people * nights * 350 / 100, currency:'EUR', explicitZero:false, source:'reviewed_verona_locazione_turistica_2026', taxItemIds:[]};
  }
  if (propertyId === '356685') {
    // Comune di Negrar di Valpolicella: DGC 141 del 09/11/2023 (tariffe dal 2024, allegata al bilancio 2026/2028,
    // DGC 151 del 14/11/2025): locazioni turistiche senza classificazione 2.00 EUR. Reviewed 2026-11-27.
    // Max 7 nights per person per calendar month (Regolamento art. 6). Minors until 12 are exempt.
    const nights = nightsWithMonthlyCap(live.arrival, live.departure, 7);
    const people = taxablePeople(live, 12);
    if (nights == null || people == null) return null;
    return {amount: people * nights * 200 / 100, currency:'EUR', explicitZero:false, source:'reviewed_negrar_dgc141_2023_locazioni_turistiche', taxItemIds:[]};
  }
  const vda = {
    '336124': {high:100, low:50, source:'reviewed_antey_municipal_rate_2026'},
    '360340': {high:100, low:50, source:'reviewed_antey_municipal_rate_2026'},
    '374244': {high:100, low:50, source:'reviewed_torgnon_municipal_rate_2026'},
    '324726': {high:200, low:100, source:'reviewed_valtournenche_locazioni_2026'},
    '324735': {high:200, low:100, source:'reviewed_valtournenche_locazioni_2026'},
    '369583': {high:150, low:75, source:'reviewed_chatillon_locazioni_2026'},
  }[propertyId];
  if (!vda) return null;
  // LR 10/2023: first seven consecutive nights; under 15 exempt; low season 1 May-15 Jun and 1 Oct-30 Nov.
  // Locazioni turistiche table Regione VdA (PDF 3/06/2026), valid 1 May 2026-30 Apr 2027.
  // Torgnon locazioni brevi: EUR 1.00 high / EUR 0.50 low (Susanna 2026-12-24; Regione VdA table).
  const people = taxablePeople(live, 15);
  const cents = vdaSeasonalCents(live.arrival, live.departure, vda.high, vda.low, 7);
  if (people == null || cents == null) return null;
  return {amount: people * cents / 100, currency:'EUR', source:vda.source, taxItemIds:[]};
}
async function resolvePublicTouristTaxQuote(supabase, { apartmentId, payload = {}, booking: suppliedBooking, fetchImpl, rawKey, platformBookingAuthorized = false } = {}) {
  const guest = { booking_id: payload.booking_id || payload.beds24_booking_id, apartment_id: apartmentId, nome: payload.nome, cognome: payload.cognome, email: payload.email, telefono: payload.telefono, data_checkin: payload.data_checkin, data_checkout: payload.data_checkout };
  let booking = suppliedBooking || await resolveAuthoritativeBooking(supabase, guest);
  let live;
  if (!booking) ({booking, live} = await resolveLivePublicBooking(supabase, {apartmentId, payload, fetchImpl, rawKey}));
  if (!booking || text(booking.apartment_id) !== text(apartmentId) || text(booking.check_in) !== text(payload.data_checkin) || text(booking.check_out) !== text(payload.data_checkout) || (guest.booking_id && text(booking.beds24_booking_id) !== text(guest.booking_id))) {
    throw quoteError('BOOKING_MATCH_REQUIRED', 'Non riesco ad abbinare i dati alla prenotazione. Controlla nome, cognome e date oppure contatta l’assistenza.');
  }
  const sourceChannelHint = normalizeSourceChannelHint(booking.channel_normalized || booking.channel);
  if (sourceChannelHint === 'airbnb' && !platformBookingAuthorized && !hasStrongBookingIdentityMatch(booking, guest)
      && text(guest.booking_id) !== text(booking.beds24_booking_id)) throw noBooking();
  if (sourceChannelHint === 'airbnb' && !hostCollectsTouristTaxOnAirbnb(booking.beds24_property_id || live?.propertyId)) {
    return { booking, sourceChannelHint, amount: null, currency: 'EUR', taxCollectedByPlatform: true, explicitZero: false, source: 'authoritative_airbnb_booking' };
  }
  const id = text(booking.beds24_booking_id);
  if (!/^\d+$/.test(id)) throw quoteError('TAX_QUOTE_UNAVAILABLE', 'Importo della tassa non ancora confermato. Contatta l’assistenza prima di pagare.');
  if (!live) {
    const rows = await fetchLiveBookings(new URLSearchParams({id}), {fetchImpl, rawKey});
    const matches = rows.filter(row => text(row.id) === id);
    if (matches.length !== 1) throw unavailable();
    live = matches[0];
  }
  const liveIdentity = { guest_first_name: live.firstName, guest_last_name: live.lastName, guest_email: live.email, guest_phone: text(live.phone) || text(live.mobile) };
  if (!['new', 'confirmed'].includes(text(live.status)) || text(live.arrival) !== text(booking.check_in) || text(live.departure) !== text(booking.check_out)
      || (booking.beds24_property_id && text(live.propertyId) !== text(booking.beds24_property_id)) || (booking.beds24_room_id && text(live.roomId) !== text(booking.beds24_room_id))) {
    throw quoteError('BOOKING_MATCH_REQUIRED', 'La prenotazione è cambiata. Controlla i dati o richiedi il link aggiornato all’assistenza.');
  }
  const liveChannel = normalizeSourceChannelHint(live.channel || live.apiSource || live.referer);
  if (liveChannel === 'airbnb' && !hostCollectsTouristTaxOnAirbnb(live.propertyId || booking.beds24_property_id)) {
    return { booking, sourceChannelHint: liveChannel, amount: null, currency: 'EUR', taxCollectedByPlatform: true, explicitZero: false, source: 'authoritative_airbnb_booking' };
  }
  let charge;
  try { charge = extractTouristTaxCharge(live); }
  catch (error) {
    // Zero, duplicate or inconsistent tax lines still require reconciliation.
    const taxLines = (Array.isArray(live.invoiceItems) ? live.invoiceItems : []).filter(i => taxDescription(i.description));
    if (taxLines.length || !(charge = reviewedMunicipalTaxFallback(apartmentId, live))) {
      error.booking = booking;
      throw error;
    }
  }
  // Gabicce Mare: the season rule overrides any tax line imported from the booking channel.
  if (isSeasonalTouristTaxProperty(live.propertyId)) { const seasonal = reviewedMunicipalTaxFallback(apartmentId, live); if (seasonal) charge = seasonal; }
  return { booking, sourceChannelHint: liveChannel || sourceChannelHint, ...charge, taxCollectedByPlatform: false, explicitZero: charge.explicitZero === true };
}
module.exports = { resolvePublicTouristTaxQuote, resolveLivePublicBooking, extractTouristTaxCharge, reviewedMunicipalTaxFallback, quoteError, hostCollectsTouristTaxOnAirbnb };
