'use strict';
const { hostCollectsTouristTaxOnAirbnb } = require('./host-collected-tourist-tax-properties');

// This policy is shared by the public portal and check-in submission. Never use
// URL/body channel hints or a completed workflow status as evidence of payment.
const DOCUMENT_BUCKET = process.env.PUBLIC_CHECKIN_DOCUMENTS_BUCKET || 'checkin-documents';
const MAX_DOCUMENT_BYTES = 20_000_000;
const DOCUMENT_MIMES = new Set(['image/jpeg', 'image/png', 'image/webp', 'image/gif', 'image/heic', 'image/heif', 'application/pdf']);
const ACTIVE_BOOKING_STATUSES = new Set(['confirmed', 'new']);
const DENIED_GUEST_STATUSES = new Set(['SCARTATA', 'CANCELLATA', 'ANNULLATA']);

function object(value) {
  if (typeof value === 'string') { try { value = JSON.parse(value); } catch { return {}; } }
  return value && typeof value === 'object' && !Array.isArray(value) ? value : {};
}

function array(value) {
  if (typeof value === 'string') { try { value = JSON.parse(value); } catch { return []; } }
  return Array.isArray(value) ? value : [];
}

function text(value) { return String(value ?? '').trim(); }
function normalized(value) { return text(value).normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase().replace(/\s+/g, ' '); }
function numeric(value) { return (typeof value === 'number' || typeof value === 'string') && text(value) !== '' && Number.isFinite(Number(value)); }
function positiveInteger(value) { return numeric(value) && Number.isInteger(Number(value)) && Number(value) > 0 ? Number(value) : 0; }
function money(value) { return numeric(value) ? Math.round(Number(value) * 100) : null; }
function sameNonempty(left, right) { return !!normalized(left) && normalized(left) === normalized(right); }
function documentMime(value) {
  const mime = text(value).toLowerCase();
  return mime === 'image/jpg' ? 'image/jpeg' : mime;
}

function normalizeSourceChannelHint(value) {
  const candidate = normalized(value);
  if (candidate === 'airbnb' || candidate.startsWith('airbnb ')) return 'airbnb';
  if (candidate === 'booking' || candidate === 'booking.com' || candidate.startsWith('booking ')) return 'booking';
  return '';
}

function isStoredDocument(entry, bucket = DOCUMENT_BUCKET) {
  const path = text(entry?.storage_path);
  return text(entry?.storage_bucket) === bucket
    && /^public-checkin\/[^/]+\/[^/]+\/.+/.test(path)
    && !path.split('/').some(part => ['.', '..', ''].includes(part))
    && !/[\\?#\u0000-\u001f]/.test(path)
    && positiveInteger(entry?.size_bytes) > 0
    && positiveInteger(entry?.size_bytes) <= MAX_DOCUMENT_BYTES
    && DOCUMENT_MIMES.has(documentMime(entry?.mime_type));
}

function getGuestDocumentCoverage(documents, requiredPeople, { requireStored = true, bucket = DOCUMENT_BUCKET } = {}) {
  const people = positiveInteger(requiredPeople);
  const entries = array(documents);
  const indexes = new Set();
  const paths = new Map();
  const hashes = new Map();
  const accepted = [];
  let invalidDocumentCount = 0;
  for (const entry of entries) {
    if (entry?.guest_scope === 'tourist_tax') continue;
    const scope = entry?.guest_scope;
    const rawIndex = entry?.guest_index;
    const index = Number(rawIndex);
    const validIndex = numeric(rawIndex) && Number.isInteger(index)
      && (scope === 'main' ? index === 0 : scope === 'additional' && index > 0 && index < people);
    const validFile = requireStored
      ? isStoredDocument(entry, bucket)
      : positiveInteger(entry?.size_bytes) > 0 && positiveInteger(entry?.size_bytes) <= MAX_DOCUMENT_BYTES
        && DOCUMENT_MIMES.has(documentMime(entry?.mime_type));
    if (!validIndex || !validFile) { invalidDocumentCount += 1; continue; }
    const fileKey = text(entry?.storage_path || entry?.client_id);
    if (fileKey && paths.has(fileKey) && paths.get(fileKey) !== index) { invalidDocumentCount += 1; continue; }
    const contentHash = text(entry?.content_sha256);
    if (contentHash && hashes.has(contentHash) && hashes.get(contentHash) !== index) { invalidDocumentCount += 1; continue; }
    if (fileKey) paths.set(fileKey, index);
    if (contentHash) hashes.set(contentHash, index);
    indexes.add(index);
    accepted.push(entry);
  }
  const missingGuestIndexes = Array.from({ length: Math.min(people, 1000) }, (_, index) => index).filter(index => !indexes.has(index));
  return {
    complete: people > 0 && people <= 1000 && missingGuestIndexes.length === 0 && invalidDocumentCount === 0,
    requiredPeople: people,
    missingGuestIndexes,
    invalidDocumentCount,
    documents: accepted,
  };
}

function hasStrongBookingIdentityMatch(booking, guest) {
  const digits = value => text(value).replace(/\D/g, '').replace(/^00/, '');
  const leftPhone = digits(booking?.guest_phone);
  const rightPhone = digits(guest?.telefono);
  // Only the trusted booking's Italian mobile prefix may establish the
  // country for a national number. Never use suffix or fuzzy phone matching.
  const nationalItalianMobile = !/^\s*(?:\+|00)/.test(text(guest?.telefono))
    && /^393\d{9}$/.test(leftPhone) && /^3\d{9}$/.test(rightPhone)
    && leftPhone === '39' + rightPhone;
  const phoneMatches = leftPhone.length >= 7 && rightPhone.length >= 7
    && (leftPhone === rightPhone || nationalItalianMobile);
  // Some channel bookings store the complete first and last names in opposite
  // fields. Accept only that exact swap; partial or fuzzy names never match.
  const namesMatch = (sameNonempty(booking?.guest_first_name, guest?.nome) && sameNonempty(booking?.guest_last_name, guest?.cognome))
    || (sameNonempty(booking?.guest_first_name, guest?.cognome) && sameNonempty(booking?.guest_last_name, guest?.nome));
  return sameNonempty(booking?.guest_email, guest?.email) || phoneMatches
    || namesMatch;
}

// Details may belong to an employee, partner, or another guest in the group.
// Resolve the stay independently; identity is only a disambiguation aid.
function selectAuthoritativeBooking(rows, guest) {
  if (!text(guest?.apartment_id) || !text(guest?.data_checkin) || !text(guest?.data_checkout)) return null;
  const matches = array(rows).filter(row => ACTIVE_BOOKING_STATUSES.has(normalized(row?.status))
    && text(row?.apartment_id) === text(guest?.apartment_id)
    && text(row?.check_in) === text(guest?.data_checkin)
    && text(row?.check_out) === text(guest?.data_checkout));
  const bookingId = text(guest?.booking_id || guest?.beds24_booking_id);
  const selected = bookingId ? matches.filter(row => text(row.beds24_booking_id) === bookingId) : matches;
  if (selected.length === 1) return selected[0];
  const identified = selected.filter(row => hasStrongBookingIdentityMatch(row, guest));
  return identified.length === 1 ? identified[0] : null;
}

async function resolveAuthoritativeBooking(supabase, guest) {
  if (!guest?.apartment_id || !guest?.data_checkin || !guest?.data_checkout) return null;
  const { data, error } = await supabase.from('bookings')
    .select('beds24_booking_id,beds24_property_id,beds24_room_id,apartment_id,check_in,check_out,channel,channel_normalized,guest_first_name,guest_last_name,guest_email,guest_phone,status,num_adults,num_children')
    .eq('apartment_id', guest.apartment_id)
    .eq('check_in', guest.data_checkin)
    .eq('check_out', guest.data_checkout)
    .limit(100);
  if (error) throw new Error('Verifica prenotazione temporaneamente non disponibile');
  return selectAuthoritativeBooking(data, guest);
}

function getVerifiedTouristTaxPayment(record) {
  const payment = object(record);
  const verification = object(payment.verification);
  const amount = money(payment.amount);
  const expected = money(verification.expected_amount);
  const received = money(verification.extracted_amount ?? verification.amount_total);
  if (verification.matched !== true || !Number.isFinite(Date.parse(verification.checked_at))
      || amount == null || amount <= 0 || expected !== amount || received == null || received < amount
      || text(payment.currency).toUpperCase() !== 'EUR') return { verified: false, proofDocuments: [] };

  if (payment.status === 'stripe_paid_verified' && payment.method === 'stripe_checkout') {
    const verified = verification.provider === 'stripe' && verification.status === 'paid'
      && /^cs_(?:live|test)_[A-Za-z0-9]+$/.test(text(verification.session_id))
      && verification.payment_status === 'paid' && verification.session_status === 'complete'
      && verification.livemode === true && money(verification.amount_total) === amount
      && text(verification.currency).toUpperCase() === 'EUR';
    return { verified, proofDocuments: [], method: 'stripe_checkout' };
  }

  // Legacy proof_verified means a receipt passed OCR, not that funds settled.
  // Public check-in now accepts card payment only; retain old attachments but
  // never turn an OCR receipt or a client status into payment authorization.
  return { verified: false, proofDocuments: [], method: 'bank_transfer' };
}

async function storedDocumentsExist(supabase, documents) {
  const unique = [...new Map(documents.map(entry => [`${entry.storage_bucket}/${entry.storage_path}`, entry])).values()];
  // Bound parallel requests while checking actual storage, not JSON metadata.
  for (let from = 0; from < unique.length; from += 4) {
    const results = await Promise.all(unique.slice(from, from + 4).map(async entry => {
      const { data, error } = await supabase.storage.from(entry.storage_bucket).exists(entry.storage_path);
      return !error && data === true;
    }));
    if (results.some(exists => !exists)) return false;
  }
  return unique.length > 0;
}

function getRequiredPeople(guest, booking) {
  const declaredPeople = positiveInteger(guest?.numero_persone);
  const bookingPeople = positiveInteger(booking?.num_adults) + positiveInteger(booking?.num_children);
  const additionalPeople = array(guest?.additional_guests).length + 1;
  return declaredPeople ? Math.max(declaredPeople, bookingPeople, additionalPeople) : 0;
}

function hasCompleteGuestDocuments(guest, booking = null) {
  return !!guest && !DENIED_GUEST_STATUSES.has(text(guest.stato))
    && getGuestDocumentCoverage(guest.documenti_caricati, getRequiredPeople(guest, booking)).complete;
}

async function resolveGuestAccessPolicy(supabase, guest, options = {}) {
  let booking = await resolveAuthoritativeBooking(supabase, guest);
  const tax = getVerifiedTouristTaxPayment(guest?.tassa_soggiorno_pagamento);
  // A newly created platform booking may not be in the calendar cache yet.
  // Reuse the same read-only identity/property/unit resolver as the tax gate.
  // Previously verified card payments retain their established access behavior.
  if (!booking && !tax.verified && guest?.apartment_id && guest?.data_checkin && guest?.data_checkout
      && (options.rawKey || process.env.BEDS24_REFRESH_TOKEN || process.env.BEDS24_API_KEY)) {
    try {
      // Lazy import avoids a cycle: the resolver shares identity helpers here.
      const {resolveLivePublicBooking} = require('./public-tourist-tax-quote');
      ({booking} = await resolveLivePublicBooking(supabase, {apartmentId: guest.apartment_id, payload: guest, ...options}));
    } catch (error) {
      if (error?.code !== 'BOOKING_MATCH_REQUIRED') throw error;
    }
  }
  const sourceChannelHint = normalizeSourceChannelHint(booking?.channel_normalized || booking?.channel);
  const platformCollected = sourceChannelHint === 'airbnb' && !hostCollectsTouristTaxOnAirbnb(booking?.beds24_property_id);
  // Gabicce Mare outside 1 April-30 September: no tax is due, so there is nothing to verify.
  const taxNotDue = require('./host-collected-tourist-tax-properties').touristTaxNotDue(booking?.beds24_property_id, booking?.check_in, booking?.check_out);
  const taxVerified = platformCollected || tax.verified || taxNotDue;
  const coverage = getGuestDocumentCoverage(guest?.documenti_caricati, getRequiredPeople(guest, booking));
  const documentsComplete = coverage.complete && !DENIED_GUEST_STATUSES.has(text(guest?.stato));
  // File coverage remains an operational signal, not an access requirement.
  // The personal portal token and server-verified tax retain the access boundary.
  const activeGuest = !!guest && !DENIED_GUEST_STATUSES.has(text(guest.stato));

  return {
    allowed: taxVerified && activeGuest,
    sourceChannelHint,
    taxVerified,
    taxCollectedByPlatform: platformCollected,
    documentsComplete,
    requiredPeople: coverage.requiredPeople,
    missingGuestIndexes: coverage.missingGuestIndexes,
    code: !activeGuest ? 'GUEST_ACCESS_DENIED' : !taxVerified ? 'BOOKING_TOURIST_TAX_REQUIRED' : '',
  };
}

module.exports = {
  getGuestDocumentCoverage,
  getRequiredPeople,
  getVerifiedTouristTaxPayment,
  hasCompleteGuestDocuments,
  hasStrongBookingIdentityMatch,
  isStoredDocument,
  normalizeSourceChannelHint,
  resolveAuthoritativeBooking,
  resolveGuestAccessPolicy,
  selectAuthoritativeBooking,
  storedDocumentsExist,
};
