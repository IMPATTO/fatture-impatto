import { getBookingPhone, mergeCheckinPhones } from './contact.js?v=20261219a';
import {
  CHANNEL_CONFIG,
  CITY_PRIORITY,
  KNOWN_CITY_MAP,
  OCCUPYING_STATUSES,
  OWNER_VISIBLE_STATUSES,
  S,
  STATUS_LABELS,
} from './state.js?v=20261219a';
import {
  formatDate,
  formatPrice,
  getMonthBounds,
  groupBy,
  isoDateLocal,
  nightsBetween,
  normalizeText,
  sum,
  titleCase,
  unique,
  compareBookingsForRender,
  compareOrphans,
} from './utils.js?v=20261219a';
import { getLocaleTag } from './i18n.js?v=20261219a';

const KEKKO_UNIT_CATALOG = [
  { sourceId: 'M1', title: '104 Mono con giardino', floor: 'PT', capacity: 3, groupName: 'Monolocale · Piano Terra', note: '', sortOrder: 2, aliases: ['104', 'Mono PT con giardino', '104 Mono con giardino'] },
  { sourceId: 'M2', title: '210 Mono', floor: '2°', capacity: 2, groupName: 'Monolocale · Secondo Piano', note: '', sortOrder: 10, aliases: ['Mono 1° A', '210', '210 Mono', 'Mono 210'] },
  { sourceId: 'M3', title: '208 Mono vista mare', floor: '2°', capacity: 2, groupName: 'Monolocale · Secondo Piano', note: '', sortOrder: 9, aliases: ['Mono 1° B', '208', '208 Mono', 'Mono 208', '208 Mono vista mare'] },
  { sourceId: 'M4', title: 'Mono 3°', floor: '3°', capacity: 2, groupName: 'Monolocali', note: 'standard base', sortOrder: 16, aliases: ['Mono 3°'] },
  { sourceId: 'BD1', title: 'Dependance 1', floor: 'Dep', capacity: 5, groupName: 'Bilocali · Dependance', note: '', sortOrder: 90, aliases: ['Dependance 1'] },
  { sourceId: 'BD2', title: 'Dependance 2', floor: 'Dep', capacity: 5, groupName: 'Bilocali · Dependance', note: '', sortOrder: 91, aliases: ['Dependance 2'] },
  { sourceId: 'BPT1', title: '108 Bilo con giardino', floor: 'PT', capacity: 6, groupName: 'Bilocale · Piano Terra', note: '', sortOrder: 4, aliases: ['Bilo PT 1', 'Bilo PT 1 con giardino', '108', '108 Bilo con giardino'] },
  { sourceId: 'BPT2', title: '106 Bilo con giardino', floor: 'PT', capacity: 6, groupName: 'Bilocale · Piano Terra', note: '', sortOrder: 3, aliases: ['Bilo PT 2', 'Bilo PT 2 con giardino', '106', '106 Bilo con giardino'] },
  { sourceId: 'BPT3', title: '102 Bilo senza giardino', floor: 'PT', capacity: 6, groupName: 'Bilocale · Piano Terra', note: '', sortOrder: 1, aliases: ['Bilo PT 3', 'Bilo PT 3 senza giardino', '102', '102 Bilo senza giardino'] },
  { sourceId: 'BPT4', title: '110 Bilo senza giardino', floor: 'PT', capacity: 6, groupName: 'Bilocale · Piano Terra', note: '', sortOrder: 5, aliases: ['Bilo PT 4', 'Bilo PT 4 senza giardino', '110', '110 Bilo senza giardino'] },
  { sourceId: 'B1A', title: '214 Bilo dietro', floor: '2°', capacity: 6, groupName: 'Bilocale · Secondo Piano', note: '', sortOrder: 12, aliases: ['Bilo 1° A', '214', '214 Bilo interno', '214 Bilo dietro'] },
  { sourceId: 'B1B', title: '212 Bilo vista ingresso', floor: '2°', capacity: 6, groupName: 'Bilocale · Secondo Piano', note: '', sortOrder: 11, aliases: ['Bilo 1° B', '212', '212 Bilo ingresso', '212 Bilo vista ingresso'] },
  { sourceId: 'B1C', title: '206', floor: '2°', capacity: 6, groupName: 'Bilocale · Secondo Piano', note: '', sortOrder: 8, aliases: ['Bilo 1° C', '206', '206 Bilo vista mare', 'Bilo 206'] },
  { sourceId: 'B202', title: '202 (stella) bilo vista mare', floor: '2°', capacity: 7, groupName: 'Bilocale · Secondo Piano', note: '', sortOrder: 6, aliases: ['202', '202 ★', 'Bilo 1° 202 ★', '202 Bilo vista mare', '202 (stella) bilo vista mare'] },
  { sourceId: 'T1', title: '204 Trilo', floor: '2°', capacity: 6, groupName: 'Trilocale · Secondo Piano', note: '', sortOrder: 7, aliases: ['Trilo 1°', 'Trilo 1 piano', '204', '204 Trilo', 'Trilo 204'] },
  { sourceId: 'T3A', title: '304 Trilo vista mare', floor: '3°', capacity: 8, groupName: 'Trilocali', note: '', sortOrder: 13, aliases: ['Trilo 3° A', '304', '304 Trilo', '304 Trilo vista mare'] },
  { sourceId: 'T3B', title: '306 Trilo Grande Vista Mare', floor: '3°', capacity: 8, groupName: 'Trilocali', note: '', sortOrder: 14, aliases: ['Trilo 3° B', '306', '306 Trilo grande', '306 Trilo Grande Vista Mare'] },
  { sourceId: 'T3C_FAMILY', title: '308 Trilo', floor: '3°', capacity: 8, groupName: 'Trilocali', note: 'Family Hotel · stagione', sortOrder: 15, aliases: ['Trilo 3° C', 'Trilo 3° C Family', '308', '308 Trilo'] },
  { sourceId: 'T3D_STAFF', title: 'Trilo 3° D', floor: '3°', capacity: 8, groupName: 'Trilocali', note: 'Staff · stagione', sortOrder: 17, aliases: ['Trilo 3° D'] },
];

const KEKKO_IMPORT_NOTE_PATTERN = /import manuale da calendario kekko/i;
const KEKKO_REF_PATTERN = /Riferimento calendario Kekko:\s*([A-Z0-9_]+)\s*\//i;
const PROPERTY_ROOM_TYPE_WARNING_PATTERN = /^Property (\d+): presenti \d+ room type\./;
const VILLA_MARGHERITA_PROPERTY_ID = '324753';
const MONTEFELTRO_SHARED_INVENTORY_ROOM_BY_SPLIT_ID = new Map([
  ['703803', '674179'],
  ['703804', '674179'],
  ['703805', '674179'],
  ['707327', '674179'],
  ['703806', '674180'],
  ['703807', '674180'],
  ['703808', '674180'],
  ['703809', '674180'],
]);
const VILLA_MARGHERITA_SHARED_INVENTORY_ROOM_BY_SPLIT_ID = new Map([
  ['703436', '674391'],
  ['703437', '674391'],
  ['703516', '674392'],
  ['703515', '674392'],
  ['702870', '674172'],
  ['702869', '674172'],
  ['702868', '674172'],
  ['702639', '674172'],
  ['702957', '674173'],
  ['702958', '674173'],
  ['702959', '674173'],
  ['702960', '674173'],
  ['703206', '674174'],
  ['703207', '674174'],
  ['703205', '674174'],
]);
const SYNC_ERROR_LABELS = {
  beds24_account_fetch_error: 'lettura prenotazioni Beds24',
  beds24_property_fetch_error: 'lettura prenotazioni Beds24 della struttura',
  rm_internal_sync_error: 'sync interno residence',
};
const KEKKO_UNIT_BY_SOURCE_ID = new Map(KEKKO_UNIT_CATALOG.map((item) => [item.sourceId, item]));
const KEKKO_UNIT_BY_LABEL = new Map();

for (const item of KEKKO_UNIT_CATALOG) {
  for (const label of [item.title, ...(item.aliases || [])]) {
    KEKKO_UNIT_BY_LABEL.set(normalizeKekkoKey(label), item);
  }
}

function normalizeKekkoKey(value) {
  return String(value || '')
    .trim()
    .toLowerCase()
    .replace(/\s+/g, ' ');
}

function getKekkoPresentationByLabel(value) {
  const key = normalizeKekkoKey(value);
  if (!key) return null;
  return KEKKO_UNIT_BY_LABEL.get(key) || null;
}

function isMontefeltroApartment(apartment) {
  const source = `${apartment?.nome_appartamento || ''} ${apartment?.struttura_nome || ''}`.toLowerCase();
  return source.includes('montefeltro');
}

function extractLeadingUnitNumber(value) {
  const match = String(value || '').trim().match(/^(\d{1,2})\b/);
  return match ? Number(match[1]) : null;
}

function isVillaMargheritaApartment(apartment) {
  if (!apartment) return false;
  if (String(apartment.beds24_property_id || '').trim() === VILLA_MARGHERITA_PROPERTY_ID) return true;
  const source = `${apartment?.nome_appartamento || ''} ${apartment?.struttura_nome || ''}`.toLowerCase();
  return source.includes('villa margherita') || source.includes('principe di piemonte');
}

function shouldDefaultExpandResidence(apartment, units = []) {
  if ((units?.length || 0) <= 1) return false;
  return Boolean(CALENDAR_SECTIONS[apartment?.id]) || isMontefeltroApartment(apartment) || isVillaMargheritaApartment(apartment);
}

function applyDefaultResidenceExpansionState() {
  for (const apartment of S.apartments) {
    const apartmentId = String(apartment.id);
    const units = S.unitsByApartment.get(apartmentId) || [];
    if (shouldDefaultExpandResidence(apartment, units)) {
      S.expandedResidences.add(apartmentId);
    }
  }
}

function resolveApartmentContext(unit, row = null, apartment = null) {
  if (apartment) return apartment;
  if (row?.apartment) return row.apartment;
  if (row?.apartment_id) return S.apartmentMap.get(String(row.apartment_id)) || null;
  if (unit?.apartment_id) return S.apartmentMap.get(String(unit.apartment_id)) || null;
  return null;
}

function isGenericUnitLabel(value) {
  const normalized = normalizeKekkoKey(value);
  return !normalized
    || normalized === 'default'
    || normalized.startsWith('default ')
    || normalized === 'room'
    || normalized === 'unit';
}

function isSegmentMarker(value) {
  return /^\(?\d+\/\d+\)?$/.test(String(value || '').trim());
}

function isPlaceholderGuestPart(value) {
  const normalized = String(value || '').trim();
  if (!normalized) return true;
  return normalized.toLowerCase() === 'kekko' || isSegmentMarker(normalized);
}

function extractKekkoApartmentIdFromNotes(notes) {
  const match = String(notes || '').match(KEKKO_REF_PATTERN);
  return match?.[1] ? String(match[1]).trim().toUpperCase() : null;
}

function collectBookingNotes(row) {
  return [
    row?.notes,
    row?.raw_payload?.last_manual_request?.notes,
    row?.raw_payload?.manual_request?.notes,
    row?.raw_payload?.request?.notes,
    row?.raw_payload?.notes,
    row?.raw_payload?.note,
    row?.raw_payload?.comments,
    row?.raw_payload?.comment,
    row?.raw_payload?.specialRequests,
    row?.raw_payload?.special_requests,
    row?.raw_payload?.apiMessage,
  ].filter(Boolean);
}

export function getPrimaryBookingNote(row) {
  return collectBookingNotes(row)[0] || '';
}

export function getKekkoApartmentIdFromBooking(row) {
  if (row?.raw_payload?.source?.apartment_id) {
    return String(row.raw_payload.source.apartment_id).trim().toUpperCase();
  }
  for (const notes of collectBookingNotes(row)) {
    const match = extractKekkoApartmentIdFromNotes(notes);
    if (match) return match;
  }
  return null;
}

export function getKekkoUnitPresentation(unit, row = null, apartment = null) {
  const contextApartment = resolveApartmentContext(unit, row, apartment);
  if (!isVillaMargheritaApartment(contextApartment)) return null;

  const directMatch = getKekkoPresentationByLabel(unit?.unit_label);
  if (directMatch) return directMatch;

  const roomTypeMatch = getKekkoPresentationByLabel(unit?.room_type_label);
  if (roomTypeMatch) return roomTypeMatch;

  const assignedMatch = getKekkoPresentationByLabel(row?.raw_payload?.__assignment?.selected_unit_label);
  if (assignedMatch) return assignedMatch;

  const sourceId = getKekkoApartmentIdFromBooking(row);
  if (sourceId && KEKKO_UNIT_BY_SOURCE_ID.has(sourceId)) {
    return KEKKO_UNIT_BY_SOURCE_ID.get(sourceId);
  }

  return null;
}

export function getUnitSelectionLabel(unit, apartment) {
  if (isMontefeltroApartment(apartment)) {
    const unitLabel = String(unit?.unit_label || '').trim();
    const roomType = String(unit?.room_type_label || '').trim();
    if (unitLabel) {
      return roomType && !unitLabel.toLowerCase().includes(roomType.toLowerCase())
        ? `${unitLabel} · ${roomType}`
        : unitLabel;
    }
  }
  return getKekkoUnitPresentation(unit, null, apartment)?.title
    || String(unit?.room_type_label || unit?.unit_label || '').trim();
}

function getUnitSortOrder(unit, apartment = null) {
  if (isMontefeltroApartment(apartment)) {
    const numericOrder = extractLeadingUnitNumber(unit?.unit_label);
    if (Number.isFinite(numericOrder)) return numericOrder;
  }
  return getKekkoUnitPresentation(unit, null, apartment)?.sortOrder ?? (1000 + Number(unit?.beds24_unit_index || 0));
}

function buildUnitDisplayMeta(unit, apartment) {
  const presentation = getKekkoUnitPresentation(unit, null, apartment);
  if (presentation) return `${presentation.floor} · ${presentation.capacity} pax`;
  return `${apartment.city} · ${unit?.max_guests || '—'} ospiti max`;
}

function buildUnitDisplayTitle(unit, apartment) {
  if (isMontefeltroApartment(apartment)) {
    const unitLabel = normalizeText(unit?.unit_label || '');
    if (unitLabel) return unitLabel;
  }
  const presentation = getKekkoUnitPresentation(unit, null, apartment);
  if (presentation) return presentation.title;

  const roomType = normalizeText(unit?.room_type_label || '');
  const unitLabel = normalizeText(unit?.unit_label || '');
  if (roomType && !isGenericUnitLabel(roomType)) return roomType;
  if (unitLabel && !isGenericUnitLabel(unitLabel)) return unitLabel;
  return apartment.displayName;
}

function buildUnitDisplayNote(unit, apartment) {
  const localOnly = !String(unit?.beds24_room_id || '').trim();
  if (isMontefeltroApartment(apartment)) {
    const roomType = normalizeText(unit?.room_type_label || '');
    const noteParts = [];
    if (roomType && !isGenericUnitLabel(roomType)) noteParts.push(roomType);
    if (localOnly) noteParts.push('solo interno');
    return noteParts.join(' · ');
  }
  const presentation = getKekkoUnitPresentation(unit, null, apartment);
  if (!presentation) {
    const roomType = normalizeText(unit?.room_type_label || '');
    const unitLabel = normalizeText(unit?.unit_label || '');
    const title = buildUnitDisplayTitle(unit, apartment);
    const noteParts = [];
    if (roomType && !isGenericUnitLabel(roomType) && roomType !== title) noteParts.push(roomType);
    if (unitLabel && !isGenericUnitLabel(unitLabel) && unitLabel !== title) noteParts.push(unitLabel);
    if (localOnly) noteParts.push('solo interno');
    return noteParts.join(' · ');
  }
  if (isVillaMargheritaApartment(apartment)) {
    return [describeVillaMargheritaFloor(presentation.floor), presentation.note, localOnly ? 'solo interno' : '']
      .filter(Boolean)
      .join(' · ');
  }
  return [presentation.groupName, presentation.note, localOnly ? 'solo interno' : '']
    .filter(Boolean)
    .join(' · ');
}

function describeVillaMargheritaFloor(floor) {
  const value = String(floor || '').trim();
  if (value === 'PT') return 'Piano Terra';
  if (value === '2°') return 'Secondo Piano';
  if (value === '3°') return 'Terzo Piano';
  if (value === 'Dep') return 'Dependance';
  return value;
}

function buildBookingDisplayName(row) {
  const isKekko = isKekkoImportedBooking(row);
  const sourceName = normalizeText(row?.raw_payload?.source?.name || '');
  if (isKekko && sourceName) return sourceName;

  const first = normalizeText(row?.guest_first_name || '');
  const last = normalizeText(row?.guest_last_name || '');

  if (isKekko && first && isPlaceholderGuestPart(last)) return first;
  return [first, last].filter(Boolean).join(' ').trim();
}

function buildBookingDisplaySegment(row) {
  if (!isKekkoImportedBooking(row)) return null;
  const value = normalizeText(row?.guest_last_name || '');
  const match = value.match(/^\(?(\d+\/\d+)\)?$/);
  return match?.[1] || null;
}

export function isKekkoImportedBooking(row) {
  if (String(row?.raw_payload?.source?.source || '').trim().toLowerCase() === 'checco') return true;
  if (getKekkoApartmentIdFromBooking(row)) return true;
  return collectBookingNotes(row).some((notes) => KEKKO_IMPORT_NOTE_PATTERN.test(String(notes || '')));
}

export function isLocalOnlyBooking(row) {
  if (!row) return false;
  if (row?.raw_payload?.local_only === true) return true;
  const source = String(row?.source || '').trim().toLowerCase();
  if (source === 'pms-manual-local') return true;
  return String(row?.beds24_booking_id || '').trim().toLowerCase().startsWith('loc:');
}

function getResidenceMirrorBookingId(row) {
  const rawId = String(row?.raw_payload?.rm_booking_id || '').trim();
  if (rawId) return rawId;
  const bookingId = String(row?.beds24_booking_id || '').trim();
  if (bookingId.toLowerCase().startsWith('rmk:')) {
    return bookingId.slice(4);
  }
  return '';
}

function isResidenceMirrorBooking(row) {
  if (!row) return false;
  if (getResidenceMirrorBookingId(row)) return true;
  const source = String(row?.source || '').trim().toLowerCase();
  const channel = String(row?.channel || '').trim().toLowerCase();
  return source === 'rm-calendar' || channel === 'calendario kekko';
}

function normalizeBookingGuestKey(row) {
  const guestLabel = normalizeText(
    row?.displayGuestName
    || [row?.guest_first_name, row?.guest_last_name].filter(Boolean).join(' ')
  );
  if (!guestLabel) return '';
  return guestLabel
    .normalize('NFKD')
    .replace(/[\u0300-\u036f]/g, '')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, ' ')
    .trim()
    .replace(/\s+/g, ' ');
}

function bookingsOverlap(left, right) {
  if (!left || !right) return false;
  return String(left.check_in || '') < String(right.check_out || '')
    && String(right.check_in || '') < String(left.check_out || '');
}

function areLikelyMirrorDuplicates(mirror, canonical) {
  if (!isResidenceMirrorBooking(mirror) || isResidenceMirrorBooking(canonical)) return false;
  if (String(mirror?.apartment_unit_id || '') !== String(canonical?.apartment_unit_id || '')) return false;
  if (!bookingsOverlap(mirror, canonical)) return false;

  const mirrorGuestKey = normalizeBookingGuestKey(mirror);
  const canonicalGuestKey = normalizeBookingGuestKey(canonical);
  if (!mirrorGuestKey || mirrorGuestKey !== canonicalGuestKey) return false;

  const mirrorNights = nightsBetween(mirror.check_in, mirror.check_out);
  const canonicalNights = nightsBetween(canonical.check_in, canonical.check_out);

  return mirror.check_in === canonical.check_in
    || mirror.check_out === canonical.check_out
    || Math.abs(mirrorNights - canonicalNights) <= 1;
}

function getRenderableBookings(bookings = []) {
  const rows = (Array.isArray(bookings) ? bookings : []).slice().sort(compareBookingsForRender);
  return rows.filter((booking) => {
    if (!isResidenceMirrorBooking(booking)) return true;
    return !rows.some((candidate) => candidate !== booking && areLikelyMirrorDuplicates(booking, candidate));
  });
}

function isCalendarVisibilityUnit(unit) {
  const notes = String(unit?.notes || '').trim().toLowerCase();
  if (!notes) return false;
  return notes.includes('visibilita calendario');
}

function parsePropertyRoomTypeWarningPropertyId(warning) {
  const match = String(warning || '').trim().match(PROPERTY_ROOM_TYPE_WARNING_PATTERN);
  return match?.[1] || '';
}

function formatSyncJobDate(value) {
  if (!value) return '';
  const parsed = new Date(value);
  if (Number.isNaN(parsed.getTime())) return '';
  return parsed.toLocaleString(getLocaleTag(), {
    day: '2-digit',
    month: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
  });
}

function isBeds24RateLimitMessage(message) {
  const text = String(message || '').trim();
  if (!text) return false;
  return /credit limit exceeded/i.test(text) || /\b429\b/.test(text);
}

function compactBeds24ErrorDetail(message) {
  return String(message || '')
    .trim()
    .replace(/^Beds24 error \d+:\s*/i, '')
    .replace(/^Autenticazione Beds24 fallita \(\d+\):\s*/i, 'Autenticazione Beds24 fallita: ')
    .replace(/\{"success":false.*$/i, '')
    .replace(/\s+/g, ' ')
    .replace(/[,:;|\-]+$/, '')
    .trim();
}

function summarizeSyncJobError(message) {
  const raw = String(message || '').trim();
  if (!raw) return '';
  if (isBeds24RateLimitMessage(raw)) {
    return "Beds24 ha raggiunto il limite crediti API (429); il calendario usa l'ultimo sync riuscito.";
  }

  const typedMatch = raw.match(/^([a-z0-9_]+):\s*(.+)$/i);
  const type = typedMatch?.[1] || '';
  const detail = compactBeds24ErrorDetail(typedMatch?.[2] || raw);
  const label = SYNC_ERROR_LABELS[type] || '';

  if (label) {
    return detail ? `${label}: ${detail}` : label;
  }
  return detail || raw;
}

export function deriveBookingSyncMeta(syncJobs = [], fallbackSyncedAt = null) {
  const rows = Array.isArray(syncJobs) ? syncJobs : [];
  const latestAttempt = rows[0] || null;
  const latestSuccess = rows.find((row) => String(row?.status || '').toLowerCase() === 'success') || null;
  const lastSuccessfulAt = latestSuccess?.finished_at || latestSuccess?.started_at || fallbackSyncedAt || null;

  let warning = '';
  if (String(latestAttempt?.status || '').toLowerCase() === 'failed') {
    const attemptAt = formatSyncJobDate(latestAttempt.finished_at || latestAttempt.started_at || '');
    const errorDetail = summarizeSyncJobError(latestAttempt.error_message);
    warning = `Ultimo sync prenotazioni Beds24 fallito${attemptAt ? ` il ${attemptAt}` : ''}${errorDetail ? `: ${errorDetail}` : ''}`;
  }

  return {
    lastSuccessfulAt,
    latestAttemptStatus: latestAttempt?.status || null,
    warning,
  };
}

function isMissingColumnError(error) {
  const code = String(error?.code || '');
  const message = String(error?.message || error?.details || '').toLowerCase();
  return code === '42703'
    || code === 'PGRST204'
    || message.includes('calendar_section')
    || message.includes('calendar_sort_order')
    || message.includes('does not exist')
    || message.includes('schema cache');
}

async function loadApartmentsWithOptionalCalendarColumns() {
  const baseSelect = 'id,nome_appartamento,struttura_nome,provincia,beds24_property_id,attivo';
  const extendedSelect = `${baseSelect},calendar_section,calendar_sort_order`;
  const extended = await window.sb
    .from('apartments')
    .select(extendedSelect)
    .eq('attivo', true);
  if (!extended.error) return extended;
  if (!isMissingColumnError(extended.error)) return extended;
  return window.sb
    .from('apartments')
    .select(baseSelect)
    .eq('attivo', true);
}

export async function loadStaticData() {
  const apartmentsQuery = loadApartmentsWithOptionalCalendarColumns();

  const unitsQuery = window.sb
    .from('apartment_units')
    .select('id,apartment_id,unit_label,room_type_label,beds24_room_id,beds24_unit_index,max_guests,active,notes')
    .eq('active', true)
    .order('apartment_id')
    .order('beds24_unit_index');

  const [{ data: apartments, error: apartmentsError }, { data: units, error: unitsError }] = await Promise.all([
    apartmentsQuery,
    unitsQuery,
  ]);

  if (apartmentsError) throw apartmentsError;
  if (unitsError) throw unitsError;

  const scopedApartmentIds = ['global-editor', 'global-viewer'].includes(S.calendarAccessMode)
    ? null
    : new Set([...S.calendarAccessibleApartmentIds].filter(Boolean));

  S.apartments = (apartments || [])
    .filter((row) => !scopedApartmentIds || scopedApartmentIds.has(String(row.id)))
    .filter((row) => !/test/i.test(row.nome_appartamento || ''))
    .map(enrichApartment)
    .sort(compareApartment);
  S.apartmentMap = new Map(S.apartments.map((item) => [String(item.id), item]));
  S.units = (units || []).filter((item) => S.apartmentMap.has(String(item.apartment_id)));
  S.unitMap = new Map(S.units.map((item) => [String(item.id), item]));
  S.unitsByApartment = groupBy(S.units, (item) => String(item.apartment_id), (a, b) => {
    const apartment = S.apartmentMap.get(String(a.apartment_id)) || null;
    const sortCompare = getUnitSortOrder(a, apartment) - getUnitSortOrder(b, apartment);
    if (sortCompare !== 0) return sortCompare;
    const indexCompare = Number(a.beds24_unit_index || 0) - Number(b.beds24_unit_index || 0);
    return indexCompare !== 0 ? indexCompare : String(a.unit_label || '').localeCompare(String(b.unit_label || ''), 'it');
  });
  applyDefaultResidenceExpansionState();

  S.staticLoaded = true;
}

const MONTH_CACHE = new Map();

function monthCacheKey(monthDate = S.monthDate) {
  const year = monthDate.getFullYear();
  const month = String(monthDate.getMonth() + 1).padStart(2, '0');
  return [
    `${year}-${month}`,
    S.hideGuests ? 'hg' : 'g',
    S.hidePrices ? 'hp' : 'p',
    S.calendarAccessMode || 'viewer',
  ].join(':');
}

function snapshotMonthState() {
  return {
    bookings: S.bookings,
    bookingMap: S.bookingMap,
    bookingsByApartment: S.bookingsByApartment,
    bookingsByUnit: S.bookingsByUnit,
    inventoryDays: S.inventoryDays,
    inventoryByRoomDate: S.inventoryByRoomDate,
    inventoryWarnings: S.inventoryWarnings,
    calendarDays: S.calendarDays,
    calendarDayByUnitDate: S.calendarDayByUnitDate,
    orphanRows: S.orphanRows,
    orphanCount: S.orphanCount,
    lastSync: S.lastSync,
  };
}

function restoreMonthState(snapshot) {
  S.bookings = snapshot.bookings;
  S.bookingMap = snapshot.bookingMap;
  S.bookingsByApartment = snapshot.bookingsByApartment;
  S.bookingsByUnit = snapshot.bookingsByUnit;
  S.inventoryDays = snapshot.inventoryDays;
  S.inventoryByRoomDate = snapshot.inventoryByRoomDate;
  S.inventoryWarnings = snapshot.inventoryWarnings;
  S.calendarDays = snapshot.calendarDays;
  S.calendarDayByUnitDate = snapshot.calendarDayByUnitDate;
  S.orphanRows = snapshot.orphanRows;
  S.orphanCount = snapshot.orphanCount;
  S.lastSync = snapshot.lastSync;
}

export function invalidateMonthCache(monthDate = S.monthDate) {
  if (!monthDate) {
    MONTH_CACHE.clear();
    return;
  }
  const prefix = `${monthDate.getFullYear()}-${String(monthDate.getMonth() + 1).padStart(2, '0')}:`;
  for (const key of [...MONTH_CACHE.keys()]) {
    if (key.startsWith(prefix)) MONTH_CACHE.delete(key);
  }
}

export async function loadMonthData({ freshInventory = false, skipCache = false } = {}) {
  const cacheKey = monthCacheKey();
  if (!freshInventory && !skipCache && MONTH_CACHE.has(cacheKey)) {
    restoreMonthState(MONTH_CACHE.get(cacheKey));
    return;
  }

  const { start, end } = getMonthBounds(S.monthDate);
  const inventoryParams = new URLSearchParams({
    dateFrom: start,
    dateTo: end,
  });
  if (freshInventory) {
    inventoryParams.set('fresh', '1');
    inventoryParams.set('source', 'live');
  } else {
    inventoryParams.set('inventoryOnly', '1');
  }
  const inventoryUrl = `/.netlify/functions/get-calendar-calendario?${inventoryParams.toString()}`;

  const visibleStatuses = S.hidePrices ? OWNER_VISIBLE_STATUSES : OCCUPYING_STATUSES;

  // hide_guests: only the minimal occupancy view is queried (no guest/channel/price/payload columns exist in it).
  const bookingsQuery = window.sb
    .from(S.hideGuests ? 'calendar_bookings_occupancy' : (S.hidePrices ? 'calendar_bookings_noprice' : 'bookings'))
    .select(S.hideGuests
      ? 'id,beds24_booking_id,apartment_id,apartment_unit_id,check_in,check_out,status,synced_at'
      : 'id,beds24_booking_id,guest_first_name,guest_last_name,guest_email,guest_phone,num_adults,num_children,channel,channel_normalized,status,check_in,check_out,total_price,currency,source_updated_at,source_created_at,synced_at,apartment_id,apartment_unit_id,raw_payload')
    .lte('check_in', end)
    .gt('check_out', start)
    .in('status', visibleStatuses)
    .not('apartment_unit_id', 'is', null)
    .order('check_in')
    .order('beds24_booking_id');

  // hide_guests: no orphan (unassigned) bookings, no sync-job diagnostics, no cached prices/days: nothing to show about them.
  const orphanQuery = S.hideGuests
    ? Promise.resolve({ data: [], error: null, count: 0 })
    : window.sb
      .from(S.hidePrices ? 'calendar_bookings_noprice' : 'bookings')
      .select('beds24_booking_id,beds24_property_id,beds24_room_id,check_in,check_out,channel,channel_normalized,status,assignment_reason:raw_payload->__assignment->>reason', { count: 'exact' })
      .is('apartment_unit_id', null)
      .lte('check_in', end)
      .gt('check_out', start)
      .in('status', visibleStatuses)
      .order('check_in')
      .order('beds24_booking_id');

  const lastBookingSyncQuery = window.sb
    .from(S.hideGuests ? 'calendar_bookings_occupancy' : (S.hidePrices ? 'calendar_bookings_noprice' : 'bookings'))
    .select('synced_at')
    .order('synced_at', { ascending: false })
    .limit(1);

  const bookingSyncJobsQuery = S.hideGuests
    ? Promise.resolve({ data: [], error: null })
    : window.sb
      .from('sync_jobs')
      .select('status,started_at,finished_at,error_message')
      .eq('scope', 'bookings')
      .order('started_at', { ascending: false })
      .limit(5);

  const [
    { data: bookings, error: bookingsError },
    { data: orphanRows, error: orphanError, count: orphanCount },
    { data: lastBookingSyncRows, error: lastBookingSyncError },
    { data: bookingSyncJobsRows, error: bookingSyncJobsError },
    { data: calendarDays, error: calendarDaysError },
    inventoryPayload,
  ] = await Promise.all([
    bookingsQuery,
    orphanQuery,
    lastBookingSyncQuery,
    bookingSyncJobsQuery,
    S.hideGuests ? Promise.resolve({ data: [], error: null }) : fetchAllCalendarDays(start, end),
    freshInventory
      ? fetch(inventoryUrl, {
        cache: 'no-store',
        headers: S.session?.access_token
          ? { Authorization: `Bearer ${S.session.access_token}` }
          : {},
      })
        .then(async (response) => {
          const payload = await response.json().catch(() => ({}));
          if (!response.ok) {
            console.warn('calendario inventory unavailable', payload.error || response.statusText || response.status);
            return { inventoryDays: [] };
          }
          return payload;
        })
        .catch((error) => {
          console.warn('calendario inventory fetch failed', error);
          return { inventoryDays: [] };
        })
      : Promise.resolve({ inventoryDays: [] }),
  ]);

  if (bookingsError) throw bookingsError;
  if (orphanError) throw orphanError;
  if (lastBookingSyncError) {
    console.warn('bookings synced_at query failed', lastBookingSyncError);
  }
  if (bookingSyncJobsError) {
    console.warn('booking sync_jobs query failed', bookingSyncJobsError);
  }
  if (calendarDaysError) {
    console.warn('calendar_days query failed', calendarDaysError);
  }

  const bookingSyncMeta = deriveBookingSyncMeta(
    bookingSyncJobsRows || [],
    lastBookingSyncRows?.[0]?.synced_at || null,
  );

  S.inventoryDays = (inventoryPayload?.inventoryDays || []).slice();
  S.inventoryByRoomDate = buildInventoryIndex(S.inventoryDays);
  S.calendarDays = (calendarDays || []).slice();
  S.calendarDayByUnitDate = new Map(
    (calendarDays || []).map((row) => [`${row.apartment_unit_id}:${row.date}`, row])
  );
  // hide_guests: never look up check-in contacts/phones; rows are redacted again client-side (defence in depth).
  // Check-in contacts are loaded on demand when a booking drawer opens.
  const withPhones = S.hideGuests
    ? (bookings || []).map(redactBookingRowForHideGuests)
    : (bookings || []);
  S.bookings = withPhones.map(enrichBooking).sort(compareBookingsForRender);
  S.bookingMap = new Map(S.bookings.map((item) => [String(item.beds24_booking_id), item]));
  S.bookingsByApartment = groupBy(S.bookings, (item) => String(item.apartment_id));
  S.bookingsByUnit = groupBy(S.bookings, (item) => String(item.apartment_unit_id));
  S.orphanRows = (orphanRows || []).map(enrichOrphan).sort(compareOrphans);
  S.orphanCount = Number(orphanCount || 0);
  S.lastSync = bookingSyncMeta.lastSuccessfulAt || null;
  S.inventoryWarnings = filterInventoryWarningsForVisibleUnits([
    ...(inventoryPayload?.warnings || []),
    bookingSyncMeta.warning,
  ]);
  MONTH_CACHE.set(cacheKey, snapshotMonthState());
}

// Whitelist: anything not listed here is dropped, even if a wider view/table were ever served to this login.
export function redactBookingRowForHideGuests(row) {
  const isBlock = String(row?.status || '').trim().toLowerCase() === 'black';
  return {
    id: row.id,
    beds24_booking_id: row.beds24_booking_id ?? row.id,
    apartment_id: row.apartment_id,
    apartment_unit_id: row.apartment_unit_id,
    check_in: row.check_in,
    check_out: row.check_out,
    synced_at: row.synced_at ?? null,
    status: isBlock ? 'black' : 'confirmed',
    channel: '',
    channel_normalized: isBlock ? 'blocked' : 'occupied',
    guest_first_name: isBlock ? 'Bloccato' : 'Occupato',
    guest_last_name: '',
    guest_email: null,
    guest_phone: null,
    num_adults: 0,
    num_children: 0,
    total_price: null,
    currency: null,
    raw_payload: null,
  };
}

async function fetchAllCalendarDays(start, end) {
  const pageSize = 1000;
  const rows = [];

  for (let from = 0; ; from += pageSize) {
    let { data, error } = await window.sb
      .from(S.hidePrices ? 'calendar_days_noprice' : 'calendar_days')
      .select('apartment_unit_id, date, price, min_stay, available, closed, unit_scoped_override:raw_payload->unit_scoped_override')
      .gte('date', start)
      .lte('date', end)
      .order('date', { ascending: true })
      .order('apartment_unit_id', { ascending: true })
      .range(from, from + pageSize - 1);

    if (error) {
      ({ data, error } = await window.sb
        .from(S.hidePrices ? 'calendar_days_noprice' : 'calendar_days')
        .select('apartment_unit_id, date, price, min_stay, available, closed')
        .gte('date', start)
        .lte('date', end)
        .order('date', { ascending: true })
        .order('apartment_unit_id', { ascending: true })
        .range(from, from + pageSize - 1));
    }

    if (error) {
      return { data: rows, error };
    }

    if (Array.isArray(data) && data.length) {
      rows.push(...data);
    }

    if (!Array.isArray(data) || data.length < pageSize) {
      return { data: rows, error: null };
    }
  }
}

export function enrichApartment(row) {
  const derivedCity = deriveCity(row);
  return {
    ...row,
    city: derivedCity,
    displayName: row.nome_appartamento || 'Struttura senza nome',
  };
}

// Explicit calendar sections preserve property names and channel mappings.
export const CALENDAR_SECTIONS = {
  "b4068a50-fed9-4bac-87a9-481d03ab3238": "Marco",
  "ccacc018-11b6-4f4f-a437-79db3079c78a": "Marco",
  "e8d0442b-09ea-4f5b-b408-1cbd79e6454c": "Marco",
  "cab37239-3e4f-4ea7-830e-8ab1240510a2": "Marco",
  "58365c4e-8c1f-4755-aac1-b0ab27cf2698": "Marco",
  "d73728a0-0987-4b62-95b0-b84338fcfbcd": "Appartamenti a stanze",
  "3adf36d3-60d1-42ed-b40b-4d31b915eef7": "Appartamenti a stanze"
};

export function deriveCity(row) {
  const section = String(row?.calendar_section || '').trim();
  if (section) return normalizeCityName(section);
  if (CALENDAR_SECTIONS[row.id]) return CALENDAR_SECTIONS[row.id];
  if (String(row?.provincia || '').trim().toUpperCase() === 'AO') return "Val d'Aosta";
  const source = [row.nome_appartamento, row.struttura_nome, row.provincia].filter(Boolean).join(' · ');
  for (const [pattern, city] of KNOWN_CITY_MAP) {
    if (pattern.test(source)) return normalizeCityName(city);
  }
  const trimmed = String(row.struttura_nome || row.provincia || row.nome_appartamento || '').trim();
  if (!trimmed) return 'Altro';
  const firstToken = trimmed.split(/[-,]/)[0].trim();
  return normalizeCityName(titleCase(firstToken || 'Altro'));
}

export function enrichBooking(row) {
  const guestCount = Number(row.num_adults || 0) + Number(row.num_children || 0);
  const notes = collectBookingNotes(row)[0] || '';
  const unit = S.unitMap.get(String(row.apartment_unit_id)) || null;
  const financials = getBookingFinancials(row);
  return {
    ...row,
    guest_phone: getBookingPhone(row),
    apartment: S.apartmentMap.get(String(row.apartment_id)) || null,
    unit,
    guestCount,
    notes: normalizeText(notes),
    financials,
    unitPresentation: getKekkoUnitPresentation(unit, row),
    kekkoApartmentId: getKekkoApartmentIdFromBooking(row),
    isKekkoImported: isKekkoImportedBooking(row),
    displayGuestName: buildBookingDisplayName(row),
    displaySegment: buildBookingDisplaySegment(row),
  };
}

function normalizeMoneyValue(value) {
  const amount = Number(value);
  if (!Number.isFinite(amount)) return null;
  return Number(amount.toFixed(2));
}

function firstMoneyValue(...values) {
  for (const value of values) {
    const normalized = normalizeMoneyValue(value);
    if (normalized != null) return normalized;
  }
  return null;
}

function isOtaFinancialChannel(row) {
  const raw = String(row?.channel_normalized || row?.channel || '').trim().toLowerCase();
  return ['booking', 'airbnb', 'expedia', 'vrbo'].some((key) => raw.includes(key));
}

export function getBookingFinancials(row) {
  const gross = firstMoneyValue(
    row?.total_price,
    row?.raw_payload?.price,
    row?.raw_payload?.totalPrice,
    row?.raw_payload?.invoiceeAmount,
    row?.raw_payload?.total,
  );
  const explicitCommission = firstMoneyValue(
    row?.raw_payload?.commission,
    row?.raw_payload?.commissionAmount,
    row?.raw_payload?.commission_amount,
    row?.raw_payload?.ota_commission,
    row?.raw_payload?.otaCommission,
  );
  const isOta = isOtaFinancialChannel(row);
  const commission = explicitCommission != null ? explicitCommission : (!isOta && gross != null ? 0 : null);
  let net = gross != null && commission != null
    ? Number((gross - commission).toFixed(2))
    : (gross != null && !isOta ? gross : null);

  // Verified settlement notes travel with Beds24, so a later sync keeps the
  // payout separate from city tax and unexplained payment differences.
  let verified = null;
  for (const note of collectBookingNotes(row)) {
    const block = String(note).match(/\[IMPATTO-CONTABILITA-V1\]\n([\s\S]*?)\n\[\/IMPATTO-CONTABILITA-V1\]/)?.[1];
    if (!block) continue;
    const fields = Object.fromEntries(block.split('\n').map((line) => {
      const separator = line.indexOf(': ');
      return [line.slice(0, separator), line.slice(separator + 2)];
    }));
    const value = (key) => /^-?\d+\.\d{2} EUR$/.test(fields[key] || '')
      ? Number(fields[key].slice(0, -4)) : null;
    const candidate = {
      gross: value('Lordo'), commission: value('Commissioni piattaforma'),
      tax: value('Tassa di soggiorno esclusa'), adjustment: value('Differenza pagamento'),
      net: value('Netto rendiconto'), status: fields.Stato || '', date: fields.Verifica || '',
    };
    if (fields.ID !== String(row?.beds24_booking_id || '')
      || fields.Arrivo !== String(row?.check_in || '').slice(0, 10)
      || fields.Partenza !== String(row?.check_out || '').slice(0, 10)
      || String(row?.currency || 'EUR').toUpperCase() !== 'EUR'
      || ['cancelled', 'black'].includes(String(row?.status || '').toLowerCase())
      || [candidate.gross, candidate.commission, candidate.tax, candidate.adjustment, candidate.net].some((n) => n == null || !Number.isFinite(n))
      || candidate.gross !== gross || candidate.commission !== commission
      || Math.round((candidate.gross - candidate.tax - candidate.commission - candidate.adjustment) * 100) !== Math.round(candidate.net * 100)) continue;
    verified = candidate;
    net = candidate.net;
    break;
  }

  return {
    gross,
    commission,
    net,
    isOta,
    verified,
    hasFinancialData: gross != null,
    financialView: gross == null ? 'none' : (commission != null ? 'gross_commission_net' : 'gross_only'),
  };
}

export function enrichOrphan(row) {
  return {
    ...row,
    reason: row.assignment_reason || row.raw_payload?.__assignment?.reason || '—',
  };
}

export function buildInventoryIndex(rows) {
  const map = new Map();
  const roomIdsByProperty = new Map();

  for (const row of rows || []) {
    const roomId = String(row?.roomId || '').trim();
    const propertyId = String(row?.propertyId || '').trim();
    if (!propertyId || !roomId) continue;
    if (!roomIdsByProperty.has(propertyId)) roomIdsByProperty.set(propertyId, new Set());
    roomIdsByProperty.get(propertyId).add(roomId);
  }

  for (const row of rows || []) {
    if (!row?.date) continue;
    const roomId = String(row.roomId || '').trim();
    const propertyId = String(row.propertyId || '').trim();
    if (roomId) {
      map.set(`${roomId}:${row.date}`, row);
    }
    const propertyRoomIds = propertyId ? roomIdsByProperty.get(propertyId) : null;
    const canUsePropertyFallback = propertyId && (!propertyRoomIds || propertyRoomIds.size <= 1);
    // Avoid projecting one Beds24 room type onto every local unit of a multi-room property.
    if (canUsePropertyFallback) {
      map.set(`${propertyId}:${row.date}`, row);
    }
  }
  return map;
}

export function initializeFilterDefaults() {
  const cityOptions = getAvailableCities();
  if (!S.filters.cities.size) {
    S.filters.cities = new Set(cityOptions);
  } else {
    S.filters.cities = new Set([...S.filters.cities].filter((city) => cityOptions.includes(city)));
    if (!S.filters.cities.size) S.filters.cities = new Set(cityOptions);
  }

  const channels = getAvailableChannels();
  if (!S.filters.channels.size) {
    S.filters.channels = new Set(channels);
  } else {
    S.filters.channels = new Set([...S.filters.channels].filter((channel) => channels.includes(channel)));
    if (!S.filters.channels.size) S.filters.channels = new Set(channels);
  }

  const statuses = getAvailableStatuses();
  S.filters.statuses = new Set([...S.filters.statuses].filter((status) => statuses.includes(status)));
  if (!S.filters.statuses.size) S.filters.statuses = new Set(statuses);
}

export function getAvailableCities() {
  const cities = new Set();
  const skipped = [];
  for (const apartment of S.apartments) {
    const units = getRenderableUnitsForApartment(apartment);
    if (!units.length) {
      skipped.push(apartment.nome_appartamento);
      continue;
    }
    cities.add(apartment.city);
  }
  if (skipped.length && !S._skipWarningLogged) {
    console.warn(
      `Calendario: ${skipped.length} apartment senza unit (saltati):`,
      skipped
    );
    S._skipWarningLogged = true;
  }
  return [...cities].sort(compareCity);
}

export function getAvailableChannels() {
  return unique(S.bookings.map((booking) => booking.channel_normalized || booking.channel || 'fallback'))
    .sort((a, b) => channelSortLabel(a).localeCompare(channelSortLabel(b), 'it'));
}

export function getAvailableStatuses() {
  return unique(S.bookings.map((booking) => booking.status))
    .sort((a, b) => (STATUS_LABELS[a] || a).localeCompare(STATUS_LABELS[b] || b, 'it'));
}

export function countVisibleApartmentsByCity(city) {
  return S.apartments.filter((apartment) => apartment.city === city && getRenderableUnitsForApartment(apartment).length > 0).length;
}

export function countBookingsByChannel(channel) {
  return getRenderableBookings(S.bookings)
    .filter((booking) => (booking.channel_normalized || booking.channel || 'fallback') === channel)
    .length;
}

export function countBookingsByStatus(status) {
  return getRenderableBookings(S.bookings)
    .filter((booking) => booking.status === status)
    .length;
}

function getCalendarRowsForUnitInCurrentMonth(unitId) {
  const normalizedUnitId = String(unitId || '').trim();
  if (!normalizedUnitId || !S.calendarDayByUnitDate.size) return [];

  const { start, end } = getMonthBounds(S.monthDate);
  const rows = [];
  const cursor = new Date(`${start}T00:00:00`);
  const last = new Date(`${end}T00:00:00`);

  while (cursor <= last) {
    const iso = isoDateLocal(cursor);
    const row = S.calendarDayByUnitDate.get(`${normalizedUnitId}:${iso}`);
    if (row) rows.push(row);
    cursor.setDate(cursor.getDate() + 1);
  }

  return rows;
}

function unitHasMonthCalendarVisibility(unit) {
  return getCalendarRowsForUnitInCurrentMonth(unit?.id).length > 0;
}

function unitHasMonthBookings(unit) {
  return getBookingsForUnit(unit?.id).length > 0;
}

function isIntentionalLocalOnlyUnit(unit) {
  const notes = String(unit?.notes || '').trim().toLowerCase();
  if (isCalendarVisibilityUnit(unit)) return true;
  if (notes.includes('non collegato a beds24 per ora')) return true;
  if (notes.includes('uso annuale/manuale')) return true;
  if (unitHasMonthCalendarVisibility(unit)) return true;
  if (unitHasMonthBookings(unit)) return true;
  return false;
}

export function filterInventoryWarningsForVisibleUnits(warnings = []) {
  return unique((Array.isArray(warnings) ? warnings : [])
    .map((value) => String(value || '').trim())
    .filter(Boolean)
    .filter((warning) => {
      const propertyId = parsePropertyRoomTypeWarningPropertyId(warning);
      if (!propertyId) return true;

      const propertyApartmentIds = S.apartments
        .filter((apartment) => String(apartment?.beds24_property_id || '').trim() === propertyId)
        .map((apartment) => String(apartment.id));

      if (!propertyApartmentIds.length) return false;

      const units = propertyApartmentIds.flatMap((apartmentId) => S.unitsByApartment.get(apartmentId) || []);
      if (!units.length) return false;

      const unmappedUnits = units.filter((unit) => !String(unit?.beds24_room_id || '').trim());
      if (!unmappedUnits.length) return false;

      return unmappedUnits.some((unit) => !isIntentionalLocalOnlyUnit(unit));
    }));
}

function unitHasSellableCalendarData(unit) {
  return getCalendarRowsForUnitInCurrentMonth(unit?.id).some((row) => (
    row?.price != null
    || row?.closed === true
    || row?.available === false
  ));
}

function shouldHideUnitWithoutSellableData(unit, apartment = null, options = {}) {
  const apartmentContext = apartment || S.apartmentMap.get(String(unit?.apartment_id || '')) || null;
  const roomId = String(unit?.beds24_room_id || '').trim();
  const bookings = getBookingsForUnit(unit?.id).filter(matchesFilters);
  const hasMappedUnits = options.hasMappedUnits === true
    || (options.hasMappedUnits !== false && (S.unitsByApartment.get(String(apartmentContext?.id || '')) || []).some(
      (siblingUnit) => String(siblingUnit?.beds24_room_id || '').trim(),
    ));

  if (
    isMontefeltroApartment(apartmentContext)
    && hasMappedUnits
    && !roomId
    && !isCalendarVisibilityUnit(unit)
  ) {
    return bookings.length === 0;
  }

  if (roomId) return false;
  if (isCalendarVisibilityUnit(unit)) return false;
  if (!S.calendarDayByUnitDate.size && !S.bookings.length) return false;
  if (bookings.length) return false;
  return !unitHasSellableCalendarData(unit);
}

export function getRenderableUnitsForApartment(apartment) {
  const units = S.unitsByApartment.get(String(apartment?.id || '')) || [];
  const hasMappedUnits = units.some((unit) => String(unit?.beds24_room_id || '').trim());
  return units.filter((unit) => !shouldHideUnitWithoutSellableData(unit, apartment, { hasMappedUnits }));
}

function apartmentMatchesSearch(apartment, units) {
  const query = normalizeText(S.filters.searchQuery || '');
  if (!query) return true;
  const apartmentHaystack = normalizeText([
    apartment?.displayName,
    apartment?.nome_appartamento,
    apartment?.struttura_nome,
    apartment?.city,
  ].filter(Boolean).join(' '));
  if (apartmentHaystack.includes(query)) return true;
  for (const unit of units || []) {
    const bookings = getBookingsForUnit(unit.id);
    for (const booking of bookings) {
      const bookingHaystack = normalizeText([
        booking.guest_first_name,
        booking.guest_last_name,
        booking.displayGuestName,
        booking.beds24_booking_id,
        booking.id,
      ].filter(Boolean).join(' '));
      if (bookingHaystack.includes(query)) return true;
    }
  }
  return false;
}

export function getVisibleApartmentRows() {
  const rows = [];
  for (const apartment of S.apartments) {
    if (!S.filters.cities.has(apartment.city)) continue;
    const units = getRenderableUnitsForApartment(apartment);
    if (!units.length) continue;
    if (!apartmentMatchesSearch(apartment, units)) continue;
    const visibleUnitRows = units.map((unit) => {
      const bookings = getBookingsForUnit(unit.id).filter(matchesFilters);
      const renderableBookings = getRenderableBookingsForUnit(unit.id).filter(matchesFilters);
      return {
        kind: 'unit',
        apartment,
        unit,
        units,
        bookings,
        renderableBookings,
        maxGuests: unit.max_guests || null,
        displayTitle: buildUnitDisplayTitle(unit, apartment),
        displayMeta: buildUnitDisplayMeta(unit, apartment),
        displayNote: buildUnitDisplayNote(unit, apartment),
        displayOrder: getUnitSortOrder(unit, apartment),
      };
    });

    const isResidence = units.length > 1;
    if (!isResidence) {
      rows.push({
        kind: 'single',
        apartment,
        unit: units[0],
        units,
        bookings: visibleUnitRows[0]?.bookings || [],
        renderableBookings: visibleUnitRows[0]?.renderableBookings || [],
        maxGuests: units[0]?.max_guests || null,
        displayTitle: visibleUnitRows[0]?.displayTitle || units[0]?.unit_label || apartment.displayName,
        displayMeta: visibleUnitRows[0]?.displayMeta || `${apartment.city} · ${units[0]?.max_guests || '—'} ospiti max`,
        displayNote: visibleUnitRows[0]?.displayNote || '',
        displayOrder: visibleUnitRows[0]?.displayOrder || 0,
      });
      continue;
    }

    rows.push({
      kind: 'residence',
      apartment,
      units,
      bookings: [],
      maxGuests: sum(units.map((unit) => Number(unit.max_guests || 0))) || null,
      displayOrder: 0,
    });
    if (S.expandedResidences.has(String(apartment.id))) {
      rows.push(...visibleUnitRows);
    }
  }
  return rows;
}

export function groupVisibleRowsByCity() {
  const rows = getVisibleApartmentRows();
  const groups = new Map();
  for (const row of rows) {
    if (!groups.has(row.apartment.city)) groups.set(row.apartment.city, []);
    groups.get(row.apartment.city).push(row);
  }
  return [...groups.entries()].sort((a, b) => compareCity(a[0], b[0])).map(([city, cityRows]) => ({
    city,
    rows: cityRows.sort((left, right) => {
      const nameCompare = left.apartment.displayName.localeCompare(right.apartment.displayName, 'it');
      if (nameCompare !== 0) return nameCompare;
      const orderCompare = Number(left.displayOrder || 0) - Number(right.displayOrder || 0);
      if (orderCompare !== 0) return orderCompare;
      return String(left.displayTitle || left.unit?.unit_label || '').localeCompare(String(right.displayTitle || right.unit?.unit_label || ''), 'it');
    }),
  }));
}

export function groupVisibleBookingsForMobile() {
  const map = new Map();
  for (const booking of getVisibleBookings()) {
    const apartmentId = String(booking.apartment_id);
    if (!map.has(apartmentId)) {
      map.set(apartmentId, {
        apartment: booking.apartment,
        bookings: [],
        meta: booking.apartment?.city || '',
      });
    }
    map.get(apartmentId).bookings.push(booking);
  }
  return [...map.values()].sort((a, b) => a.apartment.displayName.localeCompare(b.apartment.displayName, 'it'));
}

export function getVisibleBookings() {
  return getRenderableBookings(S.bookings).filter(matchesFilters).sort(compareBookingsForRender);
}

export function countVisibleBookingsForApartment(apartmentId) {
  const key = String(apartmentId || '');
  return getVisibleBookings().filter((booking) => (
    String(booking.apartment_id) === key
  )).length;
}

export function matchesFilters(booking) {
  const apartment = booking.apartment;
  if (!apartment) return false;
  if (!S.filters.cities.has(apartment.city)) return false;
  const channelKey = booking.channel_normalized || booking.channel || 'fallback';
  if (!S.filters.channels.has(channelKey)) return false;
  if (!S.filters.statuses.has(booking.status)) return false;
  const query = normalizeText(S.filters.searchQuery || '');
  if (query) {
    const apartmentHaystack = normalizeText([
      apartment.displayName,
      apartment.nome_appartamento,
      apartment.struttura_nome,
    ].filter(Boolean).join(' '));
    const bookingHaystack = normalizeText([
      booking.guest_first_name,
      booking.guest_last_name,
      booking.displayGuestName,
      booking.beds24_booking_id,
      booking.id,
    ].filter(Boolean).join(' '));
    if (!apartmentHaystack.includes(query) && !bookingHaystack.includes(query)) return false;
  }
  return true;
}

export function isBlockingBooking(booking) {
  return !['request', 'inquiry', 'cancelled'].includes(booking?.status);
}

export function countOccupiedUnitsForDate(units, date) {
  const iso = isoDateLocal(date);
  let occupied = 0;
  for (const unit of units) {
    const bookings = getBookingsForUnit(unit.id).filter(matchesFilters);
    const hasBooking = bookings.some((booking) => isBlockingBooking(booking) && booking.check_in <= iso && booking.check_out > iso);
    if (hasBooking) occupied += 1;
  }
  return occupied;
}

export function countUnavailableUnitsForDate(units, date) {
  let unavailable = 0;
  for (const unit of units) {
    const state = getInventoryStateForUnit(unit, date);
    if (state.closed) unavailable += 1;
  }
  return unavailable;
}

export function getBookingsForUnit(unitId) {
  return (S.bookingsByUnit.get(String(unitId)) || []).slice().sort(compareBookingsForRender);
}

export function getRenderableBookingsForUnit(unitId) {
  return getRenderableBookings(getBookingsForUnit(unitId));
}

function getUnitsForBeds24Room(roomId) {
  const normalizedRoomId = String(roomId || '').trim();
  if (!normalizedRoomId) return [];
  return S.units.filter((unit) => resolveBeds24InventoryRoomId(unit) === normalizedRoomId);
}

function isSharedBeds24RoomGroup(unit) {
  const roomId = resolveBeds24InventoryRoomId(unit);
  if (!roomId) return false;
  return getUnitsForBeds24Room(roomId).length > 1;
}

function resolveBeds24InventoryRoomId(unit, apartment = null) {
  const roomId = String(unit?.beds24_room_id || '').trim();
  if (!roomId) return '';
  const apartmentContext = apartment || S.apartmentMap.get(String(unit?.apartment_id || '')) || null;
  if (isMontefeltroApartment(apartmentContext)) {
    return MONTEFELTRO_SHARED_INVENTORY_ROOM_BY_SPLIT_ID.get(roomId) || roomId;
  }
  if (isVillaMargheritaApartment(apartmentContext)) {
    return VILLA_MARGHERITA_SHARED_INVENTORY_ROOM_BY_SPLIT_ID.get(roomId) || roomId;
  }
  return roomId;
}

export function getInventoryStateForUnit(unit, date) {
  const apartment = S.apartmentMap.get(String(unit?.apartment_id || '')) || null;
  const roomId = String(unit?.beds24_room_id || '').trim();
  const inventoryRoomId = resolveBeds24InventoryRoomId(unit, apartment);
  const propertyId = String(apartment?.beds24_property_id || '').trim();
  const iso = typeof date === 'string' ? date : isoDateLocal(date);
  const cachedDay = S.calendarDayByUnitDate.get(`${unit?.id || ''}:${iso}`) || null;
  const cachedClosed = isCachedDayClosed(cachedDay);
  const cachedAvailable = resolveCachedDayAvailable(cachedDay);
  const hasUnitAvailabilityOverride = hasUnitScopedAvailabilityOverride(cachedDay);
  if (!roomId && !inventoryRoomId && !propertyId) {
    return {
      hasInventory: false,
      closed: cachedClosed,
      available: cachedAvailable,
      hasBooking: false,
      price: cachedDay?.price ?? null,
      minStay: cachedDay?.min_stay ?? null,
    };
  }
  const row = (
    (roomId ? S.inventoryByRoomDate.get(`${roomId}:${iso}`) : null)
    || (inventoryRoomId ? S.inventoryByRoomDate.get(`${inventoryRoomId}:${iso}`) : null)
    || (propertyId ? S.inventoryByRoomDate.get(`${propertyId}:${iso}`) : null)
    || null
  );
  if (!row) {
    return {
      hasInventory: false,
      closed: cachedClosed,
      available: cachedAvailable,
      hasBooking: false,
      price: cachedDay?.price ?? null,
      minStay: cachedDay?.min_stay ?? null,
    };
  }
  const inventoryAvailabilityKnown = hasInventoryAvailability(row);
  const inventoryClosed = row.closed === true || row.available === false;
  const inventoryAvailable = resolveInventoryAvailable(row);
  const sharedRoomGroup = isSharedBeds24RoomGroup(unit);
  if (sharedRoomGroup) {
    // Beds24 availability on grouped room types is room-level, not unit-level.
    // Keep the shared price/min stay, but do not project a room sold-out flag onto every sibling unit row.
    // Explicit unit-level closes/reopens written by the calendar still win locally.
    return {
      hasInventory: true,
      closed: hasUnitAvailabilityOverride ? cachedClosed : false,
      available: hasUnitAvailabilityOverride ? cachedAvailable : null,
      hasBooking: false,
      price: row.price ?? cachedDay?.price ?? null,
      minStay: row.minStay ?? cachedDay?.min_stay ?? null,
    };
  }
  const inventoryBookingId = String(row.booking?.id || '').trim();
  const assignedBooking = inventoryBookingId ? S.bookingMap.get(inventoryBookingId) : null;
  const assignedToOtherUnit = assignedBooking?.apartment_unit_id
    && unit?.id
    && String(assignedBooking.apartment_unit_id) !== String(unit.id);
  return {
    hasInventory: true,
    closed: hasUnitAvailabilityOverride ? cachedClosed : (inventoryAvailabilityKnown ? inventoryClosed : cachedClosed),
    available: hasUnitAvailabilityOverride ? cachedAvailable : (inventoryAvailabilityKnown ? inventoryAvailable : cachedAvailable),
    hasBooking: Boolean(row.hasBooking) && !assignedToOtherUnit
      && (!assignedBooking || isBlockingBooking(assignedBooking)),
    price: cachedDay?.price ?? row.price ?? null,
    minStay: cachedDay?.min_stay ?? row.minStay ?? null,
  };
}

export function getDayAvailabilityState(row, date) {
  const stateFromInventory = getInventoryStateForUnit(row.unit, date);
  const iso = isoDateLocal(date);
  const hasBooking = row.bookings.some((booking) => isBlockingBooking(booking) && booking.check_in <= iso && booking.check_out > iso);
  const cachedDay = S.calendarDayByUnitDate.get(`${row.unit?.id || ''}:${iso}`);
  const cachedClosed = isCachedDayClosed(cachedDay);
  const cachedAvailable = resolveCachedDayAvailable(cachedDay);
  const hasUnitAvailabilityOverride = hasUnitScopedAvailabilityOverride(cachedDay);
  if (isSharedBeds24RoomGroup(row.unit) && stateFromInventory.hasInventory) {
    if (hasBooking) {
      return {
        ...stateFromInventory,
        hasBooking,
        supabaseHasBooking: hasBooking,
        price: stateFromInventory.price ?? cachedDay?.price ?? null,
        minStay: stateFromInventory.minStay ?? cachedDay?.min_stay ?? null,
        closed: false,
        available: false,
      };
    }
    if (hasUnitAvailabilityOverride) {
      return {
        ...stateFromInventory,
        hasBooking,
        supabaseHasBooking: hasBooking,
        price: stateFromInventory.price ?? cachedDay?.price ?? null,
        minStay: stateFromInventory.minStay ?? cachedDay?.min_stay ?? null,
        closed: cachedClosed,
        available: cachedAvailable,
      };
    }
    return {
      ...stateFromInventory,
      hasBooking,
      supabaseHasBooking: hasBooking,
      price: stateFromInventory.price ?? cachedDay?.price ?? null,
      minStay: stateFromInventory.minStay ?? cachedDay?.min_stay ?? null,
      closed: false,
      available: true,
    };
  }
  return {
    ...stateFromInventory,
    hasBooking: stateFromInventory.hasBooking || hasBooking,
    supabaseHasBooking: hasBooking,
    price: stateFromInventory.price ?? cachedDay?.price ?? null,
    minStay: stateFromInventory.minStay ?? cachedDay?.min_stay ?? null,
    closed: stateFromInventory.closed || (!stateFromInventory.hasInventory && cachedClosed),
  };
}

export function mergeLocalCalendarDayChange(existingRow = {}, change = {}) {
  const updated = {
    ...existingRow,
    apartment_unit_id: change.apartment_unit_id || existingRow.apartment_unit_id,
    date: change.date_from || change.date || existingRow.date,
  };

  if (change.price !== undefined) updated.price = change.price;
  if (change.min_stay !== undefined) updated.min_stay = change.min_stay;

  if (change.closed !== undefined) {
    updated.closed = change.closed === true;
    updated.available = change.closed === false;
    updated.unit_scoped_override = { availability: true };
    updated.raw_payload = {
      ...((existingRow?.raw_payload && typeof existingRow.raw_payload === 'object') ? existingRow.raw_payload : {}),
      source: 'beds24-push-calendar',
      unit_scoped_override: {
        availability: true,
      },
    };
  }

  return updated;
}

function isCachedDayClosed(cachedDay) {
  return cachedDay?.closed === true || cachedDay?.available === false;
}

function hasCachedDayAvailability(cachedDay) {
  return cachedDay?.closed === true
    || cachedDay?.closed === false
    || cachedDay?.available === true
    || cachedDay?.available === false;
}

function hasUnitScopedAvailabilityOverride(cachedDay) {
  if (!hasCachedDayAvailability(cachedDay)) return false;
  return cachedDay?.unit_scoped_override?.availability === true
    || cachedDay?.raw_payload?.unit_scoped_override?.availability === true;
}

function hasInventoryAvailability(row) {
  return row?.closed === true
    || row?.closed === false
    || row?.available === true
    || row?.available === false;
}

function resolveCachedDayAvailable(cachedDay) {
  if (cachedDay?.available === true || cachedDay?.available === false) {
    return cachedDay.available;
  }
  if (cachedDay?.closed === true) return false;
  if (cachedDay?.closed === false) return true;
  return null;
}

function resolveInventoryAvailable(row) {
  if (row?.available === true || row?.available === false) {
    return row.available;
  }
  if (row?.closed === true) return false;
  if (row?.closed === false) return true;
  return null;
}

export function buildDayCellLabel(row, date, state) {
  const bits = [
    row.displayTitle || row.unit?.unit_label || row.apartment.displayName,
    formatDate(isoDateLocal(date)),
  ];
  if (!String(row.unit?.beds24_room_id || '').trim()) bits.push('solo interno');
  if (state.closed) bits.push('non vendibile');
  else bits.push('disponibile');
  if (state.hasBooking) bits.push('con prenotazione');
  if (state.minStay) bits.push(`min stay ${state.minStay}`);
  if (!S.hidePrices && state.price != null) bits.push(`${formatPrice(state.price)} EUR`);
  return bits.join(' · ');
}

export function compareApartment(a, b) {
  const cityCompare = compareCity(a.city, b.city);
  if (cityCompare !== 0) return cityCompare;
  return a.displayName.localeCompare(b.displayName, 'it');
}

function citySortOrder(city) {
  const normalized = normalizeCityName(city);
  const fromDb = (S.apartments || []).find((apartment) => (
    apartment.city === normalized && Number.isFinite(Number(apartment.calendar_sort_order))
  ));
  if (fromDb) return Number(fromDb.calendar_sort_order);
  const index = CITY_PRIORITY.indexOf(normalized);
  return index >= 0 ? (index + 1) * 10 : null;
}

export function compareCity(a, b) {
  const aOrder = citySortOrder(a);
  const bOrder = citySortOrder(b);
  if (aOrder != null && bOrder != null && aOrder !== bOrder) return aOrder - bOrder;
  if (aOrder != null && bOrder == null) return -1;
  if (aOrder == null && bOrder != null) return 1;
  return String(a).localeCompare(String(b), 'it');
}

function normalizeCityName(value) {
  const city = String(value || '').trim();
  if (/^valle\s+d[' ]aosta$/i.test(city) || /^val\s+d[' ]aosta$/i.test(city)) {
    return "Val d'Aosta";
  }
  return city;
}

function channelSortLabel(value) {
  if (!value) return 'Altro';
  return CHANNEL_CONFIG[value]?.label || titleCase(String(value).replace(/_/g, ' '));
}

async function fetchCheckinContacts(bookings, start, end) {
  const apartmentIds = [...new Set(bookings.filter(b => !getBookingPhone(b)).map(b => b.apartment_id).filter(Boolean))];
  if (!apartmentIds.length) return [];
  // Existing RLS decides which staff can read contacts. No documents are queried.
  const rows = [];
  try {
    for (let from = 0; ; from += 1000) {
      const { data, error } = await window.sb.from('ospiti_check_in')
        .select('apartment_id,data_checkin,data_checkout,nome,cognome,telefono,capogruppo_id')
        .in('apartment_id', apartmentIds).lte('data_checkin', end).gt('data_checkout', start)
        .is('capogruppo_id', null).not('telefono', 'is', null).order('id').range(from, from + 999);
      if (error) throw error;
      rows.push(...(data || []));
      if ((data || []).length < 1000) return rows;
    }
  } catch (error) {
    console.warn('calendar check-in contacts unavailable', error?.code || 'request_failed');
    return [];
  }
}

export async function enrichBookingContacts(booking) {
  if (!booking || S.hideGuests) return booking;
  if (getBookingPhone(booking)) return booking;
  const start = String(booking.check_in || '').slice(0, 10);
  const end = String(booking.check_out || '').slice(0, 10);
  const withCheckin = mergeCheckinPhones([booking], await fetchCheckinContacts([booking], start, end))[0];
  const withScoped = (await mergeScopedBookingPhones([withCheckin]))[0];
  const enriched = enrichBooking(withScoped);
  const bookingId = String(enriched.beds24_booking_id || '');
  if (bookingId && S.bookingMap.has(bookingId)) {
    S.bookingMap.set(bookingId, enriched);
    S.bookings = S.bookings.map((row) => (String(row.beds24_booking_id) === bookingId ? enriched : row));
    S.bookingsByApartment = groupBy(S.bookings, (item) => String(item.apartment_id));
    S.bookingsByUnit = groupBy(S.bookings, (item) => String(item.apartment_unit_id));
    invalidateMonthCache();
  }
  return enriched;
}

// The calendar-only account receives matched phone numbers, never check-in records.
export async function mergeScopedBookingPhones(bookings) {
  if (!S.session?.access_token) return bookings;
  const missing = bookings.filter(b => !getBookingPhone(b) && b.beds24_booking_id);
  if (!missing.length) return bookings;
  const contacts = new Map();
  try {
    for (let from = 0; from < missing.length; from += 200) {
      const response = await fetch('/.netlify/functions/get-calendar-booking-contacts', {
        method: 'POST', cache: 'no-store',
        headers: { Authorization: `Bearer ${S.session.access_token}`, 'Content-Type': 'application/json' },
        body: JSON.stringify({ bookingIds: missing.slice(from, from + 200).map(b => String(b.beds24_booking_id)) }),
      });
      if (!response.ok) throw new Error('Contact lookup unavailable');
      const payload = await response.json();
      for (const item of payload.contacts || []) {
        if (item.source === 'checkin' && getBookingPhone({ guest_phone: item.phone })) contacts.set(String(item.bookingId), item);
      }
    }
  } catch (error) {
    console.warn('calendar scoped contacts unavailable');
  }
  return bookings.map(b => {
    const contact = contacts.get(String(b.beds24_booking_id));
    return !getBookingPhone(b) && contact ? { ...b, guest_phone: contact.phone, guest_phone_source: contact.source } : b;
  });
}
