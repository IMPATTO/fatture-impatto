const { BEDS24_URL, getBeds24Token } = require('./shared-auth');
const { resolveApartmentRoomId } = require('./beds24-apartment-ids');

const SUPPORTED_SYNC_SOURCES = new Set(['checco', 'pr-serena', 'pr-luca', 'esterno']);

async function syncResidenceRowsToBeds24({
  supabase,
  beds24RefreshToken,
  currentRows = [],
  previousRowsById = new Map(),
  removedRowIds = [],
}) {
  const normalizedPreviousRows = normalizePreviousRowsById(previousRowsById);
  const rowsById = new Map();

  for (const row of currentRows || []) {
    const rowId = normalizeText(row?.id);
    if (!rowId) continue;
    rowsById.set(rowId, row);
  }
  for (const rowId of removedRowIds || []) {
    const normalizedId = normalizeText(rowId);
    if (!normalizedId || rowsById.has(normalizedId)) continue;
    rowsById.set(normalizedId, null);
  }

  const rowIds = Array.from(rowsById.keys());
  if (!rowIds.length) {
    return { synced: true, changed: false, warning: '', results: [] };
  }
  if (!normalizeText(beds24RefreshToken)) {
    return {
      synced: false,
      changed: false,
      warning: 'Sync Beds24 non configurata per il bridge Kekko.',
      results: rowIds.map((rowId) => ({
        rowId,
        action: 'skip',
        warning: 'Missing Beds24 refresh token',
      })),
    };
  }

  const contexts = await loadResidenceBridgeContexts({
    supabase,
    currentRows: Array.from(rowsById.values()).filter(Boolean),
    previousRowsById: normalizedPreviousRows,
    removedRowIds: rowIds.filter((rowId) => rowsById.get(rowId) == null),
  });

  let token;
  try {
    token = await getBeds24Token(beds24RefreshToken, true);
  } catch (error) {
    return {
      synced: false,
      changed: false,
      warning: `Autenticazione Beds24 fallita: ${error.message}`,
      results: rowIds.map((rowId) => ({
        rowId,
        action: 'skip',
        warning: error.message,
      })),
    };
  }

  const results = [];
  let changed = false;
  let synced = true;

  for (const rowId of rowIds) {
    const currentRow = rowsById.get(rowId) || null;
    const previousRow = normalizedPreviousRows.get(rowId) || null;
    const context = contexts.get(rowId) || null;
    const itemResult = await syncSingleResidenceRow({
      token,
      currentRow,
      previousRow,
      context,
    });
    results.push(itemResult);
    if (itemResult.changed) changed = true;
    if (itemResult.warning) synced = false;
  }

  return {
    synced,
    changed,
    warning: joinWarnings(...results.map((item) => item.warning)),
    results,
  };
}

async function syncSingleResidenceRow({
  token,
  currentRow,
  previousRow,
  context,
}) {
  const currentId = normalizeText(currentRow?.id);
  const previousId = normalizeText(previousRow?.id);
  const rowId = currentId || previousId;
  const marker = buildResidenceBeds24Marker(rowId);
  const desiredState = resolveDesiredBeds24State(currentRow);

  if (!context?.lookupPropertyIds?.length) {
    return {
      rowId,
      action: 'skip',
      changed: false,
      warning: 'Bridge Kekko senza mapping Beds24 per questa prenotazione.',
    };
  }

  if (desiredState.active && (!context.currentTarget?.propertyId || !context.currentTarget?.roomId)) {
    return {
      rowId,
      action: 'skip',
      changed: false,
      warning: 'Prenotazione Kekko senza room Beds24 collegata.',
    };
  }

  let remoteBooking = null;
  try {
    remoteBooking = await findRemoteBeds24BookingByMarker({
      token,
      propertyIds: context.lookupPropertyIds,
      marker,
      searchWindow: buildResidenceBeds24SearchWindow(currentRow, previousRow),
    });
  } catch (error) {
    return {
      rowId,
      action: 'skip',
      changed: false,
      warning: `Ricerca booking Beds24 fallita: ${error.message}`,
    };
  }

  if (!desiredState.active) {
    if (!remoteBooking || isBeds24CancelledStatus(remoteBooking.status)) {
      return {
        rowId,
        action: 'noop',
        changed: false,
        warning: '',
      };
    }
    const roomId = normalizeRoomId(remoteBooking.roomId || context.previousTarget?.roomId);
    const payload = [{
      id: normalizeText(remoteBooking.bookId || remoteBooking.id || remoteBooking.bookingId),
      roomId: roomId || undefined,
      status: 'cancelled',
    }];
    const mutation = await postBeds24Mutation(token, payload);
    if (!mutation.ok) {
      return {
        rowId,
        action: 'cancel',
        changed: false,
        warning: mutation.error,
      };
    }
    return {
      rowId,
      action: 'cancel',
      changed: true,
      warning: '',
    };
  }

  const target = context.currentTarget;
  const guest = splitResidenceGuestName(currentRow?.name);
  const notes = buildBeds24NotesFromResidenceRow(currentRow, marker);
  const remoteId = normalizeText(remoteBooking?.bookId || remoteBooking?.id || remoteBooking?.bookingId);
  const payload = [compactObject({
    ...(remoteId ? { id: remoteId } : {}),
    roomId: normalizeRoomId(target.roomId),
    status: desiredState.status,
    arrival: normalizeDate(currentRow?.checkin),
    departure: normalizeDate(currentRow?.checkout),
    numAdult: Number(currentRow?.pax || 1),
    numChild: 0,
    firstName: guest.firstName,
    lastName: guest.lastName || undefined,
    notes,
  })];
  const mutation = await postBeds24Mutation(token, payload);
  if (!mutation.ok) {
    return {
      rowId,
      action: remoteId ? 'update' : 'create',
      changed: false,
      warning: mutation.error,
    };
  }
  return {
    rowId,
    action: remoteId ? 'update' : 'create',
    changed: true,
    warning: '',
  };
}

async function loadResidenceBridgeContexts({
  supabase,
  currentRows = [],
  previousRowsById = new Map(),
  removedRowIds = [],
}) {
  const rowIds = new Set([
    ...(currentRows || []).map((row) => normalizeText(row?.id)),
    ...Array.from(previousRowsById.keys()),
    ...(removedRowIds || []).map((value) => normalizeText(value)),
  ]);
  rowIds.delete('');

  const apartmentIds = uniqueTexts([
    ...(currentRows || []).map((row) => row?.apartment_id),
    ...Array.from(previousRowsById.values()).map((row) => row?.apartment_id),
  ]);

  const contexts = new Map(Array.from(rowIds).map((rowId) => [rowId, {
    currentTarget: null,
    previousTarget: null,
    lookupPropertyIds: [],
  }]));
  if (!apartmentIds.length) return contexts;

  const { data: targets, error: targetsError } = await supabase
    .from('rm_internal_unit_sync_targets')
    .select('rm_apartment_id,source_apartment_id,source_apartment_unit_id')
    .in('rm_apartment_id', apartmentIds)
    .eq('active', true);
  if (targetsError) {
    throw new Error(`Lookup sync target Kekko fallito: ${targetsError.message}`);
  }

  const targetByRmApartmentId = new Map((targets || []).map((row) => [
    normalizeText(row.rm_apartment_id),
    row,
  ]));

  const unitIds = uniqueTexts((targets || []).map((row) => row.source_apartment_unit_id));
  const sourceApartmentIds = uniqueTexts((targets || []).map((row) => row.source_apartment_id));

  const [unitResult, apartmentResult] = await Promise.all([
    unitIds.length
      ? supabase
        .from('apartment_units')
        .select('id,apartment_id,beds24_room_id,beds24_unit_index')
        .in('id', unitIds)
      : Promise.resolve({ data: [], error: null }),
    sourceApartmentIds.length
      ? supabase
        .from('apartments')
        .select('id,beds24_property_id,beds24_room_id,beds24_calendar_room_id')
        .in('id', sourceApartmentIds)
      : Promise.resolve({ data: [], error: null }),
  ]);

  if (unitResult.error) {
    throw new Error(`Lookup unit Beds24 fallito: ${unitResult.error.message}`);
  }
  if (apartmentResult.error) {
    throw new Error(`Lookup apartment Beds24 fallito: ${apartmentResult.error.message}`);
  }

  const unitById = new Map((unitResult.data || []).map((row) => [normalizeText(row.id), row]));
  const apartmentById = new Map((apartmentResult.data || []).map((row) => [normalizeText(row.id), row]));

  for (const [rowId, context] of contexts.entries()) {
    const currentRow = (currentRows || []).find((row) => normalizeText(row?.id) === rowId) || null;
    const previousRow = previousRowsById.get(rowId) || null;
    context.currentTarget = buildBeds24Target(
      targetByRmApartmentId.get(normalizeText(currentRow?.apartment_id)),
      unitById,
      apartmentById,
    );
    context.previousTarget = buildBeds24Target(
      targetByRmApartmentId.get(normalizeText(previousRow?.apartment_id)),
      unitById,
      apartmentById,
    );
    context.lookupPropertyIds = uniqueTexts([
      context.currentTarget?.propertyId,
      context.previousTarget?.propertyId,
    ]);
  }

  return contexts;
}

function buildBeds24Target(target, unitById, apartmentById) {
  if (!target) return null;
  const unit = unitById.get(normalizeText(target.source_apartment_unit_id)) || null;
  const apartment = apartmentById.get(normalizeText(target.source_apartment_id)) || null;
  return {
    propertyId: normalizeText(apartment?.beds24_property_id),
    roomId: resolveUnitBeds24RoomId(unit, apartment),
    unitId: normalizeText(unit?.id),
  };
}

function resolveDesiredBeds24State(row) {
  const source = normalizeText(row?.source).toLowerCase();
  const status = normalizeText(row?.status).toLowerCase();
  if (!SUPPORTED_SYNC_SOURCES.has(source)) {
    return { active: false, status: 'cancelled' };
  }
  if (status === 'pending') return { active: true, status: 'request' };
  if (status === 'confirmed') return { active: true, status: 'confirmed' };
  return { active: false, status: 'cancelled' };
}

function buildResidenceBeds24Marker(rowId) {
  return `[RM-SYNC:${normalizeText(rowId)}]`;
}

function buildBeds24NotesFromResidenceRow(row, marker) {
  const notes = normalizeText(row?.notes);
  const source = normalizeText(row?.source) || 'system';
  const status = normalizeText(row?.status) || 'n/d';
  return [
    marker,
    'Sync automatico da Calendario Kekko',
    `Fonte: ${source}`,
    `Stato residence: ${status}`,
    notes ? `Note: ${notes}` : '',
  ].filter(Boolean).join(' | ');
}

function splitResidenceGuestName(value) {
  const normalized = normalizeText(value) || 'Ospite Kekko';
  const parts = normalized.split(/\s+/).filter(Boolean);
  return {
    firstName: parts.shift() || 'Ospite',
    lastName: parts.join(' ').trim(),
  };
}

function buildResidenceBeds24SearchWindow(currentRow, previousRow) {
  const arrivalCandidates = uniqueTexts([
    currentRow?.checkin,
    previousRow?.checkin,
  ]).filter(isIsoDate);
  if (!arrivalCandidates.length) {
    return {
      from: new Date(Date.now() - 14 * 24 * 60 * 60 * 1000).toISOString().slice(0, 10),
      to: new Date(Date.now() + 365 * 24 * 60 * 60 * 1000).toISOString().slice(0, 10),
    };
  }
  const from = arrivalCandidates.reduce((min, value) => (value < min ? value : min));
  const to = arrivalCandidates.reduce((max, value) => (value > max ? value : max));
  return {
    from: shiftIsoDate(from, -2),
    to: shiftIsoDate(to, 2),
  };
}

async function findRemoteBeds24BookingByMarker({ token, propertyIds, marker, searchWindow }) {
  for (const propertyId of propertyIds || []) {
    const params = new URLSearchParams({
      propertyId: String(propertyId),
      arrivalFrom: searchWindow.from,
      arrivalTo: searchWindow.to,
      includeInvoice: 'false',
    });
    const payload = await fetchBeds24Json(token, `/bookings?${params.toString()}`);
    const rows = asBeds24Array(payload);
    const match = rows.find((row) => extractRemoteNotes(row).includes(marker));
    if (match) return match;
  }
  return null;
}

async function fetchBeds24Json(token, path) {
  const response = await fetch(`${BEDS24_URL}${path}`, {
    method: 'GET',
    headers: {
      token,
      Accept: 'application/json',
    },
  });
  const payload = await parseJsonSafely(response);
  if (!response.ok) {
    throw new Error(extractBeds24MutationError(payload) || `Beds24 GET failed (${response.status})`);
  }
  return payload;
}

async function postBeds24Mutation(token, requestBody) {
  const response = await fetch(`${BEDS24_URL}/bookings`, {
    method: 'POST',
    headers: {
      token,
      Accept: 'application/json',
      'Content-Type': 'application/json',
    },
    body: JSON.stringify(requestBody),
  });
  const payload = await parseJsonSafely(response);
  if (!response.ok || response.status !== 201) {
    return {
      ok: false,
      error: extractBeds24MutationError(payload) || `Beds24 POST failed (${response.status})`,
      payload,
    };
  }
  const rows = Array.isArray(payload) ? payload : [payload];
  if (rows.some((row) => row?.success === false)) {
    return {
      ok: false,
      error: extractBeds24MutationError(payload) || 'Beds24 mutation failed',
      payload,
    };
  }
  return { ok: true, payload };
}

function asBeds24Array(payload) {
  if (Array.isArray(payload?.data)) return payload.data;
  if (Array.isArray(payload)) return payload;
  return [];
}

function extractRemoteNotes(row) {
  return String(
    row?.notes
      || row?.note
      || row?.comments
      || row?.comment
      || row?.specialRequests
      || row?.special_requests
      || '',
  );
}

function extractBeds24MutationError(parsed) {
  if (!parsed) return '';
  if (typeof parsed === 'string') return parsed.trim();
  if (Array.isArray(parsed)) {
    return parsed
      .map((item) => extractBeds24MutationError(item))
      .filter(Boolean)
      .join('; ');
  }
  if (typeof parsed !== 'object') return String(parsed).trim();
  const direct = [parsed.error, parsed.message, parsed.detail, parsed.reason]
    .find((value) => typeof value === 'string' && value.trim());
  if (direct) return direct.trim();
  if (Array.isArray(parsed.info)) {
    const nested = parsed.info
      .map((item) => extractBeds24MutationError(item))
      .filter(Boolean)
      .join('; ');
    if (nested) return nested;
  }
  if (parsed.new && typeof parsed.new === 'object') {
    const nested = extractBeds24MutationError(parsed.new);
    if (nested) return nested;
  }
  try {
    return JSON.stringify(parsed);
  } catch (_error) {
    return '';
  }
}

function normalizePreviousRowsById(previousRowsById) {
  if (previousRowsById instanceof Map) return previousRowsById;
  const normalized = new Map();
  for (const [rowId, row] of Object.entries(previousRowsById || {})) {
    const normalizedId = normalizeText(rowId);
    if (!normalizedId || !row) continue;
    normalized.set(normalizedId, row);
  }
  return normalized;
}

function resolveUnitBeds24RoomId(unit, apartment) {
  const unitRoomId = normalizeText(unit?.beds24_room_id);
  const apartmentPropertyId = normalizeText(apartment?.beds24_property_id);
  const apartmentRoomId = normalizeText(resolveApartmentRoomId(apartment));

  if (unitRoomId) {
    if (
      apartmentPropertyId
      && unitRoomId === apartmentPropertyId
      && apartmentRoomId
      && apartmentRoomId !== apartmentPropertyId
    ) {
      return apartmentRoomId;
    }
    return unitRoomId;
  }

  if (!apartmentRoomId) return '';
  if (apartmentPropertyId && apartmentRoomId === apartmentPropertyId) return '';
  return apartmentRoomId;
}

function normalizeText(value) {
  return String(value || '').trim();
}

function normalizeDate(value) {
  const normalized = normalizeText(value);
  return isIsoDate(normalized) ? normalized : '';
}

function isIsoDate(value) {
  return /^\d{4}-\d{2}-\d{2}$/.test(String(value || ''));
}

function normalizeRoomId(value) {
  const numeric = Number(value);
  return Number.isFinite(numeric) && numeric > 0 ? numeric : null;
}

function compactObject(obj) {
  return Object.fromEntries(
    Object.entries(obj).filter(([, value]) => value !== undefined && value !== ''),
  );
}

function uniqueTexts(values) {
  return [...new Set((values || []).map((value) => normalizeText(value)).filter(Boolean))];
}

function joinWarnings(...warnings) {
  return warnings.map((value) => normalizeText(value)).filter(Boolean).join(' ');
}

function shiftIsoDate(date, deltaDays) {
  const parsed = parseIsoDateUtc(date);
  if (!parsed) return '';
  parsed.setUTCDate(parsed.getUTCDate() + Number(deltaDays || 0));
  return parsed.toISOString().slice(0, 10);
}

function parseIsoDateUtc(value) {
  if (!isIsoDate(value)) return null;
  const parsed = new Date(`${value}T00:00:00.000Z`);
  return Number.isNaN(parsed.getTime()) ? null : parsed;
}

function isBeds24CancelledStatus(status) {
  const normalized = normalizeText(status).toLowerCase();
  return normalized === 'cancelled' || normalized === 'cancelled_due_to_payment';
}

async function parseJsonSafely(response) {
  const text = await response.text();
  if (!text) return null;
  try {
    return JSON.parse(text);
  } catch (_error) {
    return { raw: text };
  }
}

module.exports = {
  syncResidenceRowsToBeds24,
  __test__: {
    buildBeds24NotesFromResidenceRow,
    buildResidenceBeds24Marker,
    buildResidenceBeds24SearchWindow,
    resolveDesiredBeds24State,
    splitResidenceGuestName,
  },
};
