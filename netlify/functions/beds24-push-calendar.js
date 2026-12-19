const { createClient } = require('@supabase/supabase-js');
const {
  getBearerToken,
  getSupabaseUserFromToken,
  normalizeSupabaseUrl,
  BEDS24_URL,
  getBeds24Token,
} = require('./_lib/shared-auth');
const { resolvePmsCalendarScope, canEditApartment } = require('./_lib/pms-calendar-access');
const {
  sanitizeRequestedChangesForMontefeltroPriceLabs,
} = require('./_lib/pricelabs-minstay-protection');

const BEDS24_AUTH_TIMEOUT_MS = 12000;
const BEDS24_PUSH_TIMEOUT_MS = 20000;
const RM_MIRROR_TIMEOUT_MS = 8000;
const MONTEFELTRO_APARTMENT_ID = '27663c90-8936-4556-b05f-dddc9ae9e1e0';
const VILLA_MARGHERITA_APARTMENT_ID = 'ca7641f6-82a4-40f3-85e6-149c39d46a03';
const MONTEFELTRO_LEGACY_GROUP_MAP = new Map([
  ['15', { roomId: '674179', unitIndex: 1 }],
  ['7', { roomId: '674179', unitIndex: 2 }],
  ['8', { roomId: '674179', unitIndex: 3 }],
  ['11', { roomId: '674179', unitIndex: 4 }],
  ['20', { roomId: '674178', unitIndex: 1 }],
  ['18', { roomId: '674180', unitIndex: 1 }],
  ['19', { roomId: '674180', unitIndex: 2 }],
  ['21', { roomId: '674180', unitIndex: 3 }],
  ['22', { roomId: '674180', unitIndex: 4 }],
]);
const VILLA_MARGHERITA_RETIRED_LEGACY_ROOM_IDS = new Set([
  '674172',
  '674173',
  '674174',
  '674391',
  '674392',
]);
const VILLA_MARGHERITA_LEGACY_GROUP_MAP = new Map([
  ['703436', { roomId: '674391', unitIndex: 1 }],
  ['703437', { roomId: '674391', unitIndex: 2 }],
  ['703516', { roomId: '674392', unitIndex: 1 }],
  ['703515', { roomId: '674392', unitIndex: 2 }],
  ['702870', { roomId: '674172', unitIndex: 1 }],
  ['702869', { roomId: '674172', unitIndex: 2 }],
  ['702868', { roomId: '674172', unitIndex: 3 }],
  ['702639', { roomId: '674172', unitIndex: 4 }],
  ['702957', { roomId: '674173', unitIndex: 1 }],
  ['702958', { roomId: '674173', unitIndex: 2 }],
  ['702959', { roomId: '674173', unitIndex: 3 }],
  ['702960', { roomId: '674173', unitIndex: 4 }],
  ['703206', { roomId: '674174', unitIndex: 1 }],
  ['703207', { roomId: '674174', unitIndex: 2 }],
  ['703205', { roomId: '674174', unitIndex: 3 }],
]);

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Headers': 'Content-Type, Authorization',
  'Access-Control-Allow-Methods': 'POST, OPTIONS',
  'Content-Type': 'application/json; charset=utf-8',
};

exports.handler = async (event) => {
  if (event.httpMethod === 'OPTIONS') {
    return { statusCode: 200, headers: CORS, body: '' };
  }

  if (event.httpMethod !== 'POST') {
    return respond(405, { error: 'Method not allowed' });
  }

  const token = getBearerToken(event.headers || {});
  if (!token) {
    return respond(401, { error: 'Unauthorized' });
  }

  const user = await getSupabaseUserFromToken(token);
  if (!user?.id) {
    return respond(401, { error: 'Unauthorized' });
  }
  const userEmail = String(user.email || '').trim().toLowerCase();

  let body;
  try {
    body = JSON.parse(event.body || '{}');
  } catch (_error) {
    return respond(400, { error: 'Invalid JSON' });
  }

  if (!Array.isArray(body.changes) || body.changes.length === 0) {
    return respond(400, { error: 'changes array required' });
  }

  const validationErrors = [];
  for (const [index, change] of body.changes.entries()) {
    if (!change || typeof change !== 'object') {
      validationErrors.push(`change[${index}]: invalid change object`);
      continue;
    }
    if (!change.apartment_unit_id) validationErrors.push(`change[${index}]: missing apartment_unit_id`);
    if (!change.date_from) validationErrors.push(`change[${index}]: missing date_from`);
    if (!change.date_to) validationErrors.push(`change[${index}]: missing date_to`);
    if (change.price != null && (!Number.isFinite(change.price) || change.price < 0)) {
      validationErrors.push(`change[${index}]: invalid price (must be >= 0)`);
    }
    if (change.min_stay != null && (!Number.isFinite(change.min_stay) || change.min_stay < 1)) {
      validationErrors.push(`change[${index}]: invalid min_stay (must be >= 1)`);
    }
    if (change.closed != null && typeof change.closed !== 'boolean') {
      validationErrors.push(`change[${index}]: invalid closed flag`);
    }
    if (!isIsoDate(change.date_from)) validationErrors.push(`change[${index}]: invalid date_from`);
    if (!isIsoDate(change.date_to)) validationErrors.push(`change[${index}]: invalid date_to`);
    if (change.date_from && change.date_to && change.date_from > change.date_to) {
      validationErrors.push(`change[${index}]: date_from > date_to`);
    }
  }

  if (validationErrors.length) {
    return respond(400, { error: 'Validation failed', details: validationErrors });
  }

  const env = {
    SUPABASE_URL: normalizeSupabaseUrl(process.env.SUPABASE_RUNTIME_URL || process.env.SUPABASE_URL),
    SUPABASE_SERVICE_ROLE_KEY: process.env.SUPABASE_SERVICE_ROLE_KEY || process.env.SUPABASE_SERVICE_KEY,
    BEDS24_REFRESH_TOKEN: String(process.env.BEDS24_REFRESH_TOKEN || process.env.BEDS24_API_KEY || '').trim(),
  };

  if (!env.SUPABASE_URL || !env.SUPABASE_SERVICE_ROLE_KEY) {
    return respond(500, { error: 'Missing env vars' });
  }

  const supabase = createClient(env.SUPABASE_URL, env.SUPABASE_SERVICE_ROLE_KEY);
  const scope = await resolvePmsCalendarScope(supabase, userEmail);
  if (!scope.canEditAny) {
    return respond(403, { error: 'Forbidden: no editable calendar access configured' });
  }

  const unitIds = [...new Set(body.changes.map((change) => change.apartment_unit_id))];
  const { data: units, error: unitsError } = await supabase
    .from('apartment_units')
    .select('id, apartment_id, beds24_room_id')
    .in('id', unitIds);

  if (unitsError) {
    return respond(500, { error: 'Failed to fetch units', detail: unitsError.message });
  }

  const unitMap = new Map((units || []).map((unit) => [unit.id, unit]));
  const unauthorizedUnit = (units || []).find((unit) => !canEditApartment(scope, unit.apartment_id));
  if (unauthorizedUnit) {
    return respond(403, { error: 'Forbidden: one or more units are outside your editable scope' });
  }
  const minStayProtection = sanitizeRequestedChangesForMontefeltroPriceLabs(body.changes, unitMap);
  const effectiveChanges = minStayProtection.effectiveChanges;
  const protectionWarning = minStayProtection.warning;
  const ignoredMinStayChanges = minStayProtection.ignoredMinStaySegments;
  if (!effectiveChanges.length && ignoredMinStayChanges.length) {
    return respond(200, {
      success: true,
      beds24_updated: false,
      local_cache_updated: false,
      changes_requested: body.changes.length,
      changes_applied: 0,
      rows_upserted: 0,
      effective_changes: [],
      ignored_min_stay_changes: ignoredMinStayChanges,
      warning: protectionWarning,
    });
  }
  const changedApartmentIds = [...new Set((units || []).map((unit) => unit.apartment_id).filter(Boolean))];
  const { mappedChanges, unmappedChanges } = splitChangesByBeds24Mapping(effectiveChanges, unitMap);
  const expandedChanges = expandChanges(mappedChanges, unitMap);
  const groupedAvailabilityContext = await loadGroupedAvailabilityContext(supabase, expandedChanges);
  const localCacheChanges = expandLocalCacheChanges(
    effectiveChanges,
    unitMap,
    groupedAvailabilityContext.roomUnitsByRoomId
  );
  const localCacheUnitMap = buildLocalCacheUnitMap(unitMap, groupedAvailabilityContext.roomUnitsByRoomId);
  const localRowsTimestamp = new Date().toISOString();
  const {
    mappedChanges: mappedLocalCacheChanges,
    unmappedChanges: localOnlyCacheChanges,
  } = splitChangesByBeds24Mapping(localCacheChanges, localCacheUnitMap);
  const localOnlyWarning = unmappedChanges.length
    ? 'Alcune unita non sono collegate a Beds24: le modifiche sono state salvate solo nel calendario interno.'
    : '';
  let beds24Updated = false;
  let localRows = [];
  let localCacheWarning = '';

  if (expandedChanges.length) {
    if (!env.BEDS24_REFRESH_TOKEN) {
      return respond(500, { error: 'Missing env vars' });
    }

    let beds24Token;
    try {
      beds24Token = await getBeds24Token(env.BEDS24_REFRESH_TOKEN, true, {
        fetchImpl: (url, options) => fetchWithTimeout(url, options, BEDS24_AUTH_TIMEOUT_MS, 'Autenticazione Beds24'),
      });
    } catch (error) {
      console.error('[BEDS24-AUTH-FAIL]', error.message);
      return respond(502, { error: 'Beds24 auth failed', detail: error.message });
    }

    const beds24Body = buildBeds24Body(expandedChanges, groupedAvailabilityContext);
    if (beds24Body.length === 0) {
      return respond(400, { error: 'No valid changes after unit mapping' });
    }

    console.log('[BEDS24-PUSH] body', JSON.stringify(beds24Body).slice(0, 500));

    const beds24Response = await fetchWithTimeout(`${BEDS24_URL}/inventory/rooms/calendar`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        token: beds24Token,
        Accept: 'application/json',
      },
      body: JSON.stringify(beds24Body),
    }, BEDS24_PUSH_TIMEOUT_MS, 'Aggiornamento calendario Beds24');

    const beds24Result = await beds24Response.json().catch(() => null);
    if (!beds24Response.ok || beds24Response.status !== 201) {
      console.error('[BEDS24-FAIL]', beds24Response.status, beds24Result);
      if (beds24Response.status === 401) {
        return respond(502, {
          error: 'Beds24 auth failed',
          detail: beds24Result,
        });
      }
      return respond(502, {
        error: 'Beds24 push failed',
        status: beds24Response.status,
        detail: beds24Result,
      });
    }

    const allSucceeded = Array.isArray(beds24Result)
      ? beds24Result.every((row) => row && row.success === true)
      : Boolean(beds24Result?.success);

    if (!allSucceeded) {
      return respond(502, {
        error: 'Beds24 partial failure',
        detail: beds24Result,
      });
    }

    beds24Updated = true;
    try {
      localRows = await buildCanonicalLocalRows(mappedLocalCacheChanges, localCacheUnitMap, beds24Token, localRowsTimestamp);
    } catch (error) {
      console.warn('[LOCAL-SNAPSHOT-FALLBACK]', error.message);
      localCacheWarning = 'Cache locale aggiornata senza snapshot post-write da Beds24; alcuni valori potrebbero restare temporaneamente stale.';
      localRows = buildRequestedLocalRows(mappedLocalCacheChanges, localCacheUnitMap, localRowsTimestamp);
    }
  }

  if (localOnlyCacheChanges.length) {
    localRows.push(...buildRequestedLocalRows(localOnlyCacheChanges, localCacheUnitMap, localRowsTimestamp, {
      sourceLabel: 'pms-local-calendar',
      localOnly: true,
    }));
  }

  if (!localRows.length) {
    localRows = buildRequestedLocalRows(localCacheChanges, localCacheUnitMap, localRowsTimestamp, {
      sourceLabel: beds24Updated ? 'beds24-push-calendar' : 'pms-local-calendar',
      localOnly: beds24Updated === false,
    });
  }

  const { error: upsertError } = await supabase
    .from('calendar_days')
    .upsert(localRows, { onConflict: 'apartment_unit_id,date' });

  if (upsertError) {
    console.error('[LOCAL-UPSERT-FAIL]', upsertError);
    if (!beds24Updated) {
      return respond(500, {
        error: 'Local calendar update failed',
        detail: upsertError.message,
      });
    }
    return respond(200, {
      success: true,
      beds24_updated: beds24Updated,
      local_cache_updated: false,
      warning: joinWarnings(
        protectionWarning,
        localOnlyWarning,
        'Beds24 updated successfully but local cache update failed. Refresh page to fetch from Beds24.'
      ),
      changes_requested: body.changes.length,
      changes_applied: effectiveChanges.length,
      effective_changes: effectiveChanges,
      ignored_min_stay_changes: ignoredMinStayChanges,
    });
  }

  let rmMirrorTargets = [];
  let rmMirrorWarning = '';
  let rmMirrorResult = null;

  if (changedApartmentIds.length) {
    const { data: syncTargets, error: syncTargetsError } = await supabase
      .from('rm_external_sync_targets')
      .select('rm_apartment_id, source_apartment_id')
      .eq('active', true)
      .in('source_apartment_id', changedApartmentIds);

    if (syncTargetsError) {
      console.warn('[RM-MIRROR-TARGETS-FAIL]', syncTargetsError.message);
      rmMirrorWarning = 'Calendario salvato, ma non sono riuscito a verificare il refresh del calendario collegato.';
    } else {
      rmMirrorTargets = syncTargets || [];
    }
  }

  if (rmMirrorTargets.length) {
    try {
      rmMirrorResult = await runRmMirrorRefresh(supabase);
    } catch (error) {
      console.warn('[RM-MIRROR-REFRESH-FAIL]', error.message);
      rmMirrorWarning = error.name === 'AbortError'
        ? (
          beds24Updated
            ? 'Calendario salvato su Beds24, ma il refresh del calendario residence ha impiegato troppo tempo. Ricarica il residence tra poco.'
            : 'Calendario interno salvato, ma il refresh del calendario residence ha impiegato troppo tempo. Ricarica il residence tra poco.'
        )
        : (
          beds24Updated
            ? 'Calendario salvato su Beds24, ma il calendario collegato non si e aggiornato subito.'
            : 'Calendario interno salvato, ma il calendario collegato non si e aggiornato subito.'
        );
    }
  }

  return respond(200, {
    success: true,
    beds24_updated: beds24Updated,
    local_cache_updated: true,
    changes_requested: body.changes.length,
    changes_applied: effectiveChanges.length,
    rows_upserted: localRows.length,
    effective_changes: effectiveChanges,
    ignored_min_stay_changes: ignoredMinStayChanges,
    rm_mirror_targets: rmMirrorTargets.length,
    rm_mirror_refreshed: Boolean(rmMirrorResult),
    rm_mirror_result: rmMirrorResult,
    ...(joinWarnings(protectionWarning, localOnlyWarning) ? { warning: joinWarnings(protectionWarning, localOnlyWarning) } : {}),
    ...(localCacheWarning ? { local_cache_warning: localCacheWarning } : {}),
    ...(rmMirrorWarning ? { rm_mirror_warning: rmMirrorWarning } : {}),
  });
};

async function fetchWithTimeout(url, options, timeoutMs, label) {
  const controller = new AbortController();
  const timerId = setTimeout(() => controller.abort(), timeoutMs);
  try {
    return await fetch(url, { ...options, signal: controller.signal });
  } catch (error) {
    if (error?.name === 'AbortError') {
      const timeoutError = new Error(`${label} scaduto dopo ${Math.ceil(timeoutMs / 1000)} secondi`);
      timeoutError.name = 'AbortError';
      throw timeoutError;
    }
    throw error;
  } finally {
    clearTimeout(timerId);
  }
}

async function runRmMirrorRefresh(supabase) {
  const controller = new AbortController();
  const timerId = setTimeout(() => controller.abort(), RM_MIRROR_TIMEOUT_MS);
  try {
    const { data, error } = await supabase
      .rpc('sync_rm_external_calendar')
      .abortSignal(controller.signal);
    if (error) throw error;
    return data || null;
  } catch (error) {
    if (error?.name === 'AbortError') {
      const timeoutError = new Error(`Refresh mirror residence scaduto dopo ${Math.ceil(RM_MIRROR_TIMEOUT_MS / 1000)} secondi`);
      timeoutError.name = 'AbortError';
      throw timeoutError;
    }
    throw error;
  } finally {
    clearTimeout(timerId);
  }
}

function respond(statusCode, payload) {
  return {
    statusCode,
    headers: CORS,
    body: JSON.stringify(payload),
  };
}

function isIsoDate(value) {
  return /^\d{4}-\d{2}-\d{2}$/.test(String(value || ''));
}

function parseIsoDateUtc(value) {
  return new Date(`${value}T00:00:00.000Z`);
}

function addDaysUtc(date, days) {
  const copy = new Date(date);
  copy.setUTCDate(copy.getUTCDate() + days);
  return copy;
}

function formatIsoDateUtc(date) {
  return date.toISOString().slice(0, 10);
}

async function safeReadText(response) {
  try {
    return await response.text();
  } catch (_error) {
    return '';
  }
}

function buildRequestedLocalRows(changes, unitMap, timestamp, options = {}) {
  const {
    sourceLabel = 'beds24-push-calendar',
    localOnly = false,
  } = options;
  const localRows = [];
  for (const change of changes) {
    const unit = unitMap.get(change.apartment_unit_id);
    if (!unit) continue;

    const startDate = parseIsoDateUtc(change.date_from);
    const endDate = parseIsoDateUtc(change.date_to);
    for (let day = new Date(startDate); day <= endDate; day = addDaysUtc(day, 1)) {
      localRows.push(buildLocalRowFromSources({
        change,
        date: formatIsoDateUtc(day),
        timestamp,
        sourceLabel,
        localOnly,
      }));
    }
  }
  return localRows;
}

function splitChangesByBeds24Mapping(changes, unitMap) {
  const mappedChanges = [];
  const unmappedChanges = [];
  for (const change of changes || []) {
    const unit = unitMap.get(change.apartment_unit_id);
    const roomId = String(unit?.beds24_room_id || '').trim();
    if (roomId) mappedChanges.push(change);
    else unmappedChanges.push(change);
  }
  return { mappedChanges, unmappedChanges };
}

async function loadGroupedAvailabilityContext(supabase, expandedChanges) {
  const availabilityTouches = expandedChanges.filter((change) => change.closed !== undefined);
  const roomIds = [...new Set(expandedChanges.map((change) => normalizeText(change.roomId)).filter(Boolean))];
  const changedUnitIds = [...new Set(expandedChanges.map((change) => change.unitId).filter(Boolean))];
  if (!roomIds.length && !changedUnitIds.length) {
    return {
      roomUnitsByRoomId: new Map(),
      calendarByUnitDate: new Map(),
      occupiedUnitDates: new Set(),
      legacyRoomIdByUnitId: new Map(),
    };
  }

  const touchedDates = availabilityTouches.map((change) => change.date).sort();
  const dateFrom = touchedDates[0];
  const dateTo = touchedDates.at(-1);

  const [
    { data: directRoomUnits, error: roomUnitsError },
    { data: touchedUnits, error: touchedUnitsError },
  ] = await Promise.all([
    roomIds.length
      ? supabase
        .from('apartment_units')
        .select('id, apartment_id, beds24_room_id, unit_label')
        .eq('active', true)
        .in('beds24_room_id', roomIds)
      : Promise.resolve({ data: [], error: null }),
    changedUnitIds.length
      ? supabase
        .from('apartment_units')
        .select('id, apartment_id, beds24_room_id, unit_label')
        .in('id', changedUnitIds)
      : Promise.resolve({ data: [], error: null }),
  ]);

  if (roomUnitsError) {
    throw new Error(`Failed to fetch grouped room units: ${roomUnitsError.message}`);
  }
  if (touchedUnitsError) {
    throw new Error(`Failed to fetch touched units: ${touchedUnitsError.message}`);
  }

  const aliasApartmentIds = [...new Set(
    (touchedUnits || [])
      .map((unit) => {
        const alias = getLegacyGroupedAlias(unit);
        return alias?.roomId ? normalizeText(unit?.apartment_id) : '';
      })
      .filter(Boolean)
  )];

  let aliasApartmentUnits = [];
  if (aliasApartmentIds.length) {
    const { data, error } = await supabase
      .from('apartment_units')
      .select('id, apartment_id, beds24_room_id, unit_label')
      .eq('active', true)
      .in('apartment_id', aliasApartmentIds);
    if (error) {
      throw new Error(`Failed to fetch legacy grouped room units: ${error.message}`);
    }
    aliasApartmentUnits = data || [];
  }

  const roomUnitsByRoomId = new Map();
  const legacyRoomIdByUnitId = new Map();
  const unitsById = new Map();
  for (const unit of [...(directRoomUnits || []), ...(touchedUnits || []), ...aliasApartmentUnits]) {
    if (!unit?.id) continue;
    unitsById.set(unit.id, unit);
  }

  for (const unit of unitsById.values()) {
    const roomId = normalizeText(unit?.beds24_room_id);
    if (roomId) appendUniqueRoomUnit(roomUnitsByRoomId, roomId, unit);

    const legacyAlias = getLegacyGroupedAlias(unit);
    if (!legacyAlias?.roomId) continue;
    legacyRoomIdByUnitId.set(unit.id, legacyAlias.roomId);
    appendUniqueRoomUnit(roomUnitsByRoomId, legacyAlias.roomId, unit);
  }

  if (!availabilityTouches.length) {
    return {
      roomUnitsByRoomId,
      calendarByUnitDate: new Map(),
      occupiedUnitDates: new Set(),
      legacyRoomIdByUnitId,
    };
  }

  const unitIds = [...unitsById.keys()];
  const calendarByUnitDate = new Map();
  if (!unitIds.length) {
    return {
      roomUnitsByRoomId,
      calendarByUnitDate,
      occupiedUnitDates: new Set(),
      legacyRoomIdByUnitId,
    };
  }

  const [{ data: calendarRows, error: calendarRowsError }, { data: occupancyRows, error: occupancyRowsError }] = await Promise.all([
    supabase
      .from('calendar_days')
      .select('apartment_unit_id, date, available, closed')
      .in('apartment_unit_id', unitIds)
      .gte('date', dateFrom)
      .lte('date', dateTo),
    supabase
      .from('v_calendar_occupancy')
      .select('apartment_unit_id, date')
      .in('apartment_unit_id', unitIds)
      .gte('date', dateFrom)
      .lte('date', dateTo),
  ]);

  if (calendarRowsError) {
    throw new Error(`Failed to fetch grouped calendar rows: ${calendarRowsError.message}`);
  }
  if (occupancyRowsError) {
    throw new Error(`Failed to fetch grouped occupancy rows: ${occupancyRowsError.message}`);
  }

  for (const row of calendarRows || []) {
    calendarByUnitDate.set(`${row.apartment_unit_id}:${row.date}`, row);
  }

  const occupiedUnitDates = new Set(
    (occupancyRows || []).map((row) => `${row.apartment_unit_id}:${row.date}`)
  );

  return { roomUnitsByRoomId, calendarByUnitDate, occupiedUnitDates, legacyRoomIdByUnitId };
}

function expandLocalCacheChanges(changes, unitMap, roomUnitsByRoomId) {
  const expanded = [];
  const seen = new Set();

  const pushUnique = (change) => {
    const key = [
      change.apartment_unit_id,
      change.date_from,
      change.date_to,
      change.price ?? '',
      change.min_stay ?? '',
      change.closed === undefined ? '' : String(change.closed),
    ].join('|');
    if (seen.has(key)) return;
    seen.add(key);
    expanded.push(change);
  };

  for (const change of changes) {
    pushUnique(change);

    const unit = unitMap.get(change.apartment_unit_id);
    const roomId = String(unit?.beds24_room_id || '').trim();
    if (!roomId) continue;
    if (change.price === undefined && change.min_stay === undefined) continue;

    const siblingUnits = roomUnitsByRoomId.get(roomId) || [];
    for (const sibling of siblingUnits) {
      if (!sibling?.id || sibling.id === change.apartment_unit_id) continue;
      pushUnique({
        apartment_unit_id: sibling.id,
        date_from: change.date_from,
        date_to: change.date_to,
        ...(change.price !== undefined ? { price: change.price } : {}),
        ...(change.min_stay !== undefined ? { min_stay: change.min_stay } : {}),
      });
    }
  }

  return expanded;
}

function buildLocalCacheUnitMap(unitMap, roomUnitsByRoomId) {
  const merged = new Map(unitMap);
  for (const units of roomUnitsByRoomId.values()) {
    for (const unit of units || []) {
      if (!unit?.id) continue;
      merged.set(unit.id, unit);
    }
  }
  return merged;
}

function expandChanges(changes, unitMap) {
  const expanded = [];
  changes.forEach((change, index) => {
    const unit = unitMap.get(change.apartment_unit_id);
    const roomId = String(unit?.beds24_room_id || '').trim();
    if (!roomId) {
      console.warn('[SKIP] unit without beds24_room_id', change.apartment_unit_id);
      return;
    }

    for (const date of eachDateForSync(change.date_from, change.date_to)) {
      expanded.push({
        order: index,
        roomId,
        unitId: change.apartment_unit_id,
        date,
        ...(change.price !== undefined ? { price: change.price } : {}),
        ...(change.min_stay !== undefined ? { minStay: change.min_stay } : {}),
        ...(change.closed !== undefined ? { closed: change.closed === true } : {}),
      });
    }
  });
  return expanded;
}

function buildBeds24Body(expandedChanges, groupedAvailabilityContext) {
  const availabilityOverrides = buildAvailabilityOverrides(expandedChanges, groupedAvailabilityContext);
  const byRoomDate = new Map();
  const upsertRoomDateEntry = (roomId, date, mutate) => {
    const key = `${roomId}:${date}`;
    const current = byRoomDate.get(key) || {
      roomId,
      date,
    };
    mutate(current, key);
    byRoomDate.set(key, current);
  };

  for (const change of expandedChanges) {
    upsertRoomDateEntry(change.roomId, change.date, (current, key) => {
      if (change.price !== undefined) current.price1 = change.price;
      if (change.minStay !== undefined) current.minStay = change.minStay;
      if (availabilityOverrides.has(key)) current.numAvail = availabilityOverrides.get(key);
    });

    if (change.closed === undefined) continue;
    const legacyRoomId = groupedAvailabilityContext.legacyRoomIdByUnitId?.get(change.unitId);
    const legacyKey = `${legacyRoomId}:${change.date}`;
    if (
      !legacyRoomId
      || legacyRoomId === change.roomId
      || !availabilityOverrides.has(legacyKey)
      || shouldSkipLegacyAvailabilityMirror(change, legacyRoomId, groupedAvailabilityContext)
    ) continue;
    upsertRoomDateEntry(legacyRoomId, change.date, (current) => {
      current.numAvail = availabilityOverrides.get(legacyKey);
    });
  }

  const byRoom = new Map();
  for (const entry of byRoomDate.values()) {
    if (!byRoom.has(entry.roomId)) byRoom.set(entry.roomId, []);
    byRoom.get(entry.roomId).push(entry);
  }

  return [...byRoom.entries()].map(([roomId, entries]) => ({
    roomId: Number.isFinite(Number(roomId)) ? Number(roomId) : roomId,
    calendar: compactCalendarEntries(entries),
  }));
}

function buildAvailabilityOverrides(expandedChanges, groupedAvailabilityContext) {
  const overrides = new Map();
  const availabilityTouches = expandedChanges.filter((change) => change.closed !== undefined);
  if (!availabilityTouches.length) return overrides;

  const explicitClosedByUnitDate = new Map();
  for (const change of availabilityTouches) {
    explicitClosedByUnitDate.set(`${change.unitId}:${change.date}`, change.closed === true);
  }

  const touchedRoomDates = new Set();
  for (const change of availabilityTouches) {
    touchedRoomDates.add(`${change.roomId}:${change.date}`);
    const legacyRoomId = groupedAvailabilityContext.legacyRoomIdByUnitId?.get(change.unitId);
    if (legacyRoomId && legacyRoomId !== change.roomId) {
      touchedRoomDates.add(`${legacyRoomId}:${change.date}`);
    }
  }
  for (const roomDateKey of touchedRoomDates) {
    const [roomId, date] = roomDateKey.split(':');
    const roomUnits = groupedAvailabilityContext.roomUnitsByRoomId.get(roomId) || [];
    const retiredVillaMargheritaLegacyRoom = isRetiredVillaMargheritaLegacyRoomId(roomId);
    let openCount = 0;

    for (const unit of roomUnits) {
      const unitDateKey = `${unit.id}:${date}`;
      const current = groupedAvailabilityContext.calendarByUnitDate.get(unitDateKey) || null;
      let available = current?.available === true;
      let closed = current?.closed === true;

      if (explicitClosedByUnitDate.has(unitDateKey)) {
        closed = explicitClosedByUnitDate.get(unitDateKey) === true;
        available = !closed;
      }

      if (groupedAvailabilityContext.occupiedUnitDates?.has(unitDateKey)) {
        available = false;
        closed = true;
      }

      if (available === true && closed !== true) openCount += 1;
    }

    overrides.set(roomDateKey, retiredVillaMargheritaLegacyRoom ? 0 : openCount);
  }

  return overrides;
}

function shouldSkipLegacyAvailabilityMirror(change, legacyRoomId, groupedAvailabilityContext) {
  const normalizedLegacyRoomId = normalizeText(legacyRoomId);
  const normalizedRoomId = normalizeText(change?.roomId);
  if (!normalizedLegacyRoomId || !normalizedRoomId || normalizedLegacyRoomId === normalizedRoomId) return false;

  const roomUnits = groupedAvailabilityContext?.roomUnitsByRoomId?.get(normalizedRoomId) || [];
  const matchedUnit = roomUnits.find((unit) => String(unit?.id || '') === String(change?.unitId || '')) || null;
  return normalizeText(matchedUnit?.apartment_id) === MONTEFELTRO_APARTMENT_ID;
}

function compactCalendarEntries(entries) {
  const sorted = [...entries].sort((a, b) => a.date.localeCompare(b.date));
  const compacted = [];

  for (const entry of sorted) {
    const normalized = {
      from: entry.date,
      to: entry.date,
      ...(entry.price1 !== undefined ? { price1: entry.price1 } : {}),
      ...(entry.minStay !== undefined ? { minStay: entry.minStay } : {}),
      ...(entry.numAvail !== undefined ? { numAvail: entry.numAvail } : {}),
    };

    const previous = compacted.at(-1);
    if (
      previous
      && addDaysUtc(parseIsoDateUtc(previous.to), 1).toISOString().slice(0, 10) === entry.date
      && haveSameCalendarShape(previous, normalized)
    ) {
      previous.to = entry.date;
      continue;
    }

    compacted.push(normalized);
  }

  return compacted;
}

function haveSameCalendarShape(left, right) {
  return firstDefined(left.price1, null) === firstDefined(right.price1, null)
    && firstDefined(left.minStay, null) === firstDefined(right.minStay, null)
    && firstDefined(left.numAvail, null) === firstDefined(right.numAvail, null);
}

async function buildCanonicalLocalRows(changes, unitMap, beds24Token, timestamp) {
  const roomRanges = new Map();
  for (const change of changes) {
    const unit = unitMap.get(change.apartment_unit_id);
    const roomId = Number(unit?.beds24_room_id);
    if (!Number.isFinite(roomId)) continue;
    const existing = roomRanges.get(roomId);
    if (!existing) {
      roomRanges.set(roomId, { dateFrom: change.date_from, dateTo: change.date_to });
      continue;
    }
    if (change.date_from < existing.dateFrom) existing.dateFrom = change.date_from;
    if (change.date_to > existing.dateTo) existing.dateTo = change.date_to;
  }

  const calendarEntriesByRoomDate = new Map();
  const availabilityByRoomDate = new Map();

  for (const [roomId, range] of roomRanges.entries()) {
    const [calendarRes, availabilityRes] = await Promise.all([
      fetchWithTimeout(`${BEDS24_URL}/inventory/rooms/calendar?roomId=${encodeURIComponent(roomId)}&from=${encodeURIComponent(range.dateFrom)}&to=${encodeURIComponent(range.dateTo)}&includePrices=true&includeMinStay=true`, {
        method: 'GET',
        headers: {
          token: beds24Token,
          Accept: 'application/json',
        },
      }, BEDS24_PUSH_TIMEOUT_MS, 'Lettura snapshot calendario Beds24'),
      fetchWithTimeout(`${BEDS24_URL}/inventory/rooms/availability?roomId=${encodeURIComponent(roomId)}&dateFrom=${encodeURIComponent(range.dateFrom)}&dateTo=${encodeURIComponent(range.dateTo)}`, {
        method: 'GET',
        headers: {
          token: beds24Token,
          Accept: 'application/json',
        },
      }, BEDS24_PUSH_TIMEOUT_MS, 'Lettura snapshot availability Beds24'),
    ]);

    if (!calendarRes.ok) {
      const detail = await safeReadText(calendarRes);
      throw new Error(`Beds24 calendar snapshot failed (${calendarRes.status}): ${detail}`);
    }
    if (!availabilityRes.ok) {
      const detail = await safeReadText(availabilityRes);
      throw new Error(`Beds24 availability snapshot failed (${availabilityRes.status}): ${detail}`);
    }

    const calendarPayload = await calendarRes.json().catch(() => null);
    const availabilityPayload = await availabilityRes.json().catch(() => null);

    const calendarRows = calendarPayload?.data || calendarPayload || [];
    calendarRows.forEach((row) => {
      const snapshotRoomId = Number(row?.roomId);
      normalizeCalendarEntries(row?.calendar || []).forEach((entry) => {
        const key = `${Number.isFinite(snapshotRoomId) ? snapshotRoomId : roomId}:${entry.date}`;
        calendarEntriesByRoomDate.set(key, entry);
      });
    });

    const availabilityRows = availabilityPayload?.data || availabilityPayload || [];
    availabilityRows.forEach((row) => {
      const snapshotRoomId = Number(row?.roomId);
      const targetRoomId = Number.isFinite(snapshotRoomId) ? snapshotRoomId : roomId;
      Object.entries(row?.availability || {}).forEach(([date, available]) => {
        if (date >= range.dateFrom && date <= range.dateTo) {
          availabilityByRoomDate.set(`${targetRoomId}:${date}`, Boolean(available));
        }
      });
    });
  }

  const localRows = [];
  for (const change of changes) {
    const unit = unitMap.get(change.apartment_unit_id);
    const roomId = Number(unit?.beds24_room_id);
    if (!unit || !Number.isFinite(roomId)) continue;

    for (const date of eachDateForSync(change.date_from, change.date_to)) {
      const key = `${roomId}:${date}`;
      const calendarEntry = calendarEntriesByRoomDate.get(key) || null;
      const availability = availabilityByRoomDate.get(key);
      localRows.push(buildLocalRowFromSources({
        change,
        date,
        calendarEntry,
        availability,
        timestamp,
      }));
    }
  }

  return localRows;
}

function buildLocalRowFromSources({
  change,
  date,
  calendarEntry = null,
  availability = undefined,
  timestamp,
  sourceLabel = 'beds24-push-calendar',
  localOnly = false,
}) {
  const row = {
    apartment_unit_id: change.apartment_unit_id,
    date,
    source_updated_at: timestamp,
  };

  // Beds24 can lag on immediate read-after-write, so explicit request fields win locally.
  if (change.price !== undefined) row.price = change.price;
  else if (calendarEntry?.price !== undefined && calendarEntry?.price !== null) row.price = calendarEntry.price;

  // Only include min_stay if explicitly in this change. Using calendarEntry.minStay as fallback
  // would overwrite user-set Supabase values when saving price/availability separately,
  // because Beds24 read-after-write can lag and still return the old value.
  if (change.min_stay !== undefined) row.min_stay = change.min_stay;

  let rawPayload = null;
  if (change.closed !== undefined) {
    row.closed = change.closed === true;
    row.available = change.closed === false;
    rawPayload = {
      source: sourceLabel,
      unit_scoped_override: {
        availability: true,
      },
    };
  } else if (availability !== undefined) {
    row.available = availability;
    row.closed = !availability;
  } else if (calendarEntry?.closed !== undefined && calendarEntry?.closed !== null) {
    row.closed = calendarEntry.closed === true;
    row.available = calendarEntry.closed === true ? false : true;
  }

  if (localOnly) {
    rawPayload = {
      ...(rawPayload || {}),
      source: sourceLabel,
      local_only: true,
    };
  }
  if (rawPayload) row.raw_payload = rawPayload;

  return row;
}

function normalizeCalendarEntries(entries) {
  const normalized = [];
  entries.forEach((entry) => {
    if (entry?.date) {
      normalized.push({
        date: entry.date,
        price: firstDefined(entry.price1, entry.price, entry.roomPrice),
        minStay: firstDefined(entry.minStay, entry.minimumStay),
        closed: firstDefined(entry.closed, entry.bookable === false ? true : undefined),
      });
      return;
    }

    if (entry?.from && entry?.to) {
      for (const date of eachDateForSync(entry.from, entry.to)) {
        normalized.push({
          date,
          price: firstDefined(entry.price1, entry.price, entry.roomPrice),
          minStay: firstDefined(entry.minStay, entry.minimumStay),
          closed: firstDefined(entry.closed, entry.bookable === false ? true : undefined),
        });
      }
    }
  });
  return normalized;
}

function eachDateForSync(dateFrom, dateTo) {
  const dates = [];
  for (let day = parseIsoDateUtc(dateFrom); day <= parseIsoDateUtc(dateTo); day = addDaysUtc(day, 1)) {
    dates.push(formatIsoDateUtc(day));
  }
  return dates;
}

function appendUniqueRoomUnit(roomUnitsByRoomId, roomId, unit) {
  const normalizedRoomId = normalizeText(roomId);
  if (!normalizedRoomId || !unit?.id) return;
  if (!roomUnitsByRoomId.has(normalizedRoomId)) roomUnitsByRoomId.set(normalizedRoomId, []);
  const current = roomUnitsByRoomId.get(normalizedRoomId);
  if (current.some((item) => item.id === unit.id)) return;
  current.push(unit);
}

function getLegacyGroupedAlias(unit) {
  const apartmentId = normalizeText(unit?.apartment_id);
  if (apartmentId === MONTEFELTRO_APARTMENT_ID) {
    const unitNumber = extractLeadingUnitNumber(unit?.unit_label);
    if (!unitNumber) return null;
    return MONTEFELTRO_LEGACY_GROUP_MAP.get(unitNumber) || null;
  }
  if (apartmentId === VILLA_MARGHERITA_APARTMENT_ID) {
    return VILLA_MARGHERITA_LEGACY_GROUP_MAP.get(normalizeText(unit?.beds24_room_id)) || null;
  }
  return null;
}

function isRetiredVillaMargheritaLegacyRoomId(roomId) {
  return VILLA_MARGHERITA_RETIRED_LEGACY_ROOM_IDS.has(normalizeText(roomId));
}

function extractLeadingUnitNumber(value) {
  const match = String(value || '').trim().match(/^(\d+)\b/);
  return match?.[1] || null;
}

function normalizeText(value) {
  const text = String(value || '').trim();
  return text || '';
}

function firstDefined(...values) {
  return values.find((value) => value !== undefined && value !== null);
}

function joinWarnings(...warnings) {
  return warnings
    .map((value) => String(value || '').trim())
    .filter(Boolean)
    .join(' ');
}

exports.__test__ = {
  buildBeds24Body,
  compactCalendarEntries,
  expandChanges,
  expandLocalCacheChanges,
  buildLocalCacheUnitMap,
  buildLocalRowFromSources,
  buildRequestedLocalRows,
  loadGroupedAvailabilityContext,
  sanitizeRequestedChangesForMontefeltroPriceLabs,
  splitChangesByBeds24Mapping,
};
