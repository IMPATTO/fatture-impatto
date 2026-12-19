/**
 * Sync read-only -> write controllata delle booking Beds24 verso Supabase.
 * Parametri: dryRun=1|0, apartmentId, propertyId, from, to, modifiedSince, onlyResidences=1.
 * Esempio curl dry-run: curl "http://localhost:8888/.netlify/functions/beds24-sync-bookings?dryRun=1"
 * Esempio curl apartment: curl "http://localhost:8888/.netlify/functions/beds24-sync-bookings?apartmentId=UUID&dryRun=1"
 * Esempio curl property: curl "http://localhost:8888/.netlify/functions/beds24-sync-bookings?propertyId=324753&onlyResidences=1&dryRun=1"
 * Usa BEDS24_API_KEY con lo stesso pattern auth del progetto: scambio token via /authentication/token.
 * Dry-run e il default: fare sempre preview prima di qualsiasi execute.
 * Scrive solo su bookings, sync_jobs e sync_state. Nessun DELETE, nessun cron, nessun webhook.
 */

const { createClient } = require('@supabase/supabase-js');
const {
  beds24Fetch,
  getBearerToken,
  getSupabaseUserFromToken,
  normalizeSupabaseUrl,
} = require('./_lib/shared-auth');
const { resolvePmsCalendarScope } = require('./_lib/pms-calendar-access');
const { resolveStoredGuestPhone } = require('./_lib/guest-phone');

const OCCUPYING_STATUSES = new Set(['confirmed', 'new', 'request', 'black']);
const AUTO_INCREMENTAL_SYNC_BUFFER_MS = 60 * 60 * 1000;
const AUTO_INCREMENTAL_SYNC_MAX_AGE_MS = 14 * 24 * 60 * 60 * 1000;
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
const MONTEFELTRO_SPLIT_ROOM_MAP = new Map([
  ['15', { roomId: '703803', unitIndex: 1 }],
  ['7', { roomId: '703804', unitIndex: 1 }],
  ['8', { roomId: '703805', unitIndex: 1 }],
  ['11', { roomId: '707327', unitIndex: 1 }],
  ['18', { roomId: '703806', unitIndex: 1 }],
  ['19', { roomId: '703807', unitIndex: 1 }],
  ['21', { roomId: '703808', unitIndex: 1 }],
  ['22', { roomId: '703809', unitIndex: 1 }],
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
  'Access-Control-Allow-Methods': 'GET, OPTIONS',
  'Content-Type': 'application/json; charset=utf-8',
};

exports.handler = async (event) => {
  if (event.httpMethod === 'OPTIONS') {
    return { statusCode: 204, headers: CORS, body: '' };
  }

  if (event.httpMethod !== 'GET') {
    return respond(405, { error: 'Method not allowed' });
  }

  const query = event.queryStringParameters || {};
  const dryRun = String(query.dryRun || '1').trim() !== '0';
  const apartmentId = normalizeText(query.apartmentId);
  const propertyId = normalizeText(query.propertyId);
  const onlyResidences = String(query.onlyResidences || '').trim() === '1';
  const fullSync = String(query.fullSync || query.forceFullSync || '').trim() === '1';
  const incremental = String(query.incremental || '').trim() === '1';

  if (apartmentId && propertyId) {
    return respond(400, {
      error: 'Parametri incompatibili',
      detail: 'apartmentId e propertyId sono mutuamente esclusivi',
    });
  }

  const today = isoDateUtc(new Date());
  const from = normalizeDateString(query.from) || isoDateUtc(addDaysUtc(parseIsoDateUtc(today), -90));
  const to = normalizeDateString(query.to) || isoDateUtc(addDaysUtc(parseIsoDateUtc(today), 365));
  const requestedModifiedSince = normalizeIsoString(query.modifiedSince);

  const env = {
    SUPABASE_URL: normalizeSupabaseUrl(process.env.SUPABASE_RUNTIME_URL || process.env.SUPABASE_URL),
    SUPABASE_SERVICE_ROLE_KEY: process.env.SUPABASE_SERVICE_ROLE_KEY || process.env.SUPABASE_SERVICE_KEY,
    BEDS24_API_KEY: process.env.BEDS24_API_KEY,
  };

  if (!env.SUPABASE_URL || !env.SUPABASE_SERVICE_ROLE_KEY) {
    return respond(500, { error: 'Configurazione Supabase mancante' });
  }
  if (!env.BEDS24_API_KEY) {
    return respond(500, { error: 'BEDS24_API_KEY mancante' });
  }

  const token = getBearerToken(event.headers || {});
  if (!token) {
    return respond(401, { error: 'Unauthorized' });
  }

  const user = await getSupabaseUserFromToken(token);
  if (!user?.id) {
    return respond(401, { error: 'Unauthorized' });
  }

  const output = {
    mode: dryRun ? 'dry-run' : 'execute',
    filter: {
      apartmentId,
      propertyId,
      onlyResidences,
      fullSync,
      incremental,
      modifiedSince: requestedModifiedSince,
      appliedModifiedSince: null,
      fetch_mode: null,
    },
    window: { from, to },
    summary: {
      properties_processed: 0,
      bookings_received: 0,
      bookings_planned_create: 0,
      bookings_planned_update: 0,
      bookings_upserted: 0,
      bookings_skipped_stale: 0,
      bookings_orphaned: 0,
      orphan_breakdown: {
        room_not_mapped: 0,
        no_unit_available_in_range: 0,
      },
      assignments: {
        direct_match: 0,
        sticky: 0,
        first_fit: 0,
        orphan_no_mapping: 0,
        orphan_no_unit: 0,
      },
      errors: 0,
    },
    preview: [],
    orphans: [],
    errors_detail: [],
    sync_job_id: null,
  };
  let rmInternalSyncResult = null;
  let rmInternalSyncWarning = '';

  const supabase = createClient(env.SUPABASE_URL, env.SUPABASE_SERVICE_ROLE_KEY);
  const scope = await resolvePmsCalendarScope(supabase, user.email || '');
  if (!scope.canEditAny) {
    return respond(403, {
      error: 'Forbidden: no editable calendar access configured',
      ...output,
    });
  }

  let syncJobId = null;
  let targetProperties = [];
  let targetApartmentIds = [];

  try {
    const mappings = await loadActiveMappings(supabase);
    const units = await loadActiveUnits(supabase);
    const apartments = await loadActiveApartments(supabase);
    const indexes = buildIndexes(mappings, units, apartments);

    if (scope.isGlobalEditor) {
      targetProperties = determineTargetProperties({
        apartmentId,
        propertyId,
        onlyResidences,
        propertyToMappings: indexes.propertyToMappings,
        apartmentToProperties: indexes.apartmentToProperties,
      });

      targetApartmentIds = determineTargetApartmentIds({
        apartmentId,
        targetProperties,
        propertyToMappings: indexes.propertyToMappings,
      });
    } else {
      const allowedApartmentIds = apartmentId
        ? [apartmentId]
        : scope.editableApartmentIds.slice();

      if (apartmentId && !scope.editableApartmentIds.includes(apartmentId)) {
        return respond(403, {
          error: 'Forbidden: apartment not editable for this user',
          ...output,
        });
      }

      const allowedProperties = [...new Set(
        allowedApartmentIds.flatMap((id) => Array.from(indexes.apartmentToProperties.get(id) || []))
      )];

      if (propertyId && !allowedProperties.includes(propertyId)) {
        return respond(403, {
          error: 'Forbidden: property not editable for this user',
          ...output,
        });
      }

      targetProperties = propertyId ? [propertyId] : allowedProperties;
      targetApartmentIds = propertyId
        ? allowedApartmentIds.filter((id) => Array.from(indexes.apartmentToProperties.get(id) || []).includes(propertyId))
        : allowedApartmentIds;
    }

    if (!targetProperties.length) {
      return respond(404, {
        error: 'Nessuna property target trovata',
        detail: 'Verifica filtri e mapping attivi in channel_property_mappings',
        ...output,
      });
    }

    const effectiveModifiedSince = await resolveEffectiveModifiedSince({
      supabase,
      apartmentIds: targetApartmentIds,
      requestedModifiedSince,
      allowAutomaticIncremental: !fullSync && (dryRun || incremental),
    });
    output.filter.appliedModifiedSince = effectiveModifiedSince;

    if (!dryRun) {
      syncJobId = await createSyncJob(supabase, {
        apartmentId,
        propertyId,
        from,
        to,
      });
      output.sync_job_id = syncJobId;
    }

    const useCombinedFetch = shouldUseCombinedBookingsFetch({
      apartmentId,
      propertyId,
      fullSync,
      targetProperties,
    });
    output.filter.fetch_mode = useCombinedFetch ? 'account-wide' : 'per-property';

    if (useCombinedFetch) {
      let groupedBookingsByProperty = new Map();
      try {
        const combinedBookings = await loadBeds24BookingsForSync(env, {
          from,
          to,
          modifiedSince: effectiveModifiedSince,
        });
        groupedBookingsByProperty = groupIncomingBookingsByProperty(combinedBookings, targetProperties);
      } catch (error) {
        output.summary.errors += 1;
        output.errors_detail.push({
          type: 'beds24_account_fetch_error',
          property_id: null,
          message: error.message,
        });
      }

      const existingRowsByProperty = await loadExistingBookingsForProperties(supabase, targetProperties);
      for (const targetPropertyId of targetProperties) {
        await processPropertyBookings({
          supabase,
          dryRun,
          output,
          propertyId: targetPropertyId,
          incomingRows: groupedBookingsByProperty.get(String(targetPropertyId)) || [],
          existingRows: existingRowsByProperty.get(String(targetPropertyId)) || [],
          indexes,
        });
      }
    } else {
      for (const targetPropertyId of targetProperties) {
        let beds24Bookings = [];
        try {
          beds24Bookings = await loadBeds24BookingsForSync(env, {
            propertyId: targetPropertyId,
            from,
            to,
            modifiedSince: effectiveModifiedSince,
          });
        } catch (error) {
          output.summary.errors += 1;
          output.errors_detail.push({
            type: 'beds24_property_fetch_error',
            property_id: targetPropertyId,
            message: error.message,
          });
          continue;
        }

        const existingRows = await loadExistingBookingsForProperty(supabase, targetPropertyId);
        await processPropertyBookings({
          supabase,
          dryRun,
          output,
          propertyId: targetPropertyId,
          incomingRows: beds24Bookings,
          existingRows,
          indexes,
        });
      }
    }

    if (!dryRun) {
      const rmSync = await syncPmsBookingsToResidence({
        supabase,
        from,
        to,
      });
      if (rmSync.warning) {
        output.summary.errors += 1;
        output.errors_detail.push({
          type: 'rm_internal_sync_error',
          message: rmSync.detail || rmSync.warning,
        });
        rmInternalSyncWarning = rmSync.warning;
      } else {
        rmInternalSyncResult = rmSync.result;
      }
    }

    if (!dryRun && syncJobId) {
      const finalStatus = output.summary.errors > 0
        ? (output.summary.bookings_upserted > 0 ? 'partial' : 'failed')
        : 'success';

      await finalizeSyncJob(supabase, syncJobId, {
        status: finalStatus,
        rows_read: output.summary.bookings_received,
        rows_upserted: output.summary.bookings_upserted,
        rows_skipped_stale: output.summary.bookings_skipped_stale,
        rows_orphaned: output.summary.bookings_orphaned,
        error_message: output.summary.errors > 0 ? summarizeErrors(output.errors_detail) : null,
      });

      await updateSyncState(supabase, {
        apartmentIds: targetApartmentIds,
        modifiedSince: effectiveModifiedSince,
        hasErrors: output.summary.errors > 0,
        errorMessage: output.summary.errors > 0 ? summarizeErrors(output.errors_detail) : null,
      });
    }

    const responseStatus = output.summary.errors > 0 && output.summary.properties_processed === 0 ? 500 : 200;
    return respond(responseStatus, {
      ...(responseStatus === 500
        ? { error: summarizeErrorItem(output.errors_detail[0]) || 'Beds24 sync bookings fallita' }
        : {}),
      ...output,
      ...(rmInternalSyncResult ? { rm_internal_sync: rmInternalSyncResult } : {}),
      ...(rmInternalSyncWarning ? { rm_internal_sync_warning: rmInternalSyncWarning } : {}),
    });
  } catch (error) {
    output.summary.errors += 1;

    if (!dryRun && syncJobId) {
      await safeFinalizeSyncJob(supabase, syncJobId, {
        status: 'failed',
        rows_read: output.summary.bookings_received,
        rows_upserted: output.summary.bookings_upserted,
        rows_skipped_stale: output.summary.bookings_skipped_stale,
        rows_orphaned: output.summary.bookings_orphaned,
        error_message: error.message,
      });
      await safeUpdateSyncState(supabase, {
        apartmentIds: targetApartmentIds,
        modifiedSince: effectiveModifiedSince,
        hasErrors: true,
        errorMessage: error.message,
      });
    }

    return respond(500, {
      error: 'Beds24 sync bookings fallita',
      detail: error.message,
      ...output,
    });
  }
};

async function loadActiveMappings(supabase) {
  const { data, error } = await supabase
    .from('channel_property_mappings')
    .select('id,apartment_id,channel,external_property_id,external_room_id,external_room_qty,external_room_name,is_primary,active')
    .eq('active', true)
    .eq('channel', 'beds24')
    .order('external_property_id', { ascending: true })
    .order('external_room_id', { ascending: true });

  if (error) {
    throw new Error(`Errore lettura channel_property_mappings: ${error.message}`);
  }
  return Array.isArray(data) ? data : [];
}

async function loadActiveUnits(supabase) {
  const { data, error } = await supabase
    .from('apartment_units')
    .select('id,apartment_id,unit_label,room_type_label,beds24_room_id,beds24_unit_index,max_guests,active')
    .eq('active', true)
    .order('beds24_room_id', { ascending: true })
    .order('beds24_unit_index', { ascending: true })
    .order('unit_label', { ascending: true });

  if (error) {
    throw new Error(`Errore lettura apartment_units: ${error.message}`);
  }
  return Array.isArray(data) ? data : [];
}

async function loadActiveApartments(supabase) {
  const { data, error } = await supabase
    .from('apartments')
    .select('id,nome_appartamento,attivo,beds24_property_id,beds24_room_id,beds24_calendar_room_id')
    .eq('attivo', true)
    .order('nome_appartamento', { ascending: true });

  if (error) {
    throw new Error(`Errore lettura apartments attivi: ${error.message}`);
  }
  return Array.isArray(data) ? data : [];
}

function buildIndexes(mappings, units, apartments = []) {
  const propertyToMappings = new Map();
  const apartmentToProperties = new Map();
  const roomToUnits = new Map();
  const mappingToApartment = new Map();
  const activeUnitById = new Map();

  for (const mapping of mappings) {
    const propertyKey = normalizeText(mapping.external_property_id);
    const roomKey = normalizeText(mapping.external_room_id);
    if (!propertyKey || !roomKey) continue;

    if (!propertyToMappings.has(propertyKey)) propertyToMappings.set(propertyKey, []);
    propertyToMappings.get(propertyKey).push(mapping);

    if (!apartmentToProperties.has(mapping.apartment_id)) {
      apartmentToProperties.set(mapping.apartment_id, new Set());
    }
    apartmentToProperties.get(mapping.apartment_id).add(propertyKey);
    mappingToApartment.set(`${propertyKey}:${roomKey}`, mapping.apartment_id);
  }

  for (const unit of units) {
    const roomKey = normalizeText(unit.beds24_room_id);
    activeUnitById.set(unit.id, unit);

    if (roomKey) {
      if (!roomToUnits.has(roomKey)) roomToUnits.set(roomKey, []);
      roomToUnits.get(roomKey).push(unit);
    }

    for (const alias of getMontefeltroRoomAliases(unit)) {
      if (alias.roomId === roomKey) continue;
      if (!roomToUnits.has(alias.roomId)) roomToUnits.set(alias.roomId, []);
      roomToUnits.get(alias.roomId).push({
        ...unit,
        __legacy_room_id: alias.roomId,
        __legacy_unit_index: alias.unitIndex,
      });
    }
  }

  for (const unitsForRoom of roomToUnits.values()) {
    unitsForRoom.sort((a, b) => {
      const ai = getUnitIndexForRoom(a, normalizeText(a.__legacy_room_id) || normalizeText(a.beds24_room_id)) || 999999;
      const bi = getUnitIndexForRoom(b, normalizeText(b.__legacy_room_id) || normalizeText(b.beds24_room_id)) || 999999;
      if (ai !== bi) return ai - bi;
      return String(a.unit_label || '').localeCompare(String(b.unit_label || ''));
    });
  }

  const roomIdsWithUnits = new Set(roomToUnits.keys());
  for (const apartment of apartments || []) {
    const propertyKey = normalizeText(apartment?.beds24_property_id);
    const resolvedRoomId = normalizeText(apartment?.beds24_calendar_room_id) || normalizeText(apartment?.beds24_room_id);
    const apartmentId = normalizeText(apartment?.id);
    if (!propertyKey || !resolvedRoomId || !apartmentId) continue;
    if (mappingToApartment.has(`${propertyKey}:${resolvedRoomId}`)) continue;
    if (!roomIdsWithUnits.has(resolvedRoomId)) continue;

    const syntheticMapping = {
      id: `fallback:${apartmentId}:${propertyKey}:${resolvedRoomId}`,
      apartment_id: apartmentId,
      channel: 'beds24',
      external_property_id: propertyKey,
      external_room_id: resolvedRoomId,
      external_room_qty: 1,
      external_room_name: apartment?.nome_appartamento || null,
      is_primary: true,
      active: true,
      synthetic: true,
    };

    if (!propertyToMappings.has(propertyKey)) propertyToMappings.set(propertyKey, []);
    propertyToMappings.get(propertyKey).push(syntheticMapping);

    if (!apartmentToProperties.has(apartmentId)) {
      apartmentToProperties.set(apartmentId, new Set());
    }
    apartmentToProperties.get(apartmentId).add(propertyKey);
    mappingToApartment.set(`${propertyKey}:${resolvedRoomId}`, apartmentId);
  }

  return {
    propertyToMappings,
    apartmentToProperties,
    roomToUnits,
    mappingToApartment,
    activeUnitById,
  };
}

function determineTargetProperties({ apartmentId, propertyId, onlyResidences, propertyToMappings, apartmentToProperties }) {
  let properties;

  if (propertyId) {
    properties = [propertyId];
  } else if (apartmentId) {
    properties = Array.from(apartmentToProperties.get(apartmentId) || []);
  } else {
    properties = Array.from(propertyToMappings.keys());
  }

  if (onlyResidences) {
    properties = properties.filter((propId) => {
      const mappings = propertyToMappings.get(propId) || [];
      return mappings.some((mapping) => Number(mapping.external_room_qty || 0) > 1);
    });
  }

  return properties.sort();
}

function determineTargetApartmentIds({ apartmentId, targetProperties, propertyToMappings }) {
  if (apartmentId) return [apartmentId];
  const set = new Set();
  for (const propertyKey of targetProperties) {
    const mappings = propertyToMappings.get(propertyKey) || [];
    for (const mapping of mappings) {
      if (mapping.apartment_id) set.add(mapping.apartment_id);
    }
  }
  return Array.from(set);
}

function shouldUseCombinedBookingsFetch({ apartmentId, propertyId, fullSync, targetProperties }) {
  if (propertyId) return false;
  if (fullSync) return false;
  if (apartmentId && targetProperties.length <= 1) return false;
  return targetProperties.length > 1;
}

function groupIncomingBookingsByProperty(rows, targetProperties) {
  const targetSet = new Set((targetProperties || []).map((value) => String(value || '').trim()).filter(Boolean));
  const grouped = new Map();
  for (const row of rows || []) {
    const propertyKey = normalizeText(firstDefined(row?.propertyId, row?.propertyID));
    if (!propertyKey || (targetSet.size && !targetSet.has(propertyKey))) continue;
    if (!grouped.has(propertyKey)) grouped.set(propertyKey, []);
    grouped.get(propertyKey).push(row);
  }
  return grouped;
}

function buildBookingsPath({ propertyId, from, to, modifiedSince }) {
  const params = new URLSearchParams({
    arrivalFrom: from,
    arrivalTo: to,
    includeInvoice: 'false',
  });
  if (propertyId) {
    params.set('propertyId', String(propertyId));
  }
  if (modifiedSince) {
    params.set('modifiedSince', modifiedSince);
  }
  return `/bookings?${params.toString()}`;
}

function buildCancelledBookingsPath({ propertyId, from, to, modifiedSince }) {
  const params = new URLSearchParams({
    arrivalFrom: from,
    arrivalTo: to,
    includeInvoice: 'false',
    status: 'cancelled',
  });
  if (propertyId) {
    params.set('propertyId', String(propertyId));
  }
  if (modifiedSince) {
    params.set('modifiedSince', modifiedSince);
  }
  return `/bookings?${params.toString()}`;
}

async function loadBeds24BookingsForSync(env, { propertyId, from, to, modifiedSince }) {
  const [activePayload, cancelledPayload] = await Promise.all([
    fetchBeds24Json(
      buildBookingsPath({
        propertyId,
        from,
        to,
        modifiedSince,
      }),
      env
    ),
    fetchBeds24Json(
      buildCancelledBookingsPath({
        propertyId,
        from,
        to,
        modifiedSince,
      }),
      env
    ),
  ]);

  const mergedByBookingId = new Map();
  for (const row of [...asDataArray(activePayload), ...asDataArray(cancelledPayload)]) {
    const bookingId = normalizeText(firstDefined(row?.bookId, row?.id, row?.bookingId));
    if (!bookingId) continue;
    mergedByBookingId.set(bookingId, row);
  }
  return Array.from(mergedByBookingId.values());
}

async function loadExistingBookingsForProperty(supabase, propertyId) {
  const { data, error } = await supabase
    .from('bookings')
    .select('id,beds24_booking_id,apartment_unit_id,apartment_id,source_updated_at,check_in,check_out,status,guest_phone,raw_payload')
    .eq('beds24_property_id', String(propertyId));

  if (error) {
    throw new Error(`Errore lettura bookings esistenti (${propertyId}): ${error.message}`);
  }
  return Array.isArray(data) ? data : [];
}

async function loadExistingBookingsForProperties(supabase, propertyIds) {
  const ids = Array.from(new Set((propertyIds || []).map((value) => String(value || '').trim()).filter(Boolean)));
  const grouped = new Map(ids.map((value) => [value, []]));
  if (!ids.length) return grouped;

  const { data, error } = await supabase
    .from('bookings')
    .select('id,beds24_booking_id,apartment_unit_id,apartment_id,source_updated_at,check_in,check_out,status,guest_phone,raw_payload,beds24_property_id')
    .in('beds24_property_id', ids);

  if (error) {
    throw new Error(`Errore lettura bookings esistenti (${ids.join(', ')}): ${error.message}`);
  }

  for (const row of data || []) {
    const propertyKey = String(row?.beds24_property_id || '').trim();
    if (!propertyKey) continue;
    if (!grouped.has(propertyKey)) grouped.set(propertyKey, []);
    grouped.get(propertyKey).push(row);
  }

  return grouped;
}

async function syncPmsBookingsToResidence({ supabase, from, to }) {
  const { data, error } = await supabase.rpc('sync_pms_bookings_to_rm_internal', {
    p_from: from,
    p_to: to,
  });

  if (error) {
    console.warn('[RM-INTERNAL-SYNC-FAIL]', error.message);
    return {
      result: null,
      warning: 'Prenotazioni PMS salvate, ma la sync verso calendario Kekko non e riuscita.',
      detail: error.message,
    };
  }

  return {
    result: data || null,
    warning: '',
    detail: '',
  };
}

async function processPropertyBookings({ supabase, dryRun, output, propertyId, incomingRows, existingRows, indexes }) {
  output.summary.properties_processed += 1;
  output.summary.bookings_received += (incomingRows || []).length;

  const propertyState = buildExistingState(existingRows || []);
  const normalizedBookings = (incomingRows || [])
    .map((booking) => normalizeIncomingBooking(booking, propertyId))
    .filter((booking) => booking !== null)
    .sort(compareNormalizedBookings);

  for (const booking of normalizedBookings) {
    const existing = propertyState.existingByBookingId.get(booking.beds24_booking_id) || null;
    const storedPhone = resolveStoredGuestPhone({
      rawBooking: booking.raw,
      existingPhone: existing?.guest_phone,
      channel: booking.channel,
      channelNormalized: booking.channel_normalized,
    });
    booking.guest_phone = storedPhone.phone;
    const stale = shouldSkipStaleIncoming(existing, booking);

    if (stale) {
      output.summary.bookings_skipped_stale += 1;
      output.preview.push(buildPreviewRow({
        booking,
        action: 'skip_stale',
        assignment: {
          method: existing.apartment_unit_id ? 'sticky' : 'orphan_no_mapping',
          reason: null,
          selected_unit_label: null,
        },
      }));
      continue;
    }

    const assignment = assignBooking({
      booking,
      existing,
      roomToUnits: indexes.roomToUnits,
      activeUnitById: indexes.activeUnitById,
      occupancyByUnit: propertyState.occupancyByUnit,
    });

    const row = buildBookingRow(booking, assignment);
    const action = existing ? 'update' : 'create';

    if (action === 'create') {
      output.summary.bookings_planned_create += 1;
    } else {
      output.summary.bookings_planned_update += 1;
    }

    output.summary.assignments[assignment.method] += 1;
    if (assignment.method === 'orphan_no_mapping' || assignment.method === 'orphan_no_unit') {
      output.summary.bookings_orphaned += 1;
      if (assignment.reason && output.summary.orphan_breakdown[assignment.reason] !== undefined) {
        output.summary.orphan_breakdown[assignment.reason] += 1;
      }
      output.orphans.push({
        booking_id: booking.beds24_booking_id,
        property_id: booking.beds24_property_id,
        room_id: booking.beds24_room_id,
        arrival: booking.check_in,
        departure: booking.check_out,
        status: booking.status,
        reason: assignment.reason,
        method: assignment.method,
      });
    }

    if (existing && !stale) {
      removeOccupancyForBooking(propertyState.occupancyByUnit, booking.beds24_booking_id);
    }

    if (assignment.apartment_unit_id && OCCUPYING_STATUSES.has(booking.status)) {
      addOccupancy(propertyState.occupancyByUnit, assignment.apartment_unit_id, {
        bookingId: booking.beds24_booking_id,
        checkIn: booking.check_in,
        checkOut: booking.check_out,
      });
    }

    output.preview.push(buildPreviewRow({
      booking,
      action: assignment.method.startsWith('orphan_') ? 'orphan' : action,
      assignment,
    }));

    if (!dryRun) {
      try {
        const { error } = await supabase
          .from('bookings')
          .upsert(row, {
            onConflict: 'beds24_booking_id',
          });
        if (error) throw error;
        output.summary.bookings_upserted += 1;
      } catch (error) {
        output.summary.errors += 1;
        output.errors_detail.push({
          type: 'booking_upsert_error',
          property_id: booking.beds24_property_id,
          booking_id: booking.beds24_booking_id,
          message: error.message,
        });
      }
    }
  }
}

function buildExistingState(rows) {
  const existingByBookingId = new Map();
  const occupancyByUnit = new Map();

  for (const row of rows) {
    const bookingId = normalizeText(row.beds24_booking_id);
    if (!bookingId) continue;
    existingByBookingId.set(bookingId, row);

    if (!row.apartment_unit_id) continue;
    if (!OCCUPYING_STATUSES.has(normalizeBookingStatus(row.status))) continue;

    addOccupancy(occupancyByUnit, row.apartment_unit_id, {
      bookingId,
      checkIn: normalizeDateString(row.check_in),
      checkOut: normalizeDateString(row.check_out),
    });
  }

  return { existingByBookingId, occupancyByUnit };
}

function normalizeIncomingBooking(rawBooking, fallbackPropertyId) {
  const beds24BookingId = normalizeText(firstDefined(rawBooking?.bookId, rawBooking?.id, rawBooking?.bookingId));
  const checkIn = normalizeDateString(firstDefined(rawBooking?.arrival, rawBooking?.checkIn));
  const checkOut = normalizeDateString(firstDefined(rawBooking?.departure, rawBooking?.checkOut));
  const roomId = normalizeText(firstDefined(rawBooking?.roomId, rawBooking?.roomID));
  const propertyId = normalizeText(firstDefined(rawBooking?.propertyId, rawBooking?.propertyID, fallbackPropertyId));

  if (!beds24BookingId || !checkIn || !checkOut || !roomId || !propertyId) {
    return null;
  }

  const originalUnitId = firstDefined(rawBooking?.unitId, rawBooking?.unitID);
  const normalizedStatus = normalizeBookingStatus(firstDefined(rawBooking?.status, rawBooking?.statusCode));
  const totalPrice = normalizeNullableNumber(
    firstDefined(rawBooking?.price, rawBooking?.totalPrice, rawBooking?.invoiceeAmount, rawBooking?.total)
  );
  const channel = normalizeText(
    firstDefined(rawBooking?.referer, rawBooking?.channel, rawBooking?.source, rawBooking?.apiSource)
  );
  const sourceUpdatedAt = normalizeIsoString(
    firstDefined(rawBooking?.modifiedTime, rawBooking?.modified, rawBooking?.bookingTime)
  ) || new Date().toISOString();
  const sourceCreatedAt = normalizeIsoString(firstDefined(rawBooking?.bookingTime, rawBooking?.created));

  return {
    raw: rawBooking,
    beds24_booking_id: beds24BookingId,
    beds24_property_id: propertyId,
    beds24_room_id: roomId,
    original_unit_id: originalUnitId,
    effective_unit_id: normalizeEffectiveUnitId(originalUnitId),
    check_in: checkIn,
    check_out: checkOut,
    status: normalizedStatus,
    channel,
    channel_normalized: normalizeChannel(channel, totalPrice),
    total_price: totalPrice,
    currency: normalizeText(firstDefined(rawBooking?.currency, rawBooking?.currencyCode)) || 'EUR',
    source_updated_at: sourceUpdatedAt,
    source_created_at: sourceCreatedAt,
    guest_first_name: normalizeText(firstDefined(rawBooking?.firstName, rawBooking?.guestFirstName, rawBooking?.fname)),
    guest_last_name: normalizeText(firstDefined(rawBooking?.lastName, rawBooking?.guestLastName, rawBooking?.lname)),
    guest_email: normalizeText(firstDefined(rawBooking?.email, rawBooking?.guestEmail, rawBooking?.mail)),
    guest_phone: normalizeText(firstDefined(rawBooking?.phone, rawBooking?.mobile, rawBooking?.guestPhone)),
    num_adults: normalizeNullableInt(firstDefined(rawBooking?.numAdult, rawBooking?.adults, rawBooking?.adult)),
    num_children: normalizeNullableInt(firstDefined(rawBooking?.numChild, rawBooking?.children, rawBooking?.child)),
  };
}

function assignBooking({ booking, existing, roomToUnits, activeUnitById, occupancyByUnit }) {
  const candidates = (roomToUnits.get(booking.beds24_room_id) || []).slice();

  if (existing && existing.apartment_unit_id) {
    const stickyUnit = activeUnitById.get(existing.apartment_unit_id);
    if (stickyUnit && unitMatchesBookingRoom(stickyUnit, booking.beds24_room_id)) {
      return buildAssignment({
        method: 'sticky',
        reason: null,
        candidates,
        selectedUnit: stickyUnit,
        bookingRoomId: booking.beds24_room_id,
        effectiveUnitId: booking.effective_unit_id,
        originalUnitId: booking.original_unit_id,
      });
    }
  }

  if (candidates.length === 0) {
    return buildAssignment({
      method: 'orphan_no_mapping',
      reason: 'room_not_mapped',
      candidates,
      selectedUnit: null,
      bookingRoomId: booking.beds24_room_id,
      effectiveUnitId: booking.effective_unit_id,
      originalUnitId: booking.original_unit_id,
    });
  }

  const preferredCandidate = findCandidateByEffectiveUnitId(candidates, booking, occupancyByUnit);
  if (preferredCandidate) {
    return buildAssignment({
      method: 'direct_match',
      reason: null,
      candidates,
      selectedUnit: preferredCandidate,
      bookingRoomId: booking.beds24_room_id,
      effectiveUnitId: booking.effective_unit_id,
      originalUnitId: booking.original_unit_id,
    });
  }

  if (candidates.length === 1) {
    const candidate = candidates[0];
    if (!hasOverlap(occupancyByUnit.get(candidate.id) || [], booking, booking.beds24_booking_id)) {
      return buildAssignment({
        method: 'direct_match',
        reason: null,
        candidates,
        selectedUnit: candidate,
        bookingRoomId: booking.beds24_room_id,
        effectiveUnitId: booking.effective_unit_id,
        originalUnitId: booking.original_unit_id,
      });
    }

    return buildAssignment({
      method: 'orphan_no_unit',
      reason: 'no_unit_available_in_range',
      candidates,
      selectedUnit: null,
      bookingRoomId: booking.beds24_room_id,
      effectiveUnitId: booking.effective_unit_id,
      originalUnitId: booking.original_unit_id,
    });
  }

  for (const candidate of candidates) {
    if (!hasOverlap(occupancyByUnit.get(candidate.id) || [], booking, booking.beds24_booking_id)) {
      return buildAssignment({
        method: 'first_fit',
        reason: null,
        candidates,
        selectedUnit: candidate,
        bookingRoomId: booking.beds24_room_id,
        effectiveUnitId: booking.effective_unit_id,
        originalUnitId: booking.original_unit_id,
      });
    }
  }

  return buildAssignment({
    method: 'orphan_no_unit',
    reason: 'no_unit_available_in_range',
    candidates,
    selectedUnit: null,
    bookingRoomId: booking.beds24_room_id,
    effectiveUnitId: booking.effective_unit_id,
    originalUnitId: booking.original_unit_id,
  });
}

function buildAssignment({ method, reason, candidates, selectedUnit, bookingRoomId, effectiveUnitId, originalUnitId }) {
  return {
    method,
    reason,
    candidates_considered: candidates.length,
    apartment_id: selectedUnit ? selectedUnit.apartment_id : null,
    apartment_unit_id: selectedUnit ? selectedUnit.id : null,
    selected_unit_index: selectedUnit ? getUnitIndexForRoom(selectedUnit, bookingRoomId) : null,
    selected_unit_label: selectedUnit ? selectedUnit.unit_label || null : null,
    effective_unit_id: effectiveUnitId,
    original_unit_id: originalUnitId == null ? null : Number(originalUnitId),
  };
}

function findCandidateByEffectiveUnitId(candidates, booking, occupancyByUnit) {
  const requestedUnitIndex = normalizePositiveInt(booking?.effective_unit_id);
  const roomId = normalizeText(booking?.beds24_room_id);
  if (!requestedUnitIndex || !roomId || !Array.isArray(candidates) || candidates.length <= 1) return null;

  return candidates.find((candidate) => (
    getUnitIndexForRoom(candidate, roomId) === requestedUnitIndex
    && !hasOverlap(occupancyByUnit.get(candidate.id) || [], booking, booking.beds24_booking_id)
  )) || null;
}

function unitMatchesBookingRoom(unit, bookingRoomId) {
  const roomId = normalizeText(unit?.beds24_room_id);
  if (roomId && roomId === bookingRoomId) return true;
  return getMontefeltroRoomAliases(unit).some((alias) => alias.roomId === bookingRoomId);
}

function getUnitIndexForRoom(unit, roomId) {
  const normalizedRoomId = normalizeText(roomId);
  if (!normalizedRoomId) return normalizePositiveInt(unit?.beds24_unit_index) || null;

  const legacyRoomId = normalizeText(unit?.__legacy_room_id);
  const legacyUnitIndex = normalizePositiveInt(unit?.__legacy_unit_index);
  if (legacyRoomId && legacyRoomId === normalizedRoomId && legacyUnitIndex) {
    return legacyUnitIndex;
  }

  for (const alias of getMontefeltroRoomAliases(unit)) {
    if (alias.roomId === normalizedRoomId) {
      return alias.unitIndex;
    }
  }

  return normalizePositiveInt(unit?.beds24_unit_index) || null;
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

function getSplitRoomAlias(unit) {
  if (normalizeText(unit?.apartment_id) !== MONTEFELTRO_APARTMENT_ID) return null;
  const unitNumber = extractLeadingUnitNumber(unit?.unit_label);
  if (!unitNumber) return null;
  return MONTEFELTRO_SPLIT_ROOM_MAP.get(unitNumber) || null;
}

function getMontefeltroRoomAliases(unit) {
  const aliases = [];
  const groupedAlias = getLegacyGroupedAlias(unit);
  if (groupedAlias) aliases.push(groupedAlias);
  const splitAlias = getSplitRoomAlias(unit);
  if (splitAlias) aliases.push(splitAlias);
  return aliases;
}

function extractLeadingUnitNumber(value) {
  const match = String(value || '').trim().match(/^(\d+)\b/);
  return match?.[1] || null;
}

function buildBookingRow(booking, assignment) {
  const canonicalNote = extractCanonicalBookingNote(booking.raw);
  return {
    beds24_booking_id: booking.beds24_booking_id,
    beds24_property_id: booking.beds24_property_id,
    beds24_room_id: booking.beds24_room_id,
    beds24_unit_id: booking.effective_unit_id,
    apartment_id: assignment.apartment_id,
    apartment_unit_id: assignment.apartment_unit_id,
    guest_first_name: booking.guest_first_name,
    guest_last_name: booking.guest_last_name,
    guest_email: booking.guest_email,
    guest_phone: booking.guest_phone,
    num_adults: booking.num_adults,
    num_children: booking.num_children,
    check_in: booking.check_in,
    check_out: booking.check_out,
    status: booking.status,
    channel: booking.channel,
    channel_normalized: booking.channel_normalized,
    total_price: booking.total_price,
    currency: booking.currency,
    source: 'beds24',
    source_updated_at: booking.source_updated_at,
    source_created_at: booking.source_created_at,
    synced_at: new Date().toISOString(),
    raw_payload: {
      ...booking.raw,
      ...(canonicalNote && !normalizeText(booking?.raw?.notes) ? { notes: canonicalNote } : {}),
      __assignment: {
        method: assignment.method,
        reason: assignment.reason,
        candidates_considered: assignment.candidates_considered,
        selected_unit_index: assignment.selected_unit_index,
        selected_unit_label: assignment.selected_unit_label,
        effective_unit_id: assignment.effective_unit_id,
        original_unit_id: assignment.original_unit_id,
        decided_at: new Date().toISOString(),
      },
    },
  };
}

function buildPreviewRow({ booking, action, assignment }) {
  return {
    booking_id: booking.beds24_booking_id,
    property_id: booking.beds24_property_id,
    room_id: booking.beds24_room_id,
    arrival: booking.check_in,
    departure: booking.check_out,
    status: booking.status,
    channel_normalized: booking.channel_normalized,
    action,
    assignment_method: assignment.method,
    selected_unit_label: assignment.selected_unit_label || null,
    reason: assignment.reason || null,
  };
}

async function createSyncJob(supabase, { apartmentId, propertyId, from, to }) {
  const row = {
    scope: 'bookings',
    trigger: 'manual',
    target_apartment_id: apartmentId,
    target_external_property_id: propertyId,
    date_range_start: from,
    date_range_end: to,
    status: 'running',
    rows_read: 0,
    rows_upserted: 0,
    rows_skipped_stale: 0,
    rows_orphaned: 0,
    error_message: null,
    finished_at: null,
  };

  const { data, error } = await supabase
    .from('sync_jobs')
    .insert(row)
    .select('id')
    .single();

  if (error) {
    throw new Error(`Errore creazione sync_jobs: ${error.message}`);
  }
  return data.id;
}

async function finalizeSyncJob(supabase, syncJobId, payload) {
  const { error } = await supabase
    .from('sync_jobs')
    .update({
      status: payload.status,
      rows_read: payload.rows_read,
      rows_upserted: payload.rows_upserted,
      rows_skipped_stale: payload.rows_skipped_stale,
      rows_orphaned: payload.rows_orphaned,
      error_message: payload.error_message,
      finished_at: new Date().toISOString(),
    })
    .eq('id', syncJobId);

  if (error) {
    throw new Error(`Errore update sync_jobs: ${error.message}`);
  }
}

async function safeFinalizeSyncJob(supabase, syncJobId, payload) {
  try {
    await finalizeSyncJob(supabase, syncJobId, payload);
  } catch (error) {
    console.error('[beds24-sync-bookings] sync job finalize error', {
      syncJobId,
      message: error.message,
    });
  }
}

async function updateSyncState(supabase, { apartmentIds, modifiedSince, hasErrors, errorMessage }) {
  const timestamp = new Date().toISOString();
  for (const apartmentId of apartmentIds) {
    if (!apartmentId) continue;
    const base = {
      apartment_id: apartmentId,
      scope: 'bookings',
      updated_at: timestamp,
    };

    if (hasErrors) {
      const { data: existing, error: existingError } = await supabase
        .from('sync_state')
        .select('consecutive_errors')
        .eq('apartment_id', apartmentId)
        .eq('scope', 'bookings')
        .maybeSingle();
      if (existingError) {
        throw new Error(`Errore lettura sync_state (${apartmentId}): ${existingError.message}`);
      }

      const nextErrors = Number(existing?.consecutive_errors || 0) + 1;
      const row = {
        ...base,
        last_error: errorMessage,
        last_error_at: timestamp,
        consecutive_errors: nextErrors,
      };
      const { error: upsertError } = await supabase.from('sync_state').upsert(row, {
        onConflict: 'apartment_id,scope',
      });
      if (upsertError) {
        throw new Error(`Errore upsert sync_state (${apartmentId}): ${upsertError.message}`);
      }
      continue;
    }

    const row = {
      ...base,
      last_success_at: timestamp,
      last_error: null,
      last_error_at: null,
      consecutive_errors: 0,
    };
    if (modifiedSince) {
      row.last_incremental_sync_at = timestamp;
    } else {
      row.last_full_sync_at = timestamp;
    }
    const { error: upsertError } = await supabase.from('sync_state').upsert(row, {
      onConflict: 'apartment_id,scope',
    });
    if (upsertError) {
      throw new Error(`Errore upsert sync_state (${apartmentId}): ${upsertError.message}`);
    }
  }
}

async function safeUpdateSyncState(supabase, payload) {
  try {
    await updateSyncState(supabase, payload);
  } catch (error) {
    console.error('[beds24-sync-bookings] sync state update error', {
      message: error.message,
    });
  }
}

async function resolveEffectiveModifiedSince({ supabase, apartmentIds, requestedModifiedSince, allowAutomaticIncremental = true }) {
  if (requestedModifiedSince) return requestedModifiedSince;
  if (!allowAutomaticIncremental) return null;

  const ids = Array.from(new Set((apartmentIds || []).map((value) => String(value || '').trim()).filter(Boolean)));
  if (!ids.length) return null;

  const { data, error } = await supabase
    .from('sync_state')
    .select('apartment_id,last_success_at')
    .eq('scope', 'bookings')
    .in('apartment_id', ids);

  if (error) {
    throw new Error(`Errore lettura sync_state incrementale: ${error.message}`);
  }

  if (!Array.isArray(data) || data.length !== ids.length) return null;

  let oldestSuccessAt = Infinity;
  for (const row of data) {
    const timestamp = Date.parse(row?.last_success_at || '');
    if (!Number.isFinite(timestamp)) return null;
    oldestSuccessAt = Math.min(oldestSuccessAt, timestamp);
  }

  if (!Number.isFinite(oldestSuccessAt)) return null;
  if (Date.now() - oldestSuccessAt > AUTO_INCREMENTAL_SYNC_MAX_AGE_MS) return null;

  return new Date(Math.max(0, oldestSuccessAt - AUTO_INCREMENTAL_SYNC_BUFFER_MS)).toISOString();
}

async function fetchBeds24Json(path, env) {
  const res = await beds24Fetch(path, env.BEDS24_API_KEY, { method: 'GET' });

  if (!res.ok) {
    const detail = await safeReadText(res);
    if (res.status === 401) {
      throw new Error(`Autenticazione Beds24 fallita (${res.status}): ${detail}`);
    }
    throw new Error(`Beds24 error ${res.status}: ${detail}`);
  }

  return await res.json();
}

function addOccupancy(occupancyByUnit, unitId, interval) {
  if (!unitId || !interval.checkIn || !interval.checkOut) return;
  if (!occupancyByUnit.has(unitId)) occupancyByUnit.set(unitId, []);
  occupancyByUnit.get(unitId).push(interval);
}

function removeOccupancyForBooking(occupancyByUnit, bookingId) {
  if (!bookingId) return;
  for (const [unitId, intervals] of occupancyByUnit.entries()) {
    const filtered = intervals.filter((interval) => interval.bookingId !== bookingId);
    if (filtered.length > 0) {
      occupancyByUnit.set(unitId, filtered);
    } else {
      occupancyByUnit.delete(unitId);
    }
  }
}

function hasOverlap(intervals, booking, ignoreBookingId) {
  const start = parseIsoDateUtc(booking.check_in);
  const end = parseIsoDateUtc(booking.check_out);
  if (!start || !end) return true;

  for (const interval of intervals) {
    if (ignoreBookingId && interval.bookingId === ignoreBookingId) continue;
    const otherStart = parseIsoDateUtc(interval.checkIn);
    const otherEnd = parseIsoDateUtc(interval.checkOut);
    if (!otherStart || !otherEnd) continue;
    if (start < otherEnd && otherStart < end) {
      return true;
    }
  }
  return false;
}

function isIncomingStale(existingSourceUpdatedAt, incomingSourceUpdatedAt) {
  const existingTime = Date.parse(existingSourceUpdatedAt || '');
  const incomingTime = Date.parse(incomingSourceUpdatedAt || '');
  if (!Number.isFinite(existingTime) || !Number.isFinite(incomingTime)) return false;
  return existingTime >= incomingTime;
}

function shouldReviveCancelledManualDelete(existingBooking, incomingBooking) {
  if (!existingBooking || !incomingBooking) return false;
  if (normalizeBookingStatus(existingBooking.status) !== 'cancelled') return false;
  if (!hasManualDeleteMarker(existingBooking.raw_payload)) return false;
  return OCCUPYING_STATUSES.has(normalizeBookingStatus(incomingBooking.status));
}

function hasManualDeleteMarker(rawPayload) {
  if (!rawPayload || typeof rawPayload !== 'object') return false;
  if (rawPayload.last_manual_delete) return true;
  if (Array.isArray(rawPayload.last_beds24_delete_response) && rawPayload.last_beds24_delete_response.length > 0) {
    return true;
  }
  return Object.keys(rawPayload).some((key) => /manual.*delete|delete.*manual|realign.*delete/i.test(String(key)));
}

function shouldSkipStaleIncoming(existingBooking, incomingBooking) {
  if (!existingBooking || !incomingBooking) return false;
  if (shouldReviveCancelledManualDelete(existingBooking, incomingBooking)) return false;
  if (!existingBooking.apartment_unit_id) return false;
  return isIncomingStale(existingBooking.source_updated_at, incomingBooking.source_updated_at);
}

function compareNormalizedBookings(a, b) {
  const dateCompare = String(a.check_in).localeCompare(String(b.check_in));
  if (dateCompare !== 0) return dateCompare;
  const aNum = Number(a.beds24_booking_id);
  const bNum = Number(b.beds24_booking_id);
  if (Number.isFinite(aNum) && Number.isFinite(bNum)) {
    return aNum - bNum;
  }
  return String(a.beds24_booking_id).localeCompare(String(b.beds24_booking_id));
}

function normalizeBookingStatus(value) {
  if (value === 1 || value === '1') return 'confirmed';
  if (value === 2 || value === '2') return 'new';
  if (value === 3 || value === '3') return 'request';
  if (value === 0 || value === '0') return 'cancelled';

  const text = normalizeText(value);
  if (!text) return 'unknown';
  const lower = text.toLowerCase();

  if (lower === 'confirmed') return 'confirmed';
  if (lower === 'new') return 'new';
  if (lower === 'request') return 'request';
  if (lower === 'cancelled' || lower === 'cancelled_due_to_payment') return 'cancelled';
  if (lower === 'inquiry') return 'inquiry';
  if (lower === 'black') return 'black';

  return lower;
}

function normalizeChannel(channel, totalPrice) {
  const raw = normalizeText(channel);
  if (!raw) return null;
  const lower = raw.toLowerCase();

  if (lower.includes('booking')) return 'booking';
  if (lower.includes('airbnb')) return 'airbnb';
  if (lower.includes('expedia')) return 'expedia';
  if (lower === 'direct') return 'direct';
  if (lower === 'api') {
    return Number(totalPrice || 0) > 0 ? 'api' : 'block_or_internal';
  }
  return lower.replace(/[^a-z0-9]+/g, '_').replace(/^_+|_+$/g, '') || lower;
}

function normalizeEffectiveUnitId(value) {
  const numeric = normalizeNullableInt(value);
  if (!numeric || numeric === 0) return 1;
  return numeric;
}

function normalizeText(value) {
  const text = String(value ?? '').trim();
  return text ? text : null;
}

function extractCanonicalBookingNote(rawBooking) {
  return normalizeText(firstDefined(
    rawBooking?.notes,
    rawBooking?.note,
    rawBooking?.comments,
    rawBooking?.comment,
    rawBooking?.specialRequests,
    rawBooking?.special_requests,
    rawBooking?.apiMessage,
  ));
}

function normalizeDateString(value) {
  const text = normalizeText(value);
  if (!text) return null;
  const match = text.match(/^(\d{4}-\d{2}-\d{2})/);
  return match ? match[1] : null;
}

function normalizeIsoString(value) {
  const text = normalizeText(value);
  if (!text) return null;
  const time = Date.parse(text);
  if (!Number.isFinite(time)) return null;
  return new Date(time).toISOString();
}

function normalizePositiveInt(value) {
  if (value === null || value === undefined || value === '') return null;
  const num = Number(value);
  if (!Number.isFinite(num)) return null;
  const int = Math.trunc(num);
  return int > 0 ? int : null;
}

function normalizeNullableInt(value) {
  if (value === null || value === undefined || value === '') return null;
  const num = Number(value);
  if (!Number.isFinite(num)) return null;
  return Math.trunc(num);
}

function normalizeNullableNumber(value) {
  if (value === null || value === undefined || value === '') return null;
  const num = Number(value);
  return Number.isFinite(num) ? num : null;
}

function firstDefined(...values) {
  for (const value of values) {
    if (value !== undefined && value !== null) return value;
  }
  return null;
}

const SYNC_ERROR_LABELS = {
  beds24_account_fetch_error: 'lettura prenotazioni Beds24',
  beds24_property_fetch_error: 'lettura prenotazioni Beds24 della struttura',
  rm_internal_sync_error: 'sync interno residence',
};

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

function summarizeErrorItem(item = {}) {
  const message = String(item?.message || '').trim();
  if (!message) return '';
  if (isBeds24RateLimitMessage(message)) {
    return 'Beds24 rate limit 429: limite crediti API raggiunto';
  }

  const detail = compactBeds24ErrorDetail(message);
  const label = SYNC_ERROR_LABELS[String(item?.type || '').trim()] || '';
  if (label) {
    return detail ? `${label}: ${detail}` : label;
  }
  return detail || message;
}

function summarizeErrors(errors) {
  if (!Array.isArray(errors) || !errors.length) return null;
  const summary = errors
    .map((item) => summarizeErrorItem(item))
    .filter(Boolean)
    .slice(0, 5)
    .join(' | ');
  return summary || null;
}

function asDataArray(payload) {
  if (Array.isArray(payload?.data)) return payload.data;
  if (Array.isArray(payload)) return payload;
  return [];
}

function parseIsoDateUtc(value) {
  const text = normalizeDateString(value);
  if (!text) return null;
  return new Date(`${text}T00:00:00Z`);
}

function addDaysUtc(date, days) {
  const clone = new Date(date.getTime());
  clone.setUTCDate(clone.getUTCDate() + days);
  return clone;
}

function isoDateUtc(date) {
  return date.toISOString().slice(0, 10);
}

async function safeReadText(res) {
  try {
    return await res.text();
  } catch (_error) {
    return '';
  }
}

function respond(statusCode, body) {
  return {
    statusCode,
    headers: CORS,
    body: JSON.stringify(body, null, 2),
  };
}

exports.__test__ = {
  assignBooking,
  buildIndexes,
  buildBookingsPath,
  buildCancelledBookingsPath,
  extractCanonicalBookingNote,
  getLegacyGroupedAlias,
  getUnitIndexForRoom,
  groupIncomingBookingsByProperty,
  hasManualDeleteMarker,
  loadBeds24BookingsForSync,
  resolveEffectiveModifiedSince,
  shouldUseCombinedBookingsFetch,
  shouldSkipStaleIncoming,
  summarizeErrorItem,
  summarizeErrors,
  syncPmsBookingsToResidence,
  shouldReviveCancelledManualDelete,
};
