const crypto = require('crypto');
const { createClient } = require('@supabase/supabase-js');
const {
  getBearerToken,
  getSupabaseUserFromToken,
  normalizeSupabaseUrl,
  BEDS24_URL,
  getBeds24Token,
} = require('./_lib/shared-auth');
const { resolvePmsCalendarScope, canEditApartment } = require('./_lib/pms-calendar-access');
const { resolveApartmentRoomId } = require('./_lib/beds24-apartment-ids');
const { syncResidenceRowsToBeds24 } = require('./_lib/rm-beds24-booking-bridge');

const ALLOWED_OPERATIONS = new Set(['create', 'update', 'delete']);

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Headers': 'Content-Type, Authorization',
  'Access-Control-Allow-Methods': 'POST, OPTIONS',
  'Content-Type': 'application/json; charset=utf-8',
};

const CANCELLATION_VERIFICATION_RETRY_DELAYS_MS = [0, 350, 1000];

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

  const operation = String(body?.operation || '').trim().toLowerCase();
  const booking = body?.booking;
  const allowConflicts = operation === 'update' && body?.allow_conflicts === true;
  if (!ALLOWED_OPERATIONS.has(operation)) {
    return respond(400, { error: 'operation must be create, update, or delete' });
  }
  if (!booking || typeof booking !== 'object' || Array.isArray(booking)) {
    return respond(400, { error: 'booking object required' });
  }

  const validationErrors = validateBookingInput(operation, booking);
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

  const bookingId = normalizeText(booking.beds24_booking_id);
  let existingBooking = null;
  if (bookingId && (operation === 'update' || operation === 'delete')) {
    const existingResult = await supabase
      .from('bookings')
      .select('*')
      .eq('beds24_booking_id', bookingId)
      .maybeSingle();
    if (existingResult.error) {
      console.warn('[BOOKING-PUSH] local booking lookup failed', existingResult.error.message);
    } else {
      existingBooking = existingResult.data || null;
    }
  }
  const existingIsLocalOnly = Boolean(existingBooking && isLocalOnlyBooking(existingBooking));
  const isResidenceMirror = Boolean(existingBooking && isResidenceMirrorBooking(existingBooking));

  let unit = null;
  let apartment = null;
  if (booking.apartment_unit_id) {
    const mapping = await fetchUnitAndApartment(supabase, booking.apartment_unit_id);
    if (mapping.error) {
      return respond(500, { error: 'Failed to fetch apartment unit', detail: mapping.error });
    }
    if (!mapping.unit) {
      return respond(400, { error: 'Invalid apartment_unit_id' });
    }
    unit = mapping.unit;
    apartment = mapping.apartment;
  } else if (operation === 'create') {
    return respond(400, { error: 'Validation failed', details: ['booking.apartment_unit_id is required for create'] });
  } else if (existingBooking?.apartment_unit_id) {
    const mapping = await fetchUnitAndApartment(supabase, existingBooking.apartment_unit_id);
    if (!mapping.error) {
      unit = mapping.unit;
      apartment = mapping.apartment;
    }
  }

  const unitHasBeds24Mapping = Boolean(normalizeText(unit?.beds24_room_id));
  const shouldUseLocalOnlyMutation = (
    (operation === 'create' && !unitHasBeds24Mapping)
    || (operation !== 'create' && existingIsLocalOnly)
  );
  if (!unitHasBeds24Mapping && !(isResidenceMirror && operation !== 'create') && !shouldUseLocalOnlyMutation) {
    return respond(400, { error: 'Apartment unit has no beds24_room_id mapping' });
  }

  const targetApartmentId = booking.apartment_unit_id
    ? apartment?.id
    : (existingBooking?.apartment_id || apartment?.id || null);
  if (!targetApartmentId || !canEditApartment(scope, targetApartmentId)) {
    return respond(403, { error: 'Forbidden: booking is outside your editable scope' });
  }

  const targetApartmentUnitId = booking.apartment_unit_id || existingBooking?.apartment_unit_id || null;
  const targetArrival = normalizeDate(booking.arrival) || normalizeDate(existingBooking?.check_in);
  const targetDeparture = normalizeDate(booking.departure) || normalizeDate(existingBooking?.check_out);
  const needsOverlapCheck = operation !== 'delete' && (
    operation === 'create'
    || Boolean(booking.apartment_unit_id)
    || Boolean(booking.arrival)
    || Boolean(booking.departure)
  );
  let overlapWarning = '';

  if (needsOverlapCheck) {
    if (!targetApartmentUnitId || !targetArrival || !targetDeparture) {
      return respond(400, {
        error: 'Cannot validate overlap without apartment_unit_id, arrival and departure context',
      });
    }
    if (targetArrival >= targetDeparture) {
      return respond(400, { error: 'arrival must be before departure' });
    }
    const conflicts = await findConflictingBookings(
      supabase,
      targetApartmentUnitId,
      targetArrival,
      targetDeparture,
      operation === 'update' ? bookingId : null,
    );
    if (conflicts.error) {
      return respond(500, { error: 'Failed to validate overlap', detail: conflicts.error });
    }
    const conflictingBookings = conflicts.rows.map((row) => ({
      beds24_booking_id: row.beds24_booking_id,
      arrival: row.check_in,
      departure: row.check_out,
    }));
    if (conflictingBookings.length && !allowConflicts) {
      return respond(409, {
        error: 'Overbooking detected',
        conflicting_bookings: conflictingBookings,
      });
    }
    overlapWarning = buildOverlapWarning(conflictingBookings);
  }

  if (isResidenceMirror && operation !== 'create') {
    const residenceResult = await applyResidenceMirrorMutation({
      supabase,
      operation,
      booking,
      existingBooking,
      unit,
      beds24RefreshToken: env.BEDS24_REFRESH_TOKEN,
    });
    if (!residenceResult.ok) {
      return respond(residenceResult.statusCode || 502, {
        error: residenceResult.error || 'Residence sync failed',
        detail: residenceResult.detail || '',
      });
    }
    return respond(200, compactObject({
      success: true,
      operation,
      beds24_booking_id: bookingId,
      beds24_updated: residenceResult.beds24Synced,
      local_cache_updated: true,
      warning: mergeWarnings(overlapWarning, residenceResult.warning),
      fields_modified: operation === 'update' ? listModifiedFields(booking) : undefined,
    }));
  }

  if (shouldUseLocalOnlyMutation) {
    const localOnlyBookingId = operation === 'create' ? buildLocalOnlyBookingId() : bookingId;
    let localResult;
    if (operation === 'create') {
      localResult = await createLocalBooking({
        supabase,
        bookingId: localOnlyBookingId,
        booking,
        unit,
        apartment,
        localOnly: true,
      });
    } else if (operation === 'update') {
      localResult = await updateLocalBooking({
        supabase,
        bookingId,
        booking,
        existingBooking,
        unit,
        apartment,
        localOnly: true,
      });
    } else {
      localResult = await cancelLocalBooking({
        supabase,
        bookingId,
        existingBooking,
        localOnly: true,
      });
    }

    if (!localResult.ok) {
      return respond(500, {
        error: localResult.error || 'Local booking update failed',
      });
    }

    const persistedBookingId = operation === 'create' ? localOnlyBookingId : bookingId;
    const afterBooking = operation === 'delete'
      ? (existingBooking ? { ...existingBooking, status: 'cancelled' } : null)
      : await fetchLocalBookingByBeds24Id(supabase, persistedBookingId);
    const residenceSync = await syncPmsBookingIntoResidence({
      supabase,
      beforeBooking: operation === 'create' ? null : existingBooking,
      afterBooking,
    });
    const warning = mergeWarnings(
      overlapWarning,
      buildLocalOnlyBookingWarning(operation),
      localResult.warning,
      residenceSync.warning,
    );

    return respond(200, compactObject({
      success: true,
      operation,
      beds24_booking_id: persistedBookingId,
      beds24_updated: false,
      local_cache_updated: true,
      warning,
      fields_modified: operation === 'update' ? listModifiedFields(booking) : undefined,
    }));
  }

  if (!env.BEDS24_REFRESH_TOKEN) {
    return respond(500, { error: 'Missing env vars' });
  }

  let beds24Token;
  try {
    beds24Token = await getBeds24AccessToken(env.BEDS24_REFRESH_TOKEN);
  } catch (error) {
    console.error('[BEDS24-BOOKING-AUTH-FAIL]', error.message);
    return respond(502, { error: 'Beds24 auth failed', detail: error.message });
  }

  let beds24Response;
  let beds24Result;
  let beds24RequestBody = null;
  let beds24BookingId = bookingId;
  let localCacheUpdated = false;
  let warning = '';

  if (operation === 'create') {
    beds24RequestBody = [buildCreatePayload({ booking, unit })];
    ({ response: beds24Response, payload: beds24Result } = await postBeds24Bookings(beds24Token, beds24RequestBody));
    if (!beds24Response.ok || beds24Response.status !== 201) {
      const detailMessage = extractBeds24MutationError(beds24Result);
      return respond(502, {
        error: detailMessage ? `Beds24 create failed: ${detailMessage}` : 'Beds24 create failed',
        status: beds24Response.status,
        detail: beds24Result,
      });
    }
    if (!Array.isArray(beds24Result) || !beds24Result[0]?.success) {
      const detailMessage = extractBeds24MutationError(beds24Result);
      return respond(502, {
        error: detailMessage ? `Beds24 create failed: ${detailMessage}` : 'Beds24 create failed',
        detail: beds24Result,
      });
    }
    beds24BookingId = extractBookingId(beds24Result);
    if (!beds24BookingId) {
      return respond(502, { error: 'Beds24 create succeeded but booking id missing', detail: beds24Result });
    }
    const localResult = await createLocalBooking({
      supabase,
      bookingId: beds24BookingId,
      booking,
      unit,
      apartment,
      beds24Result,
      beds24RequestBody,
    });
    localCacheUpdated = localResult.ok;
    const residenceSync = localCacheUpdated
      ? await syncPmsBookingIntoResidence({
        supabase,
        beforeBooking: null,
        afterBooking: await fetchLocalBookingByBeds24Id(supabase, beds24BookingId),
      })
      : { changed: false, warning: '' };
    warning = mergeWarnings(localResult.warning, residenceSync.warning);
    return respond(200, compactObject({
      success: true,
      operation,
      beds24_booking_id: beds24BookingId,
      beds24_updated: true,
      local_cache_updated: localCacheUpdated,
      warning: mergeWarnings(overlapWarning, warning),
    }));
  }

  if (operation === 'update') {
    beds24RequestBody = [buildUpdatePayload({ booking, unit })];
    ({ response: beds24Response, payload: beds24Result } = await postBeds24Bookings(beds24Token, beds24RequestBody));
    if (!beds24Response.ok || beds24Response.status !== 201) {
      const detailMessage = extractBeds24MutationError(beds24Result);
      return respond(502, {
        error: detailMessage ? `Beds24 update failed: ${detailMessage}` : 'Beds24 update failed',
        status: beds24Response.status,
        detail: beds24Result,
      });
    }
    if (!Array.isArray(beds24Result) || !beds24Result[0]?.success) {
      const detailMessage = extractBeds24MutationError(beds24Result);
      return respond(502, {
        error: detailMessage ? `Beds24 update failed: ${detailMessage}` : 'Beds24 update failed',
        detail: beds24Result,
      });
    }
    const localResult = await updateLocalBooking({
      supabase,
      bookingId,
      booking,
      existingBooking,
      unit,
      apartment,
      beds24Result,
      beds24RequestBody,
    });
    localCacheUpdated = localResult.ok;
    const residenceSync = localCacheUpdated
      ? await syncPmsBookingIntoResidence({
        supabase,
        beforeBooking: existingBooking,
        afterBooking: await fetchLocalBookingByBeds24Id(supabase, bookingId),
      })
      : { changed: false, warning: '' };
    warning = mergeWarnings(overlapWarning, localResult.warning, residenceSync.warning);
    return respond(200, compactObject({
      success: true,
      operation,
      beds24_booking_id: bookingId,
      beds24_updated: true,
      local_cache_updated: localCacheUpdated,
      warning,
      fields_modified: listModifiedFields(booking),
    }));
  }

  beds24RequestBody = [buildCancellationPayload({ bookingId, unit, existingBooking })];
  ({ response: beds24Response, payload: beds24Result } = await postBeds24Bookings(beds24Token, beds24RequestBody));
  if (!beds24Response.ok || beds24Response.status !== 201) {
    const detailMessage = extractBeds24MutationError(beds24Result);
    return respond(502, {
      error: detailMessage ? `Beds24 cancellation failed: ${detailMessage}` : 'Beds24 cancellation failed',
      status: beds24Response.status,
      detail: beds24Result,
    });
  }
  if (!Array.isArray(beds24Result) || !beds24Result[0]?.success) {
    const detailMessage = extractBeds24MutationError(beds24Result);
    return respond(502, {
      error: detailMessage ? `Beds24 cancellation failed: ${detailMessage}` : 'Beds24 cancellation failed',
      detail: beds24Result,
    });
  }
  const cancellationVerification = await verifyBeds24CancellationOutcome({
    token: beds24Token,
    bookingId,
    existingBooking,
    booking,
    apartment,
  });
  if (!cancellationVerification.ok) {
    return respond(502, {
      error: 'Beds24 cancellation verification failed',
      detail: cancellationVerification.detail,
    });
  }
  const localResult = await cancelLocalBooking({
    supabase,
    bookingId,
    existingBooking,
    beds24Result,
    beds24RequestBody,
  });
  const calendarRefresh = await refreshLocalCalendarAfterCancellation({
    supabase,
    token: beds24Token,
    existingBooking,
    booking,
    unit,
  });
  localCacheUpdated = localResult.ok;
  const residenceSync = localCacheUpdated
    ? await syncPmsBookingIntoResidence({
      supabase,
      beforeBooking: existingBooking,
      afterBooking: existingBooking ? { ...existingBooking, status: 'cancelled' } : null,
    })
    : { changed: false, warning: '' };
  warning = mergeWarnings(
    cancellationVerification.warning,
    localResult.warning,
    calendarRefresh.warning,
    residenceSync.warning,
  );

  return respond(200, compactObject({
    success: true,
    operation,
    beds24_booking_id: bookingId,
    beds24_updated: true,
    local_cache_updated: localCacheUpdated,
    local_calendar_updated: calendarRefresh.ok,
    warning,
  }));
};

function validateBookingInput(operation, booking) {
  const errors = [];
  if (operation === 'create') {
    if (!normalizeText(booking.apartment_unit_id)) errors.push('booking.apartment_unit_id is required');
    if (!normalizeDate(booking.arrival)) errors.push('booking.arrival is required (YYYY-MM-DD)');
    if (!normalizeDate(booking.departure)) errors.push('booking.departure is required (YYYY-MM-DD)');
    if (!normalizeText(booking.first_name)) errors.push('booking.first_name is required');
    if (!normalizeText(booking.last_name)) errors.push('booking.last_name is required');
    if (normalizeDate(booking.arrival) && normalizeDate(booking.departure) && booking.arrival >= booking.departure) {
      errors.push('booking.arrival must be before booking.departure');
    }
  }

  if (operation === 'update') {
    if (!normalizeText(booking.beds24_booking_id)) errors.push('booking.beds24_booking_id is required');
    const mutableFields = [
      'apartment_unit_id',
      'arrival',
      'departure',
      'first_name',
      'last_name',
      'email',
      'phone',
      'num_adult',
      'num_child',
      'price',
      'notes',
      'status',
    ];
    const hasMutableField = mutableFields.some((field) => booking[field] !== undefined);
    if (!hasMutableField) errors.push('booking update requires at least one mutable field');
    const arrival = normalizeDate(booking.arrival);
    const departure = normalizeDate(booking.departure);
    if (arrival && departure && arrival >= departure) {
      errors.push('booking.arrival must be before booking.departure');
    }
  }

  if (operation === 'delete') {
    if (!normalizeText(booking.beds24_booking_id)) errors.push('booking.beds24_booking_id is required');
  }

  if (booking.arrival && !isIsoDate(booking.arrival)) errors.push('booking.arrival must be YYYY-MM-DD');
  if (booking.departure && !isIsoDate(booking.departure)) errors.push('booking.departure must be YYYY-MM-DD');
  if (booking.email !== undefined && booking.email !== null && typeof booking.email !== 'string') errors.push('booking.email must be a string');
  if (booking.phone !== undefined && booking.phone !== null && typeof booking.phone !== 'string') errors.push('booking.phone must be a string');
  if (booking.first_name !== undefined && booking.first_name !== null && typeof booking.first_name !== 'string') errors.push('booking.first_name must be a string');
  if (booking.last_name !== undefined && booking.last_name !== null && typeof booking.last_name !== 'string') errors.push('booking.last_name must be a string');
  if (booking.notes !== undefined && booking.notes !== null && typeof booking.notes !== 'string') errors.push('booking.notes must be a string');
  if (booking.status !== undefined && booking.status !== null && typeof booking.status !== 'string') errors.push('booking.status must be a string');

  if (booking.price !== undefined && booking.price !== null && (!Number.isFinite(Number(booking.price)) || Number(booking.price) < 0)) {
    errors.push('booking.price must be a number >= 0');
  }
  if (booking.num_adult !== undefined && booking.num_adult !== null && (!Number.isInteger(Number(booking.num_adult)) || Number(booking.num_adult) < 0)) {
    errors.push('booking.num_adult must be an integer >= 0');
  }
  if (booking.num_child !== undefined && booking.num_child !== null && (!Number.isInteger(Number(booking.num_child)) || Number(booking.num_child) < 0)) {
    errors.push('booking.num_child must be an integer >= 0');
  }

  return errors;
}

async function fetchUnitAndApartment(supabase, apartmentUnitId) {
  const unitResult = await supabase
    .from('apartment_units')
    .select('id, apartment_id, beds24_room_id, beds24_unit_index')
    .eq('id', apartmentUnitId)
    .maybeSingle();
  if (unitResult.error) {
    return { error: unitResult.error.message, unit: null, apartment: null };
  }
  const unit = unitResult.data || null;
  if (!unit) return { error: null, unit: null, apartment: null };

  const apartmentResult = await supabase
    .from('apartments')
    .select('id, beds24_property_id, beds24_room_id, beds24_calendar_room_id')
    .eq('id', unit.apartment_id)
    .maybeSingle();
  if (apartmentResult.error) {
    return { error: apartmentResult.error.message, unit, apartment: null };
  }
  const apartment = apartmentResult.data || null;
  const resolvedBeds24RoomId = resolveUnitBeds24RoomId(unit, apartment);
  return {
    error: null,
    unit: {
      ...unit,
      beds24_room_id: resolvedBeds24RoomId,
    },
    apartment,
  };
}

async function findConflictingBookings(supabase, apartmentUnitId, arrival, departure, excludedBeds24BookingId) {
  let query = supabase
    .from('bookings')
    .select('id, beds24_booking_id, check_in, check_out')
    .eq('apartment_unit_id', apartmentUnitId)
    .not('status', 'in', '(cancelled,cancelled_due_to_payment,0,request,3,inquiry)')
    .lt('check_in', departure)
    .gt('check_out', arrival)
    .order('check_in', { ascending: true });

  if (excludedBeds24BookingId) {
    query = query.neq('beds24_booking_id', excludedBeds24BookingId);
  }

  const result = await query;
  if (result.error) {
    return { error: result.error.message, rows: [] };
  }
  return { error: null, rows: result.data || [] };
}

function buildCreatePayload({ booking, unit }) {
  return compactObject({
    roomId: normalizeRoomId(unit?.beds24_room_id),
    status: normalizeText(booking.status) || 'confirmed',
    arrival: normalizeDate(booking.arrival),
    departure: normalizeDate(booking.departure),
    numAdult: booking.num_adult != null ? Number(booking.num_adult) : 2,
    numChild: booking.num_child != null ? Number(booking.num_child) : 0,
    firstName: normalizeText(booking.first_name),
    lastName: normalizeText(booking.last_name),
    email: normalizeText(booking.email) || undefined,
    phone: normalizeText(booking.phone) || undefined,
    price: booking.price != null ? Number(booking.price) : undefined,
    notes: normalizeText(booking.notes) || undefined,
  });
}

function buildUpdatePayload({ booking, unit }) {
  return compactObject({
    id: normalizeText(booking.beds24_booking_id),
    roomId: normalizeRoomId(unit?.beds24_room_id) || undefined,
    status: booking.status !== undefined ? normalizeText(booking.status) : undefined,
    arrival: booking.arrival !== undefined ? normalizeDate(booking.arrival) : undefined,
    departure: booking.departure !== undefined ? normalizeDate(booking.departure) : undefined,
    numAdult: booking.num_adult !== undefined ? Number(booking.num_adult) : undefined,
    numChild: booking.num_child !== undefined ? Number(booking.num_child) : undefined,
    firstName: booking.first_name !== undefined ? normalizeText(booking.first_name) : undefined,
    lastName: booking.last_name !== undefined ? normalizeText(booking.last_name) : undefined,
    email: booking.email !== undefined ? normalizeText(booking.email) || null : undefined,
    phone: booking.phone !== undefined ? normalizeText(booking.phone) || null : undefined,
    price: booking.price !== undefined ? Number(booking.price) : undefined,
    notes: booking.notes !== undefined ? normalizeText(booking.notes) || null : undefined,
  });
}

function buildOverlapWarning(conflicts) {
  if (!Array.isArray(conflicts) || !conflicts.length) return '';
  const labels = conflicts.map((conflict) => {
    const bookingId = normalizeText(conflict?.beds24_booking_id) || 'senza-id';
    const arrival = normalizeDate(conflict?.arrival) || 'data sconosciuta';
    const departure = normalizeDate(conflict?.departure) || 'data sconosciuta';
    return `Booking #${bookingId} (${arrival} -> ${departure})`;
  });
  return `Sovrapposizione mantenuta con ${labels.join('; ')}.`;
}

function buildCancellationPayload({ bookingId, unit, existingBooking }) {
  return compactObject({
    id: normalizeText(bookingId || existingBooking?.beds24_booking_id),
    roomId: normalizeRoomId(unit?.beds24_room_id) || undefined,
    status: 'cancelled',
  });
}

async function postBeds24Bookings(token, requestBody) {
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
  console.log('[BEDS24-BOOKING-PUSH][POST]', JSON.stringify(requestBody), response.status, truncateForLog(JSON.stringify(payload)));
  return { response, payload };
}

async function verifyBeds24CancellationOutcome({ token, bookingId, existingBooking, booking, apartment }) {
  const context = resolveCancellationVerificationContext({ existingBooking, booking, apartment });
  if (!context.propertyId || !context.arrivalFrom || !context.arrivalTo) {
    console.warn('[BEDS24-BOOKING-CANCEL-VERIFY-SKIP]', bookingId, context);
    return {
      ok: true,
      warning: 'Beds24 cancellation accepted but final verification was skipped because property/date context is missing.',
    };
  }

  let lastReadbackError = null;
  for (let attemptIndex = 0; attemptIndex < CANCELLATION_VERIFICATION_RETRY_DELAYS_MS.length; attemptIndex += 1) {
    const delayMs = CANCELLATION_VERIFICATION_RETRY_DELAYS_MS[attemptIndex];
    if (delayMs > 0) await sleep(delayMs);

    const verification = await fetchBeds24BookingForCancellationVerification({ token, bookingId, context });
    if (!verification.ok) {
      lastReadbackError = verification.detail;
      continue;
    }

    if (isBeds24CancellationVerified(verification.booking)) {
      return { ok: true };
    }

    if (attemptIndex === CANCELLATION_VERIFICATION_RETRY_DELAYS_MS.length - 1) {
      return {
        ok: false,
        detail: {
          message: 'Booking still active in Beds24 after cancellation request',
          booking_id: bookingId,
          attempts: attemptIndex + 1,
          remote_status: normalizeBookingStatus(firstDefined(
            verification.booking?.status,
            verification.booking?.statusCode,
          )),
          remote_booking: compactObject({
            id: normalizeText(firstDefined(
              verification.booking?.id,
              verification.booking?.bookingId,
              verification.booking?.bookId,
            )),
            arrival: normalizeText(firstDefined(verification.booking?.arrival, verification.booking?.checkIn)),
            departure: normalizeText(firstDefined(verification.booking?.departure, verification.booking?.checkOut)),
            status: normalizeText(firstDefined(verification.booking?.status, verification.booking?.statusCode)),
          }),
        },
      };
    }
  }

  console.warn(
    '[BEDS24-BOOKING-CANCEL-VERIFY-INCONCLUSIVE]',
    bookingId,
    truncateForLog(JSON.stringify(lastReadbackError || {})),
  );
  return {
    ok: true,
    warning: 'Beds24 cancellation accepted but the verification readback did not complete. Refresh the calendar in a few seconds to confirm.',
  };
}

async function fetchBeds24BookingForCancellationVerification({ token, bookingId, context }) {
  const params = new URLSearchParams({
    propertyId: context.propertyId,
    arrivalFrom: context.arrivalFrom,
    arrivalTo: context.arrivalTo,
    includeInvoice: 'false',
  });
  const response = await fetch(`${BEDS24_URL}/bookings?${params.toString()}`, {
    method: 'GET',
    headers: {
      token,
      Accept: 'application/json',
    },
  });
  const payload = await parseJsonSafely(response);
  if (!response.ok) {
    return {
      ok: false,
      detail: {
        message: 'Beds24 read-back failed after cancellation request',
        status: response.status,
        payload,
      },
    };
  }

  const rows = Array.isArray(payload?.data)
    ? payload.data
    : Array.isArray(payload)
      ? payload
      : [];
  const booking = rows.find((row) => normalizeText(firstDefined(
    row?.id,
    row?.bookingId,
    row?.bookId,
  )) === normalizeText(bookingId)) || null;

  return {
    ok: true,
    booking,
  };
}

function isBeds24CancellationVerified(remoteBooking) {
  if (!remoteBooking) return true;
  const remoteStatus = normalizeBookingStatus(firstDefined(
    remoteBooking?.status,
    remoteBooking?.statusCode,
  ));
  return remoteStatus === 'cancelled';
}

function resolveCancellationVerificationContext({ existingBooking, booking, apartment }) {
  return {
    propertyId: normalizeText(firstDefined(
      existingBooking?.beds24_property_id,
      apartment?.beds24_property_id,
      existingBooking?.raw_payload?.propertyId,
      existingBooking?.raw_payload?.propertyID,
      booking?.beds24_property_id,
    )),
    arrivalFrom: normalizeDate(firstDefined(
      existingBooking?.check_in,
      booking?.arrival,
      booking?.check_in,
      existingBooking?.raw_payload?.arrival,
      existingBooking?.raw_payload?.checkIn,
    )),
    arrivalTo: normalizeDate(firstDefined(
      existingBooking?.check_out,
      booking?.departure,
      booking?.check_out,
      existingBooking?.raw_payload?.departure,
      existingBooking?.raw_payload?.checkOut,
    )) || normalizeDate(firstDefined(
      existingBooking?.check_in,
      booking?.arrival,
      booking?.check_in,
      existingBooking?.raw_payload?.arrival,
      existingBooking?.raw_payload?.checkIn,
    )),
  };
}

async function refreshLocalCalendarAfterCancellation({ supabase, token, existingBooking, booking, unit }) {
  const context = resolveCancellationCalendarRefreshContext({ existingBooking, booking, unit });
  if (!context.unitId || !context.roomId || !context.dateFrom || !context.dateTo) {
    console.warn('[LOCAL-CALENDAR-CANCEL-REFRESH-SKIP]', context);
    return {
      ok: false,
      warning: 'Booking cancelled, but local calendar refresh was skipped because room/date context is missing.',
    };
  }

  let existingRowsByDate = new Map();
  const existingRowsResult = await supabase
    .from('calendar_days')
    .select('date,price,min_stay,available,closed,raw_payload')
    .eq('apartment_unit_id', context.unitId)
    .gte('date', context.dateFrom)
    .lte('date', context.dateTo);
  if (existingRowsResult.error) {
    console.warn('[LOCAL-CALENDAR-CANCEL-REFRESH-LOOKUP-FAIL]', existingRowsResult.error.message);
  } else {
    existingRowsByDate = new Map(
      (existingRowsResult.data || []).map((row) => [normalizeDate(row.date), row]),
    );
  }

  const [calendarSnapshot, availabilitySnapshot] = await Promise.all([
    fetchBeds24CalendarSnapshot({
      token,
      roomId: context.roomId,
      dateFrom: context.dateFrom,
      dateTo: context.dateTo,
    }),
    fetchBeds24AvailabilitySnapshot({
      token,
      roomId: context.roomId,
      dateFrom: context.dateFrom,
      dateTo: context.dateTo,
    }),
  ]);

  if (!calendarSnapshot.ok || !availabilitySnapshot.ok) {
    return {
      ok: false,
      warning: buildCancellationRefreshWarning(calendarSnapshot, availabilitySnapshot),
    };
  }

  const timestamp = new Date().toISOString();
  const rows = [];
  for (const date of eachDateInclusive(context.dateFrom, context.dateTo)) {
    rows.push(buildCalendarRowFromCancellationReadback({
      apartmentUnitId: context.unitId,
      date,
      existingRow: existingRowsByDate.get(date) || null,
      calendarEntry: calendarSnapshot.entriesByDate.get(date) || null,
      availability: availabilitySnapshot.availabilityByDate.has(date)
        ? availabilitySnapshot.availabilityByDate.get(date)
        : undefined,
      timestamp,
    }));
  }

  const upsertResult = await supabase
    .from('calendar_days')
    .upsert(rows, { onConflict: 'apartment_unit_id,date' });
  if (upsertResult.error) {
    console.error('[LOCAL-CALENDAR-CANCEL-REFRESH-UPSERT-FAIL]', upsertResult.error.message);
    return {
      ok: false,
      warning: 'Booking cancelled, but local calendar cache update failed.',
    };
  }

  return { ok: true, warning: '' };
}

function resolveCancellationCalendarRefreshContext({ existingBooking, booking, unit }) {
  const checkIn = normalizeDate(firstDefined(
    existingBooking?.check_in,
    booking?.arrival,
    booking?.check_in,
  ));
  const checkOut = normalizeDate(firstDefined(
    existingBooking?.check_out,
    booking?.departure,
    booking?.check_out,
  ));
  const dateTo = getLastNightInclusive(checkIn, checkOut);

  return {
    unitId: normalizeText(firstDefined(
      existingBooking?.apartment_unit_id,
      booking?.apartment_unit_id,
      unit?.id,
    )),
    roomId: normalizeRoomId(firstDefined(
      unit?.beds24_room_id,
      existingBooking?.beds24_room_id,
      booking?.beds24_room_id,
    )),
    dateFrom: checkIn,
    dateTo,
  };
}

async function fetchBeds24CalendarSnapshot({ token, roomId, dateFrom, dateTo }) {
  const params = new URLSearchParams({
    roomId: String(roomId),
    from: dateFrom,
    to: dateTo,
    includePrices: 'true',
    includeMinStay: 'true',
  });
  const response = await fetch(`${BEDS24_URL}/inventory/rooms/calendar?${params.toString()}`, {
    method: 'GET',
    headers: {
      token,
      Accept: 'application/json',
    },
  });
  const payload = await parseJsonSafely(response);
  if (!response.ok) {
    return {
      ok: false,
      detail: {
        message: 'Beds24 calendar snapshot failed after cancellation request',
        status: response.status,
        payload,
      },
    };
  }

  const rows = Array.isArray(payload?.data)
    ? payload.data
    : Array.isArray(payload)
      ? payload
      : [];
  const entriesByDate = new Map();
  rows.forEach((row) => {
    normalizeCalendarSnapshotEntries(row?.calendar || []).forEach((entry) => {
      if (entry.date >= dateFrom && entry.date <= dateTo) {
        entriesByDate.set(entry.date, entry);
      }
    });
  });
  return { ok: true, entriesByDate };
}

async function fetchBeds24AvailabilitySnapshot({ token, roomId, dateFrom, dateTo }) {
  const params = new URLSearchParams({
    roomId: String(roomId),
    dateFrom,
    dateTo,
  });
  const response = await fetch(`${BEDS24_URL}/inventory/rooms/availability?${params.toString()}`, {
    method: 'GET',
    headers: {
      token,
      Accept: 'application/json',
    },
  });
  const payload = await parseJsonSafely(response);
  if (!response.ok) {
    return {
      ok: false,
      detail: {
        message: 'Beds24 availability snapshot failed after cancellation request',
        status: response.status,
        payload,
      },
    };
  }

  const rows = Array.isArray(payload?.data)
    ? payload.data
    : Array.isArray(payload)
      ? payload
      : [];
  const availabilityByDate = new Map();
  rows.forEach((row) => {
    Object.entries(row?.availability || {}).forEach(([date, value]) => {
      if (date >= dateFrom && date <= dateTo) {
        availabilityByDate.set(date, value === null ? null : Boolean(value));
      }
    });
  });
  return { ok: true, availabilityByDate };
}

function normalizeCalendarSnapshotEntries(entries) {
  const normalized = [];
  (entries || []).forEach((entry) => {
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
      for (const date of eachDateInclusive(entry.from, entry.to)) {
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

function buildCalendarRowFromCancellationReadback({
  apartmentUnitId,
  date,
  existingRow = null,
  calendarEntry = null,
  availability = undefined,
  timestamp,
}) {
  const row = {
    apartment_unit_id: apartmentUnitId,
    date,
    source_updated_at: timestamp,
    raw_payload: {
      ...(isPlainObject(existingRow?.raw_payload) ? existingRow.raw_payload : {}),
      source: 'beds24-push-booking-cancel-refresh',
    },
  };

  if (calendarEntry?.price !== undefined && calendarEntry?.price !== null) row.price = calendarEntry.price;
  else if (existingRow?.price !== undefined) row.price = existingRow.price;

  if (calendarEntry?.minStay !== undefined && calendarEntry?.minStay !== null) row.min_stay = calendarEntry.minStay;
  else if (existingRow?.min_stay !== undefined) row.min_stay = existingRow.min_stay;

  if (availability !== undefined && availability !== null) {
    row.available = availability;
    row.closed = !availability;
  } else if (calendarEntry?.closed !== undefined && calendarEntry?.closed !== null) {
    row.closed = calendarEntry.closed === true;
    row.available = calendarEntry.closed === true ? false : true;
  } else if (existingRow?.available !== undefined || existingRow?.closed !== undefined) {
    row.available = existingRow?.available === true;
    row.closed = existingRow?.closed === true;
  }

  return row;
}

function buildCancellationRefreshWarning(calendarSnapshot, availabilitySnapshot) {
  const parts = ['Booking cancelled, but local calendar refresh did not complete.'];
  if (!calendarSnapshot.ok) {
    parts.push(`Calendar snapshot failed (${formatSnapshotError(calendarSnapshot.detail)}).`);
  }
  if (!availabilitySnapshot.ok) {
    parts.push(`Availability snapshot failed (${formatSnapshotError(availabilitySnapshot.detail)}).`);
  }
  return parts.join(' ');
}

function formatSnapshotError(detail) {
  if (!detail) return 'unknown error';
  const message = normalizeText(detail.message);
  const status = normalizeText(detail.status);
  return [message, status ? `status ${status}` : ''].filter(Boolean).join(', ');
}

function buildLocalBookingRow({
  bookingId,
  booking,
  unit,
  apartment,
  beds24Result,
  beds24RequestBody,
  localOnly = false,
}) {
  const now = new Date().toISOString();
  const hasNotes = booking.notes !== undefined && normalizeText(booking.notes) !== '';
  const resolvedRoomId = normalizeText(unit?.beds24_room_id)
    || (localOnly ? buildLocalOnlyRoomReference(unit, booking) : 'unknown');
  const resolvedPropertyId = normalizeText(apartment?.beds24_property_id)
    || (localOnly ? buildLocalOnlyPropertyReference(apartment, unit, booking) : resolvedRoomId);
  return {
    beds24_booking_id: bookingId,
    beds24_property_id: resolvedPropertyId,
    beds24_room_id: resolvedRoomId,
    beds24_unit_id: Number(unit?.beds24_unit_index || 1),
    apartment_id: unit?.apartment_id || null,
    apartment_unit_id: unit?.id || normalizeText(booking.apartment_unit_id) || null,
    guest_first_name: normalizeText(booking.first_name) || null,
    guest_last_name: normalizeText(booking.last_name) || null,
    guest_email: normalizeText(booking.email) || null,
    guest_phone: normalizeText(booking.phone) || null,
    num_adults: booking.num_adult != null ? Number(booking.num_adult) : 2,
    num_children: booking.num_child != null ? Number(booking.num_child) : 0,
    check_in: normalizeDate(booking.arrival),
    check_out: normalizeDate(booking.departure),
    status: normalizeText(booking.status) || 'confirmed',
    channel: 'manual',
    channel_normalized: 'manual',
    total_price: booking.price != null ? Number(booking.price) : null,
    currency: 'EUR',
    source: localOnly ? 'pms-manual-local' : 'pms-manual',
    source_updated_at: now,
    source_created_at: now,
    synced_at: now,
    raw_payload: {
      manual_request: booking,
      ...(localOnly ? {
        local_only: true,
        local_only_reason: 'missing_beds24_mapping',
      } : {
        beds24_request: beds24RequestBody,
        beds24_response: beds24Result,
      }),
      notes_not_persisted_in_columns: hasNotes,
    },
  };
}

async function createLocalBooking({ supabase, bookingId, booking, unit, apartment, beds24Result, beds24RequestBody, localOnly = false }) {
  const localRow = buildLocalBookingRow({
    bookingId,
    booking,
    unit,
    apartment,
    beds24Result,
    beds24RequestBody,
    localOnly,
  });

  const result = await supabase
    .from('bookings')
    .upsert(localRow, { onConflict: 'beds24_booking_id' });
  if (result.error) {
    console.error('[LOCAL-BOOKING-CREATE-FAIL]', result.error.message);
    return {
      ok: false,
      error: 'Local bookings cache insert failed.',
      warning: localOnly
        ? 'Prenotazione interna non salvata nel calendario locale.'
        : 'Beds24 updated successfully but local bookings cache insert failed.',
    };
  }
  return { ok: true, warning: localRow.raw_payload.notes_not_persisted_in_columns ? 'Booking note saved only in raw_payload local cache.' : '' };
}

async function updateLocalBooking({ supabase, bookingId, booking, existingBooking, unit, apartment, beds24Result, beds24RequestBody, localOnly = false }) {
  if (!existingBooking) {
    console.warn('[LOCAL-BOOKING-UPDATE-SKIP] booking not found locally', bookingId);
    return {
      ok: false,
      error: 'Local booking not found.',
      warning: localOnly
        ? 'Prenotazione interna non trovata nel calendario locale.'
        : 'Beds24 updated successfully but local booking was not found to update.',
    };
  }

  const now = new Date().toISOString();
  const patch = {
    source_updated_at: now,
    synced_at: now,
    raw_payload: {
      ...(existingBooking.raw_payload || {}),
      last_manual_request: booking,
      ...(localOnly ? {
        local_only: true,
        last_local_only_request: booking,
      } : {
        last_beds24_request: beds24RequestBody,
        last_beds24_response: beds24Result,
      }),
      notes_not_persisted_in_columns: booking.notes !== undefined,
    },
  };

  if (unit?.apartment_id) patch.apartment_id = unit.apartment_id;
  if (unit?.id) patch.apartment_unit_id = unit.id;
  const resolvedRoomId = normalizeText(unit?.beds24_room_id)
    || (localOnly ? buildLocalOnlyRoomReference(unit, booking, existingBooking) : '');
  const resolvedPropertyId = normalizeText(apartment?.beds24_property_id)
    || (localOnly ? buildLocalOnlyPropertyReference(apartment, unit, booking, existingBooking) : '');
  if (resolvedRoomId) patch.beds24_room_id = resolvedRoomId;
  if (resolvedPropertyId) patch.beds24_property_id = resolvedPropertyId;
  if (unit?.beds24_unit_index != null) patch.beds24_unit_id = Number(unit.beds24_unit_index || 1);
  if (booking.arrival !== undefined) patch.check_in = normalizeDate(booking.arrival);
  if (booking.departure !== undefined) patch.check_out = normalizeDate(booking.departure);
  if (booking.first_name !== undefined) patch.guest_first_name = normalizeText(booking.first_name) || null;
  if (booking.last_name !== undefined) patch.guest_last_name = normalizeText(booking.last_name) || null;
  if (booking.email !== undefined) patch.guest_email = normalizeText(booking.email) || null;
  if (booking.phone !== undefined) patch.guest_phone = normalizeText(booking.phone) || null;
  if (booking.num_adult !== undefined) patch.num_adults = Number(booking.num_adult);
  if (booking.num_child !== undefined) patch.num_children = Number(booking.num_child);
  if (booking.status !== undefined) patch.status = normalizeText(booking.status) || existingBooking.status;
  if (booking.price !== undefined) patch.total_price = Number(booking.price);
  if (localOnly) patch.source = 'pms-manual-local';

  const result = await supabase
    .from('bookings')
    .update(patch)
    .eq('beds24_booking_id', bookingId);

  if (result.error) {
    console.error('[LOCAL-BOOKING-UPDATE-FAIL]', result.error.message);
    return {
      ok: false,
      error: 'Local bookings cache update failed.',
      warning: localOnly
        ? 'Prenotazione interna non aggiornata nel calendario locale.'
        : 'Beds24 updated successfully but local bookings cache update failed.',
    };
  }
  return { ok: true, warning: booking.notes !== undefined ? 'Booking note saved only in raw_payload local cache.' : '' };
}

async function cancelLocalBooking({ supabase, bookingId, existingBooking, beds24Result, beds24RequestBody, localOnly = false }) {
  if (!existingBooking) {
    console.warn('[LOCAL-BOOKING-CANCEL-SKIP] booking not found locally', bookingId);
    return {
      ok: false,
      error: 'Local booking not found.',
      warning: localOnly
        ? 'Prenotazione interna non trovata nel calendario locale.'
        : 'Beds24 cancelled successfully but local booking was not found to cancel.',
    };
  }

  const now = new Date().toISOString();
  const result = await supabase
    .from('bookings')
    .update({
      status: 'cancelled',
      source_updated_at: now,
      synced_at: now,
      raw_payload: {
        ...(existingBooking.raw_payload || {}),
        ...(localOnly ? {
          local_only: true,
          last_local_only_delete: true,
        } : {
          last_beds24_cancel_request: beds24RequestBody,
          last_beds24_cancel_response: beds24Result,
          last_beds24_delete_response: beds24Result,
        }),
        last_manual_delete: true,
        last_manual_cancel: true,
      },
    })
    .eq('beds24_booking_id', bookingId);

  if (result.error) {
    console.error('[LOCAL-BOOKING-CANCEL-FAIL]', result.error.message);
    return {
      ok: false,
      error: 'Local bookings cache update failed.',
      warning: localOnly
        ? 'Prenotazione interna non cancellata nel calendario locale.'
        : 'Beds24 cancelled successfully but local bookings cache update failed.',
    };
  }

  return { ok: true, warning: '' };
}

async function fetchLocalBookingByBeds24Id(supabase, beds24BookingId) {
  if (!normalizeText(beds24BookingId)) return null;
  const result = await supabase
    .from('bookings')
    .select('*')
    .eq('beds24_booking_id', normalizeText(beds24BookingId))
    .maybeSingle();
  if (result.error) {
    console.warn('[LOCAL-BOOKING-FETCH-FAIL]', result.error.message);
    return null;
  }
  return result.data || null;
}

async function applyResidenceMirrorMutation({ supabase, operation, booking, existingBooking, unit, beds24RefreshToken }) {
  const rmBookingId = getResidenceMirrorBookingId(existingBooking);
  if (!rmBookingId) {
    return {
      ok: false,
      statusCode: 400,
      error: 'Calendario Kekko mapping mancante per questa prenotazione',
    };
  }

  const previousResidenceRow = buildResidenceSnapshotFromLocalBooking(existingBooking);
  let currentResidenceRow = null;

  if (operation === 'delete' || !unit || isCancelledLikeStatus(booking.status)) {
    const deleteResult = await supabase
      .from('rm_bookings')
      .delete()
      .eq('id', rmBookingId);
    if (deleteResult.error) {
      return {
        ok: false,
        statusCode: 500,
        error: 'Eliminazione su calendario Kekko fallita',
        detail: deleteResult.error.message,
      };
    }
  } else {
    const mappingResult = await supabase
      .from('rm_internal_unit_sync_targets')
      .select('rm_apartment_id')
      .eq('source_apartment_unit_id', unit.id)
      .eq('active', true)
      .maybeSingle();
    if (mappingResult.error) {
      return {
        ok: false,
        statusCode: 500,
        error: 'Lookup sync target Kekko fallito',
        detail: mappingResult.error.message,
      };
    }
    if (!mappingResult.data?.rm_apartment_id) {
      return {
        ok: false,
        statusCode: 400,
        error: 'Unita non collegata al calendario Kekko',
      };
    }

    const patch = {
      apartment_id: mappingResult.data.rm_apartment_id,
      name: buildResidenceNameFromBookingSnapshot({
        guest_first_name: booking.first_name ?? existingBooking?.guest_first_name,
        guest_last_name: booking.last_name ?? existingBooking?.guest_last_name,
      }),
      checkin: normalizeDate(booking.arrival) || normalizeDate(existingBooking?.check_in),
      checkout: normalizeDate(booking.departure) || normalizeDate(existingBooking?.check_out),
      pax: buildResidencePaxFromBookingSnapshot({
        num_adults: booking.num_adult ?? existingBooking?.num_adults,
        num_children: booking.num_child ?? existingBooking?.num_children,
      }),
    };
    const notes = normalizeText(booking.notes)
      || extractResidenceNotesFromBooking(existingBooking);
    if (notes) patch.notes = notes;

    const updateResult = await supabase
      .from('rm_bookings')
      .update(patch)
      .eq('id', rmBookingId);
    if (updateResult.error) {
      return {
        ok: false,
        statusCode: 500,
        error: 'Aggiornamento su calendario Kekko fallito',
        detail: updateResult.error.message,
      };
    }
    const currentRowResult = await supabase
      .from('rm_bookings')
      .select('*')
      .eq('id', rmBookingId)
      .maybeSingle();
    if (currentRowResult.error) {
      return {
        ok: false,
        statusCode: 500,
        error: 'Lettura prenotazione Kekko aggiornata fallita',
        detail: currentRowResult.error.message,
      };
    }
    currentResidenceRow = currentRowResult.data || null;
  }

  const syncResult = await syncResidenceCalendarToPms(supabase);
  if (!syncResult.ok) return syncResult;
  const bridgeResult = await syncResidenceBridgeFromMirrorMutation({
    supabase,
    beds24RefreshToken,
    rmBookingId,
    currentResidenceRow,
    previousResidenceRow,
    removed: operation === 'delete' || !unit || isCancelledLikeStatus(booking.status),
  });
  return {
    ok: true,
    warning: bridgeResult.warning,
    beds24Synced: bridgeResult.synced,
  };
}

async function syncPmsBookingIntoResidence({ supabase, beforeBooking, afterBooking }) {
  const unitIds = uniqueTexts([
    beforeBooking?.apartment_unit_id,
    afterBooking?.apartment_unit_id,
  ]);
  if (!unitIds.length) return { changed: false, warning: '' };

  const mappingResult = await supabase
    .from('rm_internal_unit_sync_targets')
    .select('rm_apartment_id,source_apartment_unit_id')
    .in('source_apartment_unit_id', unitIds)
    .eq('active', true);
  if (mappingResult.error) {
    console.warn('[RM-INTERNAL-SYNC-LOOKUP-FAIL]', mappingResult.error.message);
    return { changed: false, warning: 'Sync verso calendario Kekko non riuscita.' };
  }

  const mappingByUnitId = new Map(
    (mappingResult.data || []).map((row) => [normalizeText(row.source_apartment_unit_id), row]),
  );
  const beforeMapping = mappingByUnitId.get(normalizeText(beforeBooking?.apartment_unit_id)) || null;
  const afterMapping = mappingByUnitId.get(normalizeText(afterBooking?.apartment_unit_id)) || null;
  const beforeSyntheticId = beforeMapping && beforeBooking ? buildInternalResidenceSystemId(beforeBooking) : '';
  const afterSyntheticId = afterMapping && afterBooking ? buildInternalResidenceSystemId(afterBooking) : '';

  if (beforeSyntheticId && (!afterSyntheticId || isCancelledLikeStatus(afterBooking?.status))) {
    const deleteResult = await supabase
      .from('rm_bookings')
      .delete()
      .eq('id', beforeSyntheticId)
      .eq('source', 'system');
    if (deleteResult.error) {
      console.warn('[RM-INTERNAL-SYNC-DELETE-FAIL]', deleteResult.error.message);
      return { changed: false, warning: 'Prenotazione salvata, ma la rimozione dal calendario Kekko non e riuscita.' };
    }
  }

  if (!afterSyntheticId || !afterBooking || isCancelledLikeStatus(afterBooking.status)) {
    return { changed: Boolean(beforeSyntheticId), warning: '' };
  }
  if (normalizeText(afterBooking?.beds24_booking_id).toLowerCase().startsWith('localrm:')) {
    return { changed: false, warning: '' };
  }

  const row = {
    id: afterSyntheticId,
    apartment_id: afterMapping.rm_apartment_id,
    name: buildResidenceNameFromBookingSnapshot(afterBooking),
    checkin: normalizeDate(afterBooking.check_in),
    checkout: normalizeDate(afterBooking.check_out),
    pax: buildResidencePaxFromBookingSnapshot(afterBooking),
    status: mapPmsStatusToResidenceStatus(afterBooking.status),
    source: 'system',
    notes: buildInternalResidenceSyncNotes(afterBooking),
  };
  const duplicateResult = await supabase
    .from('rm_bookings')
    .select('id,name,source,status')
    .eq('apartment_id', row.apartment_id)
    .eq('checkin', row.checkin)
    .eq('checkout', row.checkout)
    .neq('source', 'system')
    .not('status', 'eq', 'cancelled');
  if (duplicateResult.error) {
    console.warn('[RM-INTERNAL-SYNC-DUPLICATE-LOOKUP-FAIL]', duplicateResult.error.message);
  } else {
    const hasMatchingResidenceBooking = (duplicateResult.data || []).some((item) => (
      normalizeResidenceDuplicateName(item?.name) === normalizeResidenceDuplicateName(row.name)
    ));
    if (hasMatchingResidenceBooking) {
      const deleteDuplicateResult = await supabase
        .from('rm_bookings')
        .delete()
        .eq('id', afterSyntheticId)
        .eq('source', 'system');
      if (deleteDuplicateResult.error) {
        console.warn('[RM-INTERNAL-SYNC-DUPLICATE-DELETE-FAIL]', deleteDuplicateResult.error.message);
        return { changed: false, warning: 'Prenotazione salvata, ma la pulizia della doppia su calendario Kekko non e riuscita.' };
      }
      return { changed: true, warning: '' };
    }
  }
  const upsertResult = await supabase
    .from('rm_bookings')
    .upsert(row, { onConflict: 'id' });
  if (upsertResult.error) {
    console.warn('[RM-INTERNAL-SYNC-UPSERT-FAIL]', upsertResult.error.message);
    return { changed: false, warning: 'Prenotazione salvata, ma la sync verso calendario Kekko non e riuscita.' };
  }

  return { changed: true, warning: '' };
}

async function syncResidenceCalendarToPms(supabase) {
  const result = await supabase.rpc('sync_rm_calendar_to_pms');
  if (result.error) {
    console.error('[RM-CALENDAR-TO-PMS-SYNC-FAIL]', result.error.message);
    return {
      ok: false,
      statusCode: 502,
      error: 'Sync immediata con il calendario interno fallita',
      detail: result.error.message,
    };
  }
  return { ok: true };
}

async function syncResidenceBridgeFromMirrorMutation({
  supabase,
  beds24RefreshToken,
  rmBookingId,
  currentResidenceRow,
  previousResidenceRow,
  removed = false,
}) {
  try {
    return await syncResidenceRowsToBeds24({
      supabase,
      beds24RefreshToken,
      currentRows: currentResidenceRow ? [currentResidenceRow] : [],
      previousRowsById: previousResidenceRow ? new Map([[rmBookingId, previousResidenceRow]]) : new Map(),
      removedRowIds: removed ? [rmBookingId] : [],
    });
  } catch (error) {
    console.warn('[RM-BEDS24-BRIDGE-FAIL]', error.message);
    return {
      synced: false,
      changed: false,
      warning: `Sync verso Beds24 non riuscita: ${error.message}`,
      results: [],
    };
  }
}

function listModifiedFields(booking) {
  const fieldMap = {
    apartment_unit_id: 'apartment_unit_id',
    arrival: 'arrival',
    departure: 'departure',
    first_name: 'first_name',
    last_name: 'last_name',
    email: 'email',
    phone: 'phone',
    num_adult: 'num_adult',
    num_child: 'num_child',
    price: 'price',
    notes: 'notes',
    status: 'status',
  };
  return Object.keys(fieldMap).filter((key) => booking[key] !== undefined);
}

async function getBeds24AccessToken(refreshToken) {
  return getBeds24Token(refreshToken, true);
}

function extractBookingId(payload) {
  if (!payload) return null;
  const rows = Array.isArray(payload) ? payload : [payload];
  for (const row of rows) {
    const direct = row?.id ?? row?.bookingId ?? row?.booking_id;
    if (direct != null && String(direct).trim()) return String(direct).trim();
    const nested = row?.new?.id ?? row?.new?.bookingId ?? row?.new?.booking_id;
    if (nested != null && String(nested).trim()) return String(nested).trim();
    if (Array.isArray(row?.info)) {
      for (const infoRow of row.info) {
        const infoId = infoRow?.id ?? infoRow?.bookingId ?? infoRow?.booking_id;
        if (infoId != null && String(infoId).trim()) return String(infoId).trim();
      }
    }
  }
  return null;
}

async function parseJsonSafely(response) {
  const text = await safeReadText(response);
  if (!text) return null;
  try {
    return JSON.parse(text);
  } catch (_error) {
    return { raw: text };
  }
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

  const direct = [
    parsed.error,
    parsed.message,
    parsed.detail,
    parsed.reason,
  ].find((value) => typeof value === 'string' && value.trim());
  if (direct) return direct.trim();

  if (Array.isArray(parsed.info)) {
    const infoMessage = parsed.info
      .map((item) => extractBeds24MutationError(item))
      .filter(Boolean)
      .join('; ');
    if (infoMessage) return infoMessage;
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

function normalizeText(value) {
  if (value == null) return '';
  return String(value).trim();
}

function normalizeDate(value) {
  const text = normalizeText(value);
  return isIsoDate(text) ? text : '';
}

function isIsoDate(value) {
  return /^\d{4}-\d{2}-\d{2}$/.test(String(value || ''));
}

function buildLocalOnlyBookingId() {
  return `loc:${Date.now().toString(36)}-${crypto.randomBytes(3).toString('hex')}`;
}

function buildLocalOnlyRoomReference(unit, booking, existingBooking = null) {
  return `local:unit:${normalizeText(unit?.id || booking?.apartment_unit_id || existingBooking?.apartment_unit_id) || 'unknown'}`;
}

function buildLocalOnlyPropertyReference(apartment, unit, booking, existingBooking = null) {
  return `local:apt:${normalizeText(apartment?.id || unit?.apartment_id || existingBooking?.apartment_id) || 'unknown'}`;
}

function buildLocalOnlyBookingWarning(operation) {
  if (operation === 'create') return 'Unita non collegata a Beds24: prenotazione salvata solo nel calendario interno.';
  if (operation === 'delete') return 'Prenotazione non collegata a Beds24: cancellazione salvata solo nel calendario interno.';
  return 'Prenotazione non collegata a Beds24: modifiche salvate solo nel calendario interno.';
}

function isLocalOnlyBooking(booking) {
  if (!booking) return false;
  if (booking?.raw_payload?.local_only === true) return true;
  const source = normalizeText(booking?.source).toLowerCase();
  if (source === 'pms-manual-local') return true;
  return normalizeText(booking?.beds24_booking_id).toLowerCase().startsWith('loc:');
}

function getResidenceMirrorBookingId(booking) {
  const rawId = normalizeText(booking?.raw_payload?.rm_booking_id);
  if (rawId) return rawId;
  const prefixedBookingId = normalizeText(booking?.beds24_booking_id);
  if (prefixedBookingId.toLowerCase().startsWith('rmk:')) {
    return prefixedBookingId.slice(4);
  }
  return '';
}

function isResidenceMirrorBooking(booking) {
  if (getResidenceMirrorBookingId(booking)) return true;
  const source = normalizeText(booking?.source).toLowerCase();
  const channel = normalizeText(booking?.channel).toLowerCase();
  return source === 'rm-calendar' || channel === 'calendario kekko';
}

function buildResidenceNameFromBookingSnapshot(booking) {
  const first = normalizeText(booking?.guest_first_name ?? booking?.first_name);
  const last = normalizeText(booking?.guest_last_name ?? booking?.last_name);
  return [first, last].filter(Boolean).join(' ').trim() || 'Ospite PMS';
}

function buildResidencePaxFromBookingSnapshot(booking) {
  const adults = Number(booking?.num_adults ?? booking?.num_adult ?? 0);
  const children = Number(booking?.num_children ?? booking?.num_child ?? 0);
  return Math.max(1, adults + children);
}

function extractResidenceNotesFromBooking(booking) {
  return normalizeText(
    booking?.raw_payload?.last_manual_request?.notes
      || booking?.raw_payload?.manual_request?.notes
      || booking?.raw_payload?.notes
      || '',
  );
}

function mapPmsStatusToResidenceStatus(status) {
  const normalized = normalizeText(status).toLowerCase();
  if (normalized === 'black') return 'staff';
  if (normalized === 'request' || normalized === 'new' || normalized === 'inquiry') return 'pending';
  if (normalized === 'cancelled') return 'cancelled';
  return 'confirmed';
}

function buildInternalResidenceSyncNotes(booking) {
  return [
    'Sync automatico interno da PMS',
    `PMS booking: ${normalizeText(booking?.beds24_booking_id) || normalizeText(booking?.id) || 'n/d'}`,
    `Canale: ${normalizeText(booking?.channel) || 'n/d'}`,
    `Stato PMS: ${normalizeText(booking?.status) || 'n/d'}`,
  ].join(' | ');
}

function buildInternalResidenceSystemId(booking) {
  const seed = normalizeText(booking?.beds24_booking_id) || normalizeText(booking?.id);
  return stableUuid(`rminternal|${seed}`);
}

function buildResidenceSnapshotFromLocalBooking(booking) {
  if (!booking) return null;
  const rmBookingId = getResidenceMirrorBookingId(booking);
  if (!rmBookingId) return null;
  return {
    id: rmBookingId,
    apartment_id: normalizeText(booking?.raw_payload?.rm_apartment_id),
    name: buildResidenceNameFromBookingSnapshot(booking),
    checkin: normalizeDate(booking?.check_in),
    checkout: normalizeDate(booking?.check_out),
    pax: buildResidencePaxFromBookingSnapshot(booking),
    source: normalizeText(booking?.raw_payload?.rm_source) || 'checco',
    status: mapPmsStatusToResidenceStatus(booking?.status),
    notes: extractResidenceNotesFromBooking(booking),
  };
}

function normalizeResidenceDuplicateName(value) {
  return normalizeText(value)
    .replace(/\s*\([^)]*\)/g, ' ')
    .replace(/\s+da controllare.*$/i, '')
    .replace(/\s+kekko$/i, '')
    .replace(/\s+/g, ' ')
    .trim()
    .toLowerCase();
}

function stableUuid(seed) {
  const hash = crypto.createHash('md5').update(String(seed || '')).digest('hex');
  return `${hash.slice(0, 8)}-${hash.slice(8, 12)}-${hash.slice(12, 16)}-${hash.slice(16, 20)}-${hash.slice(20, 32)}`;
}

function uniqueTexts(values) {
  return [...new Set((values || []).map((value) => normalizeText(value)).filter(Boolean))];
}

function normalizeBookingStatus(value) {
  if (value === 1 || value === '1') return 'confirmed';
  if (value === 2 || value === '2') return 'new';
  if (value === 3 || value === '3') return 'request';
  if (value === 0 || value === '0') return 'cancelled';

  const normalized = normalizeText(value).toLowerCase();
  if (!normalized) return 'unknown';
  if (normalized === 'confirmed') return 'confirmed';
  if (normalized === 'new') return 'new';
  if (normalized === 'request') return 'request';
  if (normalized === 'cancelled' || normalized === 'cancelled_due_to_payment') return 'cancelled';
  if (normalized === 'inquiry') return 'inquiry';
  if (normalized === 'black') return 'black';
  return normalized;
}

function normalizeRoomId(value) {
  const numeric = Number(value);
  return Number.isFinite(numeric) && numeric > 0 ? numeric : null;
}

function resolveUnitBeds24RoomId(unit, apartment) {
  const unitRoomId = normalizeText(unit?.beds24_room_id);
  const apartmentPropertyId = normalizeText(apartment?.beds24_property_id);
  const apartmentRoomId = resolveApartmentRoomId(apartment);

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

function firstDefined(...values) {
  for (const value of values) {
    if (value !== undefined && value !== null) return value;
  }
  return null;
}

function isCancelledLikeStatus(status) {
  return normalizeBookingStatus(status) === 'cancelled';
}

function mergeWarnings(...warnings) {
  return warnings.map((value) => normalizeText(value)).filter(Boolean).join(' ');
}

function compactObject(obj) {
  return Object.fromEntries(
    Object.entries(obj).filter(([, value]) => value !== undefined && value !== ''),
  );
}

function eachDateInclusive(dateFrom, dateTo) {
  const start = parseIsoDateUtc(dateFrom);
  const end = parseIsoDateUtc(dateTo);
  if (!start || !end || start > end) return [];

  const dates = [];
  for (let day = new Date(start); day <= end; day = addDaysUtc(day, 1)) {
    dates.push(formatIsoDateUtc(day));
  }
  return dates;
}

function getLastNightInclusive(checkIn, checkOut) {
  const start = parseIsoDateUtc(checkIn);
  const endExclusive = parseIsoDateUtc(checkOut);
  if (!start) return '';
  if (!endExclusive || endExclusive <= start) return checkIn;
  return formatIsoDateUtc(addDaysUtc(endExclusive, -1));
}

function parseIsoDateUtc(value) {
  const normalized = normalizeDate(value);
  if (!normalized) return null;
  const [year, month, day] = normalized.split('-').map((part) => Number(part));
  return new Date(Date.UTC(year, month - 1, day));
}

function formatIsoDateUtc(date) {
  return [
    date.getUTCFullYear(),
    String(date.getUTCMonth() + 1).padStart(2, '0'),
    String(date.getUTCDate()).padStart(2, '0'),
  ].join('-');
}

function addDaysUtc(date, days) {
  const copy = new Date(date.getTime());
  copy.setUTCDate(copy.getUTCDate() + days);
  return copy;
}

function isPlainObject(value) {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value);
}

function truncateForLog(value) {
  const text = String(value || '');
  return text.length > 2000 ? `${text.slice(0, 2000)}…` : text;
}

async function safeReadText(response) {
  try {
    return await response.text();
  } catch (_error) {
    return '';
  }
}

async function sleep(ms) {
  await new Promise((resolve) => setTimeout(resolve, ms));
}

function respond(statusCode, payload) {
  return {
    statusCode,
    headers: CORS,
    body: JSON.stringify(payload),
  };
}

exports.__test__ = {
  buildCalendarRowFromCancellationReadback,
  buildCancellationPayload,
  buildLocalBookingRow,
  buildLocalOnlyBookingId,
  buildLocalOnlyBookingWarning,
  buildOverlapWarning,
  getLastNightInclusive,
  isResidenceMirrorBooking,
  isBeds24CancellationVerified,
  isLocalOnlyBooking,
  normalizeResidenceDuplicateName,
  resolveUnitBeds24RoomId,
  resolveCancellationCalendarRefreshContext,
  resolveCancellationVerificationContext,
};
