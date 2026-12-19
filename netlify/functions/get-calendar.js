const {
  getBearerToken,
  getSupabaseUserFromToken,
  normalizeSupabaseUrl,
} = require('./_lib/shared-auth');
const { resolvePmsCalendarScope } = require('./_lib/pms-calendar-access');
const {
  apartmentMatchesBeds24Id,
  normalizeBeds24Id,
  resolveApartmentBeds24Ids,
  resolveApartmentPropertyId: resolveSharedApartmentPropertyId,
} = require('./_lib/beds24-apartment-ids');

const BEDS24_URL = 'https://api.beds24.com/v2';
const CACHE = new Map();
const CACHE_TTL = {
  apartments: 10 * 60 * 1000,
  properties: 6 * 60 * 60 * 1000,
  bookings: 10 * 60 * 1000,
  inventory: 15 * 60 * 1000,
  offers: 60 * 60 * 1000,
};
const CACHE_STALE_TTL = {
  apartments: 60 * 60 * 1000,
  properties: 24 * 60 * 60 * 1000,
  bookings: 60 * 60 * 1000,
  inventory: 2 * 60 * 60 * 1000,
  offers: 6 * 60 * 60 * 1000,
};

function normalizeExternalId(value) {
  return normalizeBeds24Id(value);
}

function getSupabaseCreateClient() {
  return require('@supabase/supabase-js').createClient;
}

function resolveApartmentPropertyId(apartment) {
  return resolveSharedApartmentPropertyId(apartment);
}

function matchesRequestedRoom(apartment, requestedId) {
  return apartmentMatchesBeds24Id(apartment, requestedId);
}

// Scope prenotazioni per utenti con accesso limitato (pms_calendar_access).
// Se l'alloggio ha una room Beds24 propria si confronta la room; altrimenti la property.
function bookingBelongsToApartment(apartment, booking) {
  const ids = resolveApartmentBeds24Ids(apartment);
  const bookingPropertyId = normalizeExternalId(booking?.propertyId);
  const bookingRoomId = normalizeExternalId(booking?.unitId);
  const roomIds = [ids.calendarRoomId, ids.legacyRoomId]
    .filter((value) => value && value !== ids.propertyId);
  if (roomIds.length && bookingRoomId) {
    return roomIds.includes(bookingRoomId);
  }
  if (!ids.propertyId || !bookingPropertyId) return false;
  return bookingPropertyId === ids.propertyId;
}

const OWNER_VISIBLE_STATUSES = new Set(['confirmed', 'new', 'black']);

// calendar_hide_guests: whitelist (NOT blacklist) of what the viewer may see about a booking: where, when, occupied/blocked.
// Anything else (guest name, channel/OTA, nights count, price, contacts, notes...) is dropped. The booking id is the opaque
// Beds24 number: not personal data, and the frontend needs it to match inventory days with bookings.
function redactBookingForHideGuests(booking) {
  const isBlock = String(booking?.status || '').trim().toLowerCase() === 'black';
  return {
    id: booking.id,
    roomId: booking.roomId,
    propertyId: booking.propertyId,
    unitId: booking.unitId,
    roomName: booking.roomName,
    guestName: isBlock ? 'Bloccato' : 'Occupato',
    checkIn: booking.checkIn,
    checkOut: booking.checkOut,
    nights: null,
    channel: '',
    status: isBlock ? 'black' : 'confirmed',
    price: null,
  };
}

function redactInventoryDayForHideGuests(day) {
  return {
    date: day.date,
    propertyId: day.propertyId,
    roomId: day.roomId,
    apartmentId: day.apartmentId ?? null,
    price: null,
    priceSource: null,
    minStay: null,
    closed: day.closed,
    available: day.available,
    hasBooking: day.hasBooking,
    booking: day.booking ? {
      id: day.booking.id,
      guestName: 'Occupato',
      checkIn: day.booking.checkIn,
      checkOut: day.booking.checkOut,
    } : null,
  };
}

function filterBookingsForScope(bookings, apartments, scope) {
  if (scope?.canViewAll) return bookings;
  return (bookings || []).filter((booking) => (apartments || []).some((apartment) => bookingBelongsToApartment(apartment, booking)));
}

function findMissingPropertyIds(propertyIds, propertyRooms) {
  const resolvedPropertyIds = new Set(
    (propertyRooms || [])
      .map((item) => normalizeExternalId(item?.propertyId))
      .filter(Boolean)
  );

  return (propertyIds || [])
    .map((value) => normalizeExternalId(value))
    .filter((value) => value && !resolvedPropertyIds.has(value));
}

function filterPropertyRoomsForSelection(propertyRooms, selectedRoomId) {
  const normalizedSelectedRoomId = normalizeExternalId(selectedRoomId);
  if (!normalizedSelectedRoomId || !Array.isArray(propertyRooms) || !propertyRooms.length) {
    return Array.isArray(propertyRooms) ? propertyRooms : [];
  }

  const roomMatches = propertyRooms.filter((item) => normalizeExternalId(item?.roomId) === normalizedSelectedRoomId);
  if (roomMatches.length) return roomMatches;

  const propertyMatches = propertyRooms.filter((item) => normalizeExternalId(item?.propertyId) === normalizedSelectedRoomId);
  if (propertyMatches.length) return propertyMatches;

  return propertyRooms;
}

function getMapValueOrNull(map, key) {
  if (!map || typeof map.has !== 'function') return null;
  return map.has(key) ? map.get(key) : null;
}

function extractLeadingNumber(value) {
  const match = String(value || '').trim().match(/^(\d+)/);
  return match ? Number(match[1]) : null;
}

function compareUnitLabels(left, right) {
  const leftNumber = extractLeadingNumber(left?.unit_label);
  const rightNumber = extractLeadingNumber(right?.unit_label);
  if (Number.isFinite(leftNumber) && Number.isFinite(rightNumber) && leftNumber !== rightNumber) {
    return leftNumber - rightNumber;
  }
  return String(left?.unit_label || '').localeCompare(String(right?.unit_label || ''), 'it');
}

function sanitizeCalendarUnitLabel(unit) {
  const unitLabel = String(unit?.unit_label || '').trim().replace(/\s*·\s*Beds24$/i, '');
  if (unitLabel) return unitLabel;
  const roomTypeLabel = String(unit?.room_type_label || '').trim();
  if (roomTypeLabel) return roomTypeLabel;
  return String(unit?.beds24_room_id || '').trim();
}

function buildUnitCalendarTarget(container, unit) {
  const roomId = normalizeExternalId(unit?.beds24_room_id);
  if (!roomId) return null;

  const containerLabel = String(container?.struttura_nome || container?.nome_appartamento || '').trim();
  const unitLabel = sanitizeCalendarUnitLabel(unit);

  return {
    ...container,
    nome_appartamento: [containerLabel, unitLabel].filter(Boolean).join(' · ') || container?.nome_appartamento || unitLabel,
    beds24_room_id: roomId,
    beds24_calendar_room_id: roomId,
    __calendar_target_type: 'unit',
    __unit_id: String(unit?.id || '').trim() || null,
    __unit_label: unitLabel || null,
    __property_display_name: container?.nome_appartamento || containerLabel || unitLabel || roomId,
  };
}

function shouldExplodeApartmentIntoUnits(apartment, units = []) {
  if (apartment?.attivo !== true) return false;

  const propertyId = normalizeExternalId(apartment?.beds24_property_id);
  const legacyRoomId = normalizeExternalId(apartment?.beds24_room_id);
  if (!propertyId || !legacyRoomId || legacyRoomId !== propertyId) return false;

  const mappedRoomIds = [...new Set(
    (units || [])
      .map((unit) => normalizeExternalId(unit?.beds24_room_id))
      .filter(Boolean)
  )];
  if (!mappedRoomIds.length) return false;

  const resolvedRoomId = resolveApartmentBeds24Ids(apartment).roomId;
  return mappedRoomIds.length > 1 || mappedRoomIds.some((roomId) => roomId !== resolvedRoomId);
}

function buildCalendarApartmentTargets(apartments, units = []) {
  const sourceRows = Array.isArray(apartments) ? apartments.filter((row) => resolveApartmentPropertyId(row)) : [];
  const unitsByApartment = new Map();

  (Array.isArray(units) ? units : []).forEach((unit) => {
    const apartmentId = String(unit?.apartment_id || '').trim();
    const roomId = normalizeExternalId(unit?.beds24_room_id);
    if (!apartmentId || !roomId) return;
    if (!unitsByApartment.has(apartmentId)) unitsByApartment.set(apartmentId, []);
    unitsByApartment.get(apartmentId).push(unit);
  });

  for (const items of unitsByApartment.values()) {
    items.sort(compareUnitLabels);
  }

  const explodedTargetsByApartmentId = new Map();
  const explodedPropertyIds = new Set();

  sourceRows.forEach((apartment) => {
    const apartmentId = String(apartment?.id || '').trim();
    const mappedUnits = unitsByApartment.get(apartmentId) || [];
    if (!shouldExplodeApartmentIntoUnits(apartment, mappedUnits)) return;

    const targets = mappedUnits
      .map((unit) => buildUnitCalendarTarget(apartment, unit))
      .filter(Boolean);

    if (!targets.length) return;

    explodedTargetsByApartmentId.set(apartmentId, targets);
    explodedPropertyIds.add(normalizeExternalId(apartment?.beds24_property_id));
  });

  const result = [];
  sourceRows.forEach((apartment) => {
    const apartmentId = String(apartment?.id || '').trim();
    const propertyId = normalizeExternalId(apartment?.beds24_property_id);
    const explodedTargets = explodedTargetsByApartmentId.get(apartmentId);
    if (explodedTargets?.length) {
      result.push(...explodedTargets);
      return;
    }

    if (apartment?.attivo !== true && explodedPropertyIds.has(propertyId)) {
      return;
    }

    if (apartment?.attivo === true || normalizeExternalId(apartment?.beds24_calendar_room_id)) {
      const ids = resolveApartmentBeds24Ids(apartment);
      result.push({
        ...apartment,
        beds24_room_id: ids.roomId || null,
        beds24_calendar_room_id: apartment?.beds24_calendar_room_id || null,
        __property_display_name: apartment?.nome_appartamento || '',
      });
    }
  });

  return result;
}

exports.handler = async (event) => {
  if (event.httpMethod === 'OPTIONS') {
    return respond(204, '');
  }

  if (event.httpMethod !== 'GET') {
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

  const query = event.queryStringParameters || {};
  const from = query.dateFrom || new Date().toISOString().slice(0, 10);
  const to = query.dateTo || new Date(Date.now() + 60 * 24 * 60 * 60 * 1000).toISOString().slice(0, 10);
  const roomId = String(query.roomId || '').trim();
  const freshInventory = ['1', 'true'].includes(String(query.fresh || '').trim().toLowerCase());
  const sourceLive = String(query.source || '').trim().toLowerCase() === 'live' || freshInventory;
  const inventoryOnly = !sourceLive && ['1', 'true'].includes(String(query.inventoryOnly || '').trim().toLowerCase());
  const diagnostics = createDiagnostics();

  const env = {
    SUPABASE_URL: normalizeSupabaseUrl(
      process.env.SUPABASE_RUNTIME_URL || process.env.SUPABASE_URL,
      'https://tysxeikqbgebpfyblgeb.supabase.co',
    ),
    SUPABASE_SERVICE_KEY: process.env.SUPABASE_SERVICE_KEY || process.env.SUPABASE_SERVICE_ROLE_KEY,
    BEDS24_API_KEY: process.env.BEDS24_API_KEY,
  };

  if (!inventoryOnly && !env.BEDS24_API_KEY) return respond(500, { error: 'BEDS24_API_KEY mancante' });
  if (!env.SUPABASE_SERVICE_KEY) return respond(500, { error: 'SUPABASE_SERVICE_KEY mancante' });

  try {
    const createClient = getSupabaseCreateClient();
    const supabase = createClient(env.SUPABASE_URL, env.SUPABASE_SERVICE_KEY, {
      auth: { autoRefreshToken: false, persistSession: false },
    });
    const scope = await resolvePmsCalendarScope(supabase, user.email || '');
    if (!scope.canViewAny) {
      return respond(403, { error: 'Forbidden: no calendar access configured' });
    }

    const warnings = [];
    const allApartments = await loadApartments(supabase, env, diagnostics, scope);
    const apartments = roomId
      ? allApartments.filter((apartment) => matchesRequestedRoom(apartment, roomId))
      : allApartments;

    if (inventoryOnly) {
      const hideGuests = !scope.isGlobalEditor && user?.app_metadata?.calendar_hide_guests === true;
      const hidePrices = hideGuests || (!scope.isGlobalEditor && user?.app_metadata?.calendar_hide_prices === true);
      const inventory = await loadInventoryDaysFromSupabase(supabase, apartments, from, to, hidePrices, hideGuests);
      return respond(200, {
        bookings: [],
        apartments: apartments.map((apartment) => {
          const ids = resolveApartmentBeds24Ids(apartment);
          return {
            id: apartment.id,
            name: apartment.nome_appartamento,
            beds24_property_id: ids.propertyId,
            beds24_room_id: ids.roomId || null,
            beds24_calendar_room_id: apartment.beds24_calendar_room_id || null,
            beds24_resolved_room_id: ids.roomId,
          };
        }),
        inventoryDays: inventory.inventoryDays,
        warnings: inventory.warnings,
        diagnostics,
        source: 'supabase',
      });
    }

    let bookings = [];
    try {
      bookings = await loadBookings(env, from, to, apartments, roomId, diagnostics);
    } catch (error) {
      console.error('[get-calendar] bookings fatal', {
        dateFrom: from,
        dateTo: to,
        roomId,
        message: error.message,
      });
      warnings.push(summarizeBookingsWarning(error));
    }
    const roomMap = {};
    apartments.forEach((apartment) => {
      const ids = resolveApartmentBeds24Ids(apartment);
      if (ids.propertyId && !roomMap[ids.propertyId]) {
        roomMap[ids.propertyId] = apartment.__property_display_name || apartment.struttura_nome || apartment.nome_appartamento;
      }
      if (ids.roomId) roomMap[ids.roomId] = apartment.nome_appartamento;
    });

    const normalizedBookings = bookings.map((booking) => {
      const propertyKey = String(booking.propertyId || booking.roomId || '');
      const roomKey = String(booking.roomId || '').trim();
      const guestName = [booking.firstName, booking.lastName].filter(Boolean).join(' ')
        || [booking.guestFirstName, booking.guestName].filter(Boolean).join(' ')
        || booking.firstName
        || booking.guestFirstName
        || booking.lastName
        || booking.guestName
        || 'Ospite';

      return {
        id: String(booking.bookId || booking.id || ''),
        roomId: roomKey || propertyKey,
        propertyId: propertyKey,
        unitId: roomKey,
        roomName: roomMap[propertyKey] || `Property ${propertyKey || booking.roomId || 'N/D'}`,
        guestName,
        checkIn: booking.arrival || booking.checkIn || '',
        checkOut: booking.departure || booking.checkOut || '',
        nights: booking.numNights || booking.nights || null,
        channel: booking.referer || booking.channel || '',
        status: booking.status || '',
        price: booking.price || booking.totalPrice || null,
      };
    });

    // Utenti limitati: solo le prenotazioni dei propri alloggi; niente prezzi se app_metadata.calendar_hide_prices.
    // 7/12/2026 (Marco): app_metadata.calendar_hide_guests (es. Leonardo, manutenzione) => solo "occupato/libero":
    // niente nome ospite, canale, notti, prezzi, note o altri dati personali; implica anche hidePrices.
    const hideGuests = !scope.isGlobalEditor && user?.app_metadata?.calendar_hide_guests === true;
    const hidePrices = hideGuests || (!scope.isGlobalEditor && user?.app_metadata?.calendar_hide_prices === true);
    const scopedBookings = filterBookingsForScope(normalizedBookings, apartments, scope);
    // 5/12/2026 (Marco): owner/limited calendars show only confirmed bookings (+ manual blocks); staff keep seeing requests.
    const ownerBookings = hidePrices
      ? scopedBookings
        .filter((booking) => OWNER_VISIBLE_STATUSES.has(String(booking.status || '').trim().toLowerCase()))
        .map((booking) => ({ ...booking, price: null }))
      : scopedBookings;
    const visibleBookings = hideGuests ? ownerBookings.map(redactBookingForHideGuests) : ownerBookings;

    const inventory = await loadInventoryDays(
      env,
      apartments,
      visibleBookings.filter((booking) => !['request', '3', 'inquiry', 'cancelled', '0', 'cancelled_due_to_payment']
        .includes(String(booking.status || '').trim().toLowerCase())),
      from,
      to,
      roomId,
      diagnostics,
      { freshInventory },
    );

    const inventoryDays = hidePrices
      ? (inventory.inventoryDays || []).map((day) => {
        const hidden = { ...day, price: null, priceSource: null };
        return hideGuests ? redactInventoryDayForHideGuests(hidden) : hidden;
      })
      : inventory.inventoryDays;

    return respond(200, {
      bookings: visibleBookings,
      apartments: apartments.map((apartment) => {
        const ids = resolveApartmentBeds24Ids(apartment);
        return {
          id: apartment.id,
          name: apartment.nome_appartamento,
          beds24_property_id: ids.propertyId,
          beds24_room_id: ids.roomId || null,
          beds24_calendar_room_id: apartment.beds24_calendar_room_id || null,
          beds24_resolved_room_id: ids.roomId,
        };
      }),
      inventoryDays,
      warnings: [...warnings, ...inventory.warnings],
      diagnostics,
    });
  } catch (error) {
    return respond(500, { error: error.message });
  }
};

async function loadApartments(supabase, env, diagnostics, scope) {
  return withCache({
    key: `apartments:${env.SUPABASE_URL}:${scope?.canViewAll ? 'all' : (scope?.apartmentIds || []).sort().join(',')}`,
    ttlMs: CACHE_TTL.apartments,
    staleTtlMs: CACHE_STALE_TTL.apartments,
    diagnostics,
    loader: async () => {
      let apartmentsQuery = supabase
        .from('apartments')
        .select('id,nome_appartamento,struttura_nome,attivo,beds24_property_id,beds24_room_id,beds24_calendar_room_id')
        .order('nome_appartamento');

      if (!scope?.canViewAll) {
        const ids = (scope?.apartmentIds || []).filter(Boolean);
        if (!ids.length) return [];
        apartmentsQuery = apartmentsQuery.in('id', ids);
      }

      const { data: apartmentRows, error: apartmentsError } = await apartmentsQuery;
      if (apartmentsError) {
        throw new Error(`Errore lettura apartments: ${apartmentsError.message}`);
      }

      const rows = (apartmentRows || []).filter((row) => resolveApartmentPropertyId(row));
      const apartmentIds = rows.map((row) => String(row?.id || '').trim()).filter(Boolean);
      let unitRows = [];

      if (apartmentIds.length) {
        const { data, error } = await supabase
          .from('apartment_units')
          .select('id,apartment_id,unit_label,room_type_label,beds24_room_id,active')
          .in('apartment_id', apartmentIds)
          .eq('active', true)
          .not('beds24_room_id', 'is', null)
          .order('apartment_id')
          .order('unit_label');

        if (error) {
          throw new Error(`Errore lettura apartment_units: ${error.message}`);
        }
        unitRows = data || [];
      }

      return buildCalendarApartmentTargets(rows, unitRows);
    },
  });
}

async function loadBookings(env, from, to, apartments, requestedBeds24Id, diagnostics) {
  if (requestedBeds24Id && (!Array.isArray(apartments) || !apartments.length)) {
    return [];
  }

  const params = new URLSearchParams({
    arrivalFrom: from,
    arrivalTo: to,
    includeInvoice: 'false',
  });
  const propertyIds = [...new Set((apartments || []).map((apartment) => resolveApartmentPropertyId(apartment)).filter(Boolean))];
  const propertyFilterId = requestedBeds24Id && propertyIds.length === 1 ? propertyIds[0] : null;
  if (propertyFilterId) params.append('propertyId', propertyFilterId);
  const path = `/bookings?${params.toString()}`;

  return withCache({
    key: `bookings:${from}:${to}:${requestedBeds24Id || 'all'}:${propertyFilterId || 'all'}`,
    ttlMs: CACHE_TTL.bookings,
    staleTtlMs: CACHE_STALE_TTL.bookings,
    diagnostics,
    loader: async () => {
      const res = await beds24Fetch(path, env, {}, diagnostics);
      if (!res.ok) {
        const text = await res.text();
        throw createBeds24Error(res.status, `Beds24 error ${res.status}: ${text}`);
      }
      const data = await res.json();
      return data?.data || data || [];
    },
  });
}

async function loadInventoryDaysFromSupabase(supabase, apartments, from, to, hidePrices, hideGuests) {
  const warnings = [];
  const apartmentIds = (apartments || []).map((apartment) => String(apartment?.id || '').trim()).filter(Boolean);
  if (!apartmentIds.length) {
    return { inventoryDays: [], warnings };
  }

  const { data: unitRows, error: unitsError } = await supabase
    .from('apartment_units')
    .select('id,apartment_id,beds24_room_id,active')
    .in('apartment_id', apartmentIds)
    .eq('active', true);

  if (unitsError) {
    throw new Error(`Errore lettura apartment_units: ${unitsError.message}`);
  }

  const apartmentById = new Map((apartments || []).map((apartment) => [String(apartment.id), apartment]));
  const units = (unitRows || []).filter((unit) => apartmentById.has(String(unit.apartment_id)));
  const unitIds = units.map((unit) => unit.id).filter(Boolean);
  if (!unitIds.length) {
    return { inventoryDays: [], warnings };
  }

  const days = [];
  const pageSize = 1000;
  for (let fromIndex = 0; ; fromIndex += pageSize) {
    const { data, error } = await supabase
      .from('calendar_days')
      .select('apartment_unit_id, date, price, min_stay, available, closed')
      .in('apartment_unit_id', unitIds)
      .gte('date', from)
      .lte('date', to)
      .order('date', { ascending: true })
      .range(fromIndex, fromIndex + pageSize - 1);
    if (error) {
      throw new Error(`Errore lettura calendar_days: ${error.message}`);
    }
    days.push(...(data || []));
    if (!Array.isArray(data) || data.length < pageSize) break;
  }

  const unitById = new Map(units.map((unit) => [String(unit.id), unit]));
  const inventoryDays = days.map((day) => {
    const unit = unitById.get(String(day.apartment_unit_id));
    const apartment = unit ? apartmentById.get(String(unit.apartment_id)) : null;
    const ids = resolveApartmentBeds24Ids(apartment || {});
    const roomId = String(unit?.beds24_room_id || ids.roomId || '').trim();
    const mapped = {
      date: day.date,
      propertyId: ids.propertyId,
      roomId,
      apartmentId: apartment?.id || null,
      price: hidePrices ? null : (day.price ?? null),
      priceSource: hidePrices || day.price == null ? null : 'calendar_days',
      minStay: hideGuests ? null : (day.min_stay ?? null),
      closed: day.closed === true,
      available: day.available == null ? null : Boolean(day.available),
      hasBooking: false,
      booking: null,
    };
    return hideGuests ? redactInventoryDayForHideGuests(mapped) : mapped;
  }).filter((day) => day.roomId && day.propertyId);

  return { inventoryDays, warnings };
}

async function loadInventoryDays(env, apartments, bookings, from, to, selectedRoomId, diagnostics, { freshInventory = false } = {}) {
  const warnings = [];
  if (!apartments.length) {
    return { inventoryDays: [], warnings };
  }

  const propertyIds = [...new Set(apartments.map((apartment) => resolveApartmentPropertyId(apartment)).filter(Boolean))];
  let propertyRooms = [];
  try {
    propertyRooms = await loadPropertyRooms(env, propertyIds, diagnostics);
    propertyRooms = filterPropertyRoomsForSelection(propertyRooms, selectedRoomId);
  } catch (error) {
    console.error('[get-calendar] property rooms fatal', {
      propertyIds,
      dateFrom: from,
      dateTo: to,
      message: error.message,
    });
    warnings.push(`Beds24 property rooms non disponibili: ${error.message}`);
    return { inventoryDays: [], warnings };
  }
  const roomIds = propertyRooms.map((item) => item.roomId);
  const missingPropertyIds = findMissingPropertyIds(propertyIds, propertyRooms);
  console.info('[get-calendar] inventory setup', {
    propertyIds,
    roomIds,
    dateFrom: from,
    dateTo: to,
  });

  if (missingPropertyIds.length) {
    warnings.push(`Property Beds24 senza room type risolta: ${missingPropertyIds.join(', ')}`);
  }

  if (!roomIds.length) {
    warnings.push('Inventory Beds24 non disponibile: room type non risolte per le property richieste.');
    return { inventoryDays: [], warnings };
  }

  [...new Map(
    propertyRooms
      .filter((item) => item.roomCount > 1)
      .map((item) => [item.propertyId, item.roomCount])
  ).entries()]
    .forEach(([propertyId, roomCount]) => warnings.push(`Property ${propertyId}: presenti ${roomCount} room type. Le unita senza beds24_room_id non ereditano una room type di fallback: controlla le unita Beds24 dedicate.`));

  const calendarMap = new Map();
  const availabilityMap = new Map();
  const offerPriceMap = new Map();
  const roomIdsByProperty = new Map();
  for (const item of propertyRooms) {
    if (!roomIdsByProperty.has(item.propertyId)) roomIdsByProperty.set(item.propertyId, []);
    roomIdsByProperty.get(item.propertyId).push(item.roomId);
  }
  await loadCalendarOverrides(env, roomIds, from, to, diagnostics, warnings, calendarMap, propertyIds, { freshInventory });
  await loadAvailability(env, roomIds, from, to, diagnostics, warnings, availabilityMap, propertyIds, { freshInventory });

  if (selectedRoomId) {
    try {
      const offerRoomIds = [...new Set(
        propertyRooms
          .filter((item) => String(item.propertyId) === String(selectedRoomId) || String(item.roomId) === String(selectedRoomId))
          .map((item) => item.roomId)
          .filter(Boolean)
      )];
      const offerPrices = await loadOfferPrices(env, offerRoomIds, from, to, diagnostics, { freshInventory });
      offerPrices.forEach((value, key) => offerPriceMap.set(key, value));
      if (offerPriceMap.size) {
        warnings.push('Prezzi calcolati da Beds24 offers per 2 adulti');
      }
    } catch (error) {
      console.error('[get-calendar] inventory offers fatal', {
        roomId: selectedRoomId,
        dateFrom: from,
        dateTo: to,
        message: error.message,
      });
      warnings.push(`Beds24 offers fallita: ${error.message}`);
    }
  }

  const bookingsByPropertyAndDate = new Map();
  const bookingsByRoomAndDate = new Map();
  bookings.forEach((booking) => {
    if (!booking.checkIn || !booking.checkOut) return;
    const propertyKey = normalizeExternalId(booking.propertyId);
    const roomKey = normalizeExternalId(booking.roomId);
    if (!propertyKey && !roomKey) return;
    const start = new Date(`${booking.checkIn}T00:00:00`);
    const end = new Date(`${booking.checkOut}T00:00:00`);
    for (let date = new Date(start); date < end; date.setDate(date.getDate() + 1)) {
      const dateStr = date.toISOString().slice(0, 10);
      if (propertyKey) {
        const propertyDateKey = `${propertyKey}:${dateStr}`;
        if (!bookingsByPropertyAndDate.has(propertyDateKey)) bookingsByPropertyAndDate.set(propertyDateKey, booking);
      }
      if (roomKey) {
        const roomDateKey = `${roomKey}:${dateStr}`;
        if (!bookingsByRoomAndDate.has(roomDateKey)) bookingsByRoomAndDate.set(roomDateKey, booking);
      }
    }
  });

  const inventoryDays = [];
  propertyRooms.forEach((roomInfo) => {
    const propertyId = normalizeExternalId(roomInfo?.propertyId);
    const roomKey = normalizeExternalId(roomInfo?.roomId);
    if (!propertyId || !roomKey) return;
    for (const date of eachDate(from, to)) {
      const calendarEntry = getMapValueOrNull(calendarMap, `${roomKey}:${date}`);
      const availability = getMapValueOrNull(availabilityMap, `${roomKey}:${date}`);
      const offerEntry = getMapValueOrNull(offerPriceMap, `${roomKey}:${date}`);
      const booking = bookingsByRoomAndDate.get(`${roomKey}:${date}`)
        || bookingsByPropertyAndDate.get(`${propertyId}:${date}`)
        || null;
      const derivedClosed = calendarEntry?.closed != null
        ? Boolean(calendarEntry.closed)
        : (availability == null ? null : !availability);

      inventoryDays.push({
        date,
        propertyId,
        roomId: roomKey,
        apartmentId: null,
        price: normalizeNumber(offerEntry?.price ?? calendarEntry?.price),
        priceSource: offerEntry?.price != null ? 'offers' : (calendarEntry?.price != null ? 'calendar' : null),
        minStay: normalizeInteger(calendarEntry?.minStay),
        closed: derivedClosed,
        available: availability == null ? null : Boolean(availability),
        hasBooking: Boolean(booking),
        booking: booking ? {
          id: booking.id,
          guestName: booking.guestName,
          checkIn: booking.checkIn,
          checkOut: booking.checkOut,
        } : null,
      });
    }
  });

  return { inventoryDays, warnings };
}

async function loadOfferPrices(env, roomIds, from, to, diagnostics, { freshInventory = false } = {}) {
  if (!roomIds.length) return new Map();
  const map = new Map();
  const today = new Date().toISOString().slice(0, 10);
  const eligibleDates = eachDate(from, to).filter((date) => date >= today);

  for (const date of eligibleDates) {
    const cachedRows = await withCache({
      key: `offers:${roomIds.slice().sort().join(',')}:${date}:2`,
      ttlMs: CACHE_TTL.offers,
      staleTtlMs: CACHE_STALE_TTL.offers,
      bypassCache: freshInventory,
      diagnostics,
      loader: async () => {
        const departure = addDaysUtc(parseIsoDateUtc(date), 1);
        const departureStr = formatIsoDateUtc(departure);
        const params = new URLSearchParams();
        roomIds.forEach((id) => params.append('roomId', id));
        params.set('arrival', date);
        params.set('departure', departureStr);
        params.set('numAdults', '2');

        const res = await beds24Fetch(`/inventory/offers?${params.toString()}`, env, {}, diagnostics);
        if (!res.ok) {
          const detail = await safeReadErrorBody(res);
          throw createBeds24Error(res.status, `${res.status} ${detail}`.trim());
        }

        const payload = await res.json();
        return payload?.data || payload || [];
      },
    });

    cachedRows.forEach((row) => {
      const roomKey = String(row.roomId || '');
      const price = normalizeNumber(firstDefined(row.price, row.totalPrice, row.roomPrice, row.amount));
      if (roomKey && price !== null) {
        map.set(`${roomKey}:${date}`, {
          price,
          unitsAvailable: normalizeInteger(row.unitsAvailable),
        });
      }
    });
  }

  console.info('[get-calendar] inventory offers response', {
    roomCount: roomIds.length,
    dateFrom: from,
    dateTo: to,
    queriedDays: eligibleDates.length,
    pricedDays: map.size,
  });

  return map;
}

async function loadPropertyRooms(env, propertyIds, diagnostics) {
  if (!propertyIds.length) return [];
  return withCache({
    key: `properties:${propertyIds.slice().sort().join(',')}`,
    ttlMs: CACHE_TTL.properties,
    staleTtlMs: CACHE_STALE_TTL.properties,
    diagnostics,
    loader: async () => {
      const params = new URLSearchParams();
      propertyIds.forEach((id) => params.append('id', id));
      params.set('includeAllRooms', 'true');

      const res = await beds24Fetch(`/properties?${params.toString()}`, env, {}, diagnostics);
      if (!res.ok) {
        const text = await res.text();
        throw createBeds24Error(res.status, `Errore lettura property Beds24: ${res.status} ${text}`);
      }

      const payload = await res.json();
      const properties = payload?.data || payload || [];
      return properties.flatMap((property) => {
        const rooms = Array.isArray(property.roomTypes) ? property.roomTypes : [];
        if (!rooms.length) return [];
        return rooms.map((room) => ({
          propertyId: String(property.id),
          roomId: String(room.id),
          roomCount: rooms.length,
        }));
      }).filter((item) => item.roomId);
    },
  });
}

async function safeReadErrorBody(response) {
  try {
    const text = await response.text();
    if (!text) return '';
    try {
      const parsed = JSON.parse(text);
      return parsed?.error || parsed?.message || text;
    } catch (_error) {
      return text;
    }
  } catch (_error) {
    return '';
  }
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
      for (const date of eachDate(entry.from, entry.to)) {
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

function eachDate(from, to) {
  const dates = [];
  let cursor = parseIsoDateUtc(from);
  const end = parseIsoDateUtc(to);
  while (cursor.getTime() <= end.getTime()) {
    dates.push(formatIsoDateUtc(cursor));
    cursor = addDaysUtc(cursor, 1);
  }
  return dates;
}

function parseIsoDateUtc(value) {
  const [year, month, day] = value.split('-').map((part) => Number(part));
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

function firstDefined(...values) {
  return values.find((value) => value !== undefined && value !== null);
}

function normalizeNumber(value) {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : null;
}

function normalizeInteger(value) {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? Math.round(parsed) : null;
}

let beds24TokenCache = null;

async function beds24Fetch(path, env, options = {}, diagnostics) {
  const request = async (token) => fetch(`${BEDS24_URL}${path}`, {
    ...options,
    headers: {
      accept: 'application/json',
      ...(options.headers || {}),
      token,
    },
  });

  diagnostics.beds24Calls += 1;
  let response = await request(await getBeds24Token(env.BEDS24_API_KEY, false));
  if (response.status === 429) {
    diagnostics.rateLimited = true;
    await sleep(250);
    diagnostics.beds24Calls += 1;
    response = await request(await getBeds24Token(env.BEDS24_API_KEY, false));
  }
  if (response.status !== 401) return response;

  const refreshedToken = await getBeds24Token(env.BEDS24_API_KEY, true);
  if (refreshedToken && refreshedToken !== env.BEDS24_API_KEY) {
    diagnostics.beds24Calls += 1;
    response = await request(refreshedToken);
  }
  return response;
}

async function getBeds24Token(rawKey, forceRefresh) {
  if (!rawKey) return null;
  if (!forceRefresh) {
    if (beds24TokenCache && beds24TokenCache.sourceKey === rawKey && beds24TokenCache.expiresAt > Date.now()) {
      return beds24TokenCache.token;
    }
    return rawKey;
  }

  const res = await fetch(`${BEDS24_URL}/authentication/token`, {
    method: 'GET',
    headers: {
      accept: 'application/json',
      refreshToken: rawKey,
    },
  });

  if (!res.ok) return rawKey;
  const data = await res.json();
  if (!data?.token) return rawKey;

  beds24TokenCache = {
    sourceKey: rawKey,
    token: data.token,
    expiresAt: Date.now() + Math.max(Number(data.expiresIn || 3600) - 60, 60) * 1000,
  };
  return data.token;
}

function respond(statusCode, payload) {
  return {
    statusCode,
    headers: {
      'Content-Type': 'application/json',
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Headers': 'Content-Type, Authorization',
      'Access-Control-Allow-Methods': 'GET, OPTIONS',
    },
    body: typeof payload === 'string' ? payload : JSON.stringify(payload),
  };
}

async function loadCalendarOverrides(env, roomIds, from, to, diagnostics, warnings, calendarMap, propertyIds, { freshInventory = false } = {}) {
  const params = new URLSearchParams();
  roomIds.forEach((id) => params.append('roomId', id));
  params.set('from', from);
  params.set('to', to);
  params.set('includePrices', 'true');
  params.set('includeMinStay', 'true');
  const path = `/inventory/rooms/calendar?${params.toString()}`;

  try {
    const rows = await withCache({
      key: `calendar:${roomIds.slice().sort().join(',')}:${from}:${to}`,
      ttlMs: CACHE_TTL.inventory,
      staleTtlMs: CACHE_STALE_TTL.inventory,
      bypassCache: freshInventory,
      diagnostics,
      loader: async () => {
        const calendarRes = await beds24Fetch(path, env, {}, diagnostics);
        if (!calendarRes.ok) {
          const detail = await safeReadErrorBody(calendarRes);
          throw createBeds24Error(calendarRes.status, `Inventory Beds24 calendar non disponibile (${calendarRes.status}): ${detail}`);
        }
        const payload = await calendarRes.json();
        return payload?.data || payload || [];
      },
    });

    rows.forEach((row) => {
      const roomKey = String(row.roomId || '');
      normalizeCalendarEntries(row.calendar || []).forEach((entry) => {
        calendarMap.set(`${roomKey}:${entry.date}`, entry);
      });
    });
  } catch (error) {
    console.error('[get-calendar] inventory calendar fatal', {
      propertyIds,
      roomIds,
      dateFrom: from,
      dateTo: to,
      message: error.message,
    });
    warnings.push(error.status === 429
      ? 'Beds24 rate limit: mostrati dati cache/fallback'
      : `Inventory Beds24 calendar fallita: ${error.message}`);
  }
}

async function loadAvailability(env, roomIds, from, to, diagnostics, warnings, availabilityMap, propertyIds, { freshInventory = false } = {}) {
  const params = new URLSearchParams();
  roomIds.forEach((id) => params.append('roomId', id));
  params.set('dateFrom', from);
  params.set('dateTo', to);
  const path = `/inventory/rooms/availability?${params.toString()}`;

  try {
    const rows = await withCache({
      key: `availability:${roomIds.slice().sort().join(',')}:${from}:${to}`,
      ttlMs: CACHE_TTL.inventory,
      staleTtlMs: CACHE_STALE_TTL.inventory,
      bypassCache: freshInventory,
      diagnostics,
      loader: async () => {
        const availabilityRes = await beds24Fetch(path, env, {}, diagnostics);
        if (!availabilityRes.ok) {
          const detail = await safeReadErrorBody(availabilityRes);
          throw createBeds24Error(availabilityRes.status, `Beds24 availability non disponibile (${availabilityRes.status}): ${detail}`);
        }
        const payload = await availabilityRes.json();
        return payload?.data || payload || [];
      },
    });

    rows.forEach((row) => {
      const roomKey = String(row.roomId || '');
      Object.entries(row.availability || {}).forEach(([date, available]) => {
        if (date >= from && date <= to) {
          availabilityMap.set(`${roomKey}:${date}`, Boolean(available));
        }
      });
    });
  } catch (error) {
    console.error('[get-calendar] inventory availability fatal', {
      propertyIds,
      roomIds,
      dateFrom: from,
      dateTo: to,
      message: error.message,
    });
    warnings.push(error.status === 429
      ? 'Beds24 rate limit: mostrati dati cache/fallback'
      : `Beds24 availability fallita: ${error.message}`);
  }
}

function withCache({ key, ttlMs, staleTtlMs, diagnostics, loader, bypassCache = false }) {
  const now = Date.now();
  const cached = CACHE.get(key);
  if (!bypassCache && cached && cached.expiresAt > now) {
    diagnostics.cacheHits += 1;
    return Promise.resolve(cached.value);
  }

  diagnostics.cacheMisses += 1;
  return Promise.resolve()
    .then(loader)
    .then((value) => {
      CACHE.set(key, {
        value,
        expiresAt: now + ttlMs,
        staleUntil: now + staleTtlMs,
      });
      return value;
    })
    .catch((error) => {
      if (cached && cached.staleUntil > now && isRateLimitError(error)) {
        diagnostics.cacheHits += 1;
        diagnostics.usedStaleCache = true;
        return cached.value;
      }
      throw error;
    });
}

function createDiagnostics() {
  return {
    beds24Calls: 0,
    cacheHits: 0,
    cacheMisses: 0,
    rateLimited: false,
    usedStaleCache: false,
  };
}

function createBeds24Error(status, message) {
  const error = new Error(message);
  error.status = status;
  return error;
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

function summarizeBookingsWarning(error) {
  if (isRateLimitError(error) || /credit limit exceeded/i.test(String(error?.message || ''))) {
    return "Beds24 rate limit: prenotazioni mostrate dall'ultimo sync riuscito";
  }
  const detail = compactBeds24ErrorDetail(error?.message || '');
  return detail ? `Beds24 prenotazioni non disponibili: ${detail}` : 'Beds24 prenotazioni non disponibili';
}

function isRateLimitError(error) {
  return Number(error?.status) === 429 || String(error?.message || '').includes('429');
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

module.exports.__test__ = {
  buildCalendarApartmentTargets,
  filterPropertyRoomsForSelection,
  getMapValueOrNull,
  normalizeExternalId,
  resolveApartmentPropertyId,
  matchesRequestedRoom,
  findMissingPropertyIds,
  normalizeCalendarEntries,
  loadInventoryDaysFromSupabase,
};
