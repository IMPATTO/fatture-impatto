function normalizeBeds24Id(value) {
  const normalized = String(value || '').trim();
  return normalized || null;
}

function resolveApartmentPropertyId(apartment) {
  return normalizeBeds24Id(apartment?.beds24_property_id)
    || normalizeBeds24Id(apartment?.beds24_room_id)
    || normalizeBeds24Id(apartment?.beds24_calendar_room_id);
}

function resolveApartmentRoomId(apartment) {
  return normalizeBeds24Id(apartment?.beds24_calendar_room_id)
    || normalizeBeds24Id(apartment?.beds24_room_id);
}

function resolveApartmentBeds24Ids(apartment) {
  const propertyId = resolveApartmentPropertyId(apartment);
  const roomId = resolveApartmentRoomId(apartment);
  const legacyRoomId = normalizeBeds24Id(apartment?.beds24_room_id);
  const calendarRoomId = normalizeBeds24Id(apartment?.beds24_calendar_room_id);

  return {
    propertyId,
    roomId,
    legacyRoomId,
    calendarRoomId,
  };
}

function apartmentMatchesBeds24Id(apartment, requestedId) {
  const normalizedRequestedId = normalizeBeds24Id(requestedId);
  if (!normalizedRequestedId) return true;

  const ids = resolveApartmentBeds24Ids(apartment);
  return [
    ids.propertyId,
    ids.roomId,
    ids.legacyRoomId,
    ids.calendarRoomId,
  ].includes(normalizedRequestedId);
}

module.exports = {
  normalizeBeds24Id,
  resolveApartmentPropertyId,
  resolveApartmentRoomId,
  resolveApartmentBeds24Ids,
  apartmentMatchesBeds24Id,
};
