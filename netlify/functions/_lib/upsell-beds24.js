const { buildBeds24WriteLockError } = require('./beds24-write-guards');
const {
  appendUniqueLine,
  beds24FlagText,
  beds24PaidNote,
  beds24TimePatch,
  flagAlreadyApplied,
  invoiceAlreadyHasUpsell,
  timeAlreadyApplied,
} = require('./upsell-rules');

const BEDS24_URL = 'https://api.beds24.com/v2';
let beds24TokenCache = null;

function beds24RefreshToken() {
  return String(process.env.BEDS24_REFRESH_TOKEN || process.env.BEDS24_API_KEY || '').trim();
}

async function readBody(response) {
  const text = await response.text();
  if (!text) return {};
  try {
    return JSON.parse(text);
  } catch (_error) {
    return { raw: text.slice(0, 800) };
  }
}

async function getBeds24AccessToken(force = false) {
  if (!force && beds24TokenCache && beds24TokenCache.expiresAt > Date.now() + 15000) {
    return beds24TokenCache.token;
  }
  const refreshToken = beds24RefreshToken();
  if (!refreshToken) {
    throw Object.assign(new Error('BEDS24_API_KEY mancante'), { statusCode: 500 });
  }
  const response = await fetch(`${BEDS24_URL}/authentication/token`, {
    method: 'GET',
    headers: {
      Accept: 'application/json',
      refreshToken,
    },
  });
  const payload = await readBody(response);
  if (!response.ok) {
    throw Object.assign(new Error(`Autenticazione Beds24 fallita (${response.status})`), { statusCode: 502 });
  }
  const token = String(payload?.token || payload?.data?.token || '').trim();
  if (!token) throw Object.assign(new Error('Token Beds24 mancante'), { statusCode: 502 });
  const expiresInSeconds = Number(payload?.expiresIn || payload?.data?.expiresIn || 3600);
  beds24TokenCache = {
    token,
    expiresAt: Date.now() + Math.max(60, expiresInSeconds - 60) * 1000,
  };
  return token;
}

async function beds24Fetch(path, options = {}, allowRetry = true) {
  const token = await getBeds24AccessToken(false);
  const response = await fetch(`${BEDS24_URL}${path}`, {
    ...options,
    headers: {
      Accept: 'application/json',
      token,
      ...(options.body ? { 'Content-Type': 'application/json' } : {}),
      ...(options.headers || {}),
    },
  });
  if (response.status === 401 && allowRetry) {
    await getBeds24AccessToken(true);
    return beds24Fetch(path, options, false);
  }
  const payload = await readBody(response);
  return { response, payload };
}

function extractList(payload) {
  if (Array.isArray(payload)) return payload;
  if (Array.isArray(payload?.data)) return payload.data;
  return [];
}

function beds24Id(value) {
  const text = String(value || '').trim();
  if (!/^\d+$/.test(text)) return text;
  const asNumber = Number(text);
  return Number.isSafeInteger(asNumber) ? asNumber : text;
}

async function fetchBooking(bookingId) {
  const id = encodeURIComponent(String(bookingId || '').trim());
  const { response, payload } = await beds24Fetch(`/bookings?id=${id}&includeInvoiceItems=true`);
  if (!response.ok) {
    throw Object.assign(new Error(`Lettura prenotazione Beds24 fallita (${response.status})`), { statusCode: 502 });
  }
  return extractList(payload)[0] || null;
}

function toApiPath(path) {
  const value = String(path || '').trim();
  if (!value) return '';
  if (value.startsWith(BEDS24_URL)) return value.slice(BEDS24_URL.length) || '/';
  if (value.startsWith('http')) {
    const url = new URL(value);
    const pathname = url.pathname.replace(/^\/v2(?=\/)/, '');
    return `${pathname}${url.search}`;
  }
  return value.startsWith('/') ? value : `/${value}`;
}

async function fetchBookingsPage(path) {
  const { response, payload } = await beds24Fetch(toApiPath(path));
  if (!response.ok) {
    throw Object.assign(new Error(`Lettura prenotazioni Beds24 fallita (${response.status})`), { statusCode: 502 });
  }
  return {
    rows: extractList(payload),
    next: String(payload?.pages?.nextPageLink || '').trim(),
  };
}

async function fetchBookingsInWindow({ arrivalFrom, arrivalTo, departureFrom, departureTo }) {
  const params = new URLSearchParams();
  if (arrivalFrom) params.set('arrivalFrom', arrivalFrom);
  if (arrivalTo) params.set('arrivalTo', arrivalTo);
  if (departureFrom) params.set('departureFrom', departureFrom);
  if (departureTo) params.set('departureTo', departureTo);
  const rows = [];
  let path = `/bookings?${params.toString()}`;
  for (let page = 0; page < 10 && path; page += 1) {
    const result = await fetchBookingsPage(path);
    rows.push(...result.rows);
    path = result.next || '';
  }
  return rows;
}

async function fetchProperties() {
  const rows = [];
  let path = '/properties?includeAllRooms=true';
  for (let page = 0; page < 10 && path; page += 1) {
    const { response, payload } = await beds24Fetch(toApiPath(path));
    if (!response.ok) {
      throw Object.assign(new Error(`Lettura proprietà Beds24 fallita (${response.status})`), { statusCode: 502 });
    }
    rows.push(...extractList(payload));
    path = String(payload?.pages?.nextPageLink || '').trim();
  }
  return indexProperties(rows);
}

function indexProperties(list) {
  const properties = new Map();
  const rooms = new Map();
  (list || []).forEach((property) => {
    const propertyId = String(property?.id || '').trim();
    if (propertyId) properties.set(propertyId, String(property?.name || '').trim());
    const roomList = property?.roomTypes || property?.rooms || [];
    roomList.forEach((room) => {
      const roomId = String(room?.id || '').trim();
      if (roomId) rooms.set(roomId, String(room?.name || room?.roomName || '').trim());
    });
  });
  return { properties, rooms };
}

function postSucceeded(response, payload) {
  if (!response.ok) return false;
  const row = Array.isArray(payload) ? payload[0] : payload;
  if (!row || typeof row !== 'object') return response.ok;
  if (row.success === false) return false;
  return true;
}

function stringifyBeds24ErrorItem(item) {
  if (item == null) return '';
  if (typeof item === 'string') return item.trim();
  if (typeof item === 'object') {
    const message = item.message || item.error || item.msg || item.description;
    if (message) return String(message).trim();
    try {
      return JSON.stringify(item);
    } catch (_error) {
      return String(item);
    }
  }
  return String(item).trim();
}

function formatBeds24DeliveryError(delivery) {
  const payload = delivery?.payload;
  const row = Array.isArray(payload) ? payload[0] : payload;
  const collected = [];
  const pushErrors = (value) => {
    if (Array.isArray(value)) {
      value.forEach((item) => {
        const text = stringifyBeds24ErrorItem(item);
        if (text) collected.push(text);
      });
      return;
    }
    const text = stringifyBeds24ErrorItem(value);
    if (text) collected.push(text);
  };

  pushErrors(row?.errors);
  if (!collected.length) pushErrors(payload?.errors);
  if (!collected.length && row?.error) collected.push(stringifyBeds24ErrorItem(row.error));
  if (!collected.length && payload?.error) collected.push(stringifyBeds24ErrorItem(payload.error));
  if (!collected.length && row?.message) collected.push(String(row.message).trim());
  if (!collected.length && payload?.raw) collected.push(String(payload.raw).trim());

  const detail = collected.filter(Boolean).join('; ').slice(0, 800);
  const status = delivery?.status;
  if (detail) return status ? `HTTP ${status}: ${detail}` : detail;
  return status ? `HTTP ${status}` : 'Beds24 delivery failed';
}

async function postBooking(body) {
  return beds24Fetch('/bookings', {
    method: 'POST',
    body: JSON.stringify([body]),
  });
}

async function sendBookingMessage(bookingId, message) {
  const { response, payload } = await beds24Fetch('/bookings/messages', {
    method: 'POST',
    body: JSON.stringify([{
      bookingId: beds24Id(bookingId),
      message: String(message || ''),
    }]),
  });
  return {
    ok: postSucceeded(response, payload),
    status: response.status,
    payload,
  };
}

function errorText(payload) {
  return JSON.stringify(payload || {}).slice(0, 800);
}

function paidUpsellAttempts(booking, offerType) {
  const flagText = beds24FlagText(offerType);
  const note = beds24PaidNote(offerType);
  const timePatch = beds24TimePatch(offerType);
  const id = beds24Id(booking?.id);
  return [
    {
      name: 'flag_time_note',
      body: {
        id,
        flagColor: 'ff0000',
        flagText,
        ...timePatch,
        notes: appendUniqueLine(booking?.notes, note),
      },
    },
    {
      name: 'flag_time',
      body: {
        id,
        flagColor: 'ff0000',
        flagText,
        ...timePatch,
      },
    },
    {
      name: 'flag_only',
      body: {
        id,
        flagColor: 'ff0000',
        flagText,
      },
    },
  ];
}

function paidUpsellInvoiceBody(booking, offerType) {
  return {
    id: beds24Id(booking?.id),
    invoiceItems: [{
      type: 'charge',
      description: beds24FlagText(offerType),
      qty: 1,
      amount: 25,
      vatRate: 0,
    }],
  };
}

async function applyPaidUpsell({ booking, offerType }) {
  const propertyId = String(booking?.propertyId || '').trim();
  const lock = buildBeds24WriteLockError(propertyId);
  if (lock) {
    return {
      status: 'skipped_locked',
      detail: { lock_code: lock.lock_code, property_id: lock.property_id },
    };
  }

  const fresh = booking?.invoiceItems || booking?.notes || booking?.flagText
    ? booking
    : await fetchBooking(booking?.id);
  const current = fresh || booking || {};
  const subject = { id: current.id || booking?.id, notes: current.notes };
  const flagDone = flagAlreadyApplied(current, offerType);
  const timeDone = timeAlreadyApplied(current, offerType);

  let flagStatus = flagDone && timeDone ? 'applied' : 'failed';
  let flagDetail = null;
  if (!(flagDone && timeDone)) {
    const attempts = paidUpsellAttempts(subject, offerType);

    for (const attempt of attempts) {
      const { response, payload } = await postBooking(attempt.body);
      flagDetail = { attempt: attempt.name, status: response.status, body: errorText(payload) };
      if (postSucceeded(response, payload)) {
        flagStatus = attempt.name === 'flag_only' ? 'partial' : 'applied';
        break;
      }
    }
  }

  let invoiceStatus = 'skipped';
  if (flagStatus === 'applied' || flagStatus === 'partial') {
    if (invoiceAlreadyHasUpsell(current.invoiceItems, offerType)) {
      invoiceStatus = 'present';
    } else {
      const { response, payload } = await postBooking(paidUpsellInvoiceBody(subject, offerType));
      invoiceStatus = postSucceeded(response, payload) ? 'added' : 'failed';
      if (invoiceStatus === 'failed' && flagStatus === 'applied') flagStatus = 'partial';
      flagDetail = {
        ...(flagDetail || {}),
        invoice: { status: response.status, body: errorText(payload) },
      };
    }
  }

  return {
    status: flagStatus === 'failed' ? 'failed' : flagStatus,
    detail: { ...(flagDetail || {}), invoice_status: invoiceStatus },
  };
}

module.exports = {
  applyPaidUpsell,
  beds24RefreshToken,
  fetchBooking,
  fetchBookingsInWindow,
  fetchProperties,
  formatBeds24DeliveryError,
  indexProperties,
  paidUpsellAttempts,
  paidUpsellInvoiceBody,
  postSucceeded,
  sendBookingMessage,
};
