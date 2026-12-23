const crypto = require('crypto');

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Headers': 'Content-Type, Authorization, x-internal-key',
  'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
  'Content-Type': 'application/json; charset=utf-8',
  'Cache-Control': 'no-store',
};

function header(headers, name) {
  const wanted = String(name || '').toLowerCase();
  const source = headers || {};
  const match = Object.keys(source).find((key) => String(key).toLowerCase() === wanted);
  return match ? String(source[match] || '') : '';
}

function json(statusCode, payload) {
  return {
    statusCode,
    headers: CORS,
    body: statusCode === 204 ? '' : JSON.stringify(payload),
  };
}

function readJson(event) {
  if (!event?.body) return {};
  const raw = event.isBase64Encoded
    ? Buffer.from(event.body, 'base64').toString('utf8')
    : String(event.body);
  return JSON.parse(raw || '{}');
}

function rawBody(event) {
  if (!event?.body) return '';
  return event.isBase64Encoded
    ? Buffer.from(event.body, 'base64').toString('utf8')
    : String(event.body);
}

function safeEqual(left, right) {
  const a = Buffer.from(String(left || ''));
  const b = Buffer.from(String(right || ''));
  if (!a.length || a.length !== b.length) return false;
  return crypto.timingSafeEqual(a, b);
}

function internalAuthorized(event) {
  const configured = [
    process.env.INTERNAL_API_KEY,
    process.env.INTERNAL_KEY,
  ].map((value) => String(value || '').trim()).filter(Boolean);
  if (!configured.length) return false;
  const headerKey = header(event?.headers, 'x-internal-key').trim();
  const bearer = header(event?.headers, 'authorization').replace(/^Bearer\s+/i, '').trim();
  return configured.some((secret) => safeEqual(headerKey, secret) || safeEqual(bearer, secret));
}

function isPlatformSchedule(event) {
  if (!event?.httpMethod) return true;
  const eventName = header(event.headers, 'x-nf-event') || header(event.headers, 'x-netlify-event');
  if (['schedule', 'scheduled'].includes(eventName.toLowerCase())) return true;
  const userAgent = header(event.headers, 'user-agent').toLowerCase();
  return userAgent.includes('netlify clockwork') || userAgent.includes('netlify-clockwork');
}

function autosendEnabled() {
  return ['1', 'true', 'yes', 'on'].includes(
    String(process.env.UPSELL_AUTOSEND_ENABLED || '').trim().toLowerCase(),
  );
}

function resolvePortalBaseUrl(event) {
  const configured = String(
    process.env.PUBLIC_PORTAL_BASE_URL
    || process.env.SITE_URL_PORTALE
    || process.env.URL
    || process.env.DEPLOY_PRIME_URL
    || '',
  ).trim();
  if (configured) return configured.replace(/\/+$/, '');
  const host = header(event?.headers, 'host').trim();
  if (!host) return '';
  const proto = header(event?.headers, 'x-forwarded-proto').trim() || 'https';
  return `${proto}://${host}`.replace(/\/+$/, '');
}

function bookingLinksAllowed() {
  return ['1', 'true', 'yes', 'on'].includes(
    String(process.env.UPSELL_BOOKING_LINKS_ENABLED || '').trim().toLowerCase(),
  );
}

function excludedBookingIds() {
  const raw = String(process.env.UPSELL_EXCLUDED_BOOKING_IDS || '').trim();
  if (!raw) return new Set();
  return new Set(
    raw
      .split(/[\s,;]+/)
      .map((item) => item.trim())
      .filter(Boolean),
  );
}

function readBoolean(value) {
  return ['1', 'true', 'yes', 'on'].includes(String(value || '').trim().toLowerCase());
}

module.exports = {
  CORS,
  autosendEnabled,
  bookingLinksAllowed,
  excludedBookingIds,
  header,
  internalAuthorized,
  isPlatformSchedule,
  json,
  rawBody,
  readBoolean,
  readJson,
  resolvePortalBaseUrl,
};
