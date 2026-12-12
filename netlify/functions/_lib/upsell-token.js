const crypto = require('crypto');
const { normalizeOfferType } = require('./upsell-rules');

function upsellTokenSecret() {
  return String(
    process.env.UPSELL_TOKEN_SECRET
    || process.env.APP_SESSION_SECRET
    || process.env.INTERNAL_API_KEY
    || process.env.INTERNAL_KEY
    || '',
  ).trim();
}

function base64UrlEncode(value) {
  return Buffer.from(value)
    .toString('base64')
    .replace(/\+/g, '-')
    .replace(/\//g, '_')
    .replace(/=+$/g, '');
}

function base64UrlDecode(value) {
  const normalized = String(value || '').replace(/-/g, '+').replace(/_/g, '/');
  const padding = normalized.length % 4;
  const padded = normalized + (padding ? '='.repeat(4 - padding) : '');
  return Buffer.from(padded, 'base64').toString('utf8');
}

function signValue(secret, encoded) {
  return crypto
    .createHmac('sha256', secret)
    .update(encoded)
    .digest('base64')
    .replace(/\+/g, '-')
    .replace(/\//g, '_')
    .replace(/=+$/g, '');
}

function signUpsellToken({ bookingId, offerType, secret = upsellTokenSecret() }) {
  const type = normalizeOfferType(offerType);
  const id = String(bookingId || '').trim();
  if (!secret) {
    throw Object.assign(new Error('UPSELL_TOKEN_SECRET non configurato'), { statusCode: 500 });
  }
  if (!id || !type) {
    throw Object.assign(new Error('Token upsell non valido'), { statusCode: 400 });
  }
  const encoded = base64UrlEncode(JSON.stringify({ v: 1, b: id, t: type }));
  return `${encoded}.${signValue(secret, encoded)}`;
}

function verifyUpsellToken(token, secret = upsellTokenSecret()) {
  if (!secret) return null;
  const [encoded, signature] = String(token || '').trim().split('.');
  if (!encoded || !signature || String(token).split('.').length !== 2) return null;

  const expected = signValue(secret, encoded);
  const actualBuffer = Buffer.from(signature);
  const expectedBuffer = Buffer.from(expected);
  if (actualBuffer.length !== expectedBuffer.length) return null;
  if (!crypto.timingSafeEqual(actualBuffer, expectedBuffer)) return null;

  let payload;
  try {
    payload = JSON.parse(base64UrlDecode(encoded));
  } catch (_error) {
    return null;
  }

  const bookingId = String(payload?.b || '').trim();
  const offerType = normalizeOfferType(payload?.t);
  if (payload?.v !== 1 || !bookingId || !offerType) return null;
  return { bookingId, offerType };
}

module.exports = {
  signUpsellToken,
  upsellTokenSecret,
  verifyUpsellToken,
};
