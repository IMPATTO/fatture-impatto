'use strict';
const crypto = require('crypto');

const DOCUMENT_AUTHORIZATION_TTL_MS = 30 * 60 * 1000;
const PURPOSE = 'public-checkin-documents';
const text = value => String(value ?? '').trim().replace(/\s+/g, ' ');
const normalized = value => text(value).normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase();

function normalizeDocumentAuthorizationBinding(payload = {}) {
  return {
    apartment_id: text(payload.apartment_id),
    apartment_ref: text(payload.apartment_ref || payload.apt || payload.apartment_id).toLowerCase(),
    nome: normalized(payload.nome), cognome: normalized(payload.cognome),
    email: text(payload.email).toLowerCase(), telefono: text(payload.telefono).replace(/\D/g, ''),
    data_checkin: text(payload.data_checkin), data_checkout: text(payload.data_checkout),
    numero_persone: Number(payload.numero_persone),
  };
}

function validateDocumentAuthorizationBinding(binding) {
  const errors = ['apartment_ref', 'nome', 'cognome', 'email', 'telefono', 'data_checkin', 'data_checkout']
    .filter(key => !binding[key]);
  if (!/^\S+@\S+\.\S+$/.test(binding.email)) errors.push('email');
  if (!/^\d{4}-\d{2}-\d{2}$/.test(binding.data_checkin) || !Number.isFinite(Date.parse(binding.data_checkin))) errors.push('data_checkin');
  if (!/^\d{4}-\d{2}-\d{2}$/.test(binding.data_checkout) || !Number.isFinite(Date.parse(binding.data_checkout)) || binding.data_checkout <= binding.data_checkin) errors.push('data_checkout');
  if (!Number.isInteger(binding.numero_persone) || binding.numero_persone < 1 || binding.numero_persone > 1000) errors.push('numero_persone');
  return [...new Set(errors)];
}

function deriveDocumentAuthorizationSecret(env = process.env) {
  const explicit = text(env.PUBLIC_CHECKIN_DOCUMENT_AUTHORIZATION_SECRET);
  if (explicit) return explicit;
  const seed = text(env.SUPABASE_SERVICE_ROLE_KEY);
  return seed ? crypto.createHmac('sha256', seed).update(PURPOSE + ':v1').digest('hex') : '';
}

function issueDocumentAuthorization(payload, evidence, secret, { nowMs = Date.now(), ttlMs = DOCUMENT_AUTHORIZATION_TTL_MS } = {}) {
  const binding = normalizeDocumentAuthorizationBinding(payload);
  if (!secret || !binding.apartment_id || validateDocumentAuthorizationBinding(binding).length
      || !['stripe', 'existing_payment', 'platform_collected', 'municipal_zero'].includes(evidence?.kind)) return { ok: false, reason: 'invalid_authorization' };
  const claims = { v: 1, purpose: PURPOSE, ...binding, evidence, nonce: crypto.randomUUID(),
    iat: Math.floor(nowMs / 1000), exp: Math.floor((nowMs + Math.min(ttlMs, DOCUMENT_AUTHORIZATION_TTL_MS)) / 1000) };
  const encoded = Buffer.from(JSON.stringify(claims)).toString('base64url');
  const signature = crypto.createHmac('sha256', secret).update(encoded).digest('base64url');
  return { ok: true, token: encoded + '.' + signature, claims, expiresAt: new Date(claims.exp * 1000).toISOString() };
}

function verifyDocumentAuthorization(token, payload, secret, { nowMs = Date.now() } = {}) {
  if (!secret || typeof token !== 'string' || !token || token.length > 24000) return { ok: false, reason: 'missing_authorization' };
  const parts = token.split('.');
  if (parts.length !== 2 || !parts.every(part => /^[A-Za-z0-9_-]+$/.test(part))) return { ok: false, reason: 'invalid_authorization' };
  const expected = crypto.createHmac('sha256', secret).update(parts[0]).digest('base64url');
  if (parts[1].length !== expected.length || !crypto.timingSafeEqual(Buffer.from(parts[1]), Buffer.from(expected))) return { ok: false, reason: 'invalid_signature' };
  let claims;
  try { claims = JSON.parse(Buffer.from(parts[0], 'base64url').toString()); } catch { return { ok: false, reason: 'invalid_authorization' }; }
  const seconds = Math.floor(nowMs / 1000);
  if (claims?.v !== 1 || claims.purpose !== PURPOSE || !claims.apartment_id
      || !['stripe', 'existing_payment', 'platform_collected', 'municipal_zero'].includes(claims.evidence?.kind)
      || validateDocumentAuthorizationBinding(claims).length || !Number.isFinite(claims.exp)
      || !Number.isFinite(claims.iat) || claims.iat > seconds + 30 || claims.exp <= seconds
      || claims.exp - claims.iat > DOCUMENT_AUTHORIZATION_TTL_MS / 1000) return { ok: false, reason: 'expired_or_invalid_authorization' };
  if (payload) {
    const binding = normalizeDocumentAuthorizationBinding(payload);
    const mismatched = Object.keys(binding).find(key => key === 'apartment_id' && !binding[key] ? false : binding[key] !== claims[key]);
    if (mismatched) return { ok: false, reason: 'authorization_binding_mismatch', field: mismatched };
  }
  return { ok: true, claims };
}

function paymentRequiredResponse(reason) {
  return { ok: false, code: 'payment_required', error: 'Verifica prima il pagamento della tassa di soggiorno, poi carica i documenti.',
    detail: reason || 'missing_authorization', requirements: { tourist_tax_required: true, documents_authorized: false } };
}

module.exports = { DOCUMENT_AUTHORIZATION_TTL_MS, deriveDocumentAuthorizationSecret, issueDocumentAuthorization,
  normalizeDocumentAuthorizationBinding, validateDocumentAuthorizationBinding, verifyDocumentAuthorization, paymentRequiredResponse };
