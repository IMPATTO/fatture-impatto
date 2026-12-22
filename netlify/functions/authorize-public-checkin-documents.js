'use strict';
const { randomUUID } = require('crypto');
const { createClient } = require('@supabase/supabase-js');
const { resolveActiveApartmentReference } = require('./_public-checkin-key-rotation');
const { authorizeDocumentPayment } = require('./submit-public-checkin');
const { deriveDocumentAuthorizationSecret, issueDocumentAuthorization, normalizeDocumentAuthorizationBinding,
  validateDocumentAuthorizationBinding, paymentRequiredResponse } = require('./_public-checkin-document-authorization');

const headers = { 'Content-Type': 'application/json', 'Cache-Control': 'private, no-store',
  'Netlify-CDN-Cache-Control': 'no-store', 'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Headers': 'Content-Type, X-Checkin-Request-Id', 'Access-Control-Allow-Methods': 'POST, OPTIONS' };
const reply = (statusCode, body) => ({statusCode, headers, body: JSON.stringify(body)});

function createHandler({ env = process.env, clientFactory = createClient, resolveApartment = resolveActiveApartmentReference,
  verifyPayment = authorizeDocumentPayment, logFailure = record => console.warn(JSON.stringify(record)) } = {}) {
  return async event => {
    if (event.httpMethod === 'OPTIONS') return reply(200, {});
    if (event.httpMethod !== 'POST') return reply(405, {error: 'Metodo non consentito'});
    const suppliedId = event.headers?.['x-checkin-request-id'] || event.headers?.['X-Checkin-Request-Id'];
    const requestId = /^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/.test(String(suppliedId||'')) ? suppliedId : randomUUID();
    const reject = (statusCode, body) => {
      // No guest identity, booking ID, payload, session or document bytes.
      try { logFailure({event:'checkin_document_authorization',request_id:requestId,status:statusCode,code:body.code||'invalid_request'}); } catch {}
      return reply(statusCode, {...body, request_id:requestId});
    };
    const secret = deriveDocumentAuthorizationSecret(env);
    if (!secret || !env.SUPABASE_SERVICE_ROLE_KEY) return reject(503, {error: 'Verifica pagamento temporaneamente non disponibile.'});
    if ((event.body || '').length > 6_000_000) return reject(413, {error: 'Ricevuta troppo grande. Usa una foto o un PDF più piccolo.'});
    let body;
    try { body = JSON.parse(event.isBase64Encoded ? Buffer.from(event.body || '', 'base64').toString() : event.body || '{}'); }
    catch { return reject(400, {error: 'Richiesta non valida'}); }
    const binding = normalizeDocumentAuthorizationBinding(body);
    const missing = validateDocumentAuthorizationBinding(binding);
    if (missing.length) return reject(400, {error: 'Completa i dati del soggiorno prima di continuare.',
      fields: missing.map(field => ({field, message: 'Dato del soggiorno obbligatorio o non valido'}))});
    try {
      const supabase = clientFactory(env.SUPABASE_URL || 'https://tysxeikqbgebpfyblgeb.supabase.co', env.SUPABASE_SERVICE_ROLE_KEY,
        {auth: {persistSession: false, autoRefreshToken: false}});
      const resolved = await resolveApartment(supabase, String(body.apartment_ref || body.apt || body.apartment_id || '').trim());
      if (resolved.error) return reject(503, {error: 'Verifica appartamento temporaneamente non disponibile.'});
      if (!resolved.apartment) return reject(400, {error: 'Link appartamento non valido o disattivato.'});
      const verified = await verifyPayment(supabase, body, resolved.apartment);
      const meta = {source_channel_hint: verified.sourceChannelHint};
      if (!verified.ok) return reject(402, {...paymentRequiredResponse(), code: verified.code || 'payment_required', fields: verified.fields,
        requirements: verified.requirements, meta, tax_quote: verified.taxQuote});
      const grant = issueDocumentAuthorization(verified.payload, verified.evidence, secret);
      if (!grant.ok) return reject(503, {error: 'Autorizzazione documenti temporaneamente non disponibile.'});
      return reply(200, {ok: true, document_authorization_token: grant.token, expires_at: grant.expiresAt,
        requirements: verified.requirements, meta, tax_quote: verified.taxQuote});
    } catch (error) {
      // Never log receipt bytes, payment credentials, tokens, or guest details.
      return reject([400, 409, 503].includes(Number(error?.statusCode)) ? Number(error.statusCode) : 503,
        {code: error?.code || 'payment_verification_unavailable', error: error?.publicMessage || (Number(error?.statusCode) === 400 ? error.message : 'Verifica pagamento temporaneamente non disponibile. Riprova senza pagare nuovamente.'),
          email_hint: error?.email_hint || undefined,
          requirements: error?.tax_already_paid === true ? { tourist_tax_required: false, documents_authorized: false } : undefined});
    }
  };
}
exports.createHandler = createHandler;
exports.handler = createHandler();
