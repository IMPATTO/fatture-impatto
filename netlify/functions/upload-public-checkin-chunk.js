const { createClient } = require('@supabase/supabase-js');
const { derivePublicCheckinUploadBatchSecret, verifyPublicCheckinUploadBatchToken } = require('./_public-checkin-upload-batch-token');
const { deriveDocumentAuthorizationSecret, verifyDocumentAuthorization, paymentRequiredResponse } = require('./_public-checkin-document-authorization');
const CHUNK_BYTES = 1024 * 1024;
const MAX_BYTES = 20_000_000;
const headers = { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' };
const reply = (statusCode, body) => ({ statusCode, headers, body: JSON.stringify(body) });
exports.handler = createHandler();
function createHandler({ clientFactory = createClient, env = process.env } = {}) {
  return async event => {
    if (event.httpMethod !== 'POST') return reply(405, { error: 'Metodo non consentito' });
    if (!env.SUPABASE_SERVICE_ROLE_KEY) return reply(503, { error: 'Caricamento temporaneamente non disponibile' });
    if (!event.body || event.body.length > 1600000) return reply(413, { error: 'Parte documento troppo grande' });
    let body, claims;
    try {
      body = JSON.parse(event.isBase64Encoded ? Buffer.from(event.body, 'base64').toString() : event.body);
      if (typeof body.batch_token !== 'string' || body.batch_token.length > 100000) throw Error();
      claims = JSON.parse(Buffer.from(body.batch_token.split('.')[0], 'base64url').toString());
    } catch { return reply(400, { error: 'Richiesta documento non valida' }); }
    const secret = derivePublicCheckinUploadBatchSecret(env.PUBLIC_CHECKIN_UPLOAD_BATCH_SECRET, env.SUPABASE_SERVICE_ROLE_KEY);
    const verified = verifyPublicCheckinUploadBatchToken(body.batch_token, claims, claims?.documents, secret);
    if (!verified.ok) return reply(403, { error: 'Sessione documenti scaduta o non valida. Premi nuovamente Invia.' });
    const doc = verified.claims.documents.find(entry => entry.client_id === body.client_id);
    const bucket = env.PUBLIC_CHECKIN_DOCUMENTS_BUCKET || 'checkin-documents';
    if (!doc || doc.storage_bucket !== bucket || !doc.storage_path.startsWith('public-checkin/') || doc.storage_path.includes('..') || !Number.isInteger(doc.size_bytes) || doc.size_bytes < 1 || doc.size_bytes > MAX_BYTES) return reply(400, { error: 'Documento non autorizzato' });
    if (doc.guest_scope === 'tourist_tax') return reply(410, {ok: false, code: 'CARD_PAYMENT_REQUIRED', error: 'La tassa di soggiorno si paga solo con carta. Le ricevute di bonifico non sono accettate.'});
    const authorization = verifyDocumentAuthorization(verified.claims.document_authorization_token, verified.claims, deriveDocumentAuthorizationSecret(env));
    if (!authorization.ok) return reply(402, paymentRequiredResponse(authorization.reason));
    const count = Math.ceil(doc.size_bytes / CHUNK_BYTES);
    const parts = Array.from({ length: count }, (_, i) => doc.storage_path + '.parts/' + i);
    const store = clientFactory(env.SUPABASE_URL || 'https://tysxeikqbgebpfyblgeb.supabase.co', env.SUPABASE_SERVICE_ROLE_KEY, { auth: { persistSession: false, autoRefreshToken: false } }).storage.from(bucket);
    try {
      if (body.action === 'chunk') {
        const i = body.chunk_index;
        if (!Number.isInteger(i) || i < 0 || i >= count || typeof body.data !== 'string' || !/^[A-Za-z0-9+/]*={0,2}$/.test(body.data)) return reply(400, { error: 'Parte documento non valida' });
        const bytes = Buffer.from(body.data, 'base64');
        if (bytes.length !== Math.min(CHUNK_BYTES, doc.size_bytes - i * CHUNK_BYTES)) return reply(400, { error: 'Dimensione documento non corretta' });
        const result = await store.upload(parts[i], bytes, { upsert: true, contentType: doc.mime_type });
        if (result.error) throw result.error;
        return reply(200, { ok: true, chunk_index: i });
      }
      if (body.action !== 'complete') return reply(400, { error: 'Operazione non valida' });
      // Makes a repeated completion safe even after the temporary parts have been removed.
      const existing = await store.download(doc.storage_path);
      if (!existing.error && existing.data.size === doc.size_bytes) {
        await store.remove(parts);
        return reply(200, { ok: true, complete: true });
      }
      const buffers = await Promise.all(parts.map(async (path, i) => {
        const result = await store.download(path);
        if (result.error) throw Error('missing_chunk');
        const bytes = Buffer.from(await result.data.arrayBuffer());
        if (bytes.length !== Math.min(CHUNK_BYTES, doc.size_bytes - i * CHUNK_BYTES)) throw Error('invalid_chunk');
        return bytes;
      }));
      const saved = await store.upload(doc.storage_path, Buffer.concat(buffers), { upsert: false, contentType: doc.mime_type });
      if (saved.error) throw saved.error;
      const removed = await store.remove(parts);
      if (removed.error) console.error('[checkin-chunk] temporary cleanup failed');
      return reply(200, { ok: true, complete: true });
    } catch {
      return reply(503, { error: 'Caricamento documento non completato. Riprova senza chiudere il modulo.' });
    }
  };
}
exports.createHandler = createHandler;
