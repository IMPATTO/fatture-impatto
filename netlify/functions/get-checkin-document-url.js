const { createClient } = require('@supabase/supabase-js');
const { getAuthContextFromHeaders, isInternalAllowedEmail } = require('./_lib/shared-auth');

const DEFAULT_SUPABASE_URL = 'https://tysxeikqbgebpfyblgeb.supabase.co';
const SUPABASE_URL = process.env.SUPABASE_URL || DEFAULT_SUPABASE_URL;
const SUPABASE_SERVICE_ROLE_KEY = process.env.SUPABASE_SERVICE_ROLE_KEY;
const CHECKIN_DOCUMENTS_BUCKET = process.env.PUBLIC_CHECKIN_DOCUMENTS_BUCKET || 'checkin-documents';
const SIGNED_URL_TTL_SECONDS = 60 * 10;

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Headers': 'Content-Type, Authorization',
  'Access-Control-Allow-Methods': 'POST, OPTIONS',
  'Content-Type': 'application/json',
};

exports.handler = async (event) => {
  if (event.httpMethod === 'OPTIONS') {
    return { statusCode: 200, headers: CORS, body: '' };
  }

  if (event.httpMethod !== 'POST') {
    return respond(405, { error: 'Method not allowed' });
  }

  const auth = await getAuthContextFromHeaders(event.headers || {});
  if (!canViewCheckinDocuments(auth)) {
    return respond(401, { error: 'Unauthorized' });
  }

  let body;
  try {
    body = JSON.parse(event.body || '{}');
  } catch (_error) {
    return respond(400, { error: 'Invalid JSON body' });
  }

  const request = normalizeDocumentAccessRequest(body, CHECKIN_DOCUMENTS_BUCKET);
  if (request.error) {
    return respond(400, { error: request.error });
  }

  if (!SUPABASE_URL || !SUPABASE_SERVICE_ROLE_KEY) {
    return respond(500, { error: 'Configurazione Supabase mancante' });
  }

  try {
    const supabase = createClient(SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY, {
      auth: { autoRefreshToken: false, persistSession: false },
    });
    const { data: rows, error: lookupError } = await supabase
      .from('ospiti_check_in')
      .select('id, documenti_caricati')
      .contains('documenti_caricati', [{ storage_path: request.storagePath }])
      .limit(5);

    if (lookupError) throw lookupError;

    const stored = findStoredCheckinDocument(rows, request.storagePath, CHECKIN_DOCUMENTS_BUCKET);
    if (!stored) {
      return respond(404, { error: 'Documento non trovato' });
    }
    if (stored.error) {
      return respond(400, { error: stored.error });
    }

    const { data, error } = await supabase.storage
      .from(CHECKIN_DOCUMENTS_BUCKET)
      .createSignedUrl(request.storagePath, SIGNED_URL_TTL_SECONDS, request.download && request.fileName
        ? { download: request.fileName }
        : undefined);

    if (error) throw error;
    if (!data?.signedUrl) {
      return respond(404, { error: 'Documento non trovato' });
    }

    return respond(200, {
      signed_url: data.signedUrl,
      expires_in: SIGNED_URL_TTL_SECONDS,
    });
  } catch (error) {
    console.error('[get-checkin-document-url] error:', error);
    return respond(500, { error: 'Impossibile aprire il documento' });
  }
};

function canViewCheckinDocuments(auth) {
  return Boolean(auth && auth.kind === 'supabase' && isInternalAllowedEmail(auth.email));
}

function normalizeDocumentAccessRequest(body, allowedBucket) {
  const storagePath = String(body?.storage_path || '').trim();
  const requestedBucket = String(body?.storage_bucket || allowedBucket).trim() || allowedBucket;
  const fileName = String(body?.file_name || '').trim().slice(0, 180);
  const download = body?.download === true;

  if (!isSafeCheckinStoragePath(storagePath)) {
    return { error: 'storage_path non valido' };
  }
  if (requestedBucket !== allowedBucket) {
    return { error: 'storage_bucket non valido' };
  }

  return {
    storagePath,
    storageBucket: allowedBucket,
    fileName,
    download,
  };
}

function isSafeCheckinStoragePath(storagePath) {
  const value = String(storagePath || '').trim();
  if (!value || value.length > 512) return false;
  if (value.includes('..') || value.includes('\\') || value.includes('\0')) return false;
  if (/%2e|%2f|%5c/i.test(value)) return false;
  return /^public-checkin\/[A-Za-z0-9][A-Za-z0-9._/-]*$/.test(value);
}

function findStoredCheckinDocument(rows, storagePath, allowedBucket) {
  for (const row of Array.isArray(rows) ? rows : []) {
    const documents = Array.isArray(row?.documenti_caricati) ? row.documenti_caricati : [];
    const match = documents.find((entry) => String(entry?.storage_path || '').trim() === storagePath);
    if (!match) continue;
    const bucket = String(match.storage_bucket || allowedBucket).trim() || allowedBucket;
    if (bucket !== allowedBucket) {
      return { error: 'storage_bucket non valido' };
    }
    return { recordId: row.id, document: match };
  }
  return null;
}

function respond(statusCode, payload) {
  return {
    statusCode,
    headers: CORS,
    body: JSON.stringify(payload),
  };
}

module.exports.__test__ = {
  canViewCheckinDocuments,
  findStoredCheckinDocument,
  isSafeCheckinStoragePath,
  normalizeDocumentAccessRequest,
};
