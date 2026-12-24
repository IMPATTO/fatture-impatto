const rotationEntries = require('../../reports/security/2026-05-10-public-checkin-key-rotation.json');

const legacyToCurrentKeyMap = new Map(
  (Array.isArray(rotationEntries) ? rotationEntries : [])
    .map((entry) => {
      const legacyKey = normalizeCheckinKey(entry?.old_public_checkin_key);
      const currentKey = String(entry?.new_public_checkin_key || '').trim();
      if (!legacyKey || !currentKey) return null;
      return [legacyKey, currentKey];
    })
    .filter(Boolean)
);
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

function normalizeCheckinKey(value) {
  return String(value || '').trim().toLowerCase();
}

function resolvePublicCheckinKeyAlias(value) {
  const rawValue = String(value || '').trim();
  if (!rawValue) return '';
  const normalized = normalizeCheckinKey(rawValue);
  return legacyToCurrentKeyMap.get(normalized) || rawValue;
}

function buildPublicCheckinKeyCandidates(value) {
  const rawValue = String(value || '').trim();
  if (!rawValue) return [];
  const aliasValue = resolvePublicCheckinKeyAlias(rawValue);
  return [...new Set([rawValue, aliasValue].filter(Boolean))];
}

async function resolveActiveApartmentReference(
  supabase,
  rawReference,
  selectColumns = 'id, attivo, public_checkin_key'
) {
  const reference = String(rawReference || '').trim();
  if (!reference) return { apartment: null, error: null };

  if (UUID_RE.test(reference)) {
    const { data, error } = await supabase
      .from('apartments')
      .select(selectColumns)
      .eq('id', reference)
      .eq('attivo', true)
      .maybeSingle();

    return { apartment: data || null, error: error || null };
  }

  const candidates = buildPublicCheckinKeyCandidates(reference);
  for (const candidate of candidates) {
    const { data, error } = await supabase
      .from('apartments')
      .select(selectColumns)
      .eq('public_checkin_key', candidate)
      .eq('attivo', true)
      .maybeSingle();

    if (error) {
      return { apartment: null, error };
    }
    if (data?.id) {
      return { apartment: data, error: null };
    }
  }

  return { apartment: null, error: null };
}

module.exports = {
  buildPublicCheckinKeyCandidates,
  legacyToCurrentKeyMap,
  normalizeCheckinKey,
  resolveActiveApartmentReference,
  resolvePublicCheckinKeyAlias,
};
