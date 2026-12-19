const GLOBAL_PMS_EDITOR_EMAILS = new Set([
  'fatturazione@illupoaffitta.com',
  'contabilita@illupoaffitta.com',
  'info@marcovenzon.com',
  'veronica.dieta@gmail.com',
  'cerulliserena@gmail.com',
]);

const GLOBAL_PMS_VIEWER_EMAILS = new Set([
  'jessica.appartamenticaldari@gmail.com',
]);

function normalizeEmail(value) {
  return String(value || '').trim().toLowerCase();
}

function normalizeId(value) {
  return String(value || '').trim();
}

function isMissingRelationError(error) {
  const code = String(error?.code || '');
  const message = String(error?.message || error?.details || '').toLowerCase();
  return code === '42P01'
    || code === 'PGRST205'
    || message.includes('pms_calendar_global_roles')
    || message.includes('does not exist')
    || message.includes('schema cache');
}

async function loadGlobalRoleFromDb(supabase, email) {
  if (!supabase || !email) {
    return { tableAvailable: false, role: null };
  }

  const { data, error } = await supabase
    .from('pms_calendar_global_roles')
    .select('role')
    .eq('login_email', email)
    .maybeSingle();

  if (error) {
    if (isMissingRelationError(error)) {
      return { tableAvailable: false, role: null };
    }
    throw new Error(`pms_calendar_global_roles lookup failed: ${error.message}`);
  }

  return {
    tableAvailable: true,
    role: data?.role ? String(data.role).trim() : null,
  };
}

async function resolveGlobalRole(supabase, email) {
  const normalizedEmail = normalizeEmail(email);
  const fallbackEditor = GLOBAL_PMS_EDITOR_EMAILS.has(normalizedEmail);
  const fallbackViewer = GLOBAL_PMS_VIEWER_EMAILS.has(normalizedEmail);

  try {
    const dbRole = await loadGlobalRoleFromDb(supabase, normalizedEmail);
    if (dbRole.tableAvailable) {
      return {
        isGlobalEditor: dbRole.role === 'global_editor',
        isGlobalViewer: dbRole.role === 'global_viewer',
        source: 'database',
      };
    }
  } catch (error) {
    if (!isMissingRelationError(error)) {
      console.warn('[pms-calendar-access] global roles lookup failed, using fallback', error.message);
    }
  }

  return {
    isGlobalEditor: fallbackEditor,
    isGlobalViewer: fallbackViewer,
    source: 'fallback',
  };
}

async function resolvePmsCalendarScope(supabase, email) {
  const normalizedEmail = normalizeEmail(email);
  const globalRole = await resolveGlobalRole(supabase, normalizedEmail);
  const isGlobalEditor = globalRole.isGlobalEditor;
  const isGlobalViewer = globalRole.isGlobalViewer;
  const canViewAll = isGlobalEditor || isGlobalViewer;

  const result = {
    email: normalizedEmail,
    isGlobalEditor,
    isGlobalViewer,
    canViewAll,
    apartmentIds: [],
    editableApartmentIds: [],
    canViewAny: canViewAll,
    canEditAny: isGlobalEditor,
    globalRoleSource: globalRole.source,
  };

  if (!supabase || !normalizedEmail) {
    return result;
  }

  const { data, error } = await supabase
    .from('pms_calendar_access')
    .select('apartment_id, can_edit')
    .eq('login_email', normalizedEmail);

  if (error) {
    throw new Error(`pms_calendar_access lookup failed: ${error.message}`);
  }

  const apartmentIds = new Set();
  const editableApartmentIds = new Set();
  for (const row of data || []) {
    const apartmentId = normalizeId(row?.apartment_id);
    if (!apartmentId) continue;
    apartmentIds.add(apartmentId);
    if (row?.can_edit === true) {
      editableApartmentIds.add(apartmentId);
    }
  }

  result.apartmentIds = [...apartmentIds];
  result.editableApartmentIds = [...editableApartmentIds];
  result.canViewAny = result.canViewAny || result.apartmentIds.length > 0;
  result.canEditAny = result.canEditAny || result.editableApartmentIds.length > 0;

  return result;
}

function canViewApartment(scope, apartmentId) {
  const normalizedId = normalizeId(apartmentId);
  if (!normalizedId) return false;
  if (scope?.canViewAll) return true;
  return Array.isArray(scope?.apartmentIds) && scope.apartmentIds.includes(normalizedId);
}

function canEditApartment(scope, apartmentId) {
  const normalizedId = normalizeId(apartmentId);
  if (!normalizedId) return false;
  if (scope?.isGlobalEditor) return true;
  return Array.isArray(scope?.editableApartmentIds) && scope.editableApartmentIds.includes(normalizedId);
}

module.exports = {
  GLOBAL_PMS_EDITOR_EMAILS,
  GLOBAL_PMS_VIEWER_EMAILS,
  normalizeEmail,
  normalizeId,
  resolveGlobalRole,
  resolvePmsCalendarScope,
  canViewApartment,
  canEditApartment,
};
