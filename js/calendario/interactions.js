import {
  compareCity,
  getBookingFinancials,
  countVisibleBookingsForApartment,
  getAvailableCities,
  getKekkoUnitPresentation,
  getUnitSelectionLabel,
  getPrimaryBookingNote,
  isLocalOnlyBooking,
  getVisibleBookings,
  initializeFilterDefaults,
  loadMonthData,
  loadStaticData,
  mergeLocalCalendarDayChange,
  isBlockingBooking,
  invalidateMonthCache,
} from './data.js?v=20261219a';
import { ELS, PMS_EDITOR_EMAILS, PMS_VIEWER_EMAILS, S, SIDEBAR_STORAGE_KEY } from './state.js?v=20261219a';
import {
  nightsBetween,
  startOfMonth,
  toMonthInputValue,
} from './utils.js?v=20261219a';
import {
  applyLocale,
  getLocaleTag,
  initLocale,
  resolveUserLocale,
} from './i18n.js?v=20261219a';

const RENDER = {
  renderAll: null,
  renderFilters: null,
  renderStaticShell: null,
  renderSyncMeta: null,
  closeDrawer: null,
  openOrphanModal: null,
  closeOrphanModal: null,
};

const REQUEST_TIMEOUT_MS = 35000;
const CALENDAR_USERNAME_EMAIL_DOMAIN = 'calendar-login.impatto.example';
const BUILD_VERSION_CHECK_MIN_INTERVAL_MS = 45000;
const OUTDATED_BUILD_MESSAGE = 'Questa pagina del calendario e rimasta indietro. Aggiorna la pagina prima di salvare modifiche.';

function setBookingFieldSyncState(field, disabled, title = '') {
  if (!field) return;
  field.disabled = Boolean(disabled);
  field.title = disabled ? title : '';
}

function extractBuildVersionToken(value = '') {
  const text = String(value || '');
  const match = text.match(/\/(?:js\/calendario\.js|css\/calendario\.css)\?v=([^"'&\s>]+)/i);
  return match?.[1] ? String(match[1]).trim() : '';
}

function readCurrentBuildVersion() {
  const scriptSrc = [...document.querySelectorAll('script[src]')]
    .map((element) => element.getAttribute('src') || '')
    .find((value) => value.includes('/js/calendario.js'));
  if (scriptSrc) {
    const scriptVersion = extractBuildVersionToken(scriptSrc);
    if (scriptVersion) return scriptVersion;
  }

  const stylesheetHref = document.querySelector('link[href*="/css/calendario.css"]')?.getAttribute('href') || '';
  return extractBuildVersionToken(stylesheetHref);
}

function formatOutdatedBuildMessage() {
  const current = String(S.buildVersion || '').trim();
  const latest = String(S.latestAvailableBuildVersion || '').trim();
  if (current && latest && current !== latest) {
    return `${OUTDATED_BUILD_MESSAGE}\nVersione aperta: ${current}. Versione live: ${latest}.`;
  }
  return OUTDATED_BUILD_MESSAGE;
}

function hasOutdatedBuildWarning() {
  return Boolean(String(S.versionWarning || '').trim());
}

async function checkForUpdatedBuild({ force = false } = {}) {
  if (typeof window === 'undefined' || typeof document === 'undefined') return;
  if (!S.buildVersion) return;
  if (S.buildVersionCheckInFlight) return;

  const now = Date.now();
  if (!force && S.buildVersionLastCheckedAt && (now - S.buildVersionLastCheckedAt) < BUILD_VERSION_CHECK_MIN_INTERVAL_MS) {
    return;
  }

  S.buildVersionLastCheckedAt = now;
  S.buildVersionCheckInFlight = true;

  try {
    const url = new URL(window.location.href);
    url.searchParams.set('__build_check', String(now));
    const response = await fetch(url.toString(), {
      cache: 'no-store',
      headers: {
        'Cache-Control': 'no-store',
      },
    });
    if (!response.ok) return;

    const html = await response.text();
    const latestVersion = extractBuildVersionToken(html);
    if (!latestVersion) return;

    S.latestAvailableBuildVersion = latestVersion;
    const nextWarning = latestVersion !== S.buildVersion ? formatOutdatedBuildMessage() : '';
    if (nextWarning !== S.versionWarning) {
      S.versionWarning = nextWarning;
      RENDER.renderAll?.();
    }
  } catch (error) {
    console.warn('[BUILD-CHECK-FAIL]', error);
  } finally {
    S.buildVersionCheckInFlight = false;
  }
}

function initializeBuildVersionWatcher() {
  S.buildVersion = readCurrentBuildVersion();
  S.latestAvailableBuildVersion = S.buildVersion;
  S.versionWarning = '';
  S.buildVersionLastCheckedAt = 0;
  S.buildVersionCheckInFlight = false;

  if (!S.buildVersion) return;

  const triggerBuildCheck = () => {
    void checkForUpdatedBuild();
  };

  document.addEventListener('visibilitychange', () => {
    if (document.visibilityState === 'visible') triggerBuildCheck();
  });
  window.addEventListener('focus', triggerBuildCheck, { passive: true });
  window.addEventListener('pageshow', (event) => {
    if (event.persisted) {
      void checkForUpdatedBuild({ force: true });
    } else {
      triggerBuildCheck();
    }
  }, { passive: true });

  void checkForUpdatedBuild({ force: true });
}

async function fetchJsonWithTimeout(
  url,
  options = {},
  {
    timeoutMs = REQUEST_TIMEOUT_MS,
    timeoutMessage = 'La richiesta ha impiegato troppo tempo. Ricarica la pagina se l\'interfaccia resta bloccata.',
  } = {},
) {
  const controller = typeof AbortController === 'function' ? new AbortController() : null;
  const requestOptions = { ...options };
  let timerId = null;

  if (controller) {
    requestOptions.signal = controller.signal;
    timerId = setTimeout(() => controller.abort(), timeoutMs);
  }

  try {
    const response = await fetch(url, requestOptions);
    const payload = await response.json().catch(() => ({}));
    return { response, payload };
  } catch (error) {
    if (error?.name === 'AbortError') {
      throw new Error(timeoutMessage);
    }
    throw error;
  } finally {
    if (timerId) clearTimeout(timerId);
  }
}

function collectCalendarWarnings(payload = {}) {
  return [payload.warning, payload.local_cache_warning, payload.rm_mirror_warning]
    .map((value) => String(value || '').trim())
    .filter(Boolean)
    .join('\n');
}

function mergeUiWarnings(...values) {
  return values
    .map((value) => String(value || '').trim())
    .filter(Boolean)
    .join('\n');
}

function buildBookingCacheLagWarning(detail = '') {
  const cleanDetail = String(detail || '').trim();
  const prefix = 'Beds24 ha salvato la modifica, ma il calendario non si e ancora riallineato.';
  return cleanDetail ? `${prefix}\n${cleanDetail}` : `${prefix}\nProva "Aggiorna da Beds24" tra pochi secondi.`;
}

function extractBeds24ErrorSummary(value) {
  const queue = Array.isArray(value) ? [...value] : [value];
  const chunks = [];

  while (queue.length) {
    const current = queue.shift();
    if (!current) continue;

    if (typeof current === 'string' || typeof current === 'number') {
      chunks.push(String(current));
      continue;
    }

    if (Array.isArray(current)) {
      queue.unshift(...current);
      continue;
    }

    if (typeof current === 'object') {
      queue.push(current.error, current.message, current.detail, current.code, current.type);
    }
  }

  const message = chunks.join(' | ').trim();
  if (!message) return '';
  if (/credit limit exceeded/i.test(message) || /\b429\b/.test(message)) {
    return 'Beds24 ha raggiunto il limite crediti API (429). Riprova tra qualche minuto.';
  }
  return '';
}

function buildApiErrorMessage(response, payload) {
  const friendlyMessage = extractBeds24ErrorSummary([payload?.error, payload?.detail]);
  if (friendlyMessage) return friendlyMessage;

  const errMsg = payload?.error || `Errore ${response.status}`;
  const details = Array.isArray(payload?.details) ? `: ${payload.details.join(', ')}` : '';
  return errMsg + details;
}

export async function init() {
  cacheElements();
  initLocale();
  await import('./render.js?v=20261219a');
  bindShellEvents();
  initializeBuildVersionWatcher();
  restoreSidebarState();
  handleScrollHeaderToggle();
  await initializeSession();
}

export function registerRenderBindings(bindings) {
  Object.assign(RENDER, bindings);
}

export function cacheElements() {
  [
    'loginOverlay', 'loginForm', 'loginEmail', 'loginPassword', 'loginError', 'loginSubmit',
    'navbarBrand', 'pageKicker', 'pageTitle',
    'app', 'navUser', 'logoutBtn', 'navbarToggle', 'navbarMenu', 'rangeInfo',
    'prevMonthBtn', 'nextMonthBtn', 'monthPickerBtn', 'monthPickerInput',
    'refreshBtn', 'syncPricesBtn', 'exportBtn', 'lastSyncLabel', 'lastSyncBadge', 'sidebarToggle', 'pageBody', 'pageHeader', 'sidebar', 'cityFilters', 'channelFilters',
    'miniHeader', 'miniMonthLabel', 'miniPrevMonth', 'miniNextMonth', 'miniRefreshBtn',
    'statusFilters', 'availabilityFilter', 'timelineHeader', 'timelineBody', 'timelineShell', 'timelineScroll',
    'timelineTopScrollbarUpper', 'timelineTopScrollbarUpperInner',
    'timelineTopScrollbar', 'timelineTopScrollbarInner',
    'mobileList', 'loadingState', 'monthNotice', 'emptyState', 'errorState', 'orphanBanner',
    'bookingDrawer', 'drawerBackdrop', 'drawerCloseBtn', 'drawerCloseBtnFooter',
    'drawerTitle', 'drawerBody', 'orphanModal', 'orphanModalBody', 'orphanModalTitle', 'todayMarker',
    'orphanModalClose', 'orphanModalCloseFooter', 'tooltip',
    'editCellModal', 'editCellTitle', 'editCellClose', 'editCellCancel',
    'editCellSubmit', 'editCellForm', 'editCellApartmentLabel', 'editCellDateLabel',
    'editCellPrice', 'editCellMinStay', 'editCellStatus', 'editCellError',
    'bulkEditBtn', 'bulkModal', 'bulkClose', 'bulkCancel', 'bulkSubmit',
    'bulkApartmentFilter', 'bulkApartmentList', 'bulkApartmentsCount',
    'bulkSelectAll', 'bulkDeselectAll',
    'bulkDateFrom', 'bulkDateTo', 'bulkOnlyWeekends', 'bulkDatesCount',
    'bulkPriceSet', 'bulkPriceDelta', 'bulkPricePercent',
    'bulkMinStayMode', 'bulkMinStayValue',
    'bulkAvailabilityMode',
    'bulkPreview', 'bulkError',
    'dragSelectToolbar', 'dragSelectCount', 'dragSelectEdit', 'dragSelectBooking', 'dragSelectClear',
    'bookingFormModal', 'bookingFormTitle', 'bookingFormClose', 'bookingFormCancel',
    'bookingFormSubmit', 'bookingFormForm',
    'bookingFormApartment', 'bookingFormArrival', 'bookingFormDeparture',
    'bookingFormAdults', 'bookingFormChildren',
    'bookingFormFirstName', 'bookingFormLastName', 'bookingFormEmail', 'bookingFormPhone',
    'bookingFormPrice', 'bookingFormNotes', 'bookingFormStatus', 'bookingFormStatusRow',
    'bookingFormConflict', 'bookingFormConflictList', 'bookingFormError',
    'calendarSearchInput', 'toggleAllCitiesBtn',
  ].forEach((id) => {
    ELS[id] = document.getElementById(id);
  });
}

export function bindShellEvents() {
  ELS.loginForm?.addEventListener('submit', handleLogin);
  ELS.logoutBtn?.addEventListener('click', () => window.sb.auth.signOut());
  ELS.navbarToggle?.addEventListener('click', toggleMenu);
  ELS.sidebarToggle?.addEventListener('click', toggleSidebar);
  ELS.prevMonthBtn?.addEventListener('click', () => shiftMonth(-1));
  ELS.nextMonthBtn?.addEventListener('click', () => shiftMonth(1));
  ELS.miniPrevMonth?.addEventListener('click', () => shiftMonth(-1));
  ELS.miniNextMonth?.addEventListener('click', () => shiftMonth(1));
  ELS.monthPickerBtn?.addEventListener('click', () => ELS.monthPickerInput?.showPicker ? ELS.monthPickerInput.showPicker() : ELS.monthPickerInput.click());
  ELS.monthPickerInput?.addEventListener('change', handleMonthPicker);
  ELS.refreshBtn?.addEventListener('click', refreshFromBeds24);
  ELS.syncPricesBtn?.addEventListener('click', syncPricesWeek);
  ELS.miniRefreshBtn?.addEventListener('click', refreshFromBeds24);
  ELS.exportBtn?.addEventListener('click', exportVisibleCsv);
  ELS.availabilityFilter?.addEventListener('change', () => {
    S.filters.availableNights = Number(ELS.availabilityFilter.value) || 0;
    RENDER.renderAll?.();
  });
  ELS.calendarSearchInput?.addEventListener('input', () => {
    S.filters.searchQuery = String(ELS.calendarSearchInput.value || '').trim();
    RENDER.renderAll?.();
  });
  ELS.toggleAllCitiesBtn?.addEventListener('click', toggleAllCitiesCollapsed);
  window.matchMedia('(max-width: 760px)').addEventListener('change', () => {
    RENDER.renderAll?.();
  });
  ELS.orphanBanner?.addEventListener('click', () => RENDER.openOrphanModal?.());
  ELS.orphanBanner?.addEventListener('keydown', (event) => {
    if (event.key === 'Enter' || event.key === ' ') {
      event.preventDefault();
      RENDER.openOrphanModal?.();
    }
  });
  ELS.monthNotice?.addEventListener('click', (event) => {
    const refreshButton = event.target.closest('[data-app-refresh="page"]');
    if (refreshButton) {
      window.location.reload();
      return;
    }
    const jumpButton = event.target.closest('[data-month-jump="next-bookings"]');
    if (!jumpButton) return;
    void jumpToNextMonthWithBookings();
  });
  ELS.timelineBody?.addEventListener('click', (event) => {
    const jumpButton = event.target.closest('[data-month-jump="apartment"]');
    if (!jumpButton) return;
    const apartmentId = jumpButton.getAttribute('data-apartment-id');
    if (!apartmentId) return;
    void jumpToNextMonthWithBookings({ apartmentId });
  });
  ELS.drawerBackdrop?.addEventListener('click', () => RENDER.closeDrawer?.());
  ELS.drawerCloseBtn?.addEventListener('click', () => RENDER.closeDrawer?.());
  ELS.drawerCloseBtnFooter?.addEventListener('click', () => RENDER.closeDrawer?.());
  ELS.orphanModalClose?.addEventListener('click', () => RENDER.closeOrphanModal?.());
  ELS.orphanModalCloseFooter?.addEventListener('click', () => RENDER.closeOrphanModal?.());
  ELS.orphanModal?.addEventListener('click', (event) => {
    if (event.target === ELS.orphanModal) RENDER.closeOrphanModal?.();
  });
  ELS.editCellClose?.addEventListener('click', closeEditModal);
  ELS.editCellCancel?.addEventListener('click', closeEditModal);
  ELS.editCellForm?.addEventListener('submit', handleEditCellSubmit);
  ELS.editCellModal?.addEventListener('click', (event) => {
    if (event.target === ELS.editCellModal) closeEditModal();
  });
  ELS.bulkEditBtn?.addEventListener('click', openBulkModal);
  ELS.bulkClose?.addEventListener('click', closeBulkModal);
  ELS.bulkCancel?.addEventListener('click', closeBulkModal);
  ELS.bulkSubmit?.addEventListener('click', handleBulkSubmit);
  ELS.bulkModal?.addEventListener('click', (event) => {
    if (event.target === ELS.bulkModal) closeBulkModal();
  });
  ELS.bulkSelectAll?.addEventListener('click', () => bulkToggleAll(true));
  ELS.bulkDeselectAll?.addEventListener('click', () => bulkToggleAll(false));
  ELS.bulkApartmentFilter?.addEventListener('input', updateBulkApartmentList);
  ELS.bulkDateFrom?.addEventListener('change', updateBulkPreview);
  ELS.bulkDateTo?.addEventListener('change', updateBulkPreview);
  ELS.bulkOnlyWeekends?.addEventListener('change', updateBulkPreview);
  document.querySelectorAll('input[name="bulkPriceMode"]').forEach((radio) => {
    radio.addEventListener('change', updateBulkPriceMode);
  });
  ELS.bulkPriceSet?.addEventListener('input', updateBulkPreview);
  ELS.bulkPriceDelta?.addEventListener('input', updateBulkPreview);
  ELS.bulkPricePercent?.addEventListener('input', updateBulkPreview);
  ELS.bulkMinStayMode?.addEventListener('change', updateBulkMinStayMode);
  ELS.bulkMinStayValue?.addEventListener('input', updateBulkPreview);
  ELS.bulkAvailabilityMode?.addEventListener('change', updateBulkPreview);
  document.addEventListener('click', (event) => {
    if (!S.bulk?.open) return;
    if (!ELS.bulkModal) return;
    if (ELS.bulkModal.contains(event.target)) return;
    if (ELS.bulkEditBtn && ELS.bulkEditBtn.contains(event.target)) return;
    if (ELS.dragSelectEdit && ELS.dragSelectEdit.contains(event.target)) return;
    if (ELS.dragSelectBooking && ELS.dragSelectBooking.contains(event.target)) return;
    closeBulkModal();
  });
  ELS.dragSelectEdit?.addEventListener('click', openBulkFromSelection);
  ELS.dragSelectBooking?.addEventListener('click', openBookingFromSelection);
  ELS.dragSelectClear?.addEventListener('click', clearDragSelection);
  ELS.bookingFormClose?.addEventListener('click', closeBookingForm);
  ELS.bookingFormCancel?.addEventListener('click', closeBookingForm);
  ELS.bookingFormForm?.addEventListener('submit', handleBookingFormSubmit);
  ELS.bookingFormModal?.addEventListener('click', (event) => {
    if (event.target === ELS.bookingFormModal) closeBookingForm();
  });
  document.addEventListener('keydown', (event) => {
    if (event.key === 'Escape') {
      RENDER.closeDrawer?.();
      RENDER.closeOrphanModal?.();
      closeEditModal();
      closeBulkModal();
      closeBookingForm();
      closeMenu();
    }
  });
  window.addEventListener('scroll', handleScrollHeaderToggle, { passive: true });
  ELS.timelineScroll?.addEventListener('scroll', handleTimelineScroll, { passive: true });
  ELS.timelineTopScrollbarUpper?.addEventListener('scroll', handleTopTimelineScrollbarScroll, { passive: true });
  ELS.timelineTopScrollbar?.addEventListener('scroll', handleTopTimelineScrollbarScroll, { passive: true });
  window.addEventListener('resize', () => {
    syncStickyTimelineHeader();
    syncTimelineScrollChrome();
  }, { passive: true });
}

const SCROLL_THRESHOLD_SHOW = 200;
const SCROLL_THRESHOLD_HIDE = 80;
let _miniHeaderVisible = false;

export async function initializeSession() {
  const { data: { session } } = await window.sb.auth.getSession();
  applySession(session);

  window.sb.auth.onAuthStateChange((_event, nextSession) => {
    applySession(nextSession);
  });
}

export function applySession(session) {
  const previousEmail = String(S.session?.user?.email || '').trim().toLowerCase();
  S.session = session || null;
  S.authReady = true;
  const email = (session?.user?.email || '').toLowerCase();
  const identityChanged = previousEmail !== email;
  if (identityChanged) {
    resetCalendarDataset();
  }
  if (!session) {
    S.isPmsEditor = false;
    S.hidePrices = false;
    S.hideGuests = false;
    S.calendarAccessMode = 'viewer';
    S.calendarAccessHasRows = false;
    S.lastNightlySync = null;
    applyCalendarCapabilityUi();
    renderSyncBadge();
    clearDragSelection();
    ELS.app.classList.add('hidden');
    ELS.loginOverlay.classList.remove('hidden');
    ELS.loginOverlay.setAttribute('aria-hidden', 'false');
    ELS.navUser.textContent = '—';
    return;
  }

  // Lingua per utente: app_metadata.calendar_locale (es. 'pt-BR' per i proprietari in Brasile); default italiano.
  applyLocale(resolveUserLocale(session.user) || 'it-IT');
  ELS.loginOverlay.classList.add('hidden');
  ELS.loginOverlay.setAttribute('aria-hidden', 'true');
  ELS.app.classList.remove('hidden');
  ELS.navUser.textContent = session.user?.email || 'Operatore';
  RENDER.renderStaticShell?.();
  void initializeCalendarAccess(email);
}

function resetCalendarDataset() {
  S.staticLoaded = false;
  S.calendarAccessibleApartmentIds = new Set();
  S.apartments = [];
  S.apartmentMap = new Map();
  S.units = [];
  S.unitMap = new Map();
  S.unitsByApartment = new Map();
  S.bookings = [];
  S.bookingMap = new Map();
  S.bookingsByApartment = new Map();
  S.bookingsByUnit = new Map();
  S.inventoryDays = [];
  S.inventoryByRoomDate = new Map();
  S.inventoryWarnings = [];
  S.calendarDays = [];
  S.calendarDayByUnitDate = new Map();
  S.orphanRows = [];
  S.orphanCount = 0;
  S.lastSync = null;
  S.selectedBookingId = null;
  S.filters.cities = new Set();
  S.filters.channels = new Set();
  S.filters.statuses = new Set();
  S.filters.availableNights = 0;
  clearDragSelection();
}

async function initializeCalendarAccess(email) {
  const access = await resolveCalendarAccess(email);
  S.isPmsEditor = access.canEdit;
  S.hideGuests = access.hideGuests === true;
  S.hidePrices = access.hidePrices === true || S.hideGuests;
  S.calendarAccessMode = access.mode;
  S.calendarAccessHasRows = access.hasRows;
  S.calendarAccessibleApartmentIds = new Set(access.apartmentIds || []);
  applyCalendarCapabilityUi();
  RENDER.renderStaticShell?.();
  RENDER.renderSyncMeta?.();
  void loadLastSyncStatus();
  void ensureDataLoaded();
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

async function resolveGlobalRoleFromDb(normalizedEmail) {
  const fallback = {
    tableAvailable: false,
    isGlobalEditor: PMS_EDITOR_EMAILS.has(normalizedEmail),
    isGlobalViewer: PMS_VIEWER_EMAILS.has(normalizedEmail),
  };
  if (!normalizedEmail || !window.sb) return fallback;
  try {
    const { data, error } = await window.sb
      .from('pms_calendar_global_roles')
      .select('role')
      .eq('login_email', normalizedEmail)
      .maybeSingle();
    if (error) {
      if (isMissingRelationError(error)) return fallback;
      throw error;
    }
    return {
      tableAvailable: true,
      isGlobalEditor: data?.role === 'global_editor',
      isGlobalViewer: data?.role === 'global_viewer',
    };
  } catch (error) {
    console.warn('[CALENDAR-GLOBAL-ROLES-LOAD-FAIL]', error);
    return fallback;
  }
}

async function resolveCalendarAccess(email) {
  const normalizedEmail = String(email || '').trim().toLowerCase();
  const globalRole = await resolveGlobalRoleFromDb(normalizedEmail);
  const isGlobalEditor = globalRole.isGlobalEditor;
  const isGlobalViewer = globalRole.isGlobalViewer;
  const fallback = {
    mode: isGlobalEditor ? 'global-editor' : isGlobalViewer ? 'global-viewer' : 'viewer',
    canEdit: isGlobalEditor,
    hasRows: false,
    apartmentIds: [],
    hidePrices: false,
    hideGuests: false,
  };

  if (!normalizedEmail || !window.sb) {
    return fallback;
  }

  try {
    const { data, error } = await window.sb
      .from('pms_calendar_access')
      .select('apartment_id, can_edit')
      .eq('login_email', normalizedEmail);

    if (error) throw error;

    const rows = data || [];
    const hasEditableRow = rows.some((row) => row?.can_edit === true);
    // Prezzi nascosti per accessi limitati con app_metadata.calendar_hide_prices (impostabile solo da admin).
    let hidePrices = false;
    let hideGuests = false;
    if (!isGlobalEditor) {
      const { data: sessionData } = await window.sb.auth.getSession();
      hideGuests = sessionData?.session?.user?.app_metadata?.calendar_hide_guests === true;
      hidePrices = hideGuests || sessionData?.session?.user?.app_metadata?.calendar_hide_prices === true;
    }
    return {
      mode: fallback.canEdit
        ? 'global-editor'
        : isGlobalViewer
          ? 'global-viewer'
          : hasEditableRow
            ? 'scoped-editor'
            : 'viewer',
      canEdit: fallback.canEdit || hasEditableRow,
      hasRows: rows.length > 0,
      apartmentIds: rows.map((row) => String(row.apartment_id || '')).filter(Boolean),
      hidePrices,
      hideGuests,
    };
  } catch (error) {
    console.warn('[CALENDAR-ACCESS-LOAD-FAIL]', error);
    return fallback;
  }
}

function toggleAllCitiesCollapsed() {
  const cities = getAvailableCities();
  const allCollapsed = cities.length > 0 && cities.every((city) => S.collapsedCities.has(String(city)));
  if (allCollapsed) {
    S.collapsedCities.clear();
  } else {
    cities.forEach((city) => S.collapsedCities.add(String(city)));
  }
  RENDER.renderAll?.();
}

function applyExternalOwnerChrome(isExternalOwner) {
  if (typeof document === 'undefined' || !document.body) return;
  const workspaceNodes = ['lupoTop', 'lupoSide', 'lupoIntro']
    .map((id) => document.getElementById(id))
    .filter(Boolean);
  document.body.classList.toggle('calendar-external-owner', isExternalOwner);
  workspaceNodes.forEach((node) => {
    node.hidden = isExternalOwner;
    node.style.display = isExternalOwner ? 'none' : '';
  });
  if (workspaceNodes.length) {
    document.body.classList.toggle('lupo-workspace', !isExternalOwner);
  }
}

function applyCalendarCapabilityUi() {
  const canManage = S.isPmsEditor === true;
  const isCalendarOnlyViewer = S.calendarAccessMode !== 'global-editor';
  // Proprietari esterni (accesso con prezzi nascosti): niente barra interna "Il Lupo" (menu staff, Guida per Marcela).
  const isExternalOwner = S.session
    ? (S.hidePrices === true && !canManage)
    : getLocaleTag() === 'pt-BR';
  applyExternalOwnerChrome(isExternalOwner);

  document.querySelectorAll('[data-nav-scope="internal"]').forEach((node) => {
    node.style.display = isCalendarOnlyViewer ? 'none' : '';
  });
  if (ELS.navbarBrand) {
    ELS.navbarBrand.setAttribute('href', isCalendarOnlyViewer ? '/backoffice-calendario.html' : '/backoffice.html');
  }
  if (ELS.bulkEditBtn) {
    ELS.bulkEditBtn.style.display = canManage ? '' : 'none';
  }
  if (ELS.refreshBtn) {
    ELS.refreshBtn.style.display = canManage ? '' : 'none';
  }
  if (ELS.syncPricesBtn) {
    ELS.syncPricesBtn.style.display = canManage ? '' : 'none';
  }
  if (ELS.miniRefreshBtn) {
    ELS.miniRefreshBtn.style.display = canManage ? '' : 'none';
  }
  if (ELS.exportBtn) {
    ELS.exportBtn.style.display = canManage ? '' : 'none';
  }
  if (!canManage && ELS.lastSyncBadge) {
    ELS.lastSyncBadge.classList.add('hidden');
  }
}

export async function handleLogin(event) {
  event.preventDefault();
  setLoginError('');
  ELS.loginSubmit.disabled = true;
  try {
    const email = normalizeCalendarLoginEmail(ELS.loginEmail.value);
    if (!email) {
      throw new Error('Inserisci username o email');
    }
    const { error } = await window.sb.auth.signInWithPassword({
      email,
      password: ELS.loginPassword.value,
    });
    if (error) throw error;
  } catch (error) {
    setLoginError(error.message || 'Accesso non riuscito');
  } finally {
    ELS.loginSubmit.disabled = false;
  }
}

export function setLoginError(message) {
  ELS.loginError.textContent = message || '';
}

function normalizeCalendarLoginEmail(value) {
  const normalized = String(value || '').trim().toLowerCase();
  if (!normalized) return '';
  if (normalized.includes('@')) return normalized;
  if (!/^[a-z0-9._-]+$/i.test(normalized)) {
    throw new Error('Lo username puo contenere solo lettere, numeri, punto, trattino e underscore.');
  }
  return `${normalized}@${CALENDAR_USERNAME_EMAIL_DOMAIN}`;
}

export function toggleMenu() {
  const open = ELS.navbarMenu.classList.toggle('open');
  ELS.navbarToggle.setAttribute('aria-expanded', String(open));
}

export function toggleSidebar() {
  const collapsed = ELS.pageBody.classList.toggle('sidebar-collapsed');
  ELS.sidebarToggle.setAttribute('aria-expanded', String(!collapsed));
  ELS.sidebarToggle.setAttribute(
    'aria-label',
    collapsed ? 'Mostra filtri' : 'Nascondi filtri'
  );
  try {
    localStorage.setItem(SIDEBAR_STORAGE_KEY, collapsed ? '1' : '0');
  } catch (e) {
    // localStorage può fallire in incognito Safari, ignora
  }
}

export function restoreSidebarState() {
  try {
    const stored = localStorage.getItem(SIDEBAR_STORAGE_KEY);
    if (stored === '1') {
      ELS.pageBody?.classList.add('sidebar-collapsed');
      ELS.sidebarToggle?.setAttribute('aria-expanded', 'false');
      ELS.sidebarToggle?.setAttribute('aria-label', 'Mostra filtri');
    }
  } catch (e) {
    // localStorage può fallire in incognito Safari, ignora
  }
}

export function closeMenu() {
  ELS.navbarMenu.classList.remove('open');
  ELS.navbarToggle?.setAttribute('aria-expanded', 'false');
}

export async function ensureDataLoaded({ monthOnly = false, freshInventory = false } = {}) {
  if (!S.session) return;
  setError('');
  setLoading(true);
  try {
    if (!S.staticLoaded || !monthOnly) {
      if (!S.staticLoaded) {
        await loadStaticData();
      }
    }
    if (freshInventory) invalidateMonthCache();
    await loadMonthData({ freshInventory });
    initializeFilterDefaults();
  } catch (error) {
    console.error('calendario load error', error);
    setError(error.message || 'Errore nel caricamento del calendario');
  } finally {
    setLoading(false);
    RENDER.renderAll?.();
    void loadLastSyncStatus();
  }
}

export async function refreshFromBeds24() {
  if (!S.isPmsEditor) return;
  if (S.syncing) return;
  S.syncing = true;
  RENDER.renderSyncMeta?.();
  let syncError = null;
  try {
    const token = S.session?.access_token;
    if (!token) throw new Error('Sessione non valida');

    try {
      const bookingsUrl = '/.netlify/functions/beds24-sync-bookings?dryRun=0&incremental=1';
      const bookingsResponse = await fetch(bookingsUrl, {
        method: 'GET',
        headers: {
          Authorization: `Bearer ${token}`,
        },
      });
      const bookingsPayload = await bookingsResponse.json().catch(() => ({}));
      if (!bookingsResponse.ok) {
        throw new Error(buildApiErrorMessage(bookingsResponse, bookingsPayload));
      }
    } catch (error) {
      syncError = error;
      console.error('calendario refresh sync error', error);
    }

    try {
      await ensureDataLoaded({ monthOnly: true, freshInventory: true });
    } catch (reloadError) {
      const messages = [
        syncError ? `Sync Beds24: ${syncError.message || 'errore sconosciuto'}` : '',
        reloadError?.message || 'Aggiornamento non riuscito',
      ].filter(Boolean);
      throw new Error(messages.join('\n'));
    }

    if (syncError) {
      alert(
        `Calendario locale ricaricato, ma la sync completa con Beds24 non e stata completata.\n\n${syncError.message || 'Errore di sincronizzazione'}`,
      );
    }
  } catch (error) {
    console.error('calendario refresh error', error);
    alert(error.message || 'Aggiornamento non riuscito');
  } finally {
    S.syncing = false;
    RENDER.renderSyncMeta?.();
    void loadLastSyncStatus();
  }
}

async function syncBookingCacheForApartment(apartmentId) {
  const normalizedApartmentId = String(apartmentId || '').trim();
  if (!normalizedApartmentId) {
    return buildBookingCacheLagWarning();
  }

  const token = S.session?.access_token;
  if (!token) {
    return buildBookingCacheLagWarning('Sessione non valida per avviare la sincronizzazione di riallineamento.');
  }

  try {
    const syncUrl = `/.netlify/functions/beds24-sync-bookings?dryRun=0&incremental=1&apartmentId=${encodeURIComponent(normalizedApartmentId)}`;
    const { response, payload } = await fetchJsonWithTimeout(
      syncUrl,
      {
        method: 'GET',
        headers: {
          Authorization: `Bearer ${token}`,
        },
      },
      {
        timeoutMessage: 'La sincronizzazione del calendario ha impiegato troppo tempo. Riprova con "Aggiorna da Beds24".',
      },
    );

    if (!response.ok) {
      throw new Error(buildApiErrorMessage(response, payload));
    }

    return collectCalendarWarnings(payload);
  } catch (error) {
    return buildBookingCacheLagWarning(error.message || 'Prova "Aggiorna da Beds24" tra pochi secondi.');
  }
}

export async function syncPricesWeek() {
  if (!S.isPmsEditor) return;
  if (S.syncingPrices) return;
  S.syncingPrices = true;
  updatePricesSyncBtn();
  try {
    const token = S.session?.access_token;
    if (!token) throw new Error('Sessione non valida');

    const url = '/.netlify/functions/sync-beds24-calendar-background?days=60';
    const response = await fetch(url, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${token}`,
      },
    });

    if (response.status !== 202 && !response.ok) {
      const payload = await response.json().catch(() => ({}));
      throw new Error(payload.error || `Sync prezzi failed: ${response.status}`);
    }

    alert('Sync prezzi avviato in background. Tra 2-3 minuti aggiorna la pagina per vedere i prezzi dei prossimi 60 giorni.');
  } catch (error) {
    console.error('sync prezzi error', error);
    alert(error.message || 'Sync prezzi non riuscito');
  } finally {
    S.syncingPrices = false;
    updatePricesSyncBtn();
    void loadLastSyncStatus();
  }
}

async function loadLastSyncStatus() {
  if (!S.session || !window.sb || !S.isPmsEditor) {
    S.lastNightlySync = null;
    renderSyncBadge();
    return;
  }

  try {
    const legacy = await window.sb
      .from('sync_jobs')
      .select('status, finished_at, error_message')
      .eq('scope', 'cron_calendar_prices')
      .order('finished_at', { ascending: false })
      .limit(2);

    if (legacy.error) {
      throw legacy.error;
    }

    applyLastSyncRows(
      (legacy.data || []).map((row) => ({
        status: row.status,
        finished_at: row.finished_at,
        error_message: row.error_message || '',
      }))
    );
  } catch (error) {
    console.warn('[SYNC-BADGE-LOAD-FAIL]', error);
    S.lastNightlySync = null;
    renderSyncBadge();
  }
}

function applyLastSyncRows(rows) {
  if (!rows.length) {
    S.lastNightlySync = null;
    renderSyncBadge();
    return;
  }

  const last = rows[0];
  const prev = rows[1];
  const finishedAt = last.finished_at ? new Date(last.finished_at) : null;
  const ageHours = finishedAt ? (Date.now() - finishedAt.getTime()) / 3600000 : null;

  S.lastNightlySync = {
    status: last.status,
    finished_at: last.finished_at,
    error_message: last.error_message || '',
    ageHours,
    consecutiveFailures: (last.status === 'failed' && prev?.status === 'failed') ? 2 : (last.status === 'failed' ? 1 : 0),
  };

  renderSyncBadge();
}

function renderSyncBadge() {
  if (!ELS.lastSyncBadge) return;
  if (!S.isPmsEditor) {
    ELS.lastSyncBadge.classList.add('hidden');
    ELS.lastSyncBadge.textContent = '';
    return;
  }

  if (!S.lastNightlySync) {
    ELS.lastSyncBadge.classList.add('hidden');
    ELS.lastSyncBadge.textContent = '';
    return;
  }

  const { status, finished_at, ageHours, consecutiveFailures } = S.lastNightlySync;
  const dateStr = finished_at
    ? new Date(finished_at).toLocaleString(getLocaleTag(), {
      day: '2-digit',
      month: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
    })
    : '—';

  let label = `Sync ${dateStr}`;
  let cls = '';

  if (consecutiveFailures >= 2) {
    label = `Sync FALLITO ${dateStr}`;
    cls = 'error';
  } else if (status === 'failed') {
    label = `Sync fallito ${dateStr}`;
    cls = 'warn';
  } else if (status === 'running') {
    label = 'Sync in corso';
    cls = 'warn';
  } else if (ageHours != null && ageHours > 26) {
    label = `Sync vecchio ${dateStr}`;
    cls = 'warn';
  }

  ELS.lastSyncBadge.textContent = label;
  ELS.lastSyncBadge.className = `last-sync-badge${cls ? ` ${cls}` : ''}`;
}

export function exportVisibleCsv() {
  const rows = getVisibleBookings().map((booking) => {
    const financials = booking.financials || getBookingFinancials(booking);
    return {
      beds24_booking_id: booking.beds24_booking_id,
      apartment: booking.apartment?.displayName || '',
      unit: booking.unit?.unit_label || '',
      citta: booking.apartment?.city || '',
      check_in: booking.check_in,
      check_out: booking.check_out,
      num_notti: nightsBetween(booking.check_in, booking.check_out),
      num_adults: booking.num_adults || 0,
      num_children: booking.num_children || 0,
      status: booking.status,
      channel: booking.channel_normalized || booking.channel || '',
      total_price: booking.total_price ?? '',
      gross_price: financials.gross ?? '',
      platform_commission: financials.commission ?? '',
      net_price: financials.net ?? '',
      financial_view: financials.financialView || '',
      currency: booking.currency || '',
      guest_first_name: booking.guest_first_name || '',
      guest_last_name: booking.guest_last_name || '',
      guest_phone: booking.guest_phone || '',
      notes: getPrimaryBookingNote(booking),
      source_updated_at: booking.source_updated_at || '',
    };
  });

  const headers = ['beds24_booking_id', 'apartment', 'unit', 'citta', 'check_in', 'check_out', 'num_notti', 'num_adults', 'num_children', 'status', 'channel', 'total_price', 'gross_price', 'platform_commission', 'net_price', 'financial_view', 'currency', 'guest_first_name', 'guest_last_name', 'guest_phone', 'notes', 'source_updated_at'];
  const csvLines = [
    headers.join(','),
    ...rows.map((row) => headers.map((key) => csvCell(row[key])).join(',')),
  ];
  const blob = new Blob([`\uFEFF${csvLines.join('\n')}`], { type: 'text/csv;charset=utf-8;' });
  const url = URL.createObjectURL(blob);
  const link = document.createElement('a');
  link.href = url;
  link.download = `calendario-${toMonthInputValue(S.monthDate)}.csv`;
  document.body.appendChild(link);
  link.click();
  link.remove();
  URL.revokeObjectURL(url);
}

export function csvCell(value) {
  const text = String(value ?? '');
  return `"${text.replace(/"/g, '""')}"`;
}

export function shiftMonth(delta) {
  S.monthDate = startOfMonth(new Date(S.monthDate.getFullYear(), S.monthDate.getMonth() + delta, 1));
  ELS.monthPickerInput.value = toMonthInputValue(S.monthDate);
  syncMiniHeaderLabel();
  void ensureDataLoaded({ monthOnly: true });
}

export function handleMonthPicker() {
  const value = ELS.monthPickerInput.value;
  if (!value) return;
  const [year, month] = value.split('-').map(Number);
  S.monthDate = startOfMonth(new Date(year, month - 1, 1));
  syncMiniHeaderLabel();
  void ensureDataLoaded({ monthOnly: true });
}

export async function jumpToNextMonthWithBookings({ apartmentId = null } = {}) {
  if (!S.session || S.findingNextBookingMonth) return;

  const originalMonth = startOfMonth(new Date(S.monthDate));
  S.findingNextBookingMonth = true;
  setLoading(true);
  RENDER.renderAll?.();

  try {
    for (let step = 1; step <= 18; step += 1) {
      S.monthDate = startOfMonth(new Date(originalMonth.getFullYear(), originalMonth.getMonth() + step, 1));
      ELS.monthPickerInput.value = toMonthInputValue(S.monthDate);
      syncMiniHeaderLabel();
      await loadMonthData();
      initializeFilterDefaults();
      const matchesTarget = apartmentId
        ? countVisibleBookingsForApartment(apartmentId) > 0
        : getVisibleBookings().length > 0;
      if (matchesTarget) {
        return;
      }
    }

    S.monthDate = originalMonth;
    ELS.monthPickerInput.value = toMonthInputValue(S.monthDate);
    syncMiniHeaderLabel();
    await loadMonthData();
    initializeFilterDefaults();
    alert('Nessuna prenotazione trovata nei prossimi 18 mesi con i filtri attuali.');
  } catch (error) {
    console.error('jump to next bookings month error', error);
    S.monthDate = originalMonth;
    ELS.monthPickerInput.value = toMonthInputValue(S.monthDate);
    syncMiniHeaderLabel();
    try {
      await loadMonthData();
      initializeFilterDefaults();
    } catch (reloadError) {
      console.error('restore month after jump error', reloadError);
    }
    alert(error.message || 'Ricerca del prossimo mese con prenotazioni non riuscita');
  } finally {
    S.findingNextBookingMonth = false;
    setLoading(false);
    RENDER.renderAll?.();
    void loadLastSyncStatus();
  }
}

export function setLoading(value) {
  S.loading = value;
}

export function setError(message) {
  S.errorMessage = message || '';
}

export function handleRetryClick() {
  void ensureDataLoaded({ monthOnly: true });
}

export function openEditModal({
  apartmentUnitId,
  date,
  currentPrice,
  currentMinStay,
  currentClosed,
  apartmentLabel,
}) {
  if (!S.isPmsEditor) {
    console.warn('[EDIT] User not PMS editor');
    return;
  }

  S.editing.open = true;
  S.editing.apartment_unit_id = apartmentUnitId;
  S.editing.date = date;
  S.editing.initialPrice = currentPrice;
  S.editing.initialMinStay = currentMinStay;
  S.editing.initialClosed = currentClosed;
  S.editing.submitting = false;
  S.editing.error = '';

  if (ELS.editCellApartmentLabel) ELS.editCellApartmentLabel.textContent = apartmentLabel || '—';
  if (ELS.editCellDateLabel) ELS.editCellDateLabel.textContent = date;
  if (ELS.editCellPrice) ELS.editCellPrice.value = '';
  if (ELS.editCellMinStay) ELS.editCellMinStay.value = '';
  if (ELS.editCellStatus) ELS.editCellStatus.value = 'unchanged';
  if (ELS.editCellError) {
    ELS.editCellError.classList.add('hidden');
    ELS.editCellError.textContent = '';
  }
  if (ELS.editCellSubmit) {
    ELS.editCellSubmit.disabled = false;
    ELS.editCellSubmit.textContent = 'Salva modifica';
  }

  ELS.editCellModal?.classList.remove('hidden');
  ELS.editCellModal?.setAttribute('aria-hidden', 'false');

  setTimeout(() => ELS.editCellPrice?.focus(), 50);
}

export function closeEditModal() {
  S.editing.open = false;
  ELS.editCellModal?.classList.add('hidden');
  ELS.editCellModal?.setAttribute('aria-hidden', 'true');
}

export function openBookingFormCreate({ apartmentUnitId, arrival, departure } = {}) {
  if (!S.isPmsEditor) return;

  S.bookingForm = {
    open: true,
    mode: 'create',
    intent: 'create',
    allowApartmentChange: true,
    bookingId: null,
    submitting: false,
    error: '',
    conflictDetails: null,
  };

  populateApartmentDropdown();
  if (ELS.bookingFormApartment) {
    ELS.bookingFormApartment.disabled = false;
    ELS.bookingFormApartment.value = apartmentUnitId || '';
  }
  if (ELS.bookingFormArrival) ELS.bookingFormArrival.value = arrival || '';
  if (ELS.bookingFormDeparture) ELS.bookingFormDeparture.value = departure || '';
  if (ELS.bookingFormAdults) ELS.bookingFormAdults.value = '2';
  if (ELS.bookingFormChildren) ELS.bookingFormChildren.value = '0';
  if (ELS.bookingFormFirstName) ELS.bookingFormFirstName.value = '';
  if (ELS.bookingFormLastName) ELS.bookingFormLastName.value = '';
  if (ELS.bookingFormEmail) ELS.bookingFormEmail.value = '';
  if (ELS.bookingFormPhone) ELS.bookingFormPhone.value = '';
  if (ELS.bookingFormPrice) ELS.bookingFormPrice.value = '';
  if (ELS.bookingFormNotes) ELS.bookingFormNotes.value = '';
  setBookingFieldSyncState(ELS.bookingFormEmail, false);
  setBookingFieldSyncState(ELS.bookingFormPhone, false);
  setBookingFieldSyncState(ELS.bookingFormPrice, false);
  if (ELS.bookingFormStatusRow) ELS.bookingFormStatusRow.classList.remove('hidden');
  if (ELS.bookingFormStatus) ELS.bookingFormStatus.value = 'confirmed';
  if (ELS.bookingFormTitle) ELS.bookingFormTitle.textContent = 'Nuova prenotazione';
  if (ELS.bookingFormSubmit) {
    ELS.bookingFormSubmit.textContent = 'Crea prenotazione';
    ELS.bookingFormSubmit.disabled = false;
  }

  hideBookingErrors();
  ELS.bookingFormModal?.classList.remove('hidden');
  ELS.bookingFormModal?.setAttribute('aria-hidden', 'false');
  setTimeout(() => ELS.bookingFormFirstName?.focus(), 50);
}

export function openBookingFormUpdate(booking, options = {}) {
  if (!S.isPmsEditor || !booking) return;
  const allowApartmentChange = Boolean(options.allowApartmentChange);
  const isKekkoImported = Boolean(booking.isKekkoImported);
  const isLocalOnly = isLocalOnlyBooking(booking);
  const submitLabel = allowApartmentChange ? 'Sposta prenotazione' : 'Salva modifiche';
  const title = allowApartmentChange
    ? (isLocalOnly ? 'Sposta prenotazione interna' : `Sposta prenotazione #${booking.beds24_booking_id}`)
    : (isLocalOnly ? 'Modifica prenotazione interna' : `Modifica prenotazione #${booking.beds24_booking_id}`);
  const readOnlySyncHint = 'Questo campo non si sincronizza per le prenotazioni importate da Kekko.';

  S.bookingForm = {
    open: true,
    mode: 'update',
    intent: allowApartmentChange ? 'move' : 'update',
    allowApartmentChange,
    bookingId: booking.beds24_booking_id,
    submitting: false,
    error: '',
    conflictDetails: null,
  };

  populateApartmentDropdown();
  if (ELS.bookingFormApartment) {
    ELS.bookingFormApartment.value = booking.apartment_unit_id || '';
    ELS.bookingFormApartment.disabled = !allowApartmentChange;
  }
  if (ELS.bookingFormArrival) ELS.bookingFormArrival.value = booking.check_in?.slice(0, 10) || '';
  if (ELS.bookingFormDeparture) ELS.bookingFormDeparture.value = booking.check_out?.slice(0, 10) || '';
  if (ELS.bookingFormAdults) ELS.bookingFormAdults.value = String(booking.num_adults || 2);
  if (ELS.bookingFormChildren) ELS.bookingFormChildren.value = String(booking.num_children || 0);
  if (ELS.bookingFormFirstName) ELS.bookingFormFirstName.value = booking.guest_first_name || '';
  if (ELS.bookingFormLastName) ELS.bookingFormLastName.value = booking.guest_last_name || '';
  if (ELS.bookingFormEmail) ELS.bookingFormEmail.value = booking.guest_email || '';
  if (ELS.bookingFormPhone) ELS.bookingFormPhone.value = booking.guest_phone || '';
  if (ELS.bookingFormPrice) ELS.bookingFormPrice.value = booking.total_price != null ? String(booking.total_price) : '';
  if (ELS.bookingFormNotes) {
    ELS.bookingFormNotes.value = getPrimaryBookingNote(booking);
  }
  setBookingFieldSyncState(ELS.bookingFormEmail, isKekkoImported, readOnlySyncHint);
  setBookingFieldSyncState(ELS.bookingFormPhone, isKekkoImported, readOnlySyncHint);
  setBookingFieldSyncState(ELS.bookingFormPrice, isKekkoImported, readOnlySyncHint);
  if (ELS.bookingFormStatusRow) ELS.bookingFormStatusRow.classList.add('hidden');
  if (ELS.bookingFormTitle) ELS.bookingFormTitle.textContent = title;
  if (ELS.bookingFormSubmit) {
    ELS.bookingFormSubmit.textContent = submitLabel;
    ELS.bookingFormSubmit.disabled = false;
  }

  hideBookingErrors();
  ELS.bookingFormModal?.classList.remove('hidden');
  ELS.bookingFormModal?.setAttribute('aria-hidden', 'false');
  setTimeout(() => {
    if (allowApartmentChange) ELS.bookingFormApartment?.focus();
    else ELS.bookingFormFirstName?.focus();
  }, 50);
}

export function closeBookingForm() {
  S.bookingForm.open = false;
  ELS.bookingFormModal?.classList.add('hidden');
  ELS.bookingFormModal?.setAttribute('aria-hidden', 'true');
}

function populateApartmentDropdown() {
  if (!ELS.bookingFormApartment) return;

  const getVisibleUnitLabel = getUnitSelectionLabel;

  const byCity = new Map();
  for (const apartment of S.apartments) {
    const units = S.unitsByApartment.get(String(apartment.id)) || [];
    for (const unit of units) {
      const city = apartment.city || 'Altre';
      if (!byCity.has(city)) byCity.set(city, []);
      byCity.get(city).push({ apartment, unit });
    }
  }

  const cities = [...byCity.keys()].sort(compareCityNames);
  let html = '<option value="">Seleziona apartment unit…</option>';
  for (const city of cities) {
    html += `<optgroup label="${escapeHtml(city)}">`;
    const items = byCity.get(city).slice().sort((a, b) => {
      const left = `${a.apartment.displayName || ''} ${getVisibleUnitLabel(a.unit, a.apartment)}`;
      const right = `${b.apartment.displayName || ''} ${getVisibleUnitLabel(b.unit, b.apartment)}`;
      return left.localeCompare(right, 'it');
    });
    for (const item of items) {
      const unitLabel = getVisibleUnitLabel(item.unit, item.apartment);
      const localOnlySuffix = String(item.unit?.beds24_room_id || '').trim() ? '' : ' · solo interno';
      const label = `${item.apartment.displayName || '—'}${unitLabel ? ` — ${unitLabel}` : ''}${localOnlySuffix}`;
      html += `<option value="${escapeHtml(item.unit.id)}">${escapeHtml(label)}</option>`;
    }
    html += '</optgroup>';
  }
  ELS.bookingFormApartment.innerHTML = html;
}

function hideBookingErrors() {
  if (ELS.bookingFormConflict) ELS.bookingFormConflict.classList.add('hidden');
  if (ELS.bookingFormConflictList) ELS.bookingFormConflictList.innerHTML = '';
  if (ELS.bookingFormError) {
    ELS.bookingFormError.classList.add('hidden');
    ELS.bookingFormError.textContent = '';
  }
}

function showBookingError(message) {
  if (!ELS.bookingFormError) return;
  ELS.bookingFormError.textContent = message;
  ELS.bookingFormError.classList.remove('hidden');
}

function showBookingConflict(conflicts) {
  if (!ELS.bookingFormConflict || !ELS.bookingFormConflictList) return;
  ELS.bookingFormConflictList.innerHTML = conflicts.map((conflict) => (
    `<li>Booking #${escapeHtml(conflict.beds24_booking_id)}: ${escapeHtml(conflict.arrival)} → ${escapeHtml(conflict.departure)}</li>`
  )).join('');
  ELS.bookingFormConflict.classList.remove('hidden');
}

function applyCalendarDayChangeLocally(change) {
  const key = `${change.apartment_unit_id}:${change.date_from}`;
  const existing = S.calendarDayByUnitDate.get(key) || {};
  const updated = mergeLocalCalendarDayChange(existing, change);
  S.calendarDayByUnitDate.set(key, updated);
  return updated;
}

function reapplyCalendarDayChangesLocally(changes = []) {
  changes.forEach((change) => {
    applyCalendarDayChangeLocally(change);
  });
}

export async function handleEditCellSubmit(event) {
  event.preventDefault();
  if (!S.isPmsEditor || !S.editing.apartment_unit_id || !S.editing.date) return;
  if (S.editing.submitting) return;
  if (hasOutdatedBuildWarning()) {
    showEditError(formatOutdatedBuildMessage());
    return;
  }

  const priceRaw = ELS.editCellPrice?.value?.trim();
  const minStayRaw = ELS.editCellMinStay?.value?.trim();
  const statusRaw = ELS.editCellStatus?.value;

  const change = {
    apartment_unit_id: S.editing.apartment_unit_id,
    date_from: S.editing.date,
    date_to: S.editing.date,
  };

  if (priceRaw !== '' && priceRaw !== undefined) {
    const price = Number(priceRaw);
    if (Number.isFinite(price) && price >= 0) change.price = price;
  }
  if (minStayRaw !== '' && minStayRaw !== undefined) {
    const minStay = Number(minStayRaw);
    if (Number.isFinite(minStay) && minStay >= 1) change.min_stay = minStay;
  }
  if (statusRaw === 'open') change.closed = false;
  else if (statusRaw === 'closed') change.closed = true;

  if (change.price === undefined && change.min_stay === undefined && change.closed === undefined) {
    showEditError('Inserisci almeno un valore da modificare');
    return;
  }

  S.editing.submitting = true;
  if (ELS.editCellSubmit) {
    ELS.editCellSubmit.disabled = true;
    ELS.editCellSubmit.textContent = 'Salvando…';
  }
  if (ELS.editCellError) ELS.editCellError.classList.add('hidden');

  try {
    const token = S.session?.access_token;
    if (!token) throw new Error('Sessione non valida');

    const { response, payload } = await fetchJsonWithTimeout(
      '/.netlify/functions/beds24-push-calendar',
      {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${token}`,
        },
        body: JSON.stringify({ changes: [change] }),
      },
      {
        timeoutMessage: 'Il salvataggio della data ha impiegato troppo tempo. Ricarica la pagina se il calendario resta bloccato.',
      },
    );

    if (!response.ok) {
      throw new Error(buildApiErrorMessage(response, payload));
    }
    if (!payload.success) {
      throw new Error('Salvataggio non riuscito');
    }

    const effectiveChanges = Array.isArray(payload.effective_changes) ? payload.effective_changes : [change];
    reapplyCalendarDayChangesLocally(effectiveChanges);

    await reloadCurrentMonth({ freshInventory: true });
    reapplyCalendarDayChangesLocally(effectiveChanges);
    closeEditModal();
    RENDER.renderAll?.();
    const warningText = collectCalendarWarnings(payload);
    const baseMessage = payload.beds24_updated === false
      ? 'Data aggiornata nel calendario interno.'
      : 'Data aggiornata.';
    if (warningText) alert(`${baseMessage}\n\nAttenzione: ${warningText}`);
    else alert(baseMessage);
  } catch (error) {
    console.error('[EDIT-FAIL]', error);
    showEditError(error.message || 'Errore di rete');
    if (ELS.editCellSubmit) {
      ELS.editCellSubmit.disabled = false;
      ELS.editCellSubmit.textContent = 'Salva modifica';
    }
  } finally {
    S.editing.submitting = false;
  }
}

function showEditError(message) {
  if (!ELS.editCellError) return;
  ELS.editCellError.textContent = message;
  ELS.editCellError.classList.remove('hidden');
}

export async function handleBookingFormSubmit(event) {
  event.preventDefault();
  if (S.bookingForm.submitting) return;

  hideBookingErrors();
  if (hasOutdatedBuildWarning()) {
    showBookingError(formatOutdatedBuildMessage());
    return;
  }

  const apartmentUnitId = ELS.bookingFormApartment?.value || '';
  const arrival = ELS.bookingFormArrival?.value || '';
  const departure = ELS.bookingFormDeparture?.value || '';
  const numAdult = Number(ELS.bookingFormAdults?.value) || 0;
  const numChild = Number(ELS.bookingFormChildren?.value) || 0;
  const firstName = (ELS.bookingFormFirstName?.value || '').trim();
  const lastName = (ELS.bookingFormLastName?.value || '').trim();
  const email = (ELS.bookingFormEmail?.value || '').trim();
  const phone = (ELS.bookingFormPhone?.value || '').trim();
  const priceRaw = ELS.bookingFormPrice?.value || '';
  const price = priceRaw !== '' ? Number(priceRaw) : null;
  const notes = (ELS.bookingFormNotes?.value || '').trim();
  const status = (ELS.bookingFormStatus?.value || 'confirmed').trim();

  if (!apartmentUnitId) {
    showBookingError('Seleziona un apartment');
    return;
  }
  if (!arrival || !departure) {
    showBookingError('Inserisci date check-in e check-out');
    return;
  }
  if (arrival >= departure) {
    showBookingError('Check-in deve essere precedente al check-out');
    return;
  }
  if (numAdult < 1) {
    showBookingError('Almeno 1 adulto richiesto');
    return;
  }
  if (!firstName || !lastName) {
    showBookingError('Nome e cognome obbligatori');
    return;
  }
  if (price != null && (!Number.isFinite(price) || price < 0)) {
    showBookingError('Prezzo non valido');
    return;
  }

  S.bookingForm.submitting = true;
  if (ELS.bookingFormSubmit) {
    ELS.bookingFormSubmit.disabled = true;
    ELS.bookingFormSubmit.textContent = S.bookingForm.mode === 'create' ? 'Creando…' : 'Salvando…';
  }

  try {
    const token = S.session?.access_token;
    if (!token) throw new Error('Sessione non valida');
    const allowConflictOverride = S.bookingForm.mode === 'update' && S.bookingForm.intent === 'move';

    const booking = {
      apartment_unit_id: apartmentUnitId,
      arrival,
      departure,
      num_adult: numAdult,
      num_child: numChild,
      first_name: firstName,
      last_name: lastName,
    };
    if (email) booking.email = email;
    if (phone) booking.phone = phone;
    if (price != null) booking.price = price;
    if (notes) booking.notes = notes;

    if (S.bookingForm.mode === 'create') {
      booking.status = status || 'confirmed';
    } else {
      booking.beds24_booking_id = S.bookingForm.bookingId;
    }

    const requestPayload = {
      operation: S.bookingForm.mode,
      booking,
    };
    if (allowConflictOverride) {
      requestPayload.allow_conflicts = true;
    }

    const { response, payload: result } = await fetchJsonWithTimeout(
      '/.netlify/functions/beds24-push-booking',
      {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${token}`,
        },
        body: JSON.stringify(requestPayload),
      },
      {
        timeoutMessage: 'Il salvataggio della prenotazione ha impiegato troppo tempo. Ricarica la pagina se il pannello resta bloccato.',
      },
    );

    if (response.status === 409 && Array.isArray(result.conflicting_bookings)) {
      showBookingConflict(result.conflicting_bookings);
      showBookingError('Le date selezionate si sovrappongono ad altre booking esistenti');
      return;
    }
    if (!response.ok) {
      throw new Error(buildApiErrorMessage(response, result));
    }
    if (!result.success) {
      throw new Error('Salvataggio non riuscito');
    }

    let syncWarning = '';
    if (result.local_cache_updated === false) {
      const fallbackApartmentId = S.bookingMap.get(String(S.bookingForm.bookingId || ''))?.apartment_id || '';
      const targetApartmentId = S.unitMap.get(String(apartmentUnitId))?.apartment_id || fallbackApartmentId;
      syncWarning = await syncBookingCacheForApartment(targetApartmentId);
    }

    await reloadCurrentMonth();
    closeBookingForm();
    const baseMessage = S.bookingForm.mode === 'create'
      ? (
        result.beds24_updated === false
          ? `Prenotazione interna creata. ID interno: ${result.beds24_booking_id}`
          : `Prenotazione creata. ID Beds24: ${result.beds24_booking_id}`
      )
      : (
        S.bookingForm.intent === 'move'
          ? (result.beds24_updated === false ? 'Prenotazione interna spostata' : 'Prenotazione spostata')
          : (result.beds24_updated === false ? 'Prenotazione interna aggiornata' : 'Modifiche salvate')
      );
    const warningText = mergeUiWarnings(result.warning, syncWarning);
    alert(warningText ? `${baseMessage}\n\nAttenzione: ${warningText}` : baseMessage);
  } catch (error) {
    console.error('[BOOKING-FORM-FAIL]', error);
    showBookingError(error.message || 'Errore di rete');
  } finally {
    S.bookingForm.submitting = false;
    if (ELS.bookingFormSubmit) {
      ELS.bookingFormSubmit.disabled = false;
      ELS.bookingFormSubmit.textContent = S.bookingForm.mode === 'create'
        ? 'Crea prenotazione'
        : (S.bookingForm.intent === 'move' ? 'Sposta prenotazione' : 'Salva modifiche');
    }
  }
}

async function reloadCurrentMonth({ freshInventory = false } = {}) {
  try {
    invalidateMonthCache();
    await ensureDataLoaded({ monthOnly: true, freshInventory });
    RENDER.renderAll?.();
    RENDER.closeDrawer?.();
  } catch (error) {
    console.warn('[RELOAD-FAIL]', error);
  }
}

export function openBulkModal() {
  if (!S.isPmsEditor) return;

  S.bulk.open = true;
  S.bulk.selectedApartmentIds = new Set();
  S.bulk.dateFrom = null;
  S.bulk.dateTo = null;
  S.bulk.onlyWeekends = false;
  S.bulk.priceMode = 'none';
  S.bulk.priceValue = '';
  S.bulk.minStayMode = 'none';
  S.bulk.minStayValue = '';
  S.bulk.availabilityMode = 'none';
  S.bulk.submitting = false;
  S.bulk.error = '';
  S.bulk.apartmentFilter = '';

  updateBulkApartmentList();

  if (ELS.bulkApartmentFilter) ELS.bulkApartmentFilter.value = '';
  if (ELS.bulkDateFrom) ELS.bulkDateFrom.value = '';
  if (ELS.bulkDateTo) ELS.bulkDateTo.value = '';
  if (ELS.bulkOnlyWeekends) ELS.bulkOnlyWeekends.checked = false;
  document.querySelectorAll('input[name="bulkPriceMode"]').forEach((radio) => {
    radio.checked = radio.value === 'none';
  });
  if (ELS.bulkPriceSet) {
    ELS.bulkPriceSet.value = '';
    ELS.bulkPriceSet.disabled = true;
  }
  if (ELS.bulkPriceDelta) {
    ELS.bulkPriceDelta.value = '';
    ELS.bulkPriceDelta.disabled = true;
  }
  if (ELS.bulkPricePercent) {
    ELS.bulkPricePercent.value = '';
    ELS.bulkPricePercent.disabled = true;
  }
  if (ELS.bulkMinStayMode) ELS.bulkMinStayMode.value = 'none';
  if (ELS.bulkMinStayValue) {
    ELS.bulkMinStayValue.value = '';
    ELS.bulkMinStayValue.disabled = true;
  }
  if (ELS.bulkAvailabilityMode) ELS.bulkAvailabilityMode.value = 'none';
  if (ELS.bulkError) {
    ELS.bulkError.classList.add('hidden');
    ELS.bulkError.textContent = '';
  }
  if (ELS.bulkSubmit) {
    ELS.bulkSubmit.disabled = true;
    ELS.bulkSubmit.textContent = 'Applica modifica';
  }

  updateBulkPreview();
  ELS.bulkModal?.classList.remove('hidden');
  ELS.bulkModal?.setAttribute('aria-hidden', 'false');
}

export function closeBulkModal({ force = false } = {}) {
  if (S.bulk.submitting && !force) return;
  S.bulk.open = false;
  ELS.bulkModal?.classList.add('hidden');
  ELS.bulkModal?.setAttribute('aria-hidden', 'true');
}

export function updateBulkApartmentList() {
  if (!ELS.bulkApartmentList) return;
  const filter = (ELS.bulkApartmentFilter?.value || '').toLowerCase().trim();
  S.bulk.apartmentFilter = filter;

  const byCity = new Map();
  for (const apartment of getFilteredBulkApartments(filter)) {
    const city = apartment.city || 'Altre';
    if (!byCity.has(city)) byCity.set(city, []);
    byCity.get(city).push(apartment);
  }

  const cities = [...byCity.keys()].sort(compareCityNames);
  let html = '';
  for (const city of cities) {
    html += `<div class="bulk-apartment-city">${escapeHtml(city)}</div>`;
    const apartments = byCity
      .get(city)
      .slice()
      .sort((a, b) => String(a.displayName || '').localeCompare(String(b.displayName || ''), 'it'));
    for (const apartment of apartments) {
      const apartmentId = String(apartment.id);
      const checked = S.bulk.selectedApartmentIds.has(apartmentId) ? 'checked' : '';
      html += `
        <label class="bulk-apartment-item">
          <input type="checkbox" data-apartment-id="${escapeHtml(apartmentId)}" ${checked}>
          <span>${escapeHtml(apartment.displayName || '—')}</span>
        </label>
      `;
    }
  }
  ELS.bulkApartmentList.innerHTML = html || '<p class="bulk-preview-empty">Nessun apartment trovato.</p>';

  ELS.bulkApartmentList.querySelectorAll('input[type="checkbox"]').forEach((input) => {
    input.addEventListener('change', () => {
      const apartmentId = input.getAttribute('data-apartment-id');
      if (!apartmentId) return;
      if (input.checked) S.bulk.selectedApartmentIds.add(apartmentId);
      else S.bulk.selectedApartmentIds.delete(apartmentId);
      updateBulkApartmentsCount();
      updateBulkPreview();
    });
  });

  updateBulkApartmentsCount();
}

function updateBulkApartmentsCount() {
  if (!ELS.bulkApartmentsCount) return;
  const count = S.bulk.selectedApartmentIds.size;
  ELS.bulkApartmentsCount.textContent = `${count} apartment${count === 1 ? '' : 's'} selezionati`;
}

function bulkToggleAll(checked) {
  S.bulk.selectedApartmentIds.clear();
  if (checked) {
    const filter = (ELS.bulkApartmentFilter?.value || '').toLowerCase().trim();
    getFilteredBulkApartments(filter).forEach((apartment) => {
      S.bulk.selectedApartmentIds.add(String(apartment.id));
    });
  }
  updateBulkApartmentList();
  updateBulkPreview();
}

function updateBulkPriceMode(event) {
  const mode = event?.target?.value
    || document.querySelector('input[name="bulkPriceMode"]:checked')?.value
    || 'none';
  S.bulk.priceMode = mode;
  if (ELS.bulkPriceSet) ELS.bulkPriceSet.disabled = mode !== 'set';
  if (ELS.bulkPriceDelta) ELS.bulkPriceDelta.disabled = mode !== 'delta';
  if (ELS.bulkPricePercent) ELS.bulkPricePercent.disabled = mode !== 'percent';
  if (mode === 'percent' && ELS.bulkPricePercent && !String(ELS.bulkPricePercent.value || '').trim()) {
    ELS.bulkPricePercent.value = '-10';
  }
  updateBulkPreview();
}

function updateBulkMinStayMode(event) {
  const mode = event?.target?.value || ELS.bulkMinStayMode?.value || 'none';
  S.bulk.minStayMode = mode;
  if (ELS.bulkMinStayValue) ELS.bulkMinStayValue.disabled = mode !== 'set';
  updateBulkPreview();
}

function computeBulkSelection() {
  const apartmentIds = [...S.bulk.selectedApartmentIds];
  const dateFromStr = ELS.bulkDateFrom?.value || '';
  const dateToStr = ELS.bulkDateTo?.value || '';
  const onlyWeekends = !!ELS.bulkOnlyWeekends?.checked;

  if (!apartmentIds.length || !dateFromStr || !dateToStr || dateFromStr > dateToStr) {
    return { cells: [], skippedBookings: 0, units: [], dates: [] };
  }

  const dates = [];
  for (let cursor = parseIsoDateUtc(dateFromStr), end = parseIsoDateUtc(dateToStr); cursor <= end; cursor = addDaysUtc(cursor, 1)) {
    const dayIdx = cursor.getUTCDay();
    if (onlyWeekends && dayIdx !== 0 && dayIdx !== 6) continue;
    dates.push(formatIsoDateUtc(cursor));
  }

  const units = [];
  apartmentIds.forEach((apartmentId) => {
    const apartmentUnits = S.unitsByApartment.get(String(apartmentId)) || [];
    units.push(...apartmentUnits);
  });

  const cells = [];
  let skippedBookings = 0;
  for (const unit of units) {
    const unitBookings = S.bookingsByUnit.get(String(unit.id)) || [];
    for (const date of dates) {
      const hasBooking = unitBookings.some((booking) => isBlockingBooking(booking) && booking.check_in <= date && booking.check_out > date);
      if (hasBooking) {
        skippedBookings += 1;
        continue;
      }
      cells.push({ unit, date });
    }
  }

  return { cells, skippedBookings, units, dates };
}

function updateBulkPreview() {
  if (!ELS.bulkPreview) return;

  const { cells, skippedBookings, dates } = computeBulkSelection();
  S.bulk.dateFrom = ELS.bulkDateFrom?.value || null;
  S.bulk.dateTo = ELS.bulkDateTo?.value || null;
  S.bulk.onlyWeekends = !!ELS.bulkOnlyWeekends?.checked;
  if (ELS.bulkDatesCount) {
    ELS.bulkDatesCount.textContent = `${dates.length} giorn${dates.length === 1 ? 'o' : 'i'}`;
  }

  const priceMode = S.bulk.priceMode;
  let priceConfigured = false;
  let priceVal = null;
  if (priceMode === 'set') {
    priceVal = Number(ELS.bulkPriceSet?.value);
    priceConfigured = Number.isFinite(priceVal) && priceVal >= 0;
  } else if (priceMode === 'delta') {
    priceVal = Number(ELS.bulkPriceDelta?.value);
    priceConfigured = Number.isFinite(priceVal) && priceVal !== 0;
  } else if (priceMode === 'percent') {
    priceVal = Number(ELS.bulkPricePercent?.value);
    priceConfigured = Number.isFinite(priceVal) && priceVal !== 0;
  }

  const minStayMode = ELS.bulkMinStayMode?.value || 'none';
  let minStayVal = null;
  let minStayConfigured = false;
  if (minStayMode === 'set') {
    minStayVal = Number(ELS.bulkMinStayValue?.value);
    minStayConfigured = Number.isFinite(minStayVal) && minStayVal >= 1;
  }

  const availMode = ELS.bulkAvailabilityMode?.value || 'none';
  const availConfigured = availMode === 'open' || availMode === 'closed';
  const anyAction = priceConfigured || minStayConfigured || availConfigured;

  if (!cells.length || !anyAction) {
    ELS.bulkPreview.innerHTML = '<p class="bulk-preview-empty">Compila i campi sopra per vedere l\'anteprima</p>';
    ELS.bulkPreview.classList.remove('over-limit');
    if (ELS.bulkSubmit) {
      ELS.bulkSubmit.disabled = true;
      ELS.bulkSubmit.textContent = 'Applica modifica';
    }
    return;
  }

  const overLimit = cells.length > 500;
  let avgInfo = '';
  if (priceConfigured) {
    const samples = cells
      .slice(0, 100)
      .map(({ unit, date }) => S.calendarDayByUnitDate.get(`${unit.id}:${date}`)?.price)
      .filter((value) => value != null);
    if (samples.length) {
      const avgCurrent = samples.reduce((sum, value) => sum + Number(value), 0) / samples.length;
      let newAvg = null;
      if (priceMode === 'set') newAvg = priceVal;
      else if (priceMode === 'delta') newAvg = avgCurrent + priceVal;
      else if (priceMode === 'percent') newAvg = avgCurrent * (1 + priceVal / 100);
      if (newAvg != null) {
        avgInfo = `
          <div class="bulk-preview-stat"><span>Prezzo medio attuale:</span><strong>€${avgCurrent.toFixed(2)}</strong></div>
          <div class="bulk-preview-stat"><span>Prezzo medio stimato:</span><strong>€${newAvg.toFixed(2)}</strong></div>
        `;
      }
    }
  }

  ELS.bulkPreview.innerHTML = `
    <div class="bulk-preview-stat"><span>Apartment selezionati:</span><strong>${S.bulk.selectedApartmentIds.size}</strong></div>
    <div class="bulk-preview-stat"><span>Giorni nel range:</span><strong>${dates.length}</strong></div>
    <div class="bulk-preview-stat"><span>Celle da modificare:</span><strong>${cells.length}</strong></div>
    <div class="bulk-preview-stat"><span>Celle con booking (skip):</span><strong>${skippedBookings}</strong></div>
    ${avgInfo}
    ${overLimit ? '<p style="color:#a32; font-weight:600; margin-top:10px;">Troppe celle. Massimo 500 per operazione. Riduci la selezione.</p>' : ''}
  `;
  ELS.bulkPreview.classList.toggle('over-limit', overLimit);
  if (ELS.bulkSubmit) {
    ELS.bulkSubmit.disabled = overLimit;
    ELS.bulkSubmit.textContent = 'Applica modifica';
  }
}

export async function handleBulkSubmit() {
  if (S.bulk.submitting) return;
  if (hasOutdatedBuildWarning()) {
    showBulkError(formatOutdatedBuildMessage());
    return;
  }

  const { cells } = computeBulkSelection();
  if (!cells.length || cells.length > 500) return;

  const priceMode = S.bulk.priceMode;
  const priceVal = priceMode === 'set'
    ? Number(ELS.bulkPriceSet?.value)
    : priceMode === 'delta'
      ? Number(ELS.bulkPriceDelta?.value)
      : priceMode === 'percent'
        ? Number(ELS.bulkPricePercent?.value)
        : null;
  const minStayMode = ELS.bulkMinStayMode?.value || 'none';
  const minStayVal = minStayMode === 'set' ? Number(ELS.bulkMinStayValue?.value) : null;
  const availMode = ELS.bulkAvailabilityMode?.value || 'none';

  const changes = cells.map(({ unit, date }) => {
    const cached = S.calendarDayByUnitDate.get(`${unit.id}:${date}`);
    const change = {
      apartment_unit_id: unit.id,
      date_from: date,
      date_to: date,
    };
    if (priceMode === 'set' && Number.isFinite(priceVal) && priceVal >= 0) {
      change.price = priceVal;
    } else if (priceMode === 'delta' && Number.isFinite(priceVal) && cached?.price != null) {
      change.price = Math.max(0, Number(cached.price) + priceVal);
    } else if (priceMode === 'percent' && Number.isFinite(priceVal) && cached?.price != null) {
      change.price = Math.max(0, Math.round(Number(cached.price) * (1 + priceVal / 100) * 100) / 100);
    }
    if (minStayMode === 'set' && Number.isFinite(minStayVal) && minStayVal >= 1) {
      change.min_stay = minStayVal;
    }
    if (availMode === 'open') change.closed = false;
    else if (availMode === 'closed') change.closed = true;
    return change;
  });

  const validChanges = changes.filter((change) => (
    change.price !== undefined
    || change.min_stay !== undefined
    || change.closed !== undefined
  ));
  if (!validChanges.length) {
    showBulkError('Nessuna modifica valida (le celle selezionate potrebbero non avere prezzo per applicare delta/%)');
    return;
  }

  S.bulk.submitting = true;
  if (ELS.bulkSubmit) {
    ELS.bulkSubmit.disabled = true;
    ELS.bulkSubmit.textContent = `Salvando ${validChanges.length} celle…`;
  }
  if (ELS.bulkError) ELS.bulkError.classList.add('hidden');

  try {
    const token = S.session?.access_token;
    if (!token) throw new Error('Sessione non valida');

    const { response, payload } = await fetchJsonWithTimeout(
      '/.netlify/functions/beds24-push-calendar',
      {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${token}`,
        },
        body: JSON.stringify({ changes: validChanges }),
      },
      {
        timeoutMessage: 'La modifica massiva ha impiegato troppo tempo. Ricarica la pagina se la finestra resta bloccata.',
      },
    );
    if (!response.ok) {
      throw new Error(buildApiErrorMessage(response, payload));
    }
    if (!payload.success) {
      throw new Error('Salvataggio non riuscito');
    }

    const effectiveChanges = Array.isArray(payload.effective_changes) ? payload.effective_changes : validChanges;
    reapplyCalendarDayChangesLocally(effectiveChanges);

    await reloadCurrentMonth({ freshInventory: true });
    reapplyCalendarDayChangesLocally(effectiveChanges);

    S.bulk.submitting = false;
    if (ELS.bulkSubmit) {
      ELS.bulkSubmit.disabled = false;
      ELS.bulkSubmit.textContent = 'Applica modifica';
    }
    closeBulkModal({ force: true });
    clearDragSelection();
    const warningText = collectCalendarWarnings(payload);
    alert(
      warningText
        ? `${payload.beds24_updated === false ? 'Modifica massiva completata nel calendario interno' : 'Modifica massiva completata'}: ${validChanges.length} celle aggiornate.\n\nAttenzione: ${warningText}`
        : `${payload.beds24_updated === false ? 'Modifica massiva completata nel calendario interno' : 'Modifica massiva completata'}: ${validChanges.length} celle aggiornate.`,
    );
    RENDER.renderAll?.();
  } catch (error) {
    console.error('[BULK-FAIL]', error);
    showBulkError(error.message || 'Errore di rete');
    if (ELS.bulkSubmit) {
      ELS.bulkSubmit.disabled = false;
      ELS.bulkSubmit.textContent = 'Applica modifica';
    }
  } finally {
    S.bulk.submitting = false;
  }
}

function showBulkError(message) {
  if (!ELS.bulkError) return;
  ELS.bulkError.textContent = message;
  ELS.bulkError.classList.remove('hidden');
}

export function clearDragSelection() {
  S.dragSelection.selectedCells.clear();
  S.dragSelection.active = false;
  S.dragSelection.startCell = null;
  S.dragSelection.endCell = null;
  document.querySelectorAll('.day-cell.drag-selected').forEach((cell) => cell.classList.remove('drag-selected'));
  syncDragSelectionToolbar();
}

export function syncDragSelectionToolbar() {
  const toolbar = ELS.dragSelectToolbar;
  const count = S.dragSelection.selectedCells.size;
  if (count > 0) {
    toolbar?.classList.remove('hidden');
    if (ELS.dragSelectCount) {
      ELS.dragSelectCount.textContent = `${count} cell${count === 1 ? 'a' : 'e'} selezionat${count === 1 ? 'a' : 'e'}`;
    }
    positionDragSelectionToolbar();
  } else {
    toolbar?.classList.add('hidden');
  }
}

function openBulkFromSelection() {
  if (!S.dragSelection.selectedCells.size) return;

  const apartmentIds = new Set();
  let minDate = null;
  let maxDate = null;
  for (const cellKey of S.dragSelection.selectedCells) {
    const separator = cellKey.indexOf(':');
    const unitId = cellKey.slice(0, separator);
    const date = cellKey.slice(separator + 1);
    const unit = S.unitMap.get(unitId);
    if (unit) apartmentIds.add(String(unit.apartment_id));
    if (!minDate || date < minDate) minDate = date;
    if (!maxDate || date > maxDate) maxDate = date;
  }

  openBulkModal();
  S.bulk.selectedApartmentIds = apartmentIds;
  if (ELS.bulkDateFrom) ELS.bulkDateFrom.value = minDate || '';
  if (ELS.bulkDateTo) ELS.bulkDateTo.value = maxDate || '';
  updateBulkApartmentList();
  updateBulkPreview();
  clearDragSelection();
}

function openBookingFromSelection() {
  if (!S.dragSelection.selectedCells.size) return;

  let apartmentUnitId = null;
  let minDate = null;
  let maxDate = null;
  for (const cellKey of S.dragSelection.selectedCells) {
    const separator = cellKey.indexOf(':');
    const unitId = cellKey.slice(0, separator);
    const date = cellKey.slice(separator + 1);
    if (!apartmentUnitId) apartmentUnitId = unitId;
    if (!minDate || date < minDate) minDate = date;
    if (!maxDate || date > maxDate) maxDate = date;
  }

  const departure = maxDate
    ? formatIsoDateUtc(addDaysUtc(parseIsoDateUtc(maxDate), 1))
    : '';

  clearDragSelection();
  openBookingFormCreate({
    apartmentUnitId,
    arrival: minDate,
    departure,
  });
}

function updatePricesSyncBtn() {
  const btn = ELS.syncPricesBtn;
  if (!btn) return;
  btn.disabled = !!S.syncingPrices;
  btn.textContent = S.syncingPrices ? 'Sync in corso…' : 'Sync prezzi';
}

function getFilteredBulkApartments(filter) {
  return S.apartments.filter((apartment) => {
    const units = S.unitsByApartment.get(String(apartment.id)) || [];
    if (!units.length) return false;
    if (!filter) return true;
    return String(apartment.displayName || '').toLowerCase().includes(filter)
      || String(apartment.city || '').toLowerCase().includes(filter);
  });
}

function compareCityNames(a, b) {
  return compareCity(a, b);
}

function parseIsoDateUtc(value) {
  return new Date(`${value}T00:00:00Z`);
}

function addDaysUtc(date, days) {
  const next = new Date(date);
  next.setUTCDate(next.getUTCDate() + days);
  return next;
}

function formatIsoDateUtc(date) {
  return date.toISOString().slice(0, 10);
}

function escapeHtml(value) {
  return String(value ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

export function handleScrollHeaderToggle() {
  const y = window.scrollY;
  let nextVisible = _miniHeaderVisible;

  if (!_miniHeaderVisible && y > SCROLL_THRESHOLD_SHOW) {
    nextVisible = true;
  } else if (_miniHeaderVisible && y < SCROLL_THRESHOLD_HIDE) {
    nextVisible = false;
  }

  if (nextVisible !== _miniHeaderVisible) {
    _miniHeaderVisible = nextVisible;

    ELS.pageHeader?.classList.toggle('compact', nextVisible);
    ELS.miniHeader?.classList.toggle('visible', nextVisible);
    ELS.miniHeader?.setAttribute('aria-hidden', String(!nextVisible));
    if (nextVisible && ELS.miniMonthLabel && S.monthDate) {
      ELS.miniMonthLabel.textContent = ELS.monthPickerBtn?.textContent || '';
    }
  }

  const headerHeight = nextVisible ? 88 : 48;
  document.documentElement.style.setProperty('--timeline-sticky-top', `${headerHeight}px`);
  syncStickyTimelineHeader();
}

export function toggleCityFilter(city, callbacks = {}) {
  const { onLimitOrSame, onChange } = callbacks;
  const selected = S.filters.cities;
  if (selected.has(city)) {
    if (selected.size === 1) {
      onLimitOrSame?.();
      return;
    }
    selected.delete(city);
  } else {
    selected.add(city);
  }
  onChange?.();
}

export function selectAllCities(rerender) {
  S.filters.cities = new Set(getAvailableCities());
  rerender?.();
}

export function toggleSetValue(set, value, rerender) {
  if (set.has(value)) {
    if (set.size === 1) {
      return;
    }
    set.delete(value);
  } else {
    set.add(value);
  }
  rerender?.();
}

function syncMiniHeaderLabel() {
  if (ELS.miniMonthLabel) {
    ELS.miniMonthLabel.textContent = ELS.monthPickerBtn?.textContent || '';
  }
}

function handleTimelineScroll() {
  syncStickyTimelineHeader();
  syncTimelineScrollChrome();
  const marker = ELS.todayMarker;
  if (!marker || !marker.classList.contains('visible')) return;
  const baseLeft = Number(marker.dataset.baseLeft || 0);
  const scrollLeft = ELS.timelineScroll?.scrollLeft || 0;
  marker.style.left = `${baseLeft - scrollLeft}px`;
}

let timelineScrollSyncLocked = false;

function handleTopTimelineScrollbarScroll() {
  if (timelineScrollSyncLocked) return;
  if (!ELS.timelineScroll) return;
  const activeScrollbar = this;
  if (!activeScrollbar) return;
  timelineScrollSyncLocked = true;
  ELS.timelineScroll.scrollLeft = activeScrollbar.scrollLeft;
  handleTimelineScroll();
  requestAnimationFrame(() => {
    timelineScrollSyncLocked = false;
  });
}

export function syncTimelineScrollChrome({ contentWidth, desiredScrollLeft } = {}) {
  const main = ELS.timelineScroll;
  const auxiliaryScrollbars = [
    [ELS.timelineTopScrollbarUpper, ELS.timelineTopScrollbarUpperInner],
    [ELS.timelineTopScrollbar, ELS.timelineTopScrollbarInner],
  ].filter(([scrollbar, inner]) => scrollbar && inner);
  if (!main || !auxiliaryScrollbars.length) return;

  const width = Math.max(
    Number(contentWidth || 0),
    Number(main.scrollWidth || 0),
  );
  auxiliaryScrollbars.forEach(([, inner]) => {
    inner.style.width = `${width}px`;
  });

  const previousTopScrollbarHeight = Number.parseInt(
    getComputedStyle(document.documentElement).getPropertyValue('--timeline-top-scrollbar-height').trim(),
    10,
  ) || 0;
  // Above the grid the auxiliary scrollbar is redundant until the header is pinned.
  const shouldShow = width > (main.clientWidth + 6) && ELS.timelineHeader?.classList.contains('is-fixed');
  auxiliaryScrollbars.forEach(([scrollbar]) => {
    scrollbar.classList.toggle('hidden', !shouldShow);
  });
  const nextTopScrollbarHeight = shouldShow
    ? Math.ceil(ELS.timelineTopScrollbarUpper?.offsetHeight || 0)
    : 0;
  document.documentElement.style.setProperty(
    '--timeline-top-scrollbar-height',
    `${nextTopScrollbarHeight}px`,
  );
  const topScrollbarHeightChanged = previousTopScrollbarHeight !== nextTopScrollbarHeight;
  if (!shouldShow) {
    if (topScrollbarHeightChanged) {
      syncStickyTimelineHeader();
    }
    positionDragSelectionToolbar();
    return;
  }

  const nextScrollLeft = Number.isFinite(desiredScrollLeft) ? desiredScrollLeft : main.scrollLeft;
  timelineScrollSyncLocked = true;
  if (Number.isFinite(desiredScrollLeft)) {
    main.scrollLeft = desiredScrollLeft;
  }
  auxiliaryScrollbars.forEach(([scrollbar]) => {
    scrollbar.scrollLeft = nextScrollLeft;
  });
  requestAnimationFrame(() => {
    timelineScrollSyncLocked = false;
  });
  if (topScrollbarHeightChanged) {
    syncStickyTimelineHeader();
  }
  positionDragSelectionToolbar();
}

function positionDragSelectionToolbar() {
  const toolbar = ELS.dragSelectToolbar;
  if (!toolbar || toolbar.classList.contains('hidden')) return;

  const viewportPadding = window.innerWidth <= 900 ? 12 : 24;
  const gap = 12;
  const stickyTop = Number.parseInt(
    getComputedStyle(document.documentElement).getPropertyValue('--timeline-sticky-top').trim(),
    10,
  ) || 48;

  let top = stickyTop + gap;
  [ELS.timelineTopScrollbarUpper, ELS.timelineHeader, ELS.timelineTopScrollbar].forEach((element) => {
    if (!element || element.classList.contains('hidden')) return;
    const rect = element.getBoundingClientRect();
    if (rect.width <= 0 || rect.height <= 0) return;
    if (rect.bottom <= 0 || rect.top >= window.innerHeight) return;
    top = Math.max(top, rect.bottom + gap);
  });

  toolbar.style.top = `${Math.round(top)}px`;

  const scrollRect = ELS.timelineScroll?.getBoundingClientRect();
  if (scrollRect && scrollRect.width > 0) {
    const right = Math.max(viewportPadding, window.innerWidth - scrollRect.right + viewportPadding);
    toolbar.style.right = `${Math.round(right)}px`;
    return;
  }

  toolbar.style.right = `${viewportPadding}px`;
}

export function syncStickyTimelineHeader() {
  const timelineHeader = ELS.timelineHeader;
  const timelineBody = ELS.timelineBody;
  const timelineShell = ELS.timelineShell;
  const timelineScroll = ELS.timelineScroll;
  const todayMarker = ELS.todayMarker;
  if (!timelineHeader || !timelineBody || !timelineShell || !timelineScroll) return;
  if (!timelineHeader.firstElementChild) return;
  const grid = timelineHeader.firstElementChild;
  const corner = timelineHeader.querySelector('.timeline-corner');

  const reset = () => {
    timelineHeader.classList.remove('is-fixed');
    timelineHeader.style.top = '';
    timelineHeader.style.left = '';
    timelineHeader.style.width = '';
    timelineHeader.style.height = '';
    timelineHeader.style.transform = '';
    timelineBody.style.paddingTop = '';
    if (grid) {
      grid.style.transform = '';
    }
    if (corner) {
      corner.style.transform = '';
    }
    if (todayMarker) {
      todayMarker.style.top = '';
    }
  };

  const stickyTop = Number.parseInt(
    getComputedStyle(document.documentElement).getPropertyValue('--timeline-sticky-top').trim(),
    10,
  ) || 48;
  const topScrollbarHeight = Number.parseInt(
    getComputedStyle(document.documentElement).getPropertyValue('--timeline-top-scrollbar-height').trim(),
    10,
  ) || 0;
  const fixedTop = stickyTop + topScrollbarHeight;
  const shellRect = timelineShell.getBoundingClientRect();
  const scrollRect = timelineScroll.getBoundingClientRect();
  const headerHeight = Math.ceil(timelineHeader.getBoundingClientRect().height || timelineHeader.offsetHeight || 68);
  const shouldFix = (
    scrollRect.top <= fixedTop
    && shellRect.bottom > (fixedTop + headerHeight + 8)
    && scrollRect.width > 0
  );

  if (!shouldFix) {
    reset();
    positionDragSelectionToolbar();
    return;
  }

  timelineHeader.classList.add('is-fixed');
  timelineHeader.style.top = `${fixedTop}px`;
  timelineHeader.style.left = `${Math.round(scrollRect.left)}px`;
  timelineHeader.style.width = `${Math.round(scrollRect.width)}px`;
  timelineHeader.style.height = `${headerHeight}px`;
  timelineBody.style.paddingTop = `${headerHeight}px`;

  if (grid) {
    grid.style.transform = `translateX(${-Math.round(timelineScroll.scrollLeft)}px)`;
  }
  if (corner) {
    corner.style.transform = `translateX(${Math.round(timelineScroll.scrollLeft)}px)`;
  }
  if (todayMarker) {
    todayMarker.style.top = `${headerHeight}px`;
  }
  positionDragSelectionToolbar();
}

if (typeof window !== 'undefined') {
  window._calendarioEditModal = { open: openEditModal };
  window._calendarioBookingForm = window._calendarioBookingForm || {};
  window._calendarioBookingForm.openUpdate = openBookingFormUpdate;
  window._calendarioBookingForm.reloadAndCloseDrawer = reloadCurrentMonth;
}
