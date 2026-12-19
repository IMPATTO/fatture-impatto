import { getBookingPhone, phoneDialTarget } from './contact.js?v=20261219a';
import {
  jumpToNextMonthWithBookings,
  handleRetryClick,
  registerRenderBindings,
  syncTimelineScrollChrome,
  syncStickyTimelineHeader,
  syncDragSelectionToolbar,
  selectAllCities,
  toggleCityFilter,
  toggleSetValue,
} from './interactions.js?v=20261219a';
import { CHANNEL_CONFIG, ELS, S, STATUS_LABELS } from './state.js?v=20261219a';
import {
  enrichBookingContacts,
  buildDayCellLabel,
  compareCity,
  countVisibleBookingsForApartment,
  countBookingsByChannel,
  countBookingsByStatus,
  countOccupiedUnitsForDate,
  countUnavailableUnitsForDate,
  countVisibleApartmentsByCity,
  getAvailableChannels,
  getAvailableCities,
  getAvailableStatuses,
  getPrimaryBookingNote,
  getDayAvailabilityState,
  getBookingFinancials,
  getRenderableUnitsForApartment,
  getVisibleApartmentRows,
  getVisibleBookings,
  groupVisibleBookingsForMobile,
  groupVisibleRowsByCity,
  isKekkoImportedBooking,
  isLocalOnlyBooking,
  isBlockingBooking,
} from './data.js?v=20261219a';
import {
  addDays,
  bookingSpanWithinMonth,
  channelLabel,
  esc,
  formatDate,
  formatDateTime,
  formatMonthLabel,
  formatPrice,
  formatRangeLabel,
  formatWeekday,
  getDayWidth,
  getMonthDays,
  isoDateLocal,
  isSameDate,
  isWeekend,
  minutesAgoLabel,
  nightsBetween,
  titleCase,
} from './utils.js?v=20261219a';

let dragMouseUpBound = false;
let dragStartCell = null;
let suppressEditableClickUntil = 0;

function getFinancialsForBooking(booking) {
  return booking?.financials || getBookingFinancials(booking);
}

function formatBookingMoney(amount, currency = 'EUR') {
  return amount != null ? `${formatPrice(amount)} ${currency || 'EUR'}` : '—';
}

function buildBookingFinancialTooltipLines(booking) {
  if (S.hidePrices) return [];
  const financials = getFinancialsForBooking(booking);
  if (!financials?.hasFinancialData) {
    return ['Lordo: Prezzo non disponibile'];
  }
  return [
    `Lordo: ${formatBookingMoney(financials.gross, booking.currency)}`,
    `Trattenuta piattaforma: ${formatBookingMoney(financials.commission, booking.currency)}`,
    ...(financials.verified?.tax ? [`Tassa soggiorno esclusa dal netto: ${formatBookingMoney(financials.verified.tax, booking.currency)}`] : []),
    ...(financials.verified?.adjustment ? [`Differenza pagamento: ${formatBookingMoney(financials.verified.adjustment, booking.currency)}`] : []),
    `Netto: ${formatBookingMoney(financials.net, booking.currency)}`,
    ...(financials.verified ? [`Verifica ${financials.verified.date}: ${financials.verified.status}`] : []),
  ];
}

function bookingChannelClass(booking) {
  const raw = String(
    booking.channel_normalized
    || booking.channel
    || booking.source
    || ''
  ).toLowerCase();

  if (raw.includes('booking')) return 'channel-booking';
  if (raw.includes('airbnb')) return 'channel-airbnb';
  if (raw.includes('expedia') || raw.includes('vrbo')) return 'channel-other-ota';
  if (raw === 'occupied') return 'channel-direct';
  if (raw.includes('manual') || raw.includes('direct') || raw.includes('pms')) return 'channel-direct';
  if (raw.includes('block') || raw.includes('owner') || raw.includes('internal')) return 'channel-block';
  if (raw.includes('api')) return 'channel-api';
  if (raw.includes('jessica')) return 'channel-jessica_caldari';
  if (raw.includes('serena')) return 'channel-serena_cerulli';
  if (raw.includes('lupo')) return 'channel-il_lupo_affitta';
  if (raw.includes('app')) return 'channel-app';
  return 'channel-default';
}

function getAvailabilityRangeDates(nights) {
  const dates = [];
  const today = new Date();
  today.setHours(0, 0, 0, 0);
  for (let index = 0; index < nights; index += 1) {
    const date = new Date(today);
    date.setDate(today.getDate() + index);
    dates.push(isoDateLocal(date));
  }
  return dates;
}

function isApartmentAvailableForNights(apartment, nights) {
  if (!nights || nights <= 0) return true;

  const dates = getAvailabilityRangeDates(nights);
  const units = getRenderableUnitsForApartment(apartment);
  if (!units.length) return false;

  return units.some((unit) => {
    const unitBookings = S.bookingsByUnit.get(String(unit.id)) || [];
    return dates.every((date) => !unitBookings.some((booking) => (
      isBlockingBooking(booking)
      && booking.check_in <= date
      && booking.check_out > date
    )));
  });
}

function getAvailableApartmentIdsByFilter() {
  const nights = Number(S.filters?.availableNights || 0);
  if (!nights) {
    return new Set(S.apartments.map((apartment) => String(apartment.id)));
  }

  return new Set(
    S.apartments
      .filter((apartment) => isApartmentAvailableForNights(apartment, nights))
      .map((apartment) => String(apartment.id))
  );
}

function getFilteredVisibleApartmentRows() {
  const allowedApartmentIds = getAvailableApartmentIdsByFilter();
  return getVisibleApartmentRows().filter((row) => allowedApartmentIds.has(String(row.apartment.id)));
}

function groupFilteredVisibleRowsByCity() {
  const rows = getFilteredVisibleApartmentRows();
  const groups = new Map();
  for (const row of rows) {
    if (!groups.has(row.apartment.city)) groups.set(row.apartment.city, []);
    groups.get(row.apartment.city).push(row);
  }
  return [...groups.entries()].sort((a, b) => compareCity(a[0], b[0])).map(([city, cityRows]) => ({
    city,
    rows: cityRows.sort((left, right) => {
      const nameCompare = left.apartment.displayName.localeCompare(right.apartment.displayName, 'it');
      if (nameCompare !== 0) return nameCompare;
      const orderCompare = Number(left.displayOrder || 0) - Number(right.displayOrder || 0);
      if (orderCompare !== 0) return orderCompare;
      return String(left.displayTitle || left.unit?.unit_label || '').localeCompare(
        String(right.displayTitle || right.unit?.unit_label || ''),
        'it',
      );
    }),
  }));
}

function countFilteredVisibleApartmentsByCity(city) {
  return S.apartments.filter((apartment) => (
    apartment.city === city
    && getRenderableUnitsForApartment(apartment).length > 0
    && isApartmentAvailableForNights(apartment, S.filters?.availableNights || 0)
  )).length;
}

export function renderStaticShell() {
  ELS.monthPickerBtn.textContent = formatMonthLabel(S.monthDate);
  ELS.monthPickerInput.value = `${S.monthDate.getFullYear()}-${`${S.monthDate.getMonth() + 1}`.padStart(2, '0')}`;
  ELS.rangeInfo.textContent = formatRangeLabel(S.monthDate);
  if (ELS.miniMonthLabel) {
    ELS.miniMonthLabel.textContent = ELS.monthPickerBtn.textContent;
  }

  const ownerApartment = (!S.isPmsEditor && S.apartments.length === 1) ? S.apartments[0] : null;
  const ownerScopedView = Boolean(ownerApartment);

  if (ELS.pageKicker) {
    ELS.pageKicker.textContent = ownerScopedView ? 'Calendario proprietario' : 'PMS centrale';
  }
  if (ELS.pageTitle) {
    ELS.pageTitle.textContent = ownerScopedView ? ownerApartment.displayName : 'Calendario';
  }
  if (ELS.pageBody) {
    ELS.pageBody.classList.toggle('owner-single-apartment', ownerScopedView);
  }
  document.title = ownerScopedView
    ? `${ownerApartment.displayName} · Calendario proprietario`
    : 'Backoffice Calendario · Impatto';
}

function isMobileViewport() {
  return window.matchMedia('(max-width: 760px)').matches;
}

export function renderAll() {
  renderStaticShell();
  renderFilters();
  renderSyncMeta();
  renderOrphanBanner();
  renderMonthNotice();
  renderStates();
  if (isMobileViewport()) {
    if (ELS.timelineBody) ELS.timelineBody.innerHTML = '';
    if (ELS.timelineHeader) ELS.timelineHeader.innerHTML = '';
    renderMobileList();
  } else {
    if (ELS.mobileList) ELS.mobileList.innerHTML = '';
    renderTimeline();
  }
  renderOrphanModalBody();
  if (ELS.toggleAllCitiesBtn) {
    const cities = [...new Set((S.apartments || []).map((apartment) => apartment.city).filter(Boolean))];
    const allCollapsed = cities.length > 0 && cities.every((city) => S.collapsedCities.has(String(city)));
    ELS.toggleAllCitiesBtn.textContent = allCollapsed ? 'Espandi tutte le zone' : 'Comprimi tutte le zone';
  }
  if (S.selectedBookingId && !S.bookingMap.has(String(S.selectedBookingId))) {
    closeDrawer();
  } else if (S.selectedBookingId) {
    renderDrawer();
  }
}

export function renderFilters() {
  if (ELS.availabilityFilter) {
    ELS.availabilityFilter.value = String(S.filters.availableNights || 0);
  }

  renderCheckboxGroup({
    target: ELS.cityFilters,
    actions: [
      {
        label: 'Seleziona tutti',
        onClick: () => selectAllCities(renderAll),
      },
    ],
    options: getAvailableCities().map((city) => ({
      value: city,
      label: city,
      count: countFilteredVisibleApartmentsByCity(city),
      checked: S.filters.cities.has(city),
      onChange: () => toggleCityFilter(city, {
        onLimitOrSame: renderFilters,
        onChange: renderAll,
      }),
    })),
  });

  renderCheckboxGroup({
    target: ELS.channelFilters,
    options: getAvailableChannels().map((channel) => ({
      value: channel,
      label: channelLabel(channel, CHANNEL_CONFIG),
      count: countBookingsByChannel(channel),
      checked: S.filters.channels.has(channel),
      onChange: () => toggleSetValue(S.filters.channels, channel, renderAll),
    })),
  });

  renderCheckboxGroup({
    target: ELS.statusFilters,
    options: getAvailableStatuses().map((status) => ({
      value: status,
      label: STATUS_LABELS[status] || titleCase(status),
      count: countBookingsByStatus(status),
      checked: S.filters.statuses.has(status),
      onChange: () => toggleSetValue(S.filters.statuses, status, renderAll),
    })),
  });
}

export function renderCheckboxGroup({ target, options, actions = [] }) {
  const actionsHtml = actions.length ? `
    <div class="check-stack-actions">
      ${actions.map((action, index) => `
        <button type="button" class="check-stack-btn" data-check-action="${index}">${esc(action.label)}</button>
      `).join('')}
    </div>
  ` : '';

  target.innerHTML = `${actionsHtml}${options.map((option) => `
    <label class="check-item">
      <input type="checkbox" data-filter-value="${esc(option.value)}" ${option.checked ? 'checked' : ''}>
      <span class="check-label">
        <span>${esc(option.label)}</span>
        <span class="check-count">${esc(option.count)}</span>
      </span>
    </label>
  `).join('')}`;

  [...target.querySelectorAll('input[type="checkbox"]')].forEach((input, index) => {
    input.addEventListener('change', options[index].onChange);
  });

  [...target.querySelectorAll('[data-check-action]')].forEach((button) => {
    const index = Number(button.getAttribute('data-check-action'));
    button.addEventListener('click', () => actions[index]?.onClick?.());
  });
}

export function renderSyncMeta() {
  ELS.lastSyncLabel.textContent = S.lastSync ? `${formatDateTime(S.lastSync)} (${minutesAgoLabel(S.lastSync)})` : 'Nessun sync ancora registrato';
  ELS.refreshBtn.disabled = S.syncing;
  ELS.refreshBtn.innerHTML = S.syncing ? '<span class="spinner" aria-hidden="true"></span> Aggiornamento…' : 'Aggiorna da Beds24';
  if (ELS.syncPricesBtn) {
    ELS.syncPricesBtn.disabled = S.syncingPrices;
    ELS.syncPricesBtn.textContent = S.syncingPrices ? 'Sync in corso…' : 'Sync prezzi';
  }
  if (ELS.miniRefreshBtn) {
    ELS.miniRefreshBtn.disabled = S.syncing;
    ELS.miniRefreshBtn.textContent = S.syncing ? 'Aggiorna…' : 'Aggiorna';
  }
}

export function renderOrphanBanner() {
  if (!S.orphanCount) {
    ELS.orphanBanner.classList.add('hidden');
    ELS.orphanBanner.textContent = '';
    return;
  }
  ELS.orphanBanner.classList.remove('hidden');
  ELS.orphanBanner.innerHTML = `<strong>${S.orphanCount}</strong> prenotazioni in conflitto da risolvere su Beds24`;
}

export function renderMonthNotice() {
  if (!ELS.monthNotice) return;

  const visibleRows = getFilteredVisibleApartmentRows();
  const visibleBookings = getVisibleBookings();
  const versionWarning = String(S.versionWarning || '').trim();
  const warningLines = [...new Set((S.inventoryWarnings || []).filter(Boolean))];
  const shouldShowVersionWarning = Boolean(versionWarning);
  const shouldShowWarnings = !S.loading && !S.errorMessage && warningLines.length > 0;
  const shouldShow = !S.loading && !S.errorMessage && visibleRows.length > 0 && visibleBookings.length === 0;

  ELS.monthNotice.classList.toggle('hidden', !(shouldShow || shouldShowWarnings || shouldShowVersionWarning));
  ELS.monthNotice.classList.toggle('month-notice-warning', shouldShowWarnings || shouldShowVersionWarning);
  if (!shouldShow && !shouldShowWarnings && !shouldShowVersionWarning) {
    ELS.monthNotice.innerHTML = '';
    return;
  }

  const versionHtml = shouldShowVersionWarning ? `
    <div class="month-notice-copy">
      <strong>Aggiornamento calendario disponibile</strong>
      <p>${esc(versionWarning).replace(/\n/g, '<br>')}</p>
    </div>
  ` : '';

  const warningHtml = shouldShowWarnings ? `
    <div class="month-notice-copy">
      <strong>Controllo dati Beds24 consigliato</strong>
      <p>Il calendario sta mostrando dati di fallback o parziali, oppure l'ultimo sync prenotazioni ha avuto problemi. Le celle restano visibili, ma conviene ricontrollare questi avvisi.</p>
      <ul class="month-notice-list">
        ${warningLines.slice(0, 4).map((warning) => `<li>${esc(warning)}</li>`).join('')}
      </ul>
    </div>
  ` : '';

  const noBookingsHtml = shouldShow ? `
    <div class="month-notice-copy">
      <strong>Nessuna prenotazione visibile in ${esc(formatMonthLabel(S.monthDate))}</strong>
      <p>Le celle chiuse non significano che le booking mancano: con i filtri attuali questo mese e vuoto. Se vuoi, cerco io il primo mese utile con prenotazioni.</p>
    </div>
  ` : '';

  const actionButtons = [];
  if (shouldShowVersionWarning) {
    actionButtons.push(`
      <button type="button" class="btn btn-primary btn-small" data-app-refresh="page">
        Aggiorna pagina
      </button>
    `);
  }
  if (shouldShow) {
    actionButtons.push(`
      <button
        type="button"
        class="btn btn-primary btn-small"
        data-month-jump="next-bookings"
        ${S.findingNextBookingMonth ? 'disabled' : ''}
      >${esc(S.findingNextBookingMonth ? 'Cerco il prossimo mese…' : 'Vai al prossimo mese con prenotazioni')}</button>
    `);
  }
  const actionHtml = actionButtons.length ? `<div class="month-notice-actions">${actionButtons.join('')}</div>` : '';

  ELS.monthNotice.innerHTML = `${versionHtml}${warningHtml}${noBookingsHtml}${actionHtml}`;
}

export function renderStates() {
  ELS.loadingState.classList.toggle('hidden', !S.loading);
  ELS.errorState.classList.toggle('hidden', !S.errorMessage);
  ELS.errorState.innerHTML = S.errorMessage ? `
    <h2>Errore di caricamento</h2>
    <p>${esc(S.errorMessage)}</p>
    <button type="button" class="btn btn-primary" id="retryBtn">Riprova</button>
  ` : '';
  ELS.errorState.querySelector('#retryBtn')?.addEventListener('click', handleRetryClick);

  const visibleRows = getFilteredVisibleApartmentRows();
  const shouldShowEmpty = !S.loading && !S.errorMessage && !visibleRows.length;
  ELS.emptyState.classList.toggle('hidden', !shouldShowEmpty);
  ELS.timelineShell.classList.toggle('hidden', shouldShowEmpty || !!S.errorMessage);
  ELS.mobileList.classList.toggle('hidden', shouldShowEmpty || !!S.errorMessage);
}

export function renderTimeline() {
  const monthDays = getMonthDays(S.monthDate);
  document.documentElement.style.setProperty('--days-count', String(monthDays.length));
  ELS.timelineHeader.innerHTML = buildTimelineHeader(monthDays);

  const grouped = groupFilteredVisibleRowsByCity();
  const rowsHtml = [];
  for (const group of grouped) {
    const isCollapsed = S.collapsedCities.has(String(group.city));
    rowsHtml.push(buildSectionRow(group, isCollapsed));
    if (!isCollapsed) {
      for (const row of group.rows) {
        rowsHtml.push(buildTimelineRow(row, monthDays));
      }
    }
  }
  ELS.timelineBody.innerHTML = rowsHtml.join('');

  bindTimelineEvents();
  updateTodayMarker(monthDays);
  syncInitialHorizontalViewport(monthDays);
  syncStickyTimelineHeader();
}

export function buildSectionRow(group, isCollapsed) {
  const rowsCount = group.rows.length;
  const toggleLabel = isCollapsed ? '+' : '−';
  return `
    <div class="section-row" data-city-section="${esc(group.city)}">
      <button
        type="button"
        class="city-toggle"
        data-toggle-city="${esc(group.city)}"
        aria-expanded="${String(!isCollapsed)}"
        aria-label="${isCollapsed ? 'Espandi' : 'Chiudi'} ${esc(group.city)}"
      >${toggleLabel}</button>
      <div class="section-row-copy">
        <span class="section-row-title">${esc(group.city)}</span>
        <span class="section-row-meta">${esc(String(rowsCount))} strutture</span>
      </div>
    </div>
  `;
}

export function buildTimelineHeader(monthDays) {
  return `
    <div class="timeline-grid">
      <div class="timeline-row">
        <div class="timeline-corner">Strutture</div>
        <div class="day-header-row">
          ${monthDays.map((date) => {
            const weekend = isWeekend(date) ? ' weekend' : '';
            const today = isSameDate(date, new Date()) ? ' today' : '';
            const weekday = formatWeekday(date);
            return `
              <div class="day-header${weekend}${today}">
                <div class="day-name">${esc(weekday)}</div>
                <div class="day-num">${esc(String(date.getDate()))}</div>
                <div class="day-subname">${esc(weekday.slice(0, 2))}</div>
              </div>
            `;
          }).join('')}
        </div>
      </div>
    </div>
  `;
}

export function buildTimelineRow(row, monthDays) {
  const isResidence = row.kind === 'residence';
  const residenceBookingCount = isResidence ? countVisibleBookingsForApartment(row.apartment.id) : 0;
  const showResidenceJump = isResidence && residenceBookingCount === 0;
  const labelTitle = isResidence
    ? `<strong>${esc(row.apartment.displayName)}</strong>`
    : esc(row.displayTitle || row.unit?.unit_label || row.apartment.displayName);
  const meta = isResidence
    ? `${row.apartment.city} · ${row.units.length} unita`
    : (row.displayMeta || `${row.apartment.city} · ${row.maxGuests || '—'} ospiti max`);
  const note = row.kind === 'unit'
    ? esc(row.displayNote || row.unit?.room_type_label || row.unit?.unit_label || '')
    : (isResidence ? 'Heatmap occupazione giornaliera' : '');

  return `
    <div class="timeline-grid">
      <div class="timeline-row ${isResidence ? 'is-residence' : ''}" data-row-kind="${esc(row.kind)}" data-apartment-id="${esc(row.apartment.id)}" ${row.unit ? `data-unit-id="${esc(row.unit.id)}"` : ''}>
        <div class="timeline-label">
          ${isResidence ? `<button type="button" class="residence-toggle" data-toggle-residence="${esc(row.apartment.id)}" aria-expanded="${String(S.expandedResidences.has(String(row.apartment.id)))}" aria-label="Espandi ${esc(row.apartment.displayName)}">${S.expandedResidences.has(String(row.apartment.id)) ? '−' : '+'}</button>` : '<span style="width:28px;flex:0 0 auto;"></span>'}
          <div class="label-content">
            <p class="label-title">${labelTitle}</p>
            <p class="label-meta">${esc(meta)}</p>
            ${note ? `<p class="label-note">${note}</p>` : ''}
            ${showResidenceJump ? `<p class="label-hint">Nessuna booking in ${esc(formatMonthLabel(S.monthDate))} per questo residence.</p>` : ''}
            ${showResidenceJump ? `
              <button
                type="button"
                class="btn btn-ghost btn-small residence-jump-btn"
                data-month-jump="apartment"
                data-apartment-id="${esc(row.apartment.id)}"
              >Vai alle prossime booking</button>
            ` : ''}
          </div>
        </div>
        <div class="timeline-days">
          ${row.kind === 'residence' ? buildHeatCells(row, monthDays) : buildDayCells(row, monthDays)}
          <div class="row-bars">${row.kind === 'residence' ? '' : buildBookingBars(row.renderableBookings || row.bookings, monthDays)}</div>
        </div>
      </div>
    </div>
  `;
}

export function buildHeatCells(row, monthDays) {
  const total = row.units.length || 1;
  return monthDays.map((date) => {
    const occupied = countOccupiedUnitsForDate(row.units, date);
    const unavailable = countUnavailableUnitsForDate(row.units, date);
    const ratio = total ? occupied / total : 0;
    const bucket = ratio === 0 ? 0 : ratio < 0.34 ? 1 : ratio < 0.67 ? 2 : ratio < 1 ? 3 : 4;
    const weekend = isWeekend(date) ? ' weekend' : '';
    const today = isSameDate(date, new Date()) ? ' today' : '';
    const closed = unavailable === total ? ' closed-all' : unavailable > 0 ? ' closed-some' : '';
    return `<div class="day-cell heat-cell heat-fill-${bucket}${weekend}${today}${closed}" aria-label="${occupied} occupate su ${total}${unavailable ? `, ${unavailable} non vendibili` : ''}">${occupied}/${total}</div>`;
  }).join('');
}

export function buildDayCells(row, monthDays) {
  return monthDays.map((date) => {
    const state = getDayAvailabilityState(row, date);
    const cellKey = `${row.unit?.id || ''}:${isoDateLocal(date)}`;
    const weekend = isWeekend(date) ? ' weekend' : '';
    const today = isSameDate(date, new Date()) ? ' today' : '';
    const unavailable = state.closed ? ' unavail' : '';
    const booked = state.hasBooking ? ' has-booking' : '';
    const unitRoomId = String(row.unit?.beds24_room_id || '').trim();
    const localOnly = !unitRoomId;
    const localOnlyOpen = !state.closed
      && !state.hasBooking
      && !state.hasInventory
      && localOnly
      && state.available !== false;
    const localOpen = localOnlyOpen ? ' local-open' : '';
    const priceTxt = !S.hidePrices && state.price != null
      ? `€${Math.round(Number(state.price))}`
      : '';
    const stayTxt = state.minStay != null && Number(state.minStay) > 1
      ? `${state.minStay}n`
      : '-';
    const showClosedPrice = state.closed && !state.hasBooking && Boolean(priceTxt);
    const localOnlyCell = localOnly && !state.hasBooking && !priceTxt ? ' local-only-cell' : '';
    const closedPriceClass = showClosedPrice ? ' show-closed-price' : '';
    const editable = (!state.supabaseHasBooking && S.isPmsEditor) ? ' editable' : '';
    const dragSelected = S.dragSelection.selectedCells.has(cellKey) ? ' drag-selected' : '';
    let content = '';
    if (state.closed) {
      if (showClosedPrice) {
        content = `
          <div class="cell-info">
            <span class="cell-price">${esc(priceTxt)}</span>
            <span class="cell-stay">${esc(stayTxt)}</span>
          </div>
          <span class="cell-badge" aria-hidden="true">×</span>
        `;
      } else if (localOnly && !state.hasBooking) {
        content = `<div class="cell-empty-state is-local-only">Solo int.</div>`;
      } else {
        content = `<span class="cell-badge" aria-hidden="true">${state.hasBooking ? '•' : '×'}</span>`;
      }
    } else if (!state.hasBooking) {
      if (priceTxt) {
        content = `
          <div class="cell-info">
            <span class="cell-price">${esc(priceTxt)}</span>
            <span class="cell-stay">${esc(stayTxt)}</span>
          </div>
        `;
      } else if (localOnly) {
        content = `<div class="cell-empty-state is-local-only">Solo int.</div>`;
      }
    }
    return `
      <div
        class="day-cell${weekend}${today}${unavailable}${booked}${localOpen}${localOnlyCell}${closedPriceClass}${editable}${dragSelected}"
        data-date="${esc(isoDateLocal(date))}"
        data-apartment-id="${esc(row.apartment.id)}"
        data-unit-id="${esc(row.unit?.id || '')}"
        aria-label="${esc(buildDayCellLabel(row, date, state))}"
      >${content}</div>
    `;
  }).join('');
}

export function buildBookingBars(bookings, monthDays) {
  const start = monthDays[0];
  const endExclusive = addDays(monthDays[monthDays.length - 1], 1);
  return bookings.map((booking) => {
    const span = bookingSpanWithinMonth(booking, start, endExclusive);
    if (!span) return '';
    const dayWidth = getDayWidth();
    const left = span.startIndex * dayWidth + 2;
    const width = Math.max(span.days * dayWidth - 4, dayWidth - 8);
    const channelClass = bookingChannelClass(booking);
    const isKekko = booking.isKekkoImported || isKekkoImportedBooking(booking);
    const kekkoClass = isKekko ? ' source-kekko' : '';
    const soft = ['new', 'request'].includes(booking.status) ? ' is-soft' : '';
    const canUseGuestLabel = isKekko || booking.channel_normalized !== 'block_or_internal';
    const guestLabel = canUseGuestLabel
      ? (booking.displayGuestName || booking.guest_last_name || booking.guest_first_name || '')
      : '';
    const segment = isKekko && booking.displaySegment ? `<span class="bar-segment">⇄ ${esc(booking.displaySegment)}</span>` : '';
    const label = S.hideGuests
      ? (booking.status === 'black' ? 'Bloccato' : 'Occupato')
      : guestLabel
      ? `${guestLabel} · ${Math.max(booking.guestCount || 0, 0)}p`
      : (booking.channel_normalized === 'block_or_internal'
        ? `${booking.status === 'black' ? 'CHIUSURA' : 'BLOCCO'}`
        : `Ospite · ${Math.max(booking.guestCount || 0, 0)}p`);
    const tooltip = buildBookingTooltip(booking);
    const beforeMark = span.continuesBefore ? '<span class="bar-chevron bar-chevron-left">‹</span>' : '';
    const afterMark = span.continuesAfter ? '<span class="bar-chevron bar-chevron-right">›</span>' : '';
    return `
      <button
        type="button"
        class="booking-bar ${channelClass}${kekkoClass}${soft}${span.continuesBefore ? ' continues-before' : ''}${span.continuesAfter ? ' continues-after' : ''}"
        data-booking-id="${esc(booking.beds24_booking_id)}"
        data-tooltip="${esc(tooltip)}"
        aria-label="${esc(tooltip)}"
        style="left:${left}px;width:${width}px;"
      >
        ${beforeMark}
        ${segment}
        <span class="bar-content"><span class="bar-label">${esc(label)}</span>${getBookingPhone(booking) ? `<span class="bar-phone">Tel. ${esc(getBookingPhone(booking))}</span>` : ''}</span>
        ${afterMark}
      </button>
    `;
  }).join('');
}

export function buildBookingTooltip(booking) {
  if (S.hideGuests) {
    return [
      booking.status === 'black' ? 'Bloccato' : 'Occupato',
      `${formatDate(booking.check_in)} → ${formatDate(booking.check_out)} · ${nightsBetween(booking.check_in, booking.check_out)} notti`,
    ].join('\n');
  }
  const guestLabel = booking.displayGuestName || booking.guest_last_name || booking.guest_first_name || 'Prenotazione';
  const channelText = booking.isKekkoImported || isKekkoImportedBooking(booking)
    ? 'Kekko / interno'
    : channelLabel(booking.channel_normalized, CHANNEL_CONFIG);
  return [
    `${guestLabel}${booking.displaySegment ? ` · ${booking.displaySegment}` : ''}`,
    `${formatDate(booking.check_in)} → ${formatDate(booking.check_out)} · ${nightsBetween(booking.check_in, booking.check_out)} notti`,
    `${channelText} · ${STATUS_LABELS[booking.status] || booking.status}`,
    `Telefono: ${getBookingPhone(booking) || (isBookingComBooking(booking) ? 'Non inviato da Booking.com (vedi Extranet o app Pulse)' : 'Non disponibile')}${booking.guest_phone_source === 'checkin' ? ' (dal check-in)' : ''}`,
    ...buildBookingFinancialTooltipLines(booking),
  ].join('\n');
}

export function bindTimelineEvents() {
  ELS.timelineBody.querySelectorAll('[data-toggle-city]').forEach((button) => {
    button.addEventListener('click', () => {
      const city = button.getAttribute('data-toggle-city');
      if (!city) return;
      if (S.collapsedCities.has(city)) {
        S.collapsedCities.delete(city);
      } else {
        S.collapsedCities.add(city);
      }
      renderTimeline();
      syncStickyTimelineHeader();
    });
  });

  ELS.timelineBody.querySelectorAll('[data-toggle-residence]').forEach((button) => {
    button.addEventListener('click', () => {
      const apartmentId = button.getAttribute('data-toggle-residence');
      const willExpand = !S.expandedResidences.has(apartmentId);
      if (S.expandedResidences.has(apartmentId)) {
        S.expandedResidences.delete(apartmentId);
      } else {
        S.expandedResidences.add(apartmentId);
      }
      renderTimeline();
      if (willExpand && countVisibleBookingsForApartment(apartmentId) === 0) {
        void jumpToNextMonthWithBookings({ apartmentId });
      }
    });
  });

  const bars = ELS.timelineBody.querySelectorAll('.booking-bar');
  bars.forEach((bar) => {
    const tooltip = bar.getAttribute('data-tooltip');
    bar.addEventListener('mouseenter', (event) => showTooltip(tooltip, event));
    bar.addEventListener('mousemove', (event) => moveTooltip(event));
    bar.addEventListener('mouseleave', hideTooltip);
    bar.addEventListener('focus', (event) => showTooltip(tooltip, event));
    bar.addEventListener('blur', hideTooltip);
    bar.addEventListener('click', () => openDrawer(bar.getAttribute('data-booking-id')));
  });

  if (S.isPmsEditor) {
    ensureDragMouseUpBinding();
    const editableCells = ELS.timelineBody.querySelectorAll('.day-cell.editable');
    editableCells.forEach((cell) => {
      cell.addEventListener('mousedown', (event) => {
        event.preventDefault();
        const unitId = cell.getAttribute('data-unit-id');
        const date = cell.getAttribute('data-date');
        if (!unitId || !date) return;
        dragStartCell = { unitId, date };
        S.dragSelection.active = true;
        S.dragSelection.startCell = { unitId, date };
        S.dragSelection.endCell = { unitId, date };
        S.dragSelection.selectedCells.clear();
        document.querySelectorAll('.day-cell.drag-selected').forEach((selectedCell) => {
          selectedCell.classList.remove('drag-selected');
        });
        cell.classList.add('drag-selected');
        S.dragSelection.selectedCells.add(`${unitId}:${date}`);
        syncDragSelectionToolbar();
      });

      cell.addEventListener('mouseenter', () => {
        if (!S.dragSelection.active || !dragStartCell) return;
        const unitId = cell.getAttribute('data-unit-id');
        const date = cell.getAttribute('data-date');
        if (!unitId || !date || unitId !== dragStartCell.unitId) return;

        const minDate = dragStartCell.date < date ? dragStartCell.date : date;
        const maxDate = dragStartCell.date < date ? date : dragStartCell.date;
        S.dragSelection.endCell = { unitId, date };
        S.dragSelection.selectedCells.clear();
        document.querySelectorAll('.day-cell.drag-selected').forEach((selectedCell) => {
          selectedCell.classList.remove('drag-selected');
        });
        ELS.timelineBody
          .querySelectorAll(`.day-cell.editable[data-unit-id="${unitId}"]`)
          .forEach((rowCell) => {
            const cellDate = rowCell.getAttribute('data-date');
            if (!cellDate) return;
            if (cellDate >= minDate && cellDate <= maxDate) {
              rowCell.classList.add('drag-selected');
              S.dragSelection.selectedCells.add(`${unitId}:${cellDate}`);
            }
          });
        syncDragSelectionToolbar();
      });

      cell.addEventListener('click', () => {
        if (Date.now() < suppressEditableClickUntil) return;

        const apartmentUnitId = cell.getAttribute('data-unit-id');
        const date = cell.getAttribute('data-date');
        const apartmentId = cell.getAttribute('data-apartment-id');
        if (!apartmentUnitId || !date) return;
        if (S.dragSelection.selectedCells.size > 1) return;

        const unit = S.unitMap.get(String(apartmentUnitId));
        if (!unit) return;

        const apartment = S.apartmentMap.get(String(apartmentId));
        const apartmentLabel = apartment?.displayName || '—';
        const state = getDayAvailabilityState(
          {
            unit,
            bookings: S.bookingsByUnit.get(String(apartmentUnitId)) || [],
          },
          new Date(`${date}T12:00:00`),
        );

        window._calendarioEditModal?.open?.({
          apartmentUnitId,
          date,
          currentPrice: state.price ?? null,
          currentMinStay: state.minStay ?? null,
          currentClosed: state.closed === true,
          apartmentLabel,
        });
      });
    });
  } else {
    syncDragSelectionToolbar();
  }
}

export function renderMobileList() {
  const allowedApartmentIds = getAvailableApartmentIdsByFilter();
  const groups = groupVisibleBookingsForMobile().filter((group) => allowedApartmentIds.has(String(group.apartment.id)));
  ELS.mobileList.innerHTML = groups.length ? groups.map((group) => `
    <article class="mobile-card">
      <h3>${esc(group.apartment.displayName)}</h3>
      <p class="mobile-meta">${esc(group.apartment.city)} · ${esc(group.meta)}</p>
      ${group.bookings.map((booking) => `
        <div class="mobile-booking">
          <span class="pill">${esc(booking.isKekkoImported ? 'Kekko' : channelLabel(booking.channel_normalized, CHANNEL_CONFIG))}</span>
          <h4>${esc(booking.displayGuestName || booking.guest_last_name || booking.guest_first_name || 'BLOCCO')}</h4>
          <p class="mobile-meta">${formatDate(booking.check_in)} → ${formatDate(booking.check_out)} · ${nightsBetween(booking.check_in, booking.check_out)} notti</p>
          <p class="mobile-meta">${esc(STATUS_LABELS[booking.status] || booking.status)} · ${esc(booking.unitPresentation?.title || booking.unit?.unit_label || '—')}</p>
          ${S.hidePrices ? '' : `<p class="mobile-meta">${esc(buildBookingFinancialTooltipLines(booking).join(' · '))}</p>`}
          ${S.hideGuests ? '' : `<p class="mobile-meta booking-phone">Telefono: ${renderBookingPhone(booking)}</p>`}
          <button type="button" class="btn btn-ghost btn-small" data-mobile-booking="${esc(booking.beds24_booking_id)}">Apri dettagli</button>
        </div>
      `).join('')}
    </article>
  `).join('') : '';

  ELS.mobileList.querySelectorAll('[data-mobile-booking]').forEach((button) => {
    button.addEventListener('click', () => openDrawer(button.getAttribute('data-mobile-booking')));
  });
}

export function renderDrawer() {
  const booking = S.bookingMap.get(String(S.selectedBookingId));
  if (!booking) return;
  const localOnlyBooking = isLocalOnlyBooking(booking);
  const financials = getFinancialsForBooking(booking);
  const guestLabel = booking.displayGuestName || [booking.guest_first_name, booking.guest_last_name].filter(Boolean).join(' ') || booking.beds24_booking_id;
  const isBuildOutdated = Boolean(String(S.versionWarning || '').trim());
  const drawerWarningHtml = isBuildOutdated ? `
    <div class="drawer-inline-warning">
      ${esc(S.versionWarning).replace(/\n/g, '<br>')}
    </div>
  ` : '';
  const actionsHtml = S.isPmsEditor && booking?.beds24_booking_id
    ? `
      ${drawerWarningHtml}
      <div class="drawer-booking-actions">
        <button type="button" class="btn btn-primary" data-action="edit-booking" data-booking-id="${esc(booking.beds24_booking_id)}" ${isBuildOutdated ? 'disabled' : ''}>
          Modifica
        </button>
        <button type="button" class="btn btn-secondary" data-action="move-booking" data-booking-id="${esc(booking.beds24_booking_id)}" ${isBuildOutdated ? 'disabled' : ''}>
          Sposta appartamento
        </button>
        <button type="button" class="btn btn-danger" data-action="cancel-booking" data-booking-id="${esc(booking.beds24_booking_id)}" ${isBuildOutdated ? 'disabled' : ''}>
          Cancella
        </button>
      </div>
    `
    : '';

  if (S.hideGuests) {
    // Occupied/free only: dates and apartment. No guest, contacts, channel, price, ids, tracking, notes.
    ELS.drawerTitle.textContent = booking.status === 'black' ? 'Bloccato' : 'Occupato';
    ELS.drawerBody.innerHTML = `
      <div class="detail-grid">
        <section class="detail-block">
          <h3>Soggiorno</h3>
          <dl class="detail-list">
            ${detailRow('Stato', booking.status === 'black' ? 'Bloccato' : 'Occupato')}
            ${detailRow('Dal', formatDate(booking.check_in))}
            ${detailRow('Al', formatDate(booking.check_out))}
            ${detailRow('Notti', String(nightsBetween(booking.check_in, booking.check_out)))}
          </dl>
        </section>
        <section class="detail-block">
          <h3>Alloggio</h3>
          <dl class="detail-list">
            ${detailRow('Appartamento', booking.apartment?.displayName || '—')}
          </dl>
        </section>
      </div>
    `;
    ELS.bookingDrawer.classList.add('open');
    ELS.bookingDrawer.setAttribute('aria-hidden', 'false');
    ELS.drawerBackdrop.classList.remove('hidden');
    return;
  }

  ELS.drawerTitle.textContent = booking.displaySegment ? `${guestLabel} · ${booking.displaySegment}` : guestLabel;
  ELS.drawerBody.innerHTML = `
    <div class="detail-grid">
      <section class="detail-block">
        <h3>Identita</h3>
        <dl class="detail-list">
          ${detailRow(localOnlyBooking ? 'ID interno' : 'ID prenotazione', booking.beds24_booking_id)}
          ${detailRow('Ospite', guestLabel || '—')}
          <div class="detail-row"><dt>Email</dt><dd class="booking-phone">${renderBookingEmail(booking)}</dd></div>
          <div class="detail-row"><dt>Telefono</dt><dd class="booking-phone">${renderBookingPhone(booking)}</dd></div>
        </dl>
      </section>
      <section class="detail-block">
        <h3>Soggiorno</h3>
        <dl class="detail-list">
          ${detailRow('Check-in', formatDate(booking.check_in))}
          ${detailRow('Check-out', formatDate(booking.check_out))}
          ${detailRow('Notti', String(nightsBetween(booking.check_in, booking.check_out)))}
          ${detailRow('Adulti / bambini', `${booking.num_adults || 0} / ${booking.num_children || 0}`)}
        </dl>
      </section>
      <section class="detail-block">
        <h3>Canale e stato</h3>
        <dl class="detail-list">
          ${detailRow('Canale raw', booking.channel || '—')}
          ${detailRow('Canale normalizzato', booking.isKekkoImported ? 'Kekko / interno' : channelLabel(booking.channel_normalized, CHANNEL_CONFIG))}
          ${detailRow('Stato', STATUS_LABELS[booking.status] || booking.status)}
          ${S.hidePrices ? '' : `
          ${detailRow('Lordo', formatBookingMoney(financials.gross, booking.currency))}
          ${detailRow('Trattenuta piattaforma', formatBookingMoney(financials.commission, booking.currency))}
          ${financials.verified?.tax ? detailRow('Tassa soggiorno esclusa dal netto', formatBookingMoney(financials.verified.tax, booking.currency)) : ''}
          ${financials.verified?.adjustment ? detailRow('Differenza pagamento', formatBookingMoney(financials.verified.adjustment, booking.currency)) : ''}
          ${detailRow('Netto', formatBookingMoney(financials.net, booking.currency))}
          ${financials.verified ? detailRow(`Verifica ${financials.verified.date}`, financials.verified.status) : ''}
          `}
        </dl>
      </section>
      <section class="detail-block">
        <h3>Alloggio</h3>
        <dl class="detail-list">
          ${detailRow('Apartment', booking.apartment?.displayName || '—')}
          ${detailRow('Apartment ID', booking.apartment_id || '—')}
          ${detailRow('Unita', booking.unitPresentation?.title || booking.unit?.unit_label || '—')}
          ${detailRow('Apartment unit ID', booking.apartment_unit_id || '—')}
        </dl>
      </section>
      <section class="detail-block">
        <h3>Tracciamento</h3>
        <dl class="detail-list">
          ${detailRow('Creato sorgente', formatDateTime(booking.source_created_at))}
          ${detailRow('Aggiornato sorgente', formatDateTime(booking.source_updated_at))}
          ${detailRow('Sincronizzato', formatDateTime(booking.synced_at))}
          ${detailRow('Note', getPrimaryBookingNote(booking) || '—')}
        </dl>
      </section>
    </div>
    ${actionsHtml}
  `;

  ELS.drawerBody.querySelectorAll('[data-action="edit-booking"]').forEach((button) => {
    button.addEventListener('click', () => {
      if (isBuildOutdated) return;
      const bookingId = button.getAttribute('data-booking-id');
      const targetBooking = S.bookings.find((item) => String(item.beds24_booking_id) === String(bookingId));
      if (!targetBooking) {
        alert('Booking non trovata');
        return;
      }
      window._calendarioBookingForm?.openUpdate?.(targetBooking);
    });
  });

  ELS.drawerBody.querySelectorAll('[data-action="move-booking"]').forEach((button) => {
    button.addEventListener('click', () => {
      if (isBuildOutdated) return;
      const bookingId = button.getAttribute('data-booking-id');
      const targetBooking = S.bookings.find((item) => String(item.beds24_booking_id) === String(bookingId));
      if (!targetBooking) {
        alert('Booking non trovata');
        return;
      }
      window._calendarioBookingForm?.openUpdate?.(targetBooking, { allowApartmentChange: true });
    });
  });

  ELS.drawerBody.querySelectorAll('[data-action="cancel-booking"]').forEach((button) => {
    button.addEventListener('click', async () => {
      if (isBuildOutdated) return;
      const bookingId = button.getAttribute('data-booking-id');
      const targetBooking = S.bookings.find((item) => String(item.beds24_booking_id) === String(bookingId));
      if (!targetBooking) return;

      const confirmed = confirm(
        `Cancellare booking di ${targetBooking.guest_first_name || ''} ${targetBooking.guest_last_name || ''}\n`
        + `dal ${targetBooking.check_in?.slice(0, 10)} al ${targetBooking.check_out?.slice(0, 10)}?\n\n`
        + 'Questa operazione non è reversibile.',
      );
      if (!confirmed) return;

      try {
        const token = S.session?.access_token;
        const response = await fetch('/.netlify/functions/beds24-push-booking', {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            Authorization: `Bearer ${token}`,
          },
          body: JSON.stringify({
            operation: 'delete',
            booking: {
              beds24_booking_id: bookingId,
              apartment_unit_id: targetBooking.apartment_unit_id || undefined,
              arrival: targetBooking.check_in?.slice(0, 10) || undefined,
              departure: targetBooking.check_out?.slice(0, 10) || undefined,
            },
          }),
        });
        const result = await response.json().catch(() => ({}));
        if (!response.ok || !result.success) {
          throw new Error(result.error || 'Cancellazione fallita');
        }
        const baseMessage = result.beds24_updated === false
          ? 'Prenotazione interna cancellata'
          : 'Prenotazione cancellata';
        alert(result.warning ? `${baseMessage}\n\nAttenzione: ${result.warning}` : baseMessage);
        await window._calendarioBookingForm?.reloadAndCloseDrawer?.();
      } catch (error) {
        console.error('[BOOKING-CANCEL-FAIL]', error);
        alert(`Errore: ${error.message}`);
      }
    });
  });

  ELS.bookingDrawer.classList.add('open');
  ELS.bookingDrawer.setAttribute('aria-hidden', 'false');
  ELS.drawerBackdrop.classList.remove('hidden');
}

export function detailRow(label, value) {
  return `<div class="detail-row"><dt>${esc(label)}</dt><dd>${esc(value)}</dd></div>`;
}

export function openDrawer(bookingId) {
  S.selectedBookingId = bookingId;
  renderDrawer();
  const booking = S.bookingMap.get(String(bookingId));
  if (!booking || S.hideGuests) return;
  void enrichBookingContacts(booking).then((enriched) => {
    if (String(S.selectedBookingId) === String(bookingId) && enriched) {
      renderDrawer();
    }
  }).catch((error) => {
    console.warn('calendar booking contacts unavailable', error);
  });
}

export function closeDrawer() {
  S.selectedBookingId = null;
  ELS.bookingDrawer.classList.remove('open');
  ELS.bookingDrawer.setAttribute('aria-hidden', 'true');
  ELS.drawerBackdrop.classList.add('hidden');
}

export function openOrphanModal() {
  ELS.orphanModal.classList.remove('hidden');
  ELS.orphanModal.setAttribute('aria-hidden', 'false');
}

export function closeOrphanModal() {
  ELS.orphanModal.classList.add('hidden');
  ELS.orphanModal.setAttribute('aria-hidden', 'true');
}

export function renderOrphanModalBody() {
  ELS.orphanModalTitle.textContent = S.orphanCount ? `${S.orphanCount} conflitti aperti` : 'Nessun conflitto';
  if (!S.orphanCount) {
    ELS.orphanModalBody.innerHTML = '<p>Nessuna prenotazione in conflitto nel dataset corrente.</p>';
    return;
  }

  ELS.orphanModalBody.innerHTML = `
    <table class="orphan-table">
      <thead>
        <tr>
          <th>Booking ID</th>
          <th>Property</th>
          <th>Room</th>
          <th>Check-in</th>
          <th>Check-out</th>
          <th>Canale</th>
          <th>Stato</th>
          <th>Motivo</th>
        </tr>
      </thead>
      <tbody>
        ${S.orphanRows.map((row) => `
          <tr>
            <td>${esc(row.beds24_booking_id)}</td>
            <td>${esc(row.beds24_property_id || '—')}</td>
            <td>${esc(row.beds24_room_id || '—')}</td>
            <td>${esc(formatDate(row.check_in))}</td>
            <td>${esc(formatDate(row.check_out))}</td>
            <td>${esc(channelLabel(row.channel_normalized, CHANNEL_CONFIG))}</td>
            <td>${esc(STATUS_LABELS[row.status] || row.status)}</td>
            <td>${esc(row.reason || '—')}</td>
          </tr>
        `).join('')}
      </tbody>
    </table>
  `;
}

export function showTooltip(text, event) {
  if (!text) return;
  ELS.tooltip.textContent = text;
  ELS.tooltip.classList.remove('hidden');
  moveTooltip(event);
}

export function moveTooltip(event) {
  if (ELS.tooltip.classList.contains('hidden')) return;
  ELS.tooltip.style.left = `${Math.min(window.innerWidth - 320, event.clientX + 16)}px`;
  ELS.tooltip.style.top = `${Math.min(window.innerHeight - 80, event.clientY + 16)}px`;
}

export function hideTooltip() {
  ELS.tooltip.classList.add('hidden');
}

registerRenderBindings({
  renderAll,
  renderFilters,
  renderStaticShell,
  renderSyncMeta,
  closeDrawer,
  openOrphanModal,
  closeOrphanModal,
});

function updateTodayMarker(monthDays) {
  const marker = ELS.todayMarker;
  if (!marker) return;
  const today = new Date();
  const todayIndex = monthDays.findIndex((date) => isSameDate(date, today));
  if (todayIndex < 0) {
    marker.classList.remove('visible');
    marker.dataset.baseLeft = '';
    return;
  }
  const dayWidth = getDayWidth();
  const labelWidth = parseInt(
    getComputedStyle(document.documentElement).getPropertyValue('--label-width').trim(),
    10
  ) || 320;
  const baseLeft = labelWidth + (todayIndex * dayWidth);
  const scrollLeft = ELS.timelineScroll?.scrollLeft || 0;
  marker.dataset.baseLeft = String(baseLeft);
  marker.style.left = `${baseLeft - scrollLeft}px`;
  marker.classList.add('visible');
}

function syncInitialHorizontalViewport(monthDays) {
  const timelineScroll = ELS.timelineScroll;
  const timelineHeader = ELS.timelineHeader;
  if (!timelineScroll || !timelineHeader) return;

  const grid = timelineHeader.querySelector('.timeline-grid');
  const contentWidth = grid?.scrollWidth || timelineScroll.scrollWidth || 0;
  const monthKey = `${S.monthDate.getFullYear()}-${String(S.monthDate.getMonth() + 1).padStart(2, '0')}`;
  const previousKey = timelineScroll.dataset.monthKey || '';
  let desiredScrollLeft;

  const today = new Date();
  const isCurrentMonth = (
    S.monthDate.getFullYear() === today.getFullYear()
    && S.monthDate.getMonth() === today.getMonth()
  );

  if (previousKey !== monthKey) {
    timelineScroll.dataset.monthKey = monthKey;
    if (isCurrentMonth) {
      const todayIndex = monthDays.findIndex((date) => isSameDate(date, today));
      if (todayIndex >= 0) {
        desiredScrollLeft = Math.max(0, (todayIndex - 3) * getDayWidth());
      } else {
        desiredScrollLeft = 0;
      }
    } else {
      desiredScrollLeft = 0;
    }
  }

  requestAnimationFrame(() => {
    syncTimelineScrollChrome({ contentWidth, desiredScrollLeft });
    updateTodayMarker(monthDays);
  });
}

function ensureDragMouseUpBinding() {
  if (dragMouseUpBound) return;
  dragMouseUpBound = true;
  document.addEventListener('mouseup', () => {
    if (!S.dragSelection.active) return;
    S.dragSelection.active = false;
    dragStartCell = null;
    if (S.dragSelection.selectedCells.size > 1) {
      suppressEditableClickUntil = Date.now() + 200;
    } else if (S.dragSelection.selectedCells.size <= 1) {
      S.dragSelection.selectedCells.clear();
      document.querySelectorAll('.day-cell.drag-selected').forEach((selectedCell) => {
        selectedCell.classList.remove('drag-selected');
      });
    }
    syncDragSelectionToolbar();
  });
}

// Booking.com stopped sending guest phones to channel managers on 28 Sep 2026
// (developers.booking.com, Reservations API changelog). Show where to find it.
function isBookingComBooking(booking) {
  if (booking?.isKekkoImported) return false;
  const normalized = String(booking?.channel_normalized || '').trim().toLowerCase();
  return normalized === 'booking' || normalized === 'booking.com';
}

export function renderBookingEmail(booking) {
  const email = String(booking?.guest_email || '').trim();
  if (!email) return '—';
  if (!/^[^\s@<>"']+@[^\s@<>"']+\.[^\s@<>"']+$/.test(email)) return esc(email);
  const note = /@guest\.booking\.com$/i.test(email)
    ? '<small class="phone-source">Email anonima Booking.com: il messaggio arriva all’ospite</small>'
    : '';
  return `<a href="mailto:${esc(email)}">${esc(email)}</a>${note}`;
}

export function renderBookingPhone(booking) {
  const phone = getBookingPhone(booking);
  if (!phone && isBookingComBooking(booking)) {
    return 'Non disponibile<small class="phone-source phone-help">Dal 28/09/2026 Booking.com non invia più il numero a Beds24. Lo trovi nell’Extranet Booking.com o nell’app Pulse (apri la prenotazione → Mostra numero). Puoi anche scrivere all’ospite dalla chat Booking.com o all’email qui sopra. Se l’ospite fa il check-in online, il numero comparirà qui.</small>';
  }
  if (!phone) return 'Non disponibile';
  const target = phoneDialTarget(phone);
  const contact = target ? `<a href="${esc(target)}">${esc(phone)}</a>` : esc(phone);
  return contact + (booking.guest_phone_source === 'checkin' ? '<small class="phone-source">Fornito dall’ospite nel check-in</small>' : '');
}
