const MONTEFELTRO_PROTECTED_ROOM_IDS = new Set(['674178', '674179', '674180']);
const MONTEFELTRO_PROTECTION_DATE_FROM = '2026-06-01';
const MONTEFELTRO_PROTECTION_DATE_TO = '2026-09-30';
const PORTFOLIO_PRICELABS_PROTECTED_ROOM_IDS = new Set([
  '324753', '324755', '673551', '673920', '673924', '673960', '673961', '673965',
  '673991', '673993', '674001', '674006', '674012', '674013', '674015', '674024',
  '674029', '674050', '674080', '674092', '674102', '674105', '674134', '674163',
  '674164', '674165', '674168', '674169', '674178', '674182', '674231', '674232',
  '678976', '683448', '683925', '683926', '683928', '683929', '694148', '694705',
  '695317', '702639', '702868', '702869', '702870', '702957', '702958', '702959',
  '702960', '703205', '703206', '703207', '703436', '703437', '703515', '703516',
  '703803', '703804', '703805', '703806', '703807', '703808', '703809', '707327',
  '707619', '707803',
]);
const PORTFOLIO_PRICELABS_PROTECTION_DATE_FROM = '2026-07-23';
const PORTFOLIO_PRICELABS_PROTECTION_DATE_TO = '2099-12-31';
const VILLA_MARGHERITA_PROTECTED_ROOM_IDS = new Set([
  '674172', '674173', '674174', '674391', '674392',
  '702639', '702868', '702869', '702870',
  '702957', '702958', '702959', '702960',
  '703205', '703206', '703207',
  '703436', '703437', '703515', '703516',
]);
const VILLA_MARGHERITA_PROTECTION_DATE_FROM = '2026-07-23';
const VILLA_MARGHERITA_PROTECTION_DATE_TO = '2099-12-31';

const PRICE_LABS_MIN_STAY_PROTECTION_RULES = [
  {
    propertyLabel: 'Residence Montefeltro',
    roomIds: MONTEFELTRO_PROTECTED_ROOM_IDS,
    dateFrom: MONTEFELTRO_PROTECTION_DATE_FROM,
    dateTo: MONTEFELTRO_PROTECTION_DATE_TO,
  },
  {
    propertyLabel: 'Villa Margherita',
    roomIds: VILLA_MARGHERITA_PROTECTED_ROOM_IDS,
    dateFrom: VILLA_MARGHERITA_PROTECTION_DATE_FROM,
    dateTo: VILLA_MARGHERITA_PROTECTION_DATE_TO,
  },
  {
    propertyLabel: 'Portafoglio PriceLabs',
    roomIds: PORTFOLIO_PRICELABS_PROTECTED_ROOM_IDS,
    dateFrom: PORTFOLIO_PRICELABS_PROTECTION_DATE_FROM,
    dateTo: PORTFOLIO_PRICELABS_PROTECTION_DATE_TO,
  },
];

function isIsoDate(value) {
  return /^\d{4}-\d{2}-\d{2}$/.test(String(value || ''));
}

function parseIsoDateUtc(value) {
  return new Date(`${value}T00:00:00.000Z`);
}

function formatIsoDateUtc(date) {
  return date.toISOString().slice(0, 10);
}

function addDaysUtc(date, days) {
  const next = new Date(date.getTime());
  next.setUTCDate(next.getUTCDate() + days);
  return next;
}

function getPriceLabsProtectionRuleByRoomId(roomId) {
  const normalizedRoomId = String(roomId || '').trim();
  return PRICE_LABS_MIN_STAY_PROTECTION_RULES.find((rule) => rule.roomIds.has(normalizedRoomId)) || null;
}

function isProtectedDateForRule(rule, date) {
  return isIsoDate(date)
    && Boolean(rule)
    && date >= rule.dateFrom
    && date <= rule.dateTo;
}

function isMontefeltroProtectedRoomId(roomId) {
  const rule = getPriceLabsProtectionRuleByRoomId(roomId);
  return Boolean(rule && rule.propertyLabel === 'Residence Montefeltro');
}

function isMontefeltroProtectedDate(date) {
  return isProtectedDateForRule({
    dateFrom: MONTEFELTRO_PROTECTION_DATE_FROM,
    dateTo: MONTEFELTRO_PROTECTION_DATE_TO,
  }, date);
}

function isMontefeltroProtectedRoomDate(roomId, date) {
  return isProtectedDateForRule(getPriceLabsProtectionRuleByRoomId(roomId), date);
}

function splitDateRangeByPriceLabsProtection(dateFrom, dateTo, rule) {
  if (!isIsoDate(dateFrom) || !isIsoDate(dateTo) || dateFrom > dateTo) {
    return [{ dateFrom, dateTo, protected: false }];
  }

  const segments = [];
  let segmentStart = dateFrom;
  let currentProtected = isProtectedDateForRule(rule, dateFrom);

  for (
    let date = addDaysUtc(parseIsoDateUtc(dateFrom), 1);
    formatIsoDateUtc(date) <= dateTo;
    date = addDaysUtc(date, 1)
  ) {
    const iso = formatIsoDateUtc(date);
    const nextProtected = isProtectedDateForRule(rule, iso);
    if (nextProtected === currentProtected) continue;

    segments.push({
      dateFrom: segmentStart,
      dateTo: formatIsoDateUtc(addDaysUtc(date, -1)),
      protected: currentProtected,
    });
    segmentStart = iso;
    currentProtected = nextProtected;
  }

  segments.push({
    dateFrom: segmentStart,
    dateTo,
    protected: currentProtected,
  });

  return segments;
}

function hasRequestPayloadFields(change) {
  return Object.keys(change || {}).some((key) => (
    key !== 'apartment_unit_id'
    && key !== 'date_from'
    && key !== 'date_to'
    && change[key] !== undefined
  ));
}

function hasCalendarEntryPayloadFields(entry) {
  return Object.keys(entry || {}).some((key) => (
    key !== 'from'
    && key !== 'to'
    && entry[key] !== undefined
  ));
}

function sanitizeRequestedChangesForMontefeltroPriceLabs(changes, unitMap) {
  const effectiveChanges = [];
  const ignoredMinStaySegments = [];

  for (const change of changes || []) {
    const unit = unitMap.get(change?.apartment_unit_id);
    const roomId = String(unit?.beds24_room_id || '').trim();
    const rule = getPriceLabsProtectionRuleByRoomId(roomId);
    if (change?.min_stay === undefined || !rule) {
      effectiveChanges.push(change);
      continue;
    }

    const segments = splitDateRangeByPriceLabsProtection(change.date_from, change.date_to, rule);
    for (const segment of segments) {
      const nextChange = {
        ...change,
        date_from: segment.dateFrom,
        date_to: segment.dateTo,
      };

      if (!segment.protected) {
        effectiveChanges.push(nextChange);
        continue;
      }

      ignoredMinStaySegments.push({
        property_label: rule.propertyLabel,
        apartment_unit_id: change.apartment_unit_id,
        room_id: roomId,
        date_from: segment.dateFrom,
        date_to: segment.dateTo,
        min_stay: change.min_stay,
      });
      delete nextChange.min_stay;
      if (hasRequestPayloadFields(nextChange)) {
        effectiveChanges.push(nextChange);
      }
    }

  }

  return {
    effectiveChanges,
    ignoredMinStaySegments,
    warning: buildPriceLabsMinStayWarning(ignoredMinStaySegments),
  };
}

function sanitizeCalendarEntriesForMontefeltroPriceLabs(roomId, entries) {
  const normalizedRoomId = String(roomId || '').trim();
  const rule = getPriceLabsProtectionRuleByRoomId(normalizedRoomId);
  if (!rule) {
    return {
      effectiveEntries: entries || [],
      ignoredMinStaySegments: [],
      warning: '',
    };
  }

  const effectiveEntries = [];
  const ignoredMinStaySegments = [];

  for (const entry of entries || []) {
    if (entry?.minStay === undefined) {
      effectiveEntries.push(entry);
      continue;
    }

    const segments = splitDateRangeByPriceLabsProtection(entry.from, entry.to, rule);
    for (const segment of segments) {
      const nextEntry = {
        ...entry,
        from: segment.dateFrom,
        to: segment.dateTo,
      };

      if (!segment.protected) {
        effectiveEntries.push(nextEntry);
        continue;
      }

      ignoredMinStaySegments.push({
        property_label: rule.propertyLabel,
        room_id: normalizedRoomId,
        date_from: segment.dateFrom,
        date_to: segment.dateTo,
        min_stay: entry.minStay,
      });
      delete nextEntry.minStay;
      if (hasCalendarEntryPayloadFields(nextEntry)) {
        effectiveEntries.push(nextEntry);
      }
    }

  }

  return {
    effectiveEntries,
    ignoredMinStaySegments,
    warning: buildPriceLabsMinStayWarning(ignoredMinStaySegments),
  };
}

function buildPriceLabsMinStayWarning(ignoredMinStaySegments) {
  if (!Array.isArray(ignoredMinStaySegments) || !ignoredMinStaySegments.length) return '';
  const protectedLabels = [...new Set(
    ignoredMinStaySegments
      .map((item) => String(item?.property_label || '').trim())
      .filter(Boolean)
  )];

  const segments = protectedLabels.map((label) => {
    if (label === 'Residence Montefeltro') {
      return `${label}: min stay gestito da PriceLabs dal ${MONTEFELTRO_PROTECTION_DATE_FROM} al ${MONTEFELTRO_PROTECTION_DATE_TO}`;
    }
    if (label === 'Villa Margherita') {
      return `${label}: min stay gestito da PriceLabs dal ${VILLA_MARGHERITA_PROTECTION_DATE_FROM} in poi`;
    }
    if (label === 'Portafoglio PriceLabs') {
      return `${label}: min stay gestito da PriceLabs dal ${PORTFOLIO_PRICELABS_PROTECTION_DATE_FROM} in poi`;
    }
    return label;
  });

  return `${segments.join('. ')}. Le richieste manuali di min stay su queste date sono state ignorate.`;
}

module.exports = {
  MONTEFELTRO_PROTECTED_ROOM_IDS,
  MONTEFELTRO_PROTECTION_DATE_FROM,
  MONTEFELTRO_PROTECTION_DATE_TO,
  PORTFOLIO_PRICELABS_PROTECTED_ROOM_IDS,
  PORTFOLIO_PRICELABS_PROTECTION_DATE_FROM,
  PORTFOLIO_PRICELABS_PROTECTION_DATE_TO,
  VILLA_MARGHERITA_PROTECTED_ROOM_IDS,
  VILLA_MARGHERITA_PROTECTION_DATE_FROM,
  VILLA_MARGHERITA_PROTECTION_DATE_TO,
  PRICE_LABS_MIN_STAY_PROTECTION_RULES,
  getPriceLabsProtectionRuleByRoomId,
  isMontefeltroProtectedRoomId,
  isMontefeltroProtectedDate,
  isMontefeltroProtectedRoomDate,
  splitDateRangeByPriceLabsProtection,
  sanitizeRequestedChangesForMontefeltroPriceLabs,
  sanitizeCalendarEntriesForMontefeltroPriceLabs,
  buildPriceLabsMinStayWarning,
};
