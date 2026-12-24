export const sharedFunctionSites = {};

export const siteRegistry = {
  'fatt-docs': {
    label: 'Fatturazione + Documenti',
    envVar: 'SITE_URL_FATT_DOCS',
    fallbackUrl: 'https://fatture.illupoaffitta.com',
    entryPage: 'backoffice.html',
    pages: [
      'backoffice.html',
      'backoffice-documenti.html',
    ],
    assets: [
      'js/legacy-host-redirect.js',
      'js/site-links.js',
      'js/supabase-client.js',
      'comuni.csv',
      'stati.csv',
    ],
    functions: [
      'auto-send-istat',
      'build-istat-monthly',
      'create-fattura-fic-fatt-docs',
      'create-fattura-from-text',
      'export-alloggiati-report',
      'export-istat-marche-xml',
      'export-istat-ross1000-xml',
      'export-istat-vda-summary',
      'get-checkin-document-url',
      'save-istat-config-fatt-docs',
      'send-alloggiati',
      'send-istat-ross1000',
      'submit-public-invoice-documents',
      'transcribe-invoice-audio',
    ],
    includedFiles: [
      'manifest.json',
      'privacy-policy.html',
    ],
  },
  operativita: {
    label: 'Richieste + Beds24 + Messaggi',
    envVar: 'SITE_URL_OPERATIVITA',
    fallbackUrl: 'https://operativita.illupoaffitta.com',
    entryPage: 'backoffice-operativita.html',
    pages: [
      'backoffice-operativita.html',
      'backoffice-richieste.html',
      'backoffice-beds24-messaggi.html',
      'backoffice-beds24-reviews.html',
    ],
    assets: [
      'js/site-links.js',
      'js/supabase-client.js',
      'js/backoffice-operativita.js',
    ],
    functions: [
      'beds24-review-drafts',
      'cron-review-drafts',
      'daily-checkin-checkout-notify',
      'get-backoffice-richieste',
      'get-operativita-apartments',
    ],
  },
  portale: {
    label: 'Portale',
    envVar: 'SITE_URL_PORTALE',
    fallbackUrl: 'https://checkin.illupoaffitta.com',
    entryPage: 'index.html',
    pages: [
      'backoffice-portale.html',
      'portale.html',
      'index.html',
      'carica-documenti-fattura.html',
      'upsell.html',
    ],
    assets: [
      'assets/checkin-country-iso.json',
      'comuni.csv',
      'js/checkin-comuni-fallback.js',
      'js/checkin-payment-gate.js',
      'js/checkin-simplified-details.js',
      'js/checkin-upload-retry.js',
      'js/legacy-host-redirect.js',
      'js/site-links.js',
      'js/supabase-client.js',
      'stati.csv',
    ],
    functions: [
      'apply-apartment-links',
      'audit-apartment-links',
      'authorize-public-checkin-documents',
      'create-public-checkin-emergency-token',
      'create-public-tourist-tax-stripe-checkout',
      'create-upsell-checkout',
      'create-public-checkin-upload-urls',
      'get-backoffice-portale-data',
      'get-public-portal-data',
      'get-public-tourist-tax-stripe-session',
      'get-upsell-offer',
      'lookup-comuni',
      'log-legacy-redirect',
      'ocr',
      'recover-public-checkin',
      'revenue-optimizer',
      'save-istat-config-portale',
      'send-upsell-offers',
      'submit-public-checkin',
      'translate-apartment-info',
      'upload-public-checkin-chunk',
      'upsell-stripe-webhook',
      'upsell-whatsapp-alerts',
      'verify-public-tourist-tax-payment',
      'verify-upsell-checkout',
    ],
    includedFiles: [
      'manifest.json',
      'privacy-policy.html',
      'scripts/revenue-optimizer.mjs',
    ],
  },
  contabilita: {
    label: 'Contabilita',
    envVar: 'SITE_URL_CONTABILITA',
    fallbackUrl: 'https://contabilita.illupoaffitta.com',
    entryPage: 'backoffice-contabilita.html',
    pages: [
      'backoffice-contabilita.html',
      'backoffice-amministrazione-appartamenti.html',
    ],
    assets: [
      'js/supabase-client.js',
    ],
    functions: [
      'create-contract-registration-accounting',
      'create-fattura-fic-contabilita',
      'create-owner-payment-accounting',
      'inbound-bollette-email',
      'inbound-bollette-telegram',
      'inbound-contabilita-email',
      'monthly-export-commercialista',
      'upload-bollette-manual',
    ],
  },
  calendario: {
    label: 'Calendario',
    envVar: 'SITE_URL_CALENDARIO',
    fallbackUrl: 'https://calendario.illupoaffitta.com',
    entryPage: 'backoffice-calendario.html',
    pages: [
      'backoffice-calendario.html',
      'guida-marcela.html',
    ],
    assets: [
      'js/legacy-host-redirect.js',
      'js/site-links.js',
      'js/supabase-client.js',
      'js/calendario.js',
      'js/lupo-workspace.js',
      'css/calendario.css',
      'css/lupo-workspace.css',
    ],
    functions: [
      'beds24-inspect',
      'beds24-push-booking',
      'beds24-push-calendar',
      'beds24-rate-diagnostics',
      'cron-sync-prices-nightly',
      'beds24-sync-bookings',
      'get-calendar-calendario',
      'get-calendar-booking-contacts',
      'populate-pms-mappings-and-units',
      'sync-beds24-calendar-background',
      'update-calendar-inventory',
    ],
  },
  'residence-pr': {
    label: 'PR Kekko + Residence',
    envVar: 'SITE_URL_RESIDENCE_PR',
    fallbackUrl: 'https://checkin.illupoaffitta.com',
    entryPage: 'residence-backoffice.html',
    pages: [
      'residence-kekko.html',
      'residence-backoffice.html',
      'pr_kekko_riccione.html',
      'pr_luca_riccione.html',
      'backoffice-pr-luca.html',
    ],
    assets: [
      'js/legacy-host-redirect.js',
      'js/supabase-client.js',
      'js/shared-app-auth.js',
    ],
    functions: [
      'get-calendar-residence-pr',
      'residence-api',
      'shared-app-login',
    ],
  },
  'villa-margherita': {
    label: 'Villa Margherita',
    envVar: 'SITE_URL_VILLA_MARGHERITA',
    fallbackUrl: 'https://villamargheritarimini.com',
    sourceRoot: 'villa-margherita',
    participatesInGlobalRouting: false,
    generateCrossSiteRedirects: false,
    entryPage: 'index.html',
    linkRoutes: [
      '/',
      'monolocali-rimini.html',
      'bilocali-rimini.html',
      'trilocali-rimini.html',
      'residence-rimini-terme.html',
      'offerte-vacanze-rimini.html',
      'regolamento-residence-margherita.html',
    ],
    pages: [
      'index.html',
      'monolocali-rimini.html',
      'bilocali-rimini.html',
      'trilocali-rimini.html',
      'residence-rimini-terme.html',
      'offerte-vacanze-rimini.html',
      'regolamento-residence-margherita.html',
    ],
    assets: [
      'seo-pages.css',
    ],
    includedFiles: [
      'robots.txt',
      'sitemap.xml',
      'netlify.toml',
    ],
    functions: [],
  },
};

function unique(items) {
  return [...new Set((items || []).filter(Boolean))];
}

function formatDuplicateMap(title, duplicates) {
  const lines = duplicates.map(([name, owners]) => `- ${name}: ${owners.join(', ')}`);
  return `${title}\n${lines.join('\n')}`;
}

function siteParticipatesInGlobalRouting(site) {
  return site.participatesInGlobalRouting !== false;
}

function collectOwners(field) {
  const owners = new Map();
  for (const [siteKey, site] of Object.entries(siteRegistry)) {
    if (field === 'pages' && !siteParticipatesInGlobalRouting(site)) continue;
    for (const value of unique(site[field])) {
      const currentOwners = owners.get(value) || [];
      currentOwners.push(siteKey);
      owners.set(value, currentOwners);
    }
  }
  return owners;
}

function sameMembers(left, right) {
  if (left.length !== right.length) return false;
  return left.every((value, index) => value === right[index]);
}

export function assertValidSiteRegistry() {
  const errors = [];
  const pageOwners = collectOwners('pages');
  const functionOwners = collectOwners('functions');

  for (const [siteKey, site] of Object.entries(siteRegistry)) {
    if ((site.includeSites || []).length) {
      errors.push(`- ${siteKey}: includeSites non e piu supportato`);
    }

    if (!site.entryPage) {
      errors.push(`- ${siteKey}: entryPage mancante`);
    } else if (!(site.pages || []).includes(site.entryPage)) {
      errors.push(`- ${siteKey}: entryPage "${site.entryPage}" non inclusa nelle pages`);
    }

    if (site.participatesInGlobalRouting === false && !(site.linkRoutes || []).length) {
      errors.push(`- ${siteKey}: linkRoutes obbligatorio quando participatesInGlobalRouting e false`);
    }
  }

  const duplicatePages = [...pageOwners.entries()]
    .filter(([, owners]) => owners.length > 1)
    .sort(([left], [right]) => left.localeCompare(right));
  if (duplicatePages.length) {
    errors.push(formatDuplicateMap('Collisioni pages', duplicatePages));
  }

  const disallowedDuplicateFunctions = [...functionOwners.entries()]
    .filter(([, owners]) => owners.length > 1)
    .filter(([fnName, owners]) => {
      const allowedOwners = sharedFunctionSites[fnName];
      if (!allowedOwners) return true;
      return !sameMembers([...owners].sort(), [...allowedOwners].sort());
    })
    .sort(([left], [right]) => left.localeCompare(right));
  if (disallowedDuplicateFunctions.length) {
    errors.push(formatDuplicateMap('Collisioni functions non autorizzate', disallowedDuplicateFunctions));
  }

  for (const [fnName, allowedOwners] of Object.entries(sharedFunctionSites)) {
    const actualOwners = functionOwners.get(fnName);
    if (!actualOwners) {
      errors.push(`- shared function "${fnName}" dichiarata ma assente dal registry`);
      continue;
    }
    if (!sameMembers([...actualOwners].sort(), [...allowedOwners].sort())) {
      errors.push(`- shared function "${fnName}" ha owners ${actualOwners.join(', ')} ma attesi ${allowedOwners.join(', ')}`);
    }
  }

  if (errors.length) {
    throw new Error(`Site registry non valido.\n\n${errors.join('\n\n')}`);
  }
}

export function getAllPageOwners() {
  assertValidSiteRegistry();
  return new Map(
    [...collectOwners('pages').entries()]
      .sort(([left], [right]) => left.localeCompare(right))
      .map(([page, owners]) => [page, owners[0]]),
  );
}

export function getAllFunctionOwners() {
  assertValidSiteRegistry();
  return new Map(
    [...collectOwners('functions').entries()]
      .sort(([left], [right]) => left.localeCompare(right))
      .map(([fnName, owners]) => [fnName, [...owners]]),
  );
}
