;(function () {
  const payload = {
  "canonicalSiteUrls": {
    "fatt-docs": "https://fatture.illupoaffitta.com",
    "operativita": "https://operativita.illupoaffitta.com",
    "portale": "https://checkin.illupoaffitta.com",
    "contabilita": "https://contabilita.illupoaffitta.com",
    "calendario": "https://calendario.illupoaffitta.com",
    "residence-pr": "https://checkin.illupoaffitta.com",
    "villa-margherita": "https://villamargheritarimini.com"
  },
  "legacySiteUrls": {
    "checkinNetlify": "https://checkinillupoaffitta.netlify.app"
  },
  "legacySitePages": {
    "checkinNetlify": [
      "backoffice.html",
      "backoffice-calendario.html",
      "portale.html",
      "pr_kekko_riccione.html",
      "residence-backoffice.html"
    ]
  },
  "pageRouteOwners": {
    "backoffice-amministrazione-appartamenti.html": "contabilita",
    "backoffice-beds24-messaggi.html": "operativita",
    "backoffice-beds24-reviews.html": "operativita",
    "backoffice-calendario.html": "calendario",
    "backoffice-contabilita.html": "contabilita",
    "backoffice-documenti.html": "fatt-docs",
    "backoffice-operativita.html": "operativita",
    "backoffice-portale.html": "portale",
    "backoffice-pr-luca.html": "residence-pr",
    "backoffice-richieste.html": "operativita",
    "backoffice.html": "fatt-docs",
    "carica-documenti-fattura.html": "portale",
    "index.html": "portale",
    "portale.html": "portale",
    "pr_kekko_riccione.html": "residence-pr",
    "pr_luca_riccione.html": "residence-pr",
    "residence-backoffice.html": "residence-pr",
    "residence-kekko.html": "residence-pr"
  }
};

  function getCanonicalSiteUrl(siteKey) {
    return payload.canonicalSiteUrls[siteKey] || payload.canonicalSiteUrls.portale || '';
  }

  function getLegacySiteUrl(siteKey) {
    return payload.legacySiteUrls[siteKey] || '';
  }

  function getHostname(url) {
    try {
      return new URL(String(url || '')).hostname.toLowerCase();
    } catch (_error) {
      return '';
    }
  }

  function getCanonicalSiteHost(siteKey) {
    return getHostname(getCanonicalSiteUrl(siteKey));
  }

  function getLegacySiteHost(siteKey) {
    return getHostname(getLegacySiteUrl(siteKey));
  }

  function normalizePortalSourceChannel(sourceChannel = '') {
    const normalized = String(sourceChannel || '').trim().toLowerCase();
    if (normalized.includes('booking')) return 'booking';
    if (normalized.includes('airbnb')) return 'airbnb';
    return '';
  }

  function sourceChannelRequiresPublicCheckin(sourceChannel = '') {
    const normalizedSourceChannel = normalizePortalSourceChannel(sourceChannel);
    return normalizedSourceChannel === 'booking' || normalizedSourceChannel === 'airbnb';
  }

  function appendPortalSourceChannel(params, sourceChannel = '') {
    const normalizedSourceChannel = normalizePortalSourceChannel(sourceChannel);
    if (normalizedSourceChannel) params.set('src', normalizedSourceChannel);
  }

  function buildCheckinUrl(publicCheckinKey, siteKey = 'portale', sourceChannel = '') {
    if (!publicCheckinKey) return '';
    const params = new URLSearchParams({
      apt: String(publicCheckinKey),
      mode: 'checkin',
    });
    appendPortalSourceChannel(params, sourceChannel);
    return `${getCanonicalSiteUrl(siteKey)}/?${params.toString()}`;
  }

  function buildOpenPortalUrl(publicCheckinKey, siteKey = 'portale', sourceChannel = '') {
    if (!publicCheckinKey) return '';
    const params = new URLSearchParams({
      apt: String(publicCheckinKey),
      mode: 'open',
    });
    appendPortalSourceChannel(params, sourceChannel);
    return `${getCanonicalSiteUrl(siteKey)}/portale.html?${params.toString()}`;
  }

  function buildPortalTokenUrl(token, publicCheckinKey = '', siteKey = 'portale') {
    if (!token) return '';
    const params = new URLSearchParams({ token: String(token) });
    if (publicCheckinKey) params.set('apt', String(publicCheckinKey));
    return `${getCanonicalSiteUrl(siteKey)}/portale.html?${params.toString()}`;
  }

  function buildGuestPortalEntryUrl(publicCheckinKey, { siteKey = 'portale', sourceChannel = '', allowOpenPortal = false } = {}) {
    const normalizedSourceChannel = normalizePortalSourceChannel(sourceChannel);
    if (!allowOpenPortal || sourceChannelRequiresPublicCheckin(normalizedSourceChannel)) {
      return buildCheckinUrl(publicCheckinKey, siteKey, normalizedSourceChannel);
    }
    return buildOpenPortalUrl(publicCheckinKey, siteKey, normalizedSourceChannel);
  }

  function buildSitePageUrl(siteKey, route = '') {
    const normalizedRoute = String(route || '').replace(/^\/+/, '');
    return `${getCanonicalSiteUrl(siteKey)}/${normalizedRoute}`;
  }

  function resolveKnownPageHref(rawHref = '') {
    const href = String(rawHref || '').trim();
    if (!href || href.startsWith('#') || /^(?:mailto:|tel:|javascript:)/i.test(href)) {
      return null;
    }

    let parsed;
    try {
      parsed = new URL(href, `${window.location.origin.replace(/\/+$/, '')}/`);
    } catch (_error) {
      return null;
    }

    const route = String(parsed.pathname || '').replace(/^\/+/, '');
    const siteKey = payload.pageRouteOwners[route];
    if (!siteKey) {
      return null;
    }

    return {
      siteKey,
      route,
      search: parsed.search || '',
      hash: parsed.hash || '',
    };
  }

  function rewriteKnownPageLinks(root = document) {
    const scope = root && typeof root.querySelectorAll === 'function' ? root : document;
    scope.querySelectorAll('a[href]').forEach((node) => {
      const resolved = resolveKnownPageHref(node.getAttribute('href'));
      if (!resolved) return;
      const nextHref = `${buildSitePageUrl(resolved.siteKey, resolved.route)}${resolved.search}${resolved.hash}`;
      if (String(node.getAttribute('href') || '') !== nextHref) {
        node.setAttribute('href', nextHref);
      }
    });
  }

  function applySiteLinks(root = document) {
    const scope = root && typeof root.querySelectorAll === 'function' ? root : document;
    scope.querySelectorAll('[data-site-link]').forEach((node) => {
      const token = String(node.getAttribute('data-site-link') || '').trim();
      if (!token) return;
      const separatorIndex = token.indexOf(':');
      if (separatorIndex <= 0) return;
      const siteKey = token.slice(0, separatorIndex);
      const route = token.slice(separatorIndex + 1);
      if (!siteKey || !route) return;
      node.setAttribute('href', buildSitePageUrl(siteKey, route));
    });
    rewriteKnownPageLinks(scope);
  }

  let applyQueued = false;
  function scheduleApplySiteLinks() {
    if (applyQueued) return;
    applyQueued = true;
    const run = () => {
      applyQueued = false;
      applySiteLinks();
    };
    if (typeof requestAnimationFrame === 'function') {
      requestAnimationFrame(run);
    } else {
      setTimeout(run, 0);
    }
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', () => applySiteLinks(), { once: true });
  } else {
    applySiteLinks();
  }

  if (typeof MutationObserver === 'function' && document.documentElement) {
    const observer = new MutationObserver(() => scheduleApplySiteLinks());
    observer.observe(document.documentElement, {
      childList: true,
      subtree: true,
      attributes: true,
      attributeFilter: ['data-site-link', 'href'],
    });
  }

  window.siteLinks = {
    canonicalSiteUrls: payload.canonicalSiteUrls,
    legacySiteUrls: payload.legacySiteUrls,
    applySiteLinks,
    getCanonicalSiteUrl,
    getCanonicalSiteHost,
    getLegacySiteUrl,
    getLegacySiteHost,
    normalizePortalSourceChannel,
    sourceChannelRequiresPublicCheckin,
    buildCheckinUrl,
    buildOpenPortalUrl,
    buildPortalTokenUrl,
    buildGuestPortalEntryUrl,
    buildSitePageUrl,
    rewriteKnownPageLinks,
  };
})();
