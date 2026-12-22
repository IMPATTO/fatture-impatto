/* Keep municipality selection usable for historical names, abbreviations and apostrophes. */
(function () {
  'use strict';
  var indexPromise;
  function normalize(value) {
    return String(value || '').normalize('NFD').replace(/[\u0300-\u036f]/g, '')
      .replace(/^(?:comune\s+di|luogo\s+di\s+nascita)\s*/i, '')
      .replace(/\([^)]*\)/g, ' ').replace(/[,/-]\s*[A-Za-z]{2}\s*$/, '')
      .replace(/\bs\.\s*/gi, 'san ').replace(/[^a-z0-9]+/gi, ' ').trim().toLowerCase();
  }
  function loadIndex() {
    if (!indexPromise) indexPromise = (typeof fetchPublicCheckinRequest === 'function' ? fetchPublicCheckinRequest : typeof fetchWithPublicTimeout === 'function' ? function(input) { return fetchWithPublicTimeout(input, {}, 8000, t('errSending'), 'checkin_places_timeout'); } : fetch)('/assets/checkin-comuni.json?v=20260908a')
      .then(function (response) { if (!response.ok) throw new Error('Comune index unavailable'); return response.json(); })
      .catch(function (error) { indexPromise = null; throw error; });
    return indexPromise;
  }
  async function suggestions(raw, province) {
    var query = normalize(raw);
    if (query.length < 3) return [];
    var rows = await loadIndex();
    var tokens = query.split(/\s+/);
    return rows.filter(function (row) {
      if (province && String(row.provincia).toUpperCase() !== String(province).toUpperCase()) return false;
      var name = normalize(row.nome);
      return name === query || tokens.every(function (token) { return name.indexOf(token) !== -1; });
    }).sort(function (a, b) {
      return Number(normalize(b.nome) === query) - Number(normalize(a.nome) === query)
        || a.nome.localeCompare(b.nome, 'it') || a.provincia.localeCompare(b.provincia);
    }).slice(0, 30).map(function (row) { return Object.assign({}, row, { requires_selection: true }); });
  }
  var originalLookup = window.fetchComuneMatchesWithRetry;
  window.fetchComuneMatchesWithRetry = async function (raw, province) {
    var timer;
    try {
      var matches = await Promise.race([
        originalLookup(raw, province),
        new Promise(function (_, reject) { timer = setTimeout(function () { reject(new Error('Comune lookup timeout')); }, 8000); })
      ]);
      if (matches.length) return matches;
    } catch (_) {
      // The public static index also works when the lookup service is unavailable.
    } finally { clearTimeout(timer); }
    return suggestions(raw, province);
  };
  var originalRender = window.renderComuneChoice;
  window.renderComuneChoice = function (kind, matches) {
    if (!matches.length || (matches.length === 1 && !matches[0].requires_selection)) return originalRender(kind, matches);
    if ((kind === 'birth' && !isBornInItaly()) ||
        (isAdditionalGuestBirthKind(kind) && !isAdditionalGuestBornInItaly(getAdditionalGuestIndexFromKind(kind)))) return originalRender(kind, []);
    var cfg = getComuneFieldConfig(kind);
    var input = document.getElementById(cfg.inputId);
    var code = document.getElementById(cfg.codeId);
    var list = document.getElementById(cfg.choiceListId);
    var field = document.getElementById(cfg.fieldId);
    if (!input || !code || !list || !field) return;
    var selected = matches.find(function (row) { return row.codice === code.value; });
    if (selected && code.dataset.resolvedInput === normalizeComuneLookupValue(input.value)) {
      setComuneResolvedValue(kind, selected, input.value);
      return;
    }
    code.value = ''; code.dataset.label = ''; code.dataset.resolvedInput = '';
    list.replaceChildren(); list.dataset.ambiguous = '1';
    matches.forEach(function (row) {
      var button = document.createElement('button');
      button.type = 'button'; button.className = 'comune-choice-btn';
      var label = row.nome + ' (' + row.provincia + ')';
      button.textContent = label;
      button.addEventListener('click', function () {
        input.value = row.nome;
        handleComuneChoiceChange(kind, row.codice, label);
        clearFieldError(cfg.fieldId);
        clearFieldError(cfg.inputId);
      });
      list.appendChild(button);
    });
    field.style.display = '';
    setComuneStatus(kind, lang === 'en' ? 'Select the town and province shown on the document.' : 'Seleziona il comune e la provincia indicati sul documento. Puoi cercare anche una parte del nome.');
  };
})();
