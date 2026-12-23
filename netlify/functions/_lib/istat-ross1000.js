const crypto = require('crypto');

const ITALIA_CODE = '100000100';
const PRODOTTO = 'IMPATTO-FATTURE';
const VALID_STAY_STATUSES = new Set([
  'APPROVATA',
  'CREDENZIALI_INVIATE',
  'BOZZA_CREATA',
  'CHECK_IN_COMPLETATO',
]);
const ISTAT_ALLOGGIATI_INVIATA = 'INVIATA';
const ROSS1000_GUEST_SELECT = [
  'id',
  'apartment_id',
  'nome',
  'cognome',
  'sesso',
  'data_nascita',
  'luogo_nascita',
  'luogo_nascita_codice',
  'stato_nascita_codice',
  'cittadinanza',
  'cittadinanza_codice',
  'tipo_alloggiato',
  'capogruppo_id',
  'data_checkin',
  'data_checkout',
  'stato',
  'alloggiati_stato',
  'paese_residenza',
  'provincia_residenza',
  'stato_residenza_estero',
  'comune_residenza',
  'indirizzo_residenza',
].join(',');
const VDA_GUEST_SELECT = [
  'id',
  'apartment_id',
  'nome',
  'cognome',
  'data_checkin',
  'data_checkout',
  'stato',
  'alloggiati_stato',
  'paese_residenza',
  'provincia_residenza',
  'stato_residenza_estero',
  'comune_residenza',
  'indirizzo_residenza',
  'cittadinanza',
].join(',');
const ROSS1000_SYSTEMS = new Set(['ross1000', 'istrice_ross1000']);
const REGION_ENDPOINTS = {
  'emilia-romagna': 'https://datiturismo.regione.emilia-romagna.it/ws/checkinV2',
  marche: 'https://istrice-ross1000.turismo.marche.it/ws/checkinV2',
  veneto: 'https://flussituristici.regione.veneto.it/ws/checkinV2',
};
const REGION_PORTALS = {
  'emilia-romagna': 'https://datiturismo.regione.emilia-romagna.it/',
  marche: 'https://istrice-ross1000.turismo.marche.it/',
  veneto: 'https://flussituristici.regione.veneto.it/',
};
const ISO2_TO_STATE = {
  IT: { code: ITALIA_CODE, name: 'ITALIA' },
  DE: { code: '100000216', name: 'GERMANIA' },
  FR: { code: '100000215', name: 'FRANCIA' },
  ES: { code: '100000239', name: 'SPAGNA' },
  AT: { code: '100000203', name: 'AUSTRIA' },
  CH: { code: '100000241', name: 'SVIZZERA' },
  NL: { code: '100000232', name: 'PAESI BASSI' },
  BE: { code: '100000206', name: 'BELGIO' },
  PL: { code: '100000233', name: 'POLONIA' },
  CZ: { code: '100000257', name: 'REPUBBLICA CECA' },
  RU: { code: '100000245', name: 'FEDERAZIONE RUSSA' },
  UA: { code: '100000243', name: 'UCRAINA' },
  GB: { code: '100000219', name: 'REGNO UNITO' },
  US: { code: '100000536', name: "STATI UNITI D'AMERICA" },
  CA: { code: '100000509', name: 'CANADA' },
  AU: { code: '100000701', name: 'AUSTRALIA' },
  JP: { code: '100000326', name: 'GIAPPONE' },
  CN: { code: '100000314', name: 'CINA' },
  BR: { code: '100000605', name: 'BRASILE' },
  AR: { code: '100000602', name: 'ARGENTINA' },
  HU: { code: '100000244', name: 'UNGHERIA' },
  RO: { code: '100000235', name: 'ROMANIA' },
  HR: { code: '100000250', name: 'CROAZIA' },
  SI: { code: '100000251', name: 'SLOVENIA' },
  SK: { code: '100000255', name: 'REPUBBLICA SLOVACCA' },
  PT: { code: '100000234', name: 'PORTOGALLO' },
  GR: { code: '100000220', name: 'GRECIA' },
  SE: { code: '100000240', name: 'SVEZIA' },
  DK: { code: '100000212', name: 'DANIMARCA' },
  NO: { code: '100000231', name: 'NORVEGIA' },
  FI: { code: '100000214', name: 'FINLANDIA' },
  IE: { code: '100000221', name: 'IRLANDA' },
  MA: { code: '100000436', name: 'MAROCCO' },
  EG: { code: '100000419', name: 'EGITTO' },
  TR: { code: '100000351', name: 'TURCHIA' },
  IN: { code: '100000330', name: 'INDIA' },
};

function isRoss1000Config(config) {
  return Boolean(config && ROSS1000_SYSTEMS.has(config.sistema));
}

function resolveRoss1000Endpoint(config) {
  const portal = String(config?.portal_url || '').trim();
  if (portal) {
    try {
      const url = new URL(portal);
      return `${url.origin}/ws/checkinV2`;
    } catch {
      // Fall through to regional defaults.
    }
  }
  return REGION_ENDPOINTS[config?.regione] || null;
}

function resolveRoss1000Portal(config) {
  return String(config?.portal_url || '').trim() || REGION_PORTALS[config?.regione] || null;
}

function decryptSecret(encryptedStr) {
  if (!encryptedStr || !String(encryptedStr).includes(':')) return encryptedStr || '';
  try {
    const key = Buffer.from(process.env.ENCRYPTION_KEY || '', 'hex');
    const [ivHex, authTagHex, ciphertext] = String(encryptedStr).split(':');
    const decipher = crypto.createDecipheriv('aes-256-gcm', key, Buffer.from(ivHex, 'hex'));
    decipher.setAuthTag(Buffer.from(authTagHex, 'hex'));
    let decrypted = decipher.update(ciphertext, 'hex', 'utf8');
    decrypted += decipher.final('utf8');
    return decrypted;
  } catch (error) {
    console.error('[istat-ross1000] decrypt failed', error.message);
    return '';
  }
}

function isAutoSendEnabled(env = process.env) {
  return String(env.ISTAT_AUTOSEND_ENABLED || '').trim().toLowerCase() === 'true';
}

function resolveDryRunFlag({ dryRun, autoSendEnabled, scheduled = false }) {
  if (scheduled) return !autoSendEnabled;
  if (dryRun === false || dryRun === 'false' || dryRun === 0 || dryRun === '0') return false;
  return true;
}

function getMonthBounds(year, month) {
  const monthStart = new Date(Date.UTC(year, month - 1, 1));
  const monthEndExclusive = new Date(Date.UTC(year, month, 1));
  const lastDay = new Date(Date.UTC(year, month, 0)).getUTCDate();
  return {
    monthStart,
    monthEndExclusive,
    monthKey: `${year}-${String(month).padStart(2, '0')}`,
    monthReferenceDate: `${year}-${String(month).padStart(2, '0')}-01`,
    dateFrom: `${year}-${String(month).padStart(2, '0')}-01`,
    dateTo: `${year}-${String(month).padStart(2, '0')}-${String(lastDay).padStart(2, '0')}`,
    year,
    month,
  };
}

function previousMonthFromDate(date = new Date()) {
  const parts = new Intl.DateTimeFormat('en-CA', {
    timeZone: 'Europe/Rome',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
  }).formatToParts(date);
  const year = Number(parts.find((part) => part.type === 'year')?.value);
  const month = Number(parts.find((part) => part.type === 'month')?.value);
  if (month === 1) return { year: year - 1, month: 12 };
  return { year, month: month - 1 };
}

function compactDate(value) {
  return String(value || '').slice(0, 10).replaceAll('-', '');
}

function compactIdswh(id) {
  const hex = String(id || '').replace(/-/g, '');
  if (!hex) return '0';
  return hex.slice(0, 20);
}

function escapeXml(value) {
  return String(value || '')
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&apos;');
}

function clean(value) {
  return value == null ? '' : String(value).trim();
}

function isIsoDate(value) {
  return /^\d{4}-\d{2}-\d{2}$/.test(String(value || '').slice(0, 10));
}

function isAlloggiatiInviata(raw) {
  return String(raw?.alloggiati_stato || '').trim().toUpperCase() === ISTAT_ALLOGGIATI_INVIATA;
}

function isValidStayRecord(raw) {
  if (!raw || !raw.apartment_id) return false;
  if (!raw.data_checkin) return false;
  if (!isAlloggiatiInviata(raw)) return false;
  if (raw.stato && !VALID_STAY_STATUSES.has(raw.stato)) return false;
  if (raw.scartato || raw.deleted || raw.annullato) return false;
  const skipStates = ['SCARTATA', 'ANNULLATA', 'RIFIUTATA', 'TEST', 'DUPLICATO'];
  if (skipStates.includes(String(raw.stato || '').toUpperCase())) return false;
  return true;
}

function applyIstatInviataFilter(query) {
  return query.eq('alloggiati_stato', ISTAT_ALLOGGIATI_INVIATA);
}

function isItalyResidence(row) {
  const country = clean(row?.paese_residenza).toUpperCase();
  if (!country) {
    return Boolean(clean(row?.provincia_residenza) || clean(row?.comune_residenza) || clean(row?.indirizzo_residenza));
  }
  return country === 'IT' || country === 'ITALIA' || country === 'ITALY';
}

function resolveResidenceCountry(row) {
  if (isItalyResidence(row)) {
    return { code: ITALIA_CODE, name: 'ITALIA', iso2: 'IT', isItaly: true };
  }

  const raw = clean(row?.stato_residenza_estero) || clean(row?.paese_residenza) || clean(row?.cittadinanza);
  const upper = raw.toUpperCase();
  if (ISO2_TO_STATE[upper]) {
    return { ...ISO2_TO_STATE[upper], iso2: upper, isItaly: false };
  }

  const byName = Object.values(ISO2_TO_STATE).find((entry) => entry.name === upper);
  if (byName) {
    return { ...byName, iso2: null, isItaly: false };
  }

  if (row?.cittadinanza_codice && row.cittadinanza_codice !== ITALIA_CODE) {
    return {
      code: row.cittadinanza_codice,
      name: raw || row.cittadinanza || 'ESTERO',
      iso2: upper.length === 2 ? upper : null,
      isItaly: false,
    };
  }

  return {
    code: row?.cittadinanza_codice || '',
    name: raw || 'Non specificato',
    iso2: upper.length === 2 ? upper : null,
    isItaly: false,
  };
}

function extractProvinceFromAddress(address) {
  const value = clean(address).toUpperCase();
  const paren = value.match(/\(([A-Z]{2})\)/);
  if (paren) return paren[1];
  const parts = value.split(',').map((part) => part.trim()).filter(Boolean);
  const last = parts[parts.length - 1] || '';
  if (/^[A-Z]{2}$/.test(last)) return last;
  return '';
}

function extractComuneFromAddress(address) {
  const parts = clean(address).split(',').map((part) => part.trim()).filter(Boolean);
  if (parts.length >= 2) {
    const maybeCap = parts.find((part) => /^\d{5}$/.test(part));
    if (maybeCap) {
      const capIndex = parts.indexOf(maybeCap);
      if (capIndex > 0) return parts[capIndex - 1];
    }
    return parts[1];
  }
  return '';
}

function resolveProvenance(row) {
  const country = resolveResidenceCountry(row);
  if (country.isItaly) {
    const provincia = clean(row?.provincia_residenza).toUpperCase().slice(0, 2)
      || extractProvinceFromAddress(row?.indirizzo_residenza);
    const comune = clean(row?.comune_residenza) || extractComuneFromAddress(row?.indirizzo_residenza);
    return {
      key: provincia ? `IT|${provincia}` : 'IT',
      label: provincia ? `Italia - ${provincia}` : 'Italia',
      tipo: 'italia',
      provincia: provincia || null,
      comune: comune || null,
      paese: 'Italia',
      countryCode: ITALIA_CODE,
      isItaly: true,
    };
  }

  return {
    key: `EE|${country.name.toUpperCase()}`,
    label: country.name,
    tipo: 'estero',
    provincia: null,
    comune: null,
    paese: country.name,
    countryCode: country.code,
    isItaly: false,
  };
}

function enumerateDays(dateFrom, dateTo) {
  const dates = [];
  const current = new Date(`${dateFrom}T00:00:00Z`);
  const end = new Date(`${dateTo}T00:00:00Z`);
  while (current <= end) {
    dates.push(current.toISOString().slice(0, 10));
    current.setUTCDate(current.getUTCDate() + 1);
  }
  return dates;
}

function enumerateNights(checkin, checkout) {
  const nights = [];
  const current = new Date(`${checkin}T00:00:00Z`);
  const end = new Date(`${checkout}T00:00:00Z`);
  while (current < end) {
    nights.push(current.toISOString().slice(0, 10));
    current.setUTCDate(current.getUTCDate() + 1);
  }
  return nights;
}

function guestLabel(row) {
  return [row.nome, row.cognome].filter(Boolean).join(' ').trim() || row.id || 'senza-id';
}

function validateGuestForRoss1000(row) {
  const issues = [];
  if (!clean(row.nome)) issues.push('nome mancante');
  if (!clean(row.cognome)) issues.push('cognome mancante');
  if (!['M', 'F'].includes(clean(row.sesso).toUpperCase())) issues.push('sesso mancante');
  if (!isIsoDate(row.data_nascita)) issues.push('data nascita mancante');
  if (!isIsoDate(row.data_checkin)) issues.push('check-in mancante');
  if (!isIsoDate(row.data_checkout)) issues.push('check-out mancante');
  return issues;
}

function resolveTipoAlloggiato(row) {
  const code = Number(row?.tipo_alloggiato);
  if ([16, 17, 18, 19, 20].includes(code)) return String(code);
  return '16';
}

function resolveCittadinanzaCode(row) {
  if (clean(row?.cittadinanza_codice)) return clean(row.cittadinanza_codice);
  const country = resolveResidenceCountry({ paese_residenza: row?.cittadinanza, cittadinanza: row?.cittadinanza });
  return country.code || ITALIA_CODE;
}

function resolveLuogoResidenza(row, provenance, comuneIndex) {
  if (!provenance.isItaly) {
    return clean(provenance.paese).slice(0, 30);
  }
  const comuneName = provenance.comune;
  const provincia = provenance.provincia;
  if (comuneName && comuneIndex) {
    const key = `${normalizeLookup(comuneName)}|${provincia || ''}`;
    const fallbackKey = normalizeLookup(comuneName);
    const match = comuneIndex.get(key) || comuneIndex.get(fallbackKey);
    if (match) return match;
  }
  return '';
}

function normalizeLookup(value) {
  return clean(value)
    .toLowerCase()
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '')
    .replace(/['’`´-]/g, '')
    .replace(/\s+/g, '');
}

function buildComuneIndex(rows) {
  const index = new Map();
  for (const row of rows || []) {
    const name = normalizeLookup(row.nome);
    if (!name || !row.codice) continue;
    const provincia = clean(row.provincia).toUpperCase().slice(0, 2);
    if (provincia) index.set(`${name}|${provincia}`, row.codice);
    if (!index.has(name)) index.set(name, row.codice);
  }
  return index;
}

function normalizeGuestForRoss1000(row, comuneIndex) {
  const provenance = resolveProvenance(row);
  const tipo = resolveTipoAlloggiato(row);
  const idswh = compactIdswh(row.id);
  const capoId = row.capogruppo_id ? compactIdswh(row.capogruppo_id) : '';
  return {
    source: row,
    idswh,
    tipoalloggiato: tipo,
    idcapo: ['19', '20'].includes(tipo) ? capoId : '',
    cognome: clean(row.cognome).slice(0, 50),
    nome: clean(row.nome).slice(0, 30),
    sesso: clean(row.sesso).toUpperCase() === 'F' ? 'F' : 'M',
    cittadinanza: resolveCittadinanzaCode(row),
    statoresidenza: provenance.countryCode || (provenance.isItaly ? ITALIA_CODE : ''),
    luogoresidenza: resolveLuogoResidenza(row, provenance, comuneIndex),
    datanascita: compactDate(row.data_nascita),
    statonascita: clean(row.stato_nascita_codice) || (clean(row.luogo_nascita_codice) ? ITALIA_CODE : ''),
    comunenascita: clean(row.stato_nascita_codice) && clean(row.stato_nascita_codice) !== ITALIA_CODE
      ? ''
      : clean(row.luogo_nascita_codice),
    dataarrivo: String(row.data_checkin).slice(0, 10),
    datapartenza: String(row.data_checkout).slice(0, 10),
    provenance,
  };
}

function buildCapacity({ units, guestsPresent }) {
  const activeUnits = (units || []).filter((unit) => unit.active !== false);
  const rooms = Math.max(1, activeUnits.length || 1);
  const bedsFromUnits = activeUnits.reduce((sum, unit) => sum + (Number(unit.max_guests) || 0), 0);
  const beds = Math.max(bedsFromUnits || 0, guestsPresent || 0, 2);
  return {
    cameredisponibili: rooms,
    lettidisponibili: beds,
  };
}

function buildRoss1000MovimentiXml({
  codiceStruttura,
  dateFrom,
  dateTo,
  guests,
  units = [],
  prodotto = PRODOTTO,
}) {
  const days = enumerateDays(dateFrom, dateTo);
  const arrivalsByDay = groupBy(guests, (guest) => guest.dataarrivo);
  const departuresByDay = groupBy(guests, (guest) => guest.datapartenza);
  const capacity = buildCapacity({ units, guestsPresent: guests.length });

  const movimenti = days.map((day) => {
    const compactDay = compactDate(day);
    const arrivals = arrivalsByDay[day] || [];
    const departures = (departuresByDay[day] || []).filter((guest) => guest.datapartenza >= dateFrom && guest.datapartenza <= dateTo);
    const present = guests.filter((guest) => guest.dataarrivo <= day && guest.datapartenza > day).length;
    const occupiedRooms = present > 0 ? Math.min(capacity.cameredisponibili, Math.max(1, new Set(
      guests
        .filter((guest) => guest.dataarrivo <= day && guest.datapartenza > day)
        .map((guest) => guest.source?.apartment_id || 'apt')
    ).size)) : 0;

    const arriviXml = arrivals.length
      ? ['    <arrivi>', arrivals.map((guest) => buildArrivoXml(guest)).join('\n'), '    </arrivi>'].join('\n')
      : '    <arrivi/>';
    const partenzeXml = departures.length
      ? ['    <partenze>', departures.map((guest) => buildPartenzaXml(guest)).join('\n'), '    </partenze>'].join('\n')
      : '    <partenze/>';

    return [
      '  <movimento>',
      `    <data>${compactDay}</data>`,
      '    <struttura>',
      '      <apertura>SI</apertura>',
      `      <camereoccupate>${occupiedRooms}</camereoccupate>`,
      `      <cameredisponibili>${capacity.cameredisponibili}</cameredisponibili>`,
      `      <lettidisponibili>${capacity.lettidisponibili}</lettidisponibili>`,
      '    </struttura>',
      arriviXml,
      partenzeXml,
      '  </movimento>',
    ].join('\n');
  });

  return [
    '<?xml version="1.0" encoding="UTF-8"?>',
    '<movimenti>',
    `  <codice>${escapeXml(codiceStruttura)}</codice>`,
    `  <prodotto>${escapeXml(prodotto)}</prodotto>`,
    movimenti.join('\n'),
    '</movimenti>',
  ].join('\n');
}

function buildArrivoXml(guest) {
  return [
    '      <arrivo>',
    `        <idswh>${escapeXml(guest.idswh)}</idswh>`,
    `        <tipoalloggiato>${escapeXml(guest.tipoalloggiato)}</tipoalloggiato>`,
    `        <idcapo>${escapeXml(guest.idcapo)}</idcapo>`,
    `        <cognome>${escapeXml(guest.cognome)}</cognome>`,
    `        <nome>${escapeXml(guest.nome)}</nome>`,
    `        <sesso>${escapeXml(guest.sesso)}</sesso>`,
    `        <cittadinanza>${escapeXml(guest.cittadinanza)}</cittadinanza>`,
    `        <statoresidenza>${escapeXml(guest.statoresidenza)}</statoresidenza>`,
    `        <luogoresidenza>${escapeXml(guest.luogoresidenza)}</luogoresidenza>`,
    `        <datanascita>${escapeXml(guest.datanascita)}</datanascita>`,
    `        <statonascita>${escapeXml(guest.statonascita)}</statonascita>`,
    `        <comunenascita>${escapeXml(guest.comunenascita)}</comunenascita>`,
    '        <tipoturismo>Non specificato</tipoturismo>',
    '        <mezzotrasporto>Non Specificato</mezzotrasporto>',
    '        <canaleprenotazione>Non specificato</canaleprenotazione>',
    '      </arrivo>',
  ].join('\n');
}

function buildPartenzaXml(guest) {
  return [
    '      <partenza>',
    `        <idswh>${escapeXml(guest.idswh)}</idswh>`,
    `        <tipoalloggiato>${escapeXml(guest.tipoalloggiato)}</tipoalloggiato>`,
    `        <arrivo>${escapeXml(compactDate(guest.dataarrivo))}</arrivo>`,
    '      </partenza>',
  ].join('\n');
}

function movimentiXmlToSoapEnvelope(xml) {
  const inner = String(xml || '')
    .replace(/^<\?xml[^>]*>\s*/i, '')
    .replace(/<\/?movimenti>/g, (tag) => (tag.startsWith('</') ? '</movimentazione>' : '<movimentazione>'));

  return [
    '<?xml version="1.0" encoding="UTF-8"?>',
    '<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">',
    '  <S:Body>',
    '    <ns2:inviaMovimentazione xmlns:ns2="http://checkin.ws.service.turismo5.gies.it/">',
    inner,
    '    </ns2:inviaMovimentazione>',
    '  </S:Body>',
    '</S:Envelope>',
  ].join('\n');
}

function parseSoapResult(rawResponse, httpStatus) {
  const text = String(rawResponse || '');
  const fault = text.match(/<faultstring>([\s\S]*?)<\/faultstring>/i)?.[1]?.trim() || null;
  const strutturaErrore = text.match(/<errore>([\s\S]*?)<\/errore>/i)?.[1]?.trim() || null;
  const guestErrors = [];
  const resultBlocks = text.match(/<risultato>[\s\S]*?<\/risultato>/gi) || [];
  for (const block of resultBlocks) {
    const success = /<successo>\s*true\s*<\/successo>/i.test(block);
    const errore = block.match(/<errore>([\s\S]*?)<\/errore>/i)?.[1]?.trim();
    const idswh = block.match(/<idswh>([\s\S]*?)<\/idswh>/i)?.[1]?.trim();
    if (!success && (errore || idswh)) {
      guestErrors.push([idswh, errore].filter(Boolean).join(': '));
    }
  }

  const authLike = httpStatus === 401
    || httpStatus === 403
    || /unauthori[sz]ed|autenticazion|credenzial|password|abilitazion|webservice/i.test(`${fault || ''} ${strutturaErrore || ''} ${text.slice(0, 400)}`);

  let error = null;
  if (httpStatus >= 400) {
    error = fault || strutturaErrore || `HTTP ${httpStatus} dal WebService ROSS1000`;
  } else if (fault) {
    error = fault;
  } else if (strutturaErrore) {
    error = strutturaErrore;
  } else if (guestErrors.length) {
    error = guestErrors.slice(0, 8).join(' | ');
  }

  if (authLike) {
    error = [
      error || 'Autenticazione WebService ROSS1000 fallita',
      'Verificare username/password e che l\'accesso WebService sia abilitato sul portale regionale.',
    ].join('. ');
  }

  return {
    ok: !error,
    error,
    guestErrors,
    httpStatus,
    rawResponse: text,
  };
}

async function inviaMovimentazione({ endpoint, username, password, xml, fetchImpl = fetch }) {
  if (!endpoint) {
    return { ok: false, error: 'Endpoint WebService ROSS1000 non configurato per questa regione', httpStatus: 0, rawResponse: '' };
  }
  if (!username || !password) {
    return {
      ok: false,
      error: 'Credenziali ROSS1000 mancanti: username o password non configurati. Abilitare anche l\'accesso WebService sul portale regionale se richiesto.',
      httpStatus: 0,
      rawResponse: '',
    };
  }

  const envelope = movimentiXmlToSoapEnvelope(xml);
  const auth = Buffer.from(`${username}:${password}`, 'utf8').toString('base64');

  try {
    const response = await fetchImpl(endpoint, {
      method: 'POST',
      headers: {
        'Content-Type': 'text/xml; charset=utf-8',
        SOAPAction: '',
        Authorization: `Basic ${auth}`,
      },
      body: envelope,
    });
    const rawResponse = await response.text();
    return parseSoapResult(rawResponse, response.status);
  } catch (error) {
    return {
      ok: false,
      error: `Invio WebService ROSS1000 non riuscito: ${error.message}`,
      httpStatus: 0,
      rawResponse: '',
    };
  }
}

function groupBy(items, getKey) {
  return (items || []).reduce((acc, item) => {
    const key = getKey(item);
    if (!acc[key]) acc[key] = [];
    acc[key].push(item);
    return acc;
  }, {});
}

function collectRoss1000Guests(rows, comuneIndex) {
  const warnings = [];
  const guests = [];
  let skipped = 0;

  for (const row of rows || []) {
    if (!isValidStayRecord(row)) continue;
    const issues = validateGuestForRoss1000(row);
    if (issues.length) {
      warnings.push(`Ospite ${guestLabel(row)} escluso: ${issues.join(', ')}`);
      skipped += 1;
      continue;
    }
    const guest = normalizeGuestForRoss1000(row, comuneIndex);
    if (guest.provenance.isItaly && !guest.luogoresidenza) {
      warnings.push(`Ospite ${guestLabel(row)}: comune di residenza non codificato, luogoresidenza vuoto.`);
    }
    if (!guest.provenance.isItaly && !guest.statoresidenza) {
      warnings.push(`Ospite ${guestLabel(row)}: stato di residenza estero non codificato.`);
    }
    guests.push(guest);
  }

  return { guests, warnings, skipped };
}

function buildVdaMonthlySummary({ records, monthStart, monthEndExclusive, monthKey }) {
  const grouped = new Map();
  const warnings = [];

  for (const raw of records || []) {
    if (!isValidStayRecord(raw)) continue;
    const checkin = String(raw.data_checkin || '').slice(0, 10);
    const checkout = String(raw.data_checkout || '').slice(0, 10);
    if (!isIsoDate(checkin) || !isIsoDate(checkout) || checkout <= checkin) {
      warnings.push(`Record ${raw.id || 'senza-id'} escluso: date non valide.`);
      continue;
    }

    const provenance = resolveProvenance(raw);
    const nights = enumerateNights(checkin, checkout).filter((night) => {
      const date = new Date(`${night}T00:00:00Z`);
      return date >= monthStart && date < monthEndExclusive;
    });
    const arrivalInMonth = checkin >= monthStart.toISOString().slice(0, 10)
      && checkin < monthEndExclusive.toISOString().slice(0, 10);
    if (!nights.length && !arrivalInMonth) continue;

    if (provenance.isItaly && !provenance.provincia) {
      warnings.push(`Ospite ${guestLabel(raw)}: provincia di residenza mancante.`);
    }
    if (!provenance.isItaly && (!provenance.paese || provenance.paese === 'Non specificato')) {
      warnings.push(`Ospite ${guestLabel(raw)}: stato di residenza estero mancante.`);
    }

    const key = `${checkin}|${provenance.key}`;
    const existing = grouped.get(key) || {
      data_arrivo: checkin,
      provenienza_tipo: provenance.tipo,
      provincia: provenance.provincia,
      paese: provenance.paese,
      provenienza_label: provenance.label,
      arrivi: 0,
      presenze: 0,
      ospiti: 0,
    };
    if (arrivalInMonth) existing.arrivi += 1;
    existing.presenze += nights.length;
    existing.ospiti += 1;
    grouped.set(key, existing);
  }

  const rows = Array.from(grouped.values()).sort((a, b) => {
    if (a.data_arrivo !== b.data_arrivo) return a.data_arrivo.localeCompare(b.data_arrivo);
    return a.provenienza_label.localeCompare(b.provenienza_label, 'it');
  });

  return {
    month_key: monthKey,
    rows,
    summary: {
      total_arrivi: rows.reduce((sum, row) => sum + row.arrivi, 0),
      total_presenze: rows.reduce((sum, row) => sum + row.presenze, 0),
      total_ospiti: rows.reduce((sum, row) => sum + row.ospiti, 0),
    },
    warnings: Array.from(new Set(warnings)),
  };
}

function vdaSummaryToCsv(summary) {
  const header = ['data_arrivo', 'provenienza_tipo', 'provincia', 'paese', 'provenienza_label', 'arrivi', 'presenze', 'ospiti'];
  const lines = [header.join(',')];
  for (const row of summary.rows || []) {
    lines.push(header.map((key) => csvEscape(row[key])).join(','));
  }
  return `${lines.join('\n')}\n`;
}

function csvEscape(value) {
  const text = value == null ? '' : String(value);
  if (/[",\n]/.test(text)) return `"${text.replaceAll('"', '""')}"`;
  return text;
}

async function logIstatInvio(supabase, payload) {
  const monthDate = payload.mese_riferimento;
  const year = Number(String(monthDate || '').slice(0, 4)) || payload.anno || null;
  const month = Number(String(monthDate || '').slice(5, 7)) || payload.mese || null;

  const insertPayload = {
    apartment_id: payload.apartment_id,
    config_id: payload.config_id || null,
    mese_riferimento: monthDate,
    mese: month,
    anno: year,
    regione: payload.regione,
    sistema: payload.sistema,
    modalita: payload.modalita,
    esito: payload.esito,
    num_arrivi: payload.num_arrivi ?? 0,
    num_presenze: payload.num_presenze ?? 0,
    payload_json: payload.payload_json || null,
    file_generato_path: payload.file_generato_path || null,
    risposta_portale: payload.risposta_portale || null,
    errore_dettaglio: payload.errore_dettaglio || null,
    inviato_da: payload.inviato_da || null,
  };

  const { data, error } = await supabase
    .from('istat_invii')
    .insert(insertPayload)
    .select('id')
    .single();

  if (error) {
    console.error('[istat-ross1000] insert istat_invii error', error);
    throw new Error(`Errore log istat_invii: ${error.message}`);
  }
  return data;
}

async function insertAuditLog(supabase, payload) {
  const { error } = await supabase.from('audit_log').insert({
    user_email: payload.user_email,
    action: payload.action,
    table_name: payload.table_name,
    record_id: payload.record_id,
  });
  if (error) {
    console.error('[istat-ross1000] audit_log error', error);
  }
}

async function alreadySentSuccessfully(supabase, { apartmentId, monthReferenceDate }) {
  const { data, error } = await supabase
    .from('istat_invii')
    .select('id,esito,modalita')
    .eq('apartment_id', apartmentId)
    .eq('mese_riferimento', monthReferenceDate)
    .eq('esito', 'SEND_OK')
    .eq('modalita', 'send')
    .limit(1);
  if (error) {
    throw new Error(`Lettura istat_invii fallita: ${error.message}`);
  }
  return Boolean(data && data.length);
}

function jsonResponse(statusCode, body) {
  return {
    statusCode,
    headers: { 'Content-Type': 'application/json; charset=utf-8' },
    body: JSON.stringify(body),
  };
}

module.exports = {
  ITALIA_CODE,
  PRODOTTO,
  VALID_STAY_STATUSES,
  ISTAT_ALLOGGIATI_INVIATA,
  ROSS1000_GUEST_SELECT,
  VDA_GUEST_SELECT,
  ROSS1000_SYSTEMS,
  REGION_ENDPOINTS,
  isRoss1000Config,
  resolveRoss1000Endpoint,
  resolveRoss1000Portal,
  decryptSecret,
  isAutoSendEnabled,
  resolveDryRunFlag,
  getMonthBounds,
  previousMonthFromDate,
  compactDate,
  compactIdswh,
  escapeXml,
  isAlloggiatiInviata,
  isValidStayRecord,
  applyIstatInviataFilter,
  resolveProvenance,
  resolveResidenceCountry,
  collectRoss1000Guests,
  buildRoss1000MovimentiXml,
  movimentiXmlToSoapEnvelope,
  parseSoapResult,
  inviaMovimentazione,
  buildComuneIndex,
  buildVdaMonthlySummary,
  vdaSummaryToCsv,
  logIstatInvio,
  insertAuditLog,
  alreadySentSuccessfully,
  jsonResponse,
};
