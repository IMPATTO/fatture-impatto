const assert = require('assert');
const {
  collectRoss1000Guests,
  buildRoss1000MovimentiXml,
  movimentiXmlToSoapEnvelope,
  parseSoapResult,
  resolveDryRunFlag,
  isAutoSendEnabled,
  resolveRoss1000Endpoint,
  resolveProvenance,
  buildVdaMonthlySummary,
  vdaSummaryToCsv,
  logIstatInvio,
  getMonthBounds,
  compactIdswh,
} = require('../istat-ross1000');
const { sendRoss1000Month } = require('../../send-istat-ross1000');
const { groupConfigsByStructure } = require('../../auto-send-istat');

const tests = [];
function test(name, fn) {
  tests.push({ name, fn });
}

function sampleGuest(overrides = {}) {
  return {
    id: 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee',
    apartment_id: 'apt-1',
    nome: 'Mario',
    cognome: 'Rossi',
    sesso: 'M',
    data_nascita: '1980-01-01',
    luogo_nascita_codice: '408099013',
    stato_nascita_codice: '100000100',
    cittadinanza: 'Italia',
    cittadinanza_codice: '100000100',
    tipo_alloggiato: 16,
    data_checkin: '2026-11-03',
    data_checkout: '2026-11-06',
    stato: 'CHECK_IN_COMPLETATO',
    paese_residenza: 'IT',
    provincia_residenza: 'RN',
    comune_residenza: 'Riccione',
    indirizzo_residenza: 'Via Roma 1, Riccione, 47838, RN',
    ...overrides,
  };
}

function comuneIndex() {
  return new Map([
    ['riccione|RN', '408099013'],
    ['riccione', '408099013'],
  ]);
}

test('genera XML ROSS1000 valido per Emilia-Romagna, Marche e Veneto', () => {
  const collected = collectRoss1000Guests([sampleGuest()], comuneIndex());
  assert.strictEqual(collected.guests.length, 1);

  for (const codice of ['U02963', 'I00003', 'Z11732']) {
    const xml = buildRoss1000MovimentiXml({
      codiceStruttura: codice,
      dateFrom: '2026-11-01',
      dateTo: '2026-11-30',
      guests: collected.guests,
      units: [{ max_guests: 4, active: true }],
    });
    assert.match(xml, /<movimenti>/);
    assert.match(xml, new RegExp(`<codice>${codice}</codice>`));
    assert.match(xml, /<prodotto>IMPATTO-FATTURE<\/prodotto>/);
    assert.match(xml, /<data>20261103<\/data>/);
    assert.match(xml, /<idswh>aaaaaaaabbbbccccdddd<\/idswh>/);
    assert.match(xml, /<tipoalloggiato>16<\/tipoalloggiato>/);
    assert.match(xml, /<statoresidenza>100000100<\/statoresidenza>/);
    assert.match(xml, /<luogoresidenza>408099013<\/luogoresidenza>/);
    assert.match(xml, /<partenza>/);
    assert.match(xml, /<arrivo>20261103<\/arrivo>/);
    assert.doesNotMatch(xml, /ISTRICE_ROSS1000/);
    assert.strictEqual((xml.match(/<movimento>/g) || []).length, 30);
  }
});

test('formatta il payload SOAP inviaMovimentazione', () => {
  const xml = buildRoss1000MovimentiXml({
    codiceStruttura: 'U02963',
    dateFrom: '2026-11-01',
    dateTo: '2026-11-01',
    guests: collectRoss1000Guests([sampleGuest()], comuneIndex()).guests,
  });
  const envelope = movimentiXmlToSoapEnvelope(xml);
  assert.match(envelope, /<ns2:inviaMovimentazione xmlns:ns2="http:\/\/checkin.ws.service.turismo5.gies.it\/">/);
  assert.match(envelope, /<movimentazione>/);
  assert.match(envelope, /<\/movimentazione>/);
  assert.doesNotMatch(envelope, /<movimenti>/);
  assert.strictEqual(resolveRoss1000Endpoint({ regione: 'emilia-romagna' }), 'https://datiturismo.regione.emilia-romagna.it/ws/checkinV2');
  assert.strictEqual(resolveRoss1000Endpoint({ regione: 'marche' }), 'https://istrice-ross1000.turismo.marche.it/ws/checkinV2');
  assert.strictEqual(resolveRoss1000Endpoint({ regione: 'veneto', portal_url: null }), 'https://flussituristici.regione.veneto.it/ws/checkinV2');
});

test('dry-run e gating autosend restano conservativi', () => {
  assert.strictEqual(isAutoSendEnabled({}), false);
  assert.strictEqual(isAutoSendEnabled({ ISTAT_AUTOSEND_ENABLED: 'true' }), true);
  assert.strictEqual(resolveDryRunFlag({ dryRun: undefined, scheduled: false }), true);
  assert.strictEqual(resolveDryRunFlag({ dryRun: false, scheduled: false }), false);
  assert.strictEqual(resolveDryRunFlag({ scheduled: true, autoSendEnabled: false }), true);
  assert.strictEqual(resolveDryRunFlag({ scheduled: true, autoSendEnabled: true }), false);
});

test('provenienza ISTAT usa provincia italiana e paese estero', () => {
  const italy = resolveProvenance(sampleGuest());
  assert.strictEqual(italy.isItaly, true);
  assert.strictEqual(italy.provincia, 'RN');
  const foreign = resolveProvenance(sampleGuest({
    paese_residenza: 'DE',
    provincia_residenza: null,
    comune_residenza: null,
    stato_residenza_estero: 'Germania',
    indirizzo_residenza: null,
  }));
  assert.strictEqual(foreign.isItaly, false);
  assert.strictEqual(foreign.paese, 'GERMANIA');
  assert.strictEqual(foreign.countryCode, '100000216');
});

test('riepilogo Valle d Aosta raggruppa per arrivo e provenienza', () => {
  const bounds = getMonthBounds(2026, 11);
  const summary = buildVdaMonthlySummary({
    records: [
      sampleGuest({ data_checkin: '2026-11-03', data_checkout: '2026-11-06' }),
      sampleGuest({
        id: 'bbbbbbbb-bbbb-cccc-dddd-eeeeeeeeeeee',
        data_checkin: '2026-11-03',
        data_checkout: '2026-11-05',
        paese_residenza: 'FR',
        provincia_residenza: null,
        stato_residenza_estero: 'Francia',
      }),
    ],
    monthStart: bounds.monthStart,
    monthEndExclusive: bounds.monthEndExclusive,
    monthKey: bounds.monthKey,
  });
  assert.strictEqual(summary.rows.length, 2);
  assert.strictEqual(summary.rows[0].data_arrivo, '2026-11-03');
  const csv = vdaSummaryToCsv(summary);
  assert.match(csv, /data_arrivo,provenienza_tipo,provincia,paese/);
  assert.match(csv, /2026-11-03,italia,RN,Italia/);
});

test('logIstatInvio scrive mese/anno e esito su istat_invii', async () => {
  const inserts = [];
  const supabase = {
    from(table) {
      assert.strictEqual(table, 'istat_invii');
      return {
        insert(payload) {
          inserts.push(payload);
          return {
            select() {
              return {
                async single() {
                  return { data: { id: 'log-1' }, error: null };
                },
              };
            },
          };
        },
      };
    },
  };

  const row = await logIstatInvio(supabase, {
    apartment_id: 'apt-1',
    config_id: 'cfg-1',
    mese_riferimento: '2026-11-01',
    regione: 'emilia-romagna',
    sistema: 'ross1000',
    modalita: 'send',
    esito: 'SEND_OK',
    num_arrivi: 2,
    num_presenze: 6,
    inviato_da: 'staff@example.com',
  });

  assert.strictEqual(row.id, 'log-1');
  assert.strictEqual(inserts[0].mese, 11);
  assert.strictEqual(inserts[0].anno, 2026);
  assert.strictEqual(inserts[0].esito, 'SEND_OK');
  assert.strictEqual(inserts[0].modalita, 'send');
});

test('sendRoss1000Month in dry-run non chiama il portale e logga DRAFT', async () => {
  const inserts = [];
  const audits = [];
  let fetchCalled = false;
  const supabase = createMemorySupabase({
    config: {
      id: 'cfg-1',
      apartment_id: 'apt-1',
      attivo: true,
      regione: 'emilia-romagna',
      sistema: 'ross1000',
      codice_struttura: 'U02963',
      username: 'user',
      password_encrypted: 'plain-password',
      portal_url: 'https://datiturismo.regione.emilia-romagna.it/',
    },
    guests: [sampleGuest()],
    inserts,
    audits,
  });

  const result = await sendRoss1000Month(supabase, {
    apartmentId: 'apt-1',
    year: 2026,
    month: 11,
    dryRun: true,
    actorEmail: 'staff@example.com',
    fetchImpl: async () => {
      fetchCalled = true;
      return { status: 200, text: async () => '' };
    },
  });

  assert.strictEqual(fetchCalled, false);
  assert.strictEqual(result.body.dry_run, true);
  assert.strictEqual(result.body.esito, 'DRAFT');
  assert.strictEqual(inserts[0].esito, 'DRAFT');
  assert.strictEqual(inserts[0].modalita, 'dry_run');
  assert.strictEqual(audits[0].action, 'ISTAT_SEND_DRY_RUN');
});

test('sendRoss1000Month live logga SEND_OK oppure ERRORE', async () => {
  const inserts = [];
  const supabase = createMemorySupabase({
    config: {
      id: 'cfg-1',
      apartment_id: 'apt-1',
      attivo: true,
      regione: 'marche',
      sistema: 'istrice_ross1000',
      codice_struttura: 'I00003',
      username: 'user',
      password_encrypted: 'plain-password',
      portal_url: 'https://istrice-ross1000.turismo.marche.it/',
    },
    guests: [sampleGuest()],
    inserts,
    audits: [],
  });

  const ok = await sendRoss1000Month(supabase, {
    apartmentId: 'apt-1',
    year: 2026,
    month: 11,
    dryRun: false,
    actorEmail: 'staff@example.com',
    fetchImpl: async () => ({
      status: 200,
      text: async () => '<inviaMovimentazioneResponse><return></return></inviaMovimentazioneResponse>',
    }),
  });
  assert.strictEqual(ok.body.esito, 'SEND_OK');
  assert.strictEqual(inserts.at(-1).esito, 'SEND_OK');

  const fail = await sendRoss1000Month(supabase, {
    apartmentId: 'apt-1',
    year: 2026,
    month: 11,
    dryRun: false,
    force: true,
    actorEmail: 'staff@example.com',
    fetchImpl: async () => ({
      status: 401,
      text: async () => 'Unauthorized',
    }),
  });
  assert.strictEqual(fail.body.esito, 'ERRORE');
  assert.match(fail.body.error, /WebService/);
  assert.strictEqual(inserts.at(-1).esito, 'ERRORE');
});

test('parseSoapResult segnala errore di autenticazione in modo esplicito', () => {
  const parsed = parseSoapResult('Unauthorized webservice', 401);
  assert.strictEqual(parsed.ok, false);
  assert.match(parsed.error, /accesso WebService/);
});

test('raggruppa le config con lo stesso codice struttura', () => {
  const groups = groupConfigsByStructure([
    { apartment_id: 'a', regione: 'emilia-romagna', codice_struttura: 'U02963' },
    { apartment_id: 'b', regione: 'emilia-romagna', codice_struttura: 'U02963' },
    { apartment_id: 'c', regione: 'veneto', codice_struttura: 'Z11732' },
  ]);
  assert.strictEqual(groups.length, 2);
  assert.strictEqual(groups[0].length, 2);
});

test('idswh resta entro 20 caratteri', () => {
  assert.strictEqual(compactIdswh('aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee').length, 20);
});

function createMemorySupabase({ config, guests, inserts, audits }) {
  return {
    from(table) {
      const state = { table, filters: {}, inFilter: null };
      const api = {
        select() { return api; },
        insert(payload) {
          if (table === 'istat_invii') inserts.push(payload);
          if (table === 'audit_log') audits.push(payload);
          return {
            select() {
              return {
                async single() {
                  return { data: { id: 'log-1' }, error: null };
                },
              };
            },
            then(resolve) {
              resolve({ data: null, error: null });
            },
          };
        },
        eq(column, value) {
          state.filters[column] = value;
          return api;
        },
        in() { return api; },
        lte() { return api; },
        gte() { return api; },
        lt() { return api; },
        order() { return api; },
        limit() { return api; },
        async maybeSingle() {
          if (table === 'apartment_istat_config') return { data: config, error: null };
          return { data: null, error: null };
        },
        then(resolve) {
          if (table === 'apartment_istat_config') {
            resolve({ data: [config], error: null });
            return;
          }
          if (table === 'ospiti_check_in') {
            resolve({ data: guests, error: null });
            return;
          }
          if (table === 'apartment_units') {
            resolve({ data: [{ apartment_id: 'apt-1', max_guests: 4, active: true }], error: null });
            return;
          }
          if (table === 'codici_comuni') {
            resolve({ data: [{ codice: '408099013', nome: 'Riccione', provincia: 'RN' }], error: null });
            return;
          }
          if (table === 'istat_invii') {
            resolve({ data: [], error: null });
            return;
          }
          resolve({ data: [], error: null });
        },
      };
      return api;
    },
  };
}

(async () => {
  let passed = 0;
  let failed = 0;
  for (const current of tests) {
    try {
      await current.fn();
      console.log(`[PASS] ${current.name}`);
      passed += 1;
    } catch (error) {
      console.error(`[FAIL] ${current.name}`);
      console.error(error.stack || error.message);
      failed += 1;
    }
  }
  console.log(`\n${passed} passati, ${failed} falliti`);
  process.exit(failed ? 1 : 0);
})();
