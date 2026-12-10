const fs = require('fs');
const path = require('path');
const { test, expect } = require('playwright/test');

const screenshotDir = path.join(__dirname, '..', 'test-results', 'documenti-ospiti');
fs.mkdirSync(screenshotDir, { recursive: true });

async function saveShot(page, name) {
  const target = path.join(screenshotDir, name);
  await page.screenshot({ path: target, fullPage: false });
  const artifactDir = '/opt/cursor/artifacts';
  if (fs.existsSync(artifactDir)) {
    fs.copyFileSync(target, path.join(artifactDir, name));
  }
}

const guests = [
  {
    id: 'guest-complete',
    nome: 'Giulia',
    cognome: 'Bianchi',
    email: 'giulia.bianchi@example.test',
    sesso: 'F',
    data_nascita: '1980-01-01',
    luogo_nascita: 'Roma',
    luogo_nascita_codice: '058091',
    stato_nascita_codice: '100000100',
    cittadinanza: 'Italia',
    cittadinanza_codice: '100000100',
    tipo_documento: "Carta d'identita",
    tipo_documento_codice: 'IDENT',
    numero_documento: 'CA00000AA',
    luogo_rilascio_documento: 'Roma',
    luogo_rilascio_codice: '058091',
    tipo_alloggiato: 16,
    capogruppo_id: null,
    numero_persone: 1,
    additional_guests: [],
    data_checkin: '2026-12-04',
    data_checkout: '2026-12-06',
    apartment_id: 'apt-1',
    stato: 'CHECK_IN_COMPLETATO',
    alloggiati_stato: 'DA_INVIARE',
    alloggiati_errore: null,
    alloggiati_inviata_at: null,
    tag_prenotazione: 'TEST-100',
    paese_residenza: 'IT',
    telefono: '3330000000',
    codice_fiscale: 'BNCGLI80A41H501X',
    codice_fiscale_verificato: true,
    indirizzo_residenza: 'Via delle Prove 12, Riccione, 47838, RN',
    indirizzo_fatturazione: 'Via della Fattura 4, Milano, 20121, MI',
    ragione_sociale: '',
    documenti_caricati: [
      {
        storage_path: 'public-checkin/2026-12-04/ospite/01_fronte.jpg',
        storage_bucket: 'checkin-documents',
        file_name: 'fronte-documento.jpg',
        mime_type: 'image/jpeg',
        guest_scope: 'main',
        guest_index: 0,
        size_bytes: 12000,
      },
      {
        storage_path: 'public-checkin/2026-12-04/ospite/02_ricevuta.pdf',
        storage_bucket: 'checkin-documents',
        file_name: 'ricevuta.pdf',
        mime_type: 'application/pdf',
        guest_scope: 'tourist_tax',
        guest_index: 0,
        size_bytes: 8000,
      },
    ],
  },
  {
    id: 'guest-missing',
    nome: 'Luca',
    cognome: 'Verdi',
    email: 'luca.verdi@example.test',
    sesso: 'M',
    data_nascita: '1990-02-02',
    luogo_nascita: 'Milano',
    luogo_nascita_codice: '015146',
    stato_nascita_codice: '100000100',
    cittadinanza: 'Italia',
    cittadinanza_codice: '100000100',
    tipo_documento: 'Passaporto',
    tipo_documento_codice: 'PASOR',
    numero_documento: 'YA0000000',
    luogo_rilascio_documento: 'Milano',
    luogo_rilascio_codice: '015146',
    tipo_alloggiato: 16,
    capogruppo_id: null,
    numero_persone: 1,
    additional_guests: [],
    data_checkin: '2026-11-28',
    data_checkout: '2026-11-29',
    apartment_id: 'apt-1',
    stato: 'CHECK_IN_COMPLETATO',
    alloggiati_stato: 'DA_INVIARE',
    alloggiati_errore: null,
    alloggiati_inviata_at: null,
    tag_prenotazione: 'TEST-200',
    paese_residenza: 'IT',
    telefono: '',
    codice_fiscale: null,
    codice_fiscale_verificato: false,
    indirizzo_residenza: null,
    indirizzo_fatturazione: null,
    ragione_sociale: null,
    documenti_caricati: [
      {
        storage_path: 'public-checkin/2026-11-28/ospite/01_fronte.jpg',
        storage_bucket: 'checkin-documents',
        file_name: 'fronte-documento.jpg',
        mime_type: 'image/jpeg',
        guest_scope: 'main',
        guest_index: 0,
        size_bytes: 4000,
      },
    ],
  },
];

const tables = {
  ospiti_check_in: guests,
  apartments: [{ id: 'apt-1', nome_appartamento: 'Appartamento prova', struttura_nome: 'Prova' }],
  alloggiati_accounts: [],
  apartment_alloggiati: [],
  apartment_istat_config_public: [],
  istat_invii: [],
};

function mockSupabaseClient() {
  return `window.__lastUpdate = null;
window.__documentRequests = [];
const tables = ${JSON.stringify(tables)};
function query(table) {
  const state = { op: 'select', payload: null };
  const builder = {
    select() { return builder; },
    in() { return builder; },
    order() { return builder; },
    limit() { return builder; },
    eq() { return builder; },
    insert() { return builder; },
    delete() { return builder; },
    update(payload) {
      state.op = 'update';
      state.payload = payload;
      window.__lastUpdate = payload;
      return builder;
    },
    then(resolve, reject) {
      const result = state.op === 'update'
        ? { data: null, error: null }
        : { data: tables[table] || [], error: null };
      return Promise.resolve(result).then(resolve, reject);
    },
  };
  return builder;
}
window.sb = {
  from: query,
  auth: {
    getSession: async () => ({ data: { session: { access_token: 'staff-test-token', user: { email: 'marcela@example.test' } } } }),
    onAuthStateChange() { return { data: { subscription: { unsubscribe() {} } } }; },
    signOut: async () => ({}),
    signInWithPassword: async () => ({ error: null }),
  },
};`;
}

test('mostra codice fiscale, residenza e documenti senza toccare la schedina', async ({ page }) => {
  const documentRequests = [];
  await page.route('https://cdn.jsdelivr.net/**', (route) => route.fulfill({
    status: 200,
    contentType: 'application/javascript',
    body: 'window.supabase = window.supabase || { createClient() { return {}; } };',
  }));
  await page.route('**/js/supabase-client.js', (route) => route.fulfill({
    status: 200,
    contentType: 'application/javascript',
    body: mockSupabaseClient(),
  }));
  await page.route('**/.netlify/functions/get-checkin-document-url', async (route) => {
    const request = route.request();
    const body = JSON.parse(request.postData() || '{}');
    documentRequests.push({
      authorization: request.headers().authorization || '',
      body,
    });
    expect(request.headers().authorization).toBe('Bearer staff-test-token');
    expect(body.storage_path.startsWith('public-checkin/')).toBe(true);
    expect(JSON.stringify(body)).not.toContain('service_role');
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ signed_url: '/tests/fixtures/documento-test.png', expires_in: 600 }),
    });
  });

  await page.setViewportSize({ width: 1480, height: 1000 });
  await page.goto('/backoffice-documenti.html');
  await expect(page.getByText('Giulia Bianchi')).toBeVisible();
  await expect(page.getByText('CF BNCGLI80A41H501X')).toBeVisible();
  await expect(page.getByText('CF non indicato')).toBeVisible();
  await expect(page.getByText('Via delle Prove 12, Riccione, 47838, RN')).toBeVisible();

  await page.locator('#fSearch').fill('BNCGLI80A41H501X');
  await expect(page.getByText('Giulia Bianchi')).toBeVisible();
  await expect(page.getByText('Luca Verdi')).toHaveCount(0);
  await page.locator('#fSearch').fill('');
  await expect(page.getByText('Luca Verdi')).toBeVisible();

  await page.getByText('Giulia Bianchi').click();
  const drawer = page.locator('#drawer');
  await expect(drawer.getByText('Dati fiscali e documenti')).toBeVisible();
  await expect(drawer.getByText('Via delle Prove 12')).toBeVisible();
  await expect(drawer.getByText('47838')).toBeVisible();
  await expect(drawer.getByText('Riccione')).toBeVisible();
  await expect(drawer.getByText('RN', { exact: true })).toBeVisible();
  await expect(drawer.getByText('Via della Fattura 4')).toBeVisible();
  await expect(drawer.getByText('20121')).toBeVisible();
  await expect(drawer.getByText('Milano')).toBeVisible();
  await expect(drawer.getByText('MI', { exact: true })).toBeVisible();
  await expect(drawer.getByText('fronte-documento.jpg')).toBeVisible();
  await expect(drawer.getByText('ricevuta.pdf')).toBeVisible();
  await expect(drawer.getByText('Tassa di soggiorno')).toBeVisible();
  await expect(drawer.getByRole('button', { name: 'Invia alla Questura' })).toBeVisible();
  await expect(drawer.getByRole('button', { name: 'Salva dati' })).toBeVisible();

  await drawer.locator('.drawer-sec', { hasText: 'Dati fiscali e documenti' }).scrollIntoViewIfNeeded();
  await saveShot(page, 'documenti-ospiti-dati-fiscali.png');

  await drawer.locator('.doc-item', { hasText: 'fronte-documento.jpg' }).getByRole('button', { name: 'Apri' }).click();
  const preview = page.locator('img.doc-viewer-image');
  await expect(preview).toBeVisible();
  await expect.poll(async () => preview.evaluate((img) => img.naturalWidth)).toBeGreaterThan(0);
  await expect(page.getByRole('dialog')).toBeVisible();
  await saveShot(page, 'documenti-ospiti-documento-aperto.png');
  expect(documentRequests).toHaveLength(1);
  expect(documentRequests[0].body.storage_path).toBe('public-checkin/2026-12-04/ospite/01_fronte.jpg');
  expect(documentRequests[0].body.download).toBe(false);

  await page.locator('#docViewerDismiss').click();
  await page.getByText('Luca Verdi').click();
  await expect(drawer.getByText('Non indicato').first()).toBeVisible();
  await expect(drawer.getByText('fronte-documento.jpg')).toBeVisible();
  await expect(drawer.getByText('Via delle Prove 12')).toHaveCount(0);

  await drawer.getByRole('button', { name: 'Salva dati' }).click();
  await expect.poll(() => page.evaluate(() => window.__lastUpdate)).not.toBeNull();
  const saved = await page.evaluate(() => window.__lastUpdate);
  expect(saved).not.toHaveProperty('codice_fiscale');
  expect(saved).not.toHaveProperty('indirizzo_residenza');
  expect(saved).not.toHaveProperty('indirizzo_fatturazione');
  expect(saved).not.toHaveProperty('documenti_caricati');
  expect(saved.nome).toBeUndefined();
});
