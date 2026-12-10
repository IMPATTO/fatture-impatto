const assert = require('assert');

const { handler, __test__ } = require('../get-checkin-document-url');

const {
  canViewCheckinDocuments,
  findStoredCheckinDocument,
  isSafeCheckinStoragePath,
  normalizeDocumentAccessRequest,
} = __test__;

const tests = [];

function test(name, fn) {
  tests.push({ name, fn });
}

test('accetta solo il personale interno con sessione Supabase', () => {
  assert.strictEqual(canViewCheckinDocuments({
    kind: 'supabase',
    email: 'ramirezgonzalezv44@gmail.com',
  }), true);
  assert.strictEqual(canViewCheckinDocuments({
    kind: 'supabase',
    email: 'fatturazione@illupoaffitta.com',
  }), true);
  assert.strictEqual(canViewCheckinDocuments({
    kind: 'shared',
    role: 'residence',
    email: 'ramirezgonzalezv44@gmail.com',
  }), false);
  assert.strictEqual(canViewCheckinDocuments({
    kind: 'supabase',
    email: 'ospite@example.com',
  }), false);
  assert.strictEqual(canViewCheckinDocuments(null), false);
});

test('rifiuta percorsi fuori dal prefisso dei documenti di check-in', () => {
  assert.strictEqual(isSafeCheckinStoragePath('public-checkin/2026-12-04/ospite/01_fronte.jpg'), true);
  assert.strictEqual(isSafeCheckinStoragePath('../secret.pdf'), false);
  assert.strictEqual(isSafeCheckinStoragePath('public-checkin/../secret.pdf'), false);
  assert.strictEqual(isSafeCheckinStoragePath('other-bucket/file.pdf'), false);
  assert.strictEqual(isSafeCheckinStoragePath('public-checkin/%2e%2e/file.pdf'), false);

  const rejected = normalizeDocumentAccessRequest({
    storage_path: 'public-checkin/ok.pdf',
    storage_bucket: 'public-bucket',
  }, 'checkin-documents');
  assert.strictEqual(rejected.error, 'storage_bucket non valido');
});

test('firma solo un file gia registrato sul check-in e nel bucket privato', () => {
  const rows = [{
    id: '61cc042c-c363-4571-90ab-1db9bb24af7f',
    documenti_caricati: [{
      storage_path: 'public-checkin/2026-12-04/ospite/01_fronte.jpg',
      storage_bucket: 'checkin-documents',
      file_name: 'fronte.jpg',
    }],
  }];
  const found = findStoredCheckinDocument(
    rows,
    'public-checkin/2026-12-04/ospite/01_fronte.jpg',
    'checkin-documents',
  );
  assert.strictEqual(found.recordId, rows[0].id);
  assert.strictEqual(findStoredCheckinDocument(rows, 'public-checkin/altro.jpg', 'checkin-documents'), null);

  const wrongBucket = findStoredCheckinDocument([{
    documenti_caricati: [{
      storage_path: 'public-checkin/2026-12-04/ospite/01_fronte.jpg',
      storage_bucket: 'altro-bucket',
    }],
  }], 'public-checkin/2026-12-04/ospite/01_fronte.jpg', 'checkin-documents');
  assert.strictEqual(wrongBucket.error, 'storage_bucket non valido');
});

test('senza sessione non apre documenti', async () => {
  const response = await handler({
    httpMethod: 'POST',
    headers: {},
    body: JSON.stringify({ storage_path: 'public-checkin/2026-12-04/file.jpg' }),
  });
  assert.strictEqual(response.statusCode, 401);
});

test('rifiuta i metodi diversi da POST', async () => {
  const response = await handler({ httpMethod: 'GET', headers: {}, body: '' });
  assert.strictEqual(response.statusCode, 405);
});

(async () => {
  let passed = 0;
  let failed = 0;

  for (const currentTest of tests) {
    try {
      await currentTest.fn();
      console.log(`[PASS] ${currentTest.name}`);
      passed += 1;
    } catch (error) {
      console.error(`[FAIL] ${currentTest.name}`);
      console.error(error.stack || error.message);
      failed += 1;
    }
  }

  console.log(`\n${passed} passati, ${failed} falliti`);
  process.exit(failed ? 1 : 0);
})();
