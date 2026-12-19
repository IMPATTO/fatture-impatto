const assert = require('assert');
const {
  resolveApartmentPropertyId,
  matchesRequestedRoom,
  normalizeExternalId,
} = require('../get-calendar').__test__;
const {
  resolveGlobalRole,
  resolvePmsCalendarScope,
} = require('../_lib/pms-calendar-access');

const tests = [];

function test(name, fn) {
  tests.push({ name, fn });
}

test('risolve la property Beds24 da beds24_property_id', () => {
  assert.equal(resolveApartmentPropertyId({ beds24_property_id: '324753' }), '324753');
});

test('matchesRequestedRoom accetta calendar room id', () => {
  assert.equal(
    matchesRequestedRoom({ beds24_property_id: '1', beds24_calendar_room_id: '99' }, '99'),
    true,
  );
});

test('normalizeExternalId scarta valori vuoti', () => {
  assert.equal(normalizeExternalId('  '), null);
  assert.equal(normalizeExternalId('123'), '123');
});

test('usa il fallback hardcoded se la tabella ruoli non esiste', async () => {
  const supabase = {
    from() {
      return {
        select() {
          return {
            eq() {
              return {
                async maybeSingle() {
                  return { data: null, error: { code: '42P01', message: 'relation "pms_calendar_global_roles" does not exist' } };
                },
              };
            },
          };
        },
      };
    },
  };

  const role = await resolveGlobalRole(supabase, 'fatturazione@illupoaffitta.com');
  assert.equal(role.source, 'fallback');
  assert.equal(role.isGlobalEditor, true);
});

test('legge il ruolo globale dal database quando la tabella esiste', async () => {
  const supabase = {
    from(table) {
      if (table === 'pms_calendar_global_roles') {
        return {
          select() {
            return {
              eq() {
                return {
                  async maybeSingle() {
                    return { data: { role: 'global_viewer' }, error: null };
                  },
                };
              },
            };
          },
        };
      }
      return {
        select() {
          return {
            eq() {
              return Promise.resolve({ data: [], error: null });
            },
          };
        },
      };
    },
  };

  const scope = await resolvePmsCalendarScope(supabase, 'jessica.appartamenticaldari@gmail.com');
  assert.equal(scope.globalRoleSource, 'database');
  assert.equal(scope.isGlobalViewer, true);
  assert.equal(scope.isGlobalEditor, false);
  assert.equal(scope.canViewAll, true);
});

test('get-calendar espone inventoryOnly nel sorgente', () => {
  const source = require('fs').readFileSync(require('path').join(__dirname, '../get-calendar.js'), 'utf8');
  assert.match(source, /inventoryOnly/);
  assert.match(source, /loadInventoryDaysFromSupabase/);
  assert.match(source, /calendar_days/);
});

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
