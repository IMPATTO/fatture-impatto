import assert from 'node:assert/strict';
import { deriveCity, compareCity } from '../js/calendario/data.js';
import { CITY_PRIORITY, KNOWN_CITY_MAP } from '../js/calendario/state.js';

function test(name, fn) {
  try {
    fn();
    console.log(`[PASS] ${name}`);
  } catch (error) {
    console.error(`[FAIL] ${name}`);
    throw error;
  }
}

test('usa calendar_section da Supabase come fonte primaria', () => {
  assert.equal(
    deriveCity({
      id: 'apt-1',
      calendar_section: "Val d'Aosta",
      nome_appartamento: 'Cattolica Centro',
      provincia: 'RN',
    }),
    "Val d'Aosta",
  );
});

test('unifica tutta la Valle d\'Aosta anche senza colonne nuove', () => {
  const samples = [
    { nome_appartamento: 'Grande Cervino', provincia: 'AO' },
    { nome_appartamento: 'Mono Piccolo Cervino', struttura_nome: 'Valtournenche' },
    { nome_appartamento: 'Condominio Lisa' },
    { nome_appartamento: 'Condominio Grolla A / Chaloz di Sotto' },
    { nome_appartamento: 'Châtillon - Casa Danile' },
    { nome_appartamento: 'Torgnon' },
    { nome_appartamento: 'Antey' },
  ];
  for (const sample of samples) {
    assert.equal(deriveCity(sample), "Val d'Aosta", JSON.stringify(sample));
  }
});

test('CITY_PRIORITY non contiene i duplicati Val d\'Aosta', () => {
  const duplicates = CITY_PRIORITY.filter((city) => /val/i.test(city) && /aosta/i.test(city));
  assert.deepEqual(duplicates, ["Val d'Aosta"]);
  assert.equal(CITY_PRIORITY.includes('Valtournenche'), false);
});

test('KNOWN_CITY_MAP mappa Valtournenche su Val d\'Aosta', () => {
  const mapped = KNOWN_CITY_MAP.find(([pattern]) => pattern.test('Valtournenche'));
  assert.ok(mapped);
  assert.equal(mapped[1], "Val d'Aosta");
});

test('compareCity ordina Val d\'Aosta prima di Verona', () => {
  assert.ok(compareCity("Val d'Aosta", 'Verona') < 0);
});

console.log('\ncalendario inventory regression: ok');
