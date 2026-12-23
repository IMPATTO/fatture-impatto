import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

import { siteRegistry } from '../sites/site-registry.mjs';

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const issues = [];

const requiredFiles = [
  'index.html',
  'portale.html',
  'comuni.csv',
  'stati.csv',
  'js/legacy-host-redirect.js',
  'js/site-links.js',
  'js/supabase-client.js',
  'netlify/functions/submit-public-checkin.js',
  'netlify/functions/recover-public-checkin.js',
  'netlify/functions/create-public-checkin-upload-urls.js',
  'sites/site-registry.mjs',
  'scripts/build-site.mjs',
];

function read(relativePath) {
  return fs.readFileSync(path.join(repoRoot, relativePath), 'utf8');
}

function exists(relativePath) {
  return fs.existsSync(path.join(repoRoot, relativePath));
}

for (const relativePath of requiredFiles) {
  if (!exists(relativePath)) {
    issues.push(`File richiesto mancante: ${relativePath}`);
  }
}

const portale = siteRegistry.portale;
if (!portale) {
  issues.push('siteRegistry.portale mancante');
} else {
  for (const page of ['index.html', 'portale.html']) {
    if (!(portale.pages || []).includes(page)) {
      issues.push(`siteRegistry.portale.pages non include ${page}`);
    }
  }
  if (!(portale.functions || []).includes('submit-public-checkin')) {
    issues.push('siteRegistry.portale.functions non include submit-public-checkin');
  }
}

if (exists('index.html')) {
  const indexHtml = read('index.html');
  for (const field of ['provincia_residenza', 'comune_residenza', 'stato_residenza_estero']) {
    if (!indexHtml.includes(field)) {
      issues.push(`index.html non invia il campo ${field}`);
    }
  }
  if (!indexHtml.includes('id="provincia"') || !indexHtml.includes('id="citta"') || !indexHtml.includes('id="paeseResidenza"')) {
    issues.push('index.html non espone i campi residenza provincia/citta/paeseResidenza');
  }

  const scripts = [...indexHtml.matchAll(/<script(?![^>]*\bsrc=)[^>]*>([\s\S]*?)<\/script>/gi)];
  scripts.forEach((match, index) => {
    const source = match[1].trim();
    if (!source) return;
    try {
      new vm.Script(source, { filename: `index.html#inline-${index + 1}` });
    } catch (error) {
      issues.push(`index.html script inline #${index + 1} non e JavaScript valido: ${error.message}`);
    }
  });
}

if (exists('netlify/functions/submit-public-checkin.js')) {
  const submitSource = read('netlify/functions/submit-public-checkin.js');
  for (const field of ['provincia_residenza', 'comune_residenza', 'stato_residenza_estero']) {
    if (!submitSource.includes(field)) {
      issues.push(`submit-public-checkin.js non gestisce ${field}`);
    }
  }
  try {
    execFileSync(process.execPath, ['--check', 'netlify/functions/submit-public-checkin.js'], {
      cwd: repoRoot,
      stdio: 'pipe',
    });
  } catch (error) {
    issues.push(`submit-public-checkin.js non supera node --check: ${error.stderr?.toString() || error.message}`);
  }
}

if (issues.length) {
  console.error('Guest access release check failed.\n');
  for (const issue of issues) console.error(`- ${issue}`);
  process.exit(1);
}

console.log('Guest access release check passed.');
