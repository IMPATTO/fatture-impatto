const {TOURIST_TAX_BENEFICIARY, TOURIST_TAX_IBAN, isExpectedTouristTaxReceipt} = require('./_lib/tourist-tax-payment-settings');
const SUPPORTED_MIME_TYPES = new Set([
  'application/pdf',
  'image/gif',
  'image/jpeg',
  'image/png',
  'image/webp',
]);

const DEFAULT_TOLERANCE_EUR = 2.5;
const MAX_FILES = 4;
const ANTHROPIC_MODEL = process.env.ANTHROPIC_PAYMENT_VERIFICATION_MODEL || 'claude-sonnet-4-20250514';
const OPENAI_MODEL = process.env.OPENAI_PAYMENT_VERIFICATION_MODEL || 'gpt-5.4-mini';
const DEFAULT_PROVIDER_TIMEOUT_MS = 10000;
const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Headers': 'Content-Type',
  'Access-Control-Allow-Methods': 'POST, OPTIONS',
  'Content-Type': 'application/json',
};

exports.handler = async (event) => {
  if (event.httpMethod === 'OPTIONS') {
    return { statusCode: 200, headers: CORS, body: '' };
  }

  if (event.httpMethod !== 'POST') {
    return respond(405, { ok: false, matched: false, error: 'Method not allowed' });
  }

  return respond(410, {ok: false, matched: false, code: 'CARD_PAYMENT_REQUIRED',
    error: 'La tassa di soggiorno si paga solo con carta. Le ricevute di bonifico non sono accettate per il check-in online.'});
};

function respond(statusCode, payload) {
  return {
    statusCode,
    headers: CORS,
    body: JSON.stringify(payload),
  };
}

function buildUnavailableResponse() {
  return {
    ok: false,
    matched: false,
    error: 'verification_unavailable',
    message: 'Caricamento fallito. Verifica automatica non disponibile, contatta Serena su WhatsApp.',
  };
}

function createVerificationRequestError(code, message) {
  const error = new Error(String(message || 'Verifica ricevuta non valida.'));
  error.code = String(code || 'validation_failed').trim().toLowerCase() || 'validation_failed';
  error.statusCode = 400;
  error.publicMessage = String(message || 'Verifica ricevuta non valida.').trim();
  return error;
}

async function verifyTouristTaxPaymentProofFiles(options = {}) {
  const expectedAmount = normalizeAmount(options.expectedAmount ?? options.expected_amount ?? options.amount);
  const tolerance = normalizeTolerance(options.toleranceEur ?? options.tolerance_eur);
  const files = normalizeFiles(options.files);
  const beneficiaryHint = stringVal(options.beneficiaryHint ?? options.beneficiary ?? '');
  const ibanHint = normalizeIban(options.ibanHint ?? options.iban ?? '');
  const anthropicApiKey = options.anthropicApiKey ?? process.env.ANTHROPIC_API_KEY;
  const openaiApiKey = options.openaiApiKey ?? process.env.OPENAI_API_KEY;
  const providerTimeoutMs = normalizePositiveTimeoutMs(
    options.providerTimeoutMs ?? options.timeoutMs ?? process.env.PUBLIC_TOURIST_TAX_PAYMENT_VERIFICATION_TIMEOUT_MS,
    DEFAULT_PROVIDER_TIMEOUT_MS
  );

  if (!Number.isFinite(expectedAmount) || expectedAmount <= 0) {
    throw createVerificationRequestError('expected_amount_required', 'Importo bonifico non valido.');
  }

  if (!files.length) {
    throw createVerificationRequestError('proof_files_required', 'Carica la ricevuta o lo screenshot del bonifico.');
  }

  if (!anthropicApiKey && !openaiApiKey) {
    const unavailableError = new Error('Payment verification providers unavailable');
    unavailableError.code = 'verification_unavailable';
    throw unavailableError;
  }

  const providerResult = await extractPaymentProofData({
    files,
    beneficiaryHint,
    ibanHint,
    anthropicApiKey,
    openaiApiKey,
    providerTimeoutMs,
  });
  const extraction = providerResult.extraction;
  const verification = evaluateAmountMatch({
    expectedAmount,
    tolerance,
    extraction,
  });

  if (!isExpectedTouristTaxReceipt({extraction})) {
    verification.matched = false;
    verification.status = 'beneficiary_unverified';
    verification.message = 'La ricevuta deve mostrare un bonifico in euro sul conto Impatto indicato. Carica una ricevuta completa e leggibile.';
  }

  return {
    ok: true,
    matched: verification.matched,
    status: verification.status,
    message: verification.message,
    expected_amount: expectedAmount,
    extracted_amount: verification.extractedAmount,
    difference: verification.difference,
    tolerance_eur: tolerance,
    candidate_amounts: verification.candidateAmounts,
    extraction,
    checked_at: new Date().toISOString(),
    provider: providerResult.provider,
  };
}

function normalizeFiles(value) {
  const raw = Array.isArray(value) ? value.slice(0, MAX_FILES) : [];
  return raw
    .map((entry, index) => ({
      file_name: stringVal(entry?.file_name || `prova-pagamento-${index + 1}`),
      mime_type: String(entry?.mime_type || '').trim().toLowerCase(),
      data: String(entry?.data || '').trim(),
    }))
    .filter((entry) => entry.data && SUPPORTED_MIME_TYPES.has(entry.mime_type));
}

function buildPaymentProofPrompt({ beneficiaryHint, ibanHint }) {
  return [
    'Analizza queste prove di pagamento di un bonifico e restituisci SOLO JSON valido.',
    'Formato richiesto:',
    '{"amount_paid":null,"currency":"EUR","amounts_found":[],"beneficiary":"","iban":"","confidence":"low","notes":""}',
    'Regole:',
    '- amount_paid deve essere l importo totale effettivamente bonificato o pagato, non la commissione, non il saldo residuo, non il totale prenotazione se diverso.',
    '- amounts_found deve contenere tutti gli importi in euro chiaramente leggibili nel documento.',
    '- beneficiary e iban solo se chiaramente visibili.',
    '- se non riesci a capire l importo pagato usa amount_paid = null.',
    '- nessun markdown, nessun testo extra.',
    beneficiaryHint ? `Beneficiario atteso: ${beneficiaryHint}` : '',
    ibanHint ? `IBAN atteso: ${ibanHint}` : '',
  ].filter(Boolean).join('\n');
}

async function extractPaymentProofData({
  files,
  beneficiaryHint,
  ibanHint,
  anthropicApiKey,
  openaiApiKey,
  providerTimeoutMs,
}) {
  const errors = [];
  const normalizedProviderTimeoutMs = normalizePositiveTimeoutMs(providerTimeoutMs, DEFAULT_PROVIDER_TIMEOUT_MS);

  if (anthropicApiKey) {
    try {
      const extraction = await extractPaymentProofDataWithAnthropic({
        files,
        beneficiaryHint,
        ibanHint,
        anthropicApiKey,
        providerTimeoutMs: normalizedProviderTimeoutMs,
      });
      return { extraction, provider: 'anthropic' };
    } catch (error) {
      console.error('Anthropic payment verification failed, trying OpenAI fallback:', error);
      errors.push(error);
    }
  }

  if (openaiApiKey) {
    try {
      const extraction = await extractPaymentProofDataWithOpenAI({
        files,
        beneficiaryHint,
        ibanHint,
        openaiApiKey,
        providerTimeoutMs: normalizedProviderTimeoutMs,
      });
      return { extraction, provider: 'openai' };
    } catch (error) {
      console.error('OpenAI payment verification failed:', error);
      errors.push(error);
    }
  }

  const fallbackError = new Error('Payment verification providers unavailable');
  if (errors.some((error) => String(error?.code || '').trim().toLowerCase() === 'verification_timeout')) {
    fallbackError.code = 'verification_timeout';
  }
  fallbackError.causes = errors;
  throw fallbackError;
}

async function extractPaymentProofDataWithAnthropic({ files, beneficiaryHint, ibanHint, anthropicApiKey, providerTimeoutMs }) {
  const prompt = buildPaymentProofPrompt({ beneficiaryHint, ibanHint });
  const content = files.map((file) => {
    if (file.mime_type === 'application/pdf') {
      return {
        type: 'document',
        source: {
          type: 'base64',
          media_type: 'application/pdf',
          data: file.data,
        },
      };
    }
    return {
      type: 'image',
      source: {
        type: 'base64',
        media_type: file.mime_type,
        data: file.data,
      },
    };
  });
  content.push({ type: 'text', text: prompt });

  const response = await fetchWithProviderTimeout(
    'https://api.anthropic.com/v1/messages',
    {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'x-api-key': anthropicApiKey,
      'anthropic-version': '2023-06-01',
    },
    body: JSON.stringify({
      model: 'claude-sonnet-4-20250514',
      max_tokens: 900,
      messages: [{
        role: 'user',
        content,
      }],
    }),
    },
    providerTimeoutMs,
    'Anthropic'
  );

  const responseText = await response.text();
  if (!response.ok) {
    throw new Error(`Anthropic payment verification failed: ${response.status} ${responseText.slice(0, 200)}`);
  }

  const data = safeParseJsonObject(responseText);
  const text = data.content?.map((item) => item.text || '').join('\n') || '';
  const parsed = safeParseJson(text) || {};
  const candidateAmounts = collectCandidateAmounts(parsed);

  return {
    amount_paid: normalizeAmount(parsed.amount_paid),
    currency: stringVal(parsed.currency || 'EUR').toUpperCase() || 'EUR',
    amounts_found: candidateAmounts,
    beneficiary: stringVal(parsed.beneficiary || ''),
    iban: normalizeIban(parsed.iban || ''),
    confidence: normalizeConfidence(parsed.confidence),
    notes: stringVal(parsed.notes || ''),
  };
}

async function extractPaymentProofDataWithOpenAI({ files, beneficiaryHint, ibanHint, openaiApiKey, providerTimeoutMs }) {
  const response = await fetchWithProviderTimeout(
    'https://api.openai.com/v1/responses',
    {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Authorization': `Bearer ${openaiApiKey}`,
    },
    body: JSON.stringify({
      model: OPENAI_MODEL,
      store: false,
      max_output_tokens: 500,
      input: [
        {
          role: 'system',
          content: 'Sei un assistente che estrae dati da prove di pagamento e risponde soltanto con JSON valido.',
        },
        {
          role: 'user',
          content: [
            { type: 'input_text', text: buildPaymentProofPrompt({ beneficiaryHint, ibanHint }) },
            ...files.map((file) => {
              if (file.mime_type === 'application/pdf') {
                return {
                  type: 'input_file',
                  filename: file.file_name || 'prova-pagamento.pdf',
                  file_data: `data:application/pdf;base64,${file.data}`,
                };
              }
              return {
                type: 'input_image',
                image_url: `data:${file.mime_type};base64,${file.data}`,
                detail: 'high',
              };
            }),
          ],
        },
      ],
      text: {
        format: {
          type: 'json_object',
        },
      },
    }),
    },
    providerTimeoutMs,
    'OpenAI'
  );

  const responseText = await response.text();
  if (!response.ok) {
    throw new Error(`OpenAI payment verification failed: ${response.status} ${responseText.slice(0, 200)}`);
  }

  const data = safeParseJsonObject(responseText);
  const parsed = safeParseJson(data.output_text || extractOpenAiOutputText(data.output) || '') || {};
  const candidateAmounts = collectCandidateAmounts(parsed);

  return {
    amount_paid: normalizeAmount(parsed.amount_paid),
    currency: stringVal(parsed.currency || 'EUR').toUpperCase() || 'EUR',
    amounts_found: candidateAmounts,
    beneficiary: stringVal(parsed.beneficiary || ''),
    iban: normalizeIban(parsed.iban || ''),
    confidence: normalizeConfidence(parsed.confidence),
    notes: stringVal(parsed.notes || ''),
  };
}

function extractOpenAiOutputText(output) {
  if (!Array.isArray(output)) return '';
  return output
    .flatMap((item) => Array.isArray(item?.content) ? item.content : [])
    .filter((part) => part?.type === 'output_text' && part?.text)
    .map((part) => part.text)
    .join('\n')
    .trim();
}

function evaluateAmountMatch({ expectedAmount, tolerance, extraction }) {
  const candidates = collectCandidateAmounts(extraction);
  if (!candidates.length) {
    return {
      matched: false,
      status: 'amount_not_found',
      message: 'Caricamento fallito: non riesco a leggere l importo nella ricevuta. Contatta Serena su WhatsApp.',
      extractedAmount: null,
      difference: null,
      candidateAmounts: [],
    };
  }

  const closestAmount = candidates.reduce((best, current) => {
    if (best === null) return current;
    return Math.abs(current - expectedAmount) < Math.abs(best - expectedAmount) ? current : best;
  }, null);
  const difference = roundMoney(Math.abs(Number(closestAmount) - Number(expectedAmount)));

  if (difference <= tolerance) {
    return {
      matched: true,
      status: 'matched',
      message: 'Ricevuta verificata: puoi continuare.',
      extractedAmount: closestAmount,
      difference,
      candidateAmounts: candidates,
    };
  }

  return {
    matched: false,
    status: 'amount_mismatch',
    message: `Caricamento fallito: l importo letto dalla ricevuta (${formatMoney(closestAmount)}) non coincide con il totale inserito (${formatMoney(expectedAmount)}). Contatta Serena su WhatsApp.`,
    extractedAmount: closestAmount,
    difference,
    candidateAmounts: candidates,
  };
}

function collectCandidateAmounts(source) {
  const values = [];
  const direct = normalizeAmount(source?.amount_paid);
  if (direct !== null) values.push(direct);
  const list = Array.isArray(source?.amounts_found) ? source.amounts_found : [];
  list.forEach((value) => {
    const normalized = normalizeAmount(value);
    if (normalized !== null) values.push(normalized);
  });
  return Array.from(new Set(values)).sort((left, right) => left - right);
}

function normalizeAmount(value) {
  if (value == null || value === '') return null;
  const normalized = Number(String(value).replace(/[^0-9,.-]/g, '').replace(',', '.'));
  return Number.isFinite(normalized) ? roundMoney(normalized) : null;
}

function normalizeTolerance(value) {
  const normalized = normalizeAmount(value);
  return normalized !== null && normalized >= 0 ? normalized : DEFAULT_TOLERANCE_EUR;
}

function roundMoney(value) {
  return Math.round(Number(value) * 100) / 100;
}

function formatMoney(value) {
  const normalized = normalizeAmount(value);
  if (normalized === null) return '0,00 EUR';
  return normalized.toLocaleString('it-IT', {
    style: 'currency',
    currency: 'EUR',
  });
}

function stringVal(value) {
  return String(value || '').trim();
}

function normalizeIban(value) {
  return stringVal(value).replace(/\s+/g, '').toUpperCase();
}

function normalizeConfidence(value) {
  const normalized = stringVal(value).toLowerCase();
  if (['high', 'medium', 'low'].includes(normalized)) return normalized;
  return 'low';
}

function normalizePositiveTimeoutMs(value, fallbackMs) {
  const parsed = Number.parseInt(value, 10);
  if (Number.isFinite(parsed) && parsed > 0) return parsed;
  return fallbackMs;
}

function createVerificationTimeoutError(providerLabel, timeoutMs) {
  const error = new Error(`${providerLabel} payment verification timed out after ${timeoutMs}ms`);
  error.code = 'verification_timeout';
  return error;
}

function isAbortTimeoutError(error) {
  return !!(error && (
    error.name === 'AbortError'
    || String(error.code || '').trim().toLowerCase() === 'aborterror'
  ));
}

async function fetchWithProviderTimeout(url, options, timeoutMs, providerLabel) {
  const normalizedTimeoutMs = normalizePositiveTimeoutMs(timeoutMs, DEFAULT_PROVIDER_TIMEOUT_MS);
  if (typeof AbortController !== 'function') {
    return fetch(url, options);
  }

  const controller = new AbortController();
  const requestOptions = {
    ...(options || {}),
    signal: controller.signal,
  };
  const timeoutId = setTimeout(() => controller.abort(), normalizedTimeoutMs);

  try {
    return await fetch(url, requestOptions);
  } catch (error) {
    if (isAbortTimeoutError(error)) {
      throw createVerificationTimeoutError(providerLabel, normalizedTimeoutMs);
    }
    throw error;
  } finally {
    clearTimeout(timeoutId);
  }
}

function safeParseJsonObject(text) {
  try {
    return JSON.parse(String(text || '{}'));
  } catch {
    return {};
  }
}

function safeParseJson(text) {
  const cleaned = String(text || '').replace(/```json|```/g, '').trim();
  const match = cleaned.match(/\{[\s\S]*\}/);
  if (!match) return null;
  try {
    return JSON.parse(match[0]);
  } catch {
    return null;
  }
}

exports.__test__ = {
  normalizeAmount,
  evaluateAmountMatch,
  collectCandidateAmounts,
  normalizeTolerance,
  buildPaymentProofPrompt,
  extractPaymentProofData,
  extractPaymentProofDataWithOpenAI,
  extractOpenAiOutputText,
  verifyTouristTaxPaymentProofFiles,
};

exports.verifyTouristTaxPaymentProofFiles = verifyTouristTaxPaymentProofFiles;
exports.SUPPORTED_MIME_TYPES = SUPPORTED_MIME_TYPES;
