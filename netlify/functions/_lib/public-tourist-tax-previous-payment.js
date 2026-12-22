'use strict';
const {hasStrongBookingIdentityMatch} = require('./guest-access-policy');

function previousPaymentError() {
  return Object.assign(new Error('Pagamento precedente da verificare: non pagare di nuovo, contatta l’assistenza.'),
    {statusCode: 409, code: 'PREVIOUS_PAYMENT_REVIEW_REQUIRED', publicMessage: 'Pagamento precedente da verificare: non pagare di nuovo, contatta l’assistenza.'});
}

async function assertNoUnverifiedPreviousPayment(supabase, {apartmentId, payload = {}} = {}) {
  if (!apartmentId || !payload.data_checkin || !payload.data_checkout) throw previousPaymentError();
  const {data, error} = await supabase.from('ospiti_check_in')
    .select('apartment_id,data_checkin,data_checkout,nome,cognome,email,telefono,stato,tassa_soggiorno_pagamento')
    .eq('apartment_id', apartmentId).eq('data_checkin', payload.data_checkin).eq('data_checkout', payload.data_checkout)
    .is('capogruppo_id', null).eq('tassa_soggiorno_pagamento->>status', 'proof_verified')
    .eq('tassa_soggiorno_pagamento->>method', 'bank_transfer').limit(101);
  if (error || !Array.isArray(data) || data.length > 100) throw Object.assign(
    new Error('Verifica dei pagamenti precedenti temporaneamente non disponibile. Riprova senza pagare nuovamente.'),
    {statusCode: 503, code: 'PREVIOUS_PAYMENT_LOOKUP_UNAVAILABLE'});
  const relevant = data.some(row => {
    let payment = row.tassa_soggiorno_pagamento;
    if (typeof payment === 'string') {try {payment = JSON.parse(payment);} catch {payment = {};}}
    return row.apartment_id === apartmentId && row.data_checkin === payload.data_checkin && row.data_checkout === payload.data_checkout
      && !['SCARTATA', 'CANCELLATA', 'ANNULLATA'].includes(String(row.stato || '').toUpperCase())
      && payment?.status === 'proof_verified' && payment?.method === 'bank_transfer'
      && hasStrongBookingIdentityMatch({guest_first_name: row.nome, guest_last_name: row.cognome, guest_email: row.email, guest_phone: row.telefono}, payload);
  });
  if (relevant) throw previousPaymentError();
}

module.exports = {assertNoUnverifiedPreviousPayment, previousPaymentError};
