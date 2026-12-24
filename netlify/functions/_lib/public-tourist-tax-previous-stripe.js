'use strict';
const {hasStrongBookingIdentityMatch} = require('./guest-access-policy');
const {previousPaymentError} = require('./public-tourist-tax-previous-payment');

// A legacy session may predate the durable checkout ledger. Its stored evidence
// must prevent another checkout; authorization still verifies the session live.
async function findPreviousVerifiedStripePayment(supabase, {apartmentId, payload = {}} = {}) {
  const unavailable = () => Object.assign(new Error('Verifica dei pagamenti precedenti temporaneamente non disponibile. Riprova senza pagare nuovamente.'),
    {statusCode: 503, code: 'PREVIOUS_PAYMENT_LOOKUP_UNAVAILABLE'});
  if (!apartmentId || !payload.data_checkin || !payload.data_checkout) throw unavailable();
  const {data, error} = await supabase.from('ospiti_check_in')
    .select('id,apartment_id,data_checkin,data_checkout,nome,cognome,email,telefono,stato,tassa_soggiorno_pagamento')
    .eq('apartment_id', apartmentId).eq('data_checkin', payload.data_checkin).eq('data_checkout', payload.data_checkout)
    .is('capogruppo_id', null).eq('tassa_soggiorno_pagamento->>status', 'stripe_paid_verified').limit(101);
  if (error || !Array.isArray(data) || data.length > 100) throw unavailable();
  const matches = data.filter(row => {
    let payment = row.tassa_soggiorno_pagamento;
    if (typeof payment === 'string') {try {payment = JSON.parse(payment);} catch {payment = {};}}
    const surnameMatches = String(row.cognome || '').trim() && String(payload.cognome || '').trim()
      && String(row.cognome).normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase()
        === String(payload.cognome).normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase();
    const emailOrPhoneMatch = hasStrongBookingIdentityMatch(
      {guest_first_name: '', guest_last_name: '', guest_email: row.email, guest_phone: row.telefono},
      payload
    );
    return row.apartment_id === apartmentId && row.data_checkin === payload.data_checkin && row.data_checkout === payload.data_checkout
      && !['SCARTATA', 'CANCELLATA', 'ANNULLATA'].includes(String(row.stato || '').toUpperCase())
      && payment?.status === 'stripe_paid_verified'
      && surnameMatches && emailOrPhoneMatch;
  });
  if (matches.length > 1) throw previousPaymentError();
  return matches[0] || null;
}

async function assertNoPreviousVerifiedStripePayment(supabase, input) {
  if (await findPreviousVerifiedStripePayment(supabase, input)) throw previousPaymentError();
}

module.exports = {findPreviousVerifiedStripePayment, assertNoPreviousVerifiedStripePayment};
