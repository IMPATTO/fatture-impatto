'use strict';
const crypto = require('crypto');
const { createStripeCheckoutSession, retrieveStripeCheckoutSession, expireStripeCheckoutSession, evaluateStripeCheckoutSession, STRIPE_METADATA_KIND } = require('./public-tourist-tax-stripe');
const TABLE = 'public_checkin_payment_sessions';
const MAX_AUTOMATIC_EMAIL_CORRECTIONS = 3;
const text = value => String(value ?? '').trim();
function failure(code, message, statusCode = 409) { return Object.assign(new Error(message), {code,statusCode,publicMessage:message}); }
function unavailable() { return failure('PAYMENT_LEDGER_UNAVAILABLE', 'Non riesco a recuperare lo stato del pagamento. Riprova senza pagare nuovamente.',503); }
function bookingKey(bookingId) { return crypto.createHash('sha256').update('public-checkin-tax:'+text(bookingId)).digest('hex'); }
function resumeFlowForBooking(bookingId) {
  const h=bookingKey(bookingId).slice(0,32).split('');h[12]='4';h[16]=((parseInt(h[16],16)&3)|8).toString(16);
  return `${h.slice(0,8).join('')}-${h.slice(8,12).join('')}-${h.slice(12,16).join('')}-${h.slice(16,20).join('')}-${h.slice(20).join('')}`;
}
function idempotencyKey(bookingId,generation) { return 'checkin-tax-v2-'+bookingKey(bookingId)+'-'+generation; }
async function readLedger(supabase,bookingId) {
  const {data,error}=await supabase.from(TABLE).select('*').eq('booking_id',text(bookingId)).maybeSingle();
  if(error)throw unavailable();return data||null;
}
function maskEmailHint(email) {
  const value = text(email).toLowerCase();
  const at = value.indexOf('@');
  if (at < 1 || at === value.length - 1) return '';
  const local = value.slice(0, at);
  const domain = value.slice(at + 1);
  if (!local || !domain || domain.includes('@')) return '';
  const start = local[0];
  const end = local.length > 1 ? local[local.length - 1] : '';
  return `${start}***${end}@${domain}`;
}
function identityChanged(row, { paid = false } = {}) {
  const hint = maskEmailHint(row?.identity_email);
  const message = hint
    ? `I dati non coincidono con il pagamento già registrato. Per riprendere usa l’email ${hint} inserita al pagamento, che può essere diversa da quella della prenotazione. Non pagare di nuovo.`
    : 'I dati non coincidono con il tentativo precedente. Per riprendere usa l’email inserita al pagamento, che può essere diversa da quella di Booking, oppure contatta l’assistenza. Non pagare di nuovo.';
  return Object.assign(failure('PAYMENT_IDENTITY_CHANGED', message), {
    email_hint: hint || undefined,
    tax_already_paid: paid === true || row?.state === 'paid',
  });
}
function emailMatches(row,payload) { return text(row.identity_email).toLowerCase()===text(payload.email).toLowerCase(); }
function assertBookingBinding(row,{booking,payload,amount,currency}) {
  if(text(row.booking_id)!==text(booking.beds24_booking_id)||text(row.apartment_id)!==text(booking.apartment_id)||text(row.check_in)!==text(payload.data_checkin)||text(row.check_out)!==text(payload.data_checkout)) throw identityChanged();
  if(amount!==undefined&&(row.amount_cents!==Math.round(Number(amount)*100)||text(row.currency)!==text(currency).toUpperCase()))throw failure('PAYMENT_AMOUNT_CHANGED','L’importo della prenotazione è cambiato dopo l’apertura del pagamento. Contatta l’assistenza senza pagare nuovamente.');
}
function assertBinding(row,context) { assertBookingBinding(row,context);if(!emailMatches(row,context.payload))throw identityChanged(); }
function assertLedgerSessionIdentity(row,session) {
  const meta=session?.metadata||{};
  if(text(session?.id)!==text(row.stripe_session_id)||text(meta.beds24_booking_id)!==text(row.booking_id)||text(meta.apartment_ref)!==text(row.request_json?.metadata?.apartment_ref)||text(meta.checkin)!==text(row.check_in)||text(meta.checkout)!==text(row.check_out)||text(meta.guest_email).toLowerCase()!==text(row.identity_email).toLowerCase())throw failure('PAYMENT_SESSION_MISMATCH','Pagamento non associato alla prenotazione. Contatta l’assistenza senza pagare nuovamente.');
}
function evaluateLedgerSession(row,session) {
  assertLedgerSessionIdentity(row,session);
  return evaluateStripeCheckoutSession({session,expectedAmount:row.amount_cents/100,expectedCurrency:row.currency,expectedApartmentRef:row.request_json?.metadata?.apartment_ref,expectedChannelHint:'booking',expectedCheckin:row.check_in,expectedCheckout:row.check_out,expectedEmail:row.identity_email,requireChargeDetails:true});
}
function assertSafeUnpaidSession(row,session,{mustBeExpired=false}={}) {
  assertLedgerSessionIdentity(row,session);
  const meta=session.metadata||{},intent=session.payment_intent;
  const intentSafe=intent===null || (intent&&typeof intent==='object'&&intent.status==='canceled'
    && intent.amount_received===0 && intent.amount_capturable===0
    && (!intent.latest_charge || (typeof intent.latest_charge==='object'&&intent.latest_charge.status==='failed'&&intent.latest_charge.paid===false)));
  if(row.state==='paid'||session.livemode!==true||session.payment_status!=='unpaid'
    || !(mustBeExpired?['expired']:['open','expired']).includes(session.status)
    || !intentSafe || session.after_expiration?.recovery?.enabled===true
    || !Number.isInteger(row.amount_cents)||row.amount_cents<=0||session.amount_total!==row.amount_cents
    || text(session.currency).toUpperCase()!==row.currency
    || meta.kind!==STRIPE_METADATA_KIND||meta.channel_hint!=='booking'
    || Math.round(Number(meta.tourist_tax_amount)*100)!==row.amount_cents
    || text(meta.tourist_tax_currency).toUpperCase()!==row.currency) throw identityChanged();
}
function correctionHistory(row) {
  const history=row.request_json?.superseded_checkouts??[];
  if(!Array.isArray(history)||history.length>=MAX_AUTOMATIC_EMAIL_CORRECTIONS)throw identityChanged();
  return history;
}
async function correctUnpaidCheckoutEmail({supabase,row,booking,payload,amount,currency,request,secretKey,nowMs,retrieveSession,expireSession}) {
  assertBookingBinding(row,{booking,payload,amount,currency});
  const history=correctionHistory(row);
  if(!row.stripe_session_id||!Number.isInteger(row.generation)||row.generation<0
    || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(text(payload.email)))throw identityChanged();
  // The new request is assembled by the authoritative checkout endpoint. Do
  // not expire anything if its replacement metadata does not match the stay.
  const updatedIdentity={...row,identity_email:text(payload.email).toLowerCase()};
  assertLedgerSessionIdentity(updatedIdentity,{id:row.stripe_session_id,metadata:request?.metadata});
  if(text(request?.customerEmail).toLowerCase()!==updatedIdentity.identity_email
    || request.amount!==amount||request.currency!==currency
    || request.metadata.apartment_ref!==row.request_json.metadata.apartment_ref)throw identityChanged();
  let session=await retrieveSession({secretKey,sessionId:row.stripe_session_id,expandPaymentIntent:true});
  assertSafeUnpaidSession(row,session);
  assertSafeUnpaidSession(updatedIdentity,{...session,metadata:request.metadata});
  if(session.status==='open') {
    let expirationFailed=false;
    try {await expireSession({secretKey,sessionId:row.stripe_session_id,idempotencyKey:`checkin-tax-expire-${bookingKey(row.booking_id)}-${row.generation}`});}
    catch {expirationFailed=true;}
    // Even after success, fetch new state to cover payment racing expiration.
    // An uncertain expiration stays on HOLD in this request. A later retry can
    // proceed only if a new read independently proves expired and unpaid.
    session=await retrieveSession({secretKey,sessionId:row.stripe_session_id,expandPaymentIntent:true});
    assertSafeUnpaidSession(row,session,{mustBeExpired:true});
    if(expirationFailed)throw identityChanged();
  }
  assertSafeUnpaidSession(row,session,{mustBeExpired:true});
  const {superseded_checkouts:_,...previousRequest}=row.request_json;
  const generation=row.generation+1;
  const nextRequest={...request,superseded_checkouts:[...history,{session_id:row.stripe_session_id,
    generation:row.generation,identity_email:row.identity_email,amount_cents:row.amount_cents,currency:row.currency,
    request_json:previousRequest,verified_at:new Date(nowMs).toISOString(),session_status:'expired',payment_status:'unpaid'}]};
  const result=await supabase.from(TABLE).update({identity_email:updatedIdentity.identity_email,request_json:nextRequest,
    generation,idempotency_key:idempotencyKey(row.booking_id,generation),stripe_session_id:null,state:'creating',
    creation_started_at:new Date(nowMs).toISOString(),updated_at:new Date(nowMs).toISOString()})
    .eq('booking_id',row.booking_id).eq('generation',row.generation).eq('stripe_session_id',row.stripe_session_id)
    .eq('identity_email',row.identity_email).eq('apartment_id',row.apartment_id).eq('check_in',row.check_in).eq('check_out',row.check_out)
    .eq('amount_cents',row.amount_cents).eq('currency',row.currency).eq('state',row.state).select('*').maybeSingle();
  // Never create on a lost/uncertain CAS, including a timed-out update that
  // may commit later. The winning caller (or a later retry) owns the claim.
  if(result.error||!result.data)throw failure('PAYMENT_IDENTITY_CHANGED','Il pagamento è in aggiornamento. Riprova tra poco, senza pagare di nuovo.');
  assertBinding(result.data,{booking,payload,amount,currency});
  return result.data;
}
async function storeSession(supabase,row,session) {
  const state=session.status==='complete'&&session.payment_status==='paid'?'paid':session.status==='expired'?'expired':'open';
  const {data,error}=await supabase.from(TABLE).update({stripe_session_id:session.id,state,updated_at:new Date().toISOString()}).eq('booking_id',row.booking_id).eq('generation',row.generation).is('stripe_session_id',null).select('*').maybeSingle();
  if(error)throw unavailable();
  const stored=data||await readLedger(supabase,row.booking_id);
  if(!stored||text(stored.stripe_session_id)!==text(session.id))throw unavailable();return stored;
}
// Stripe remains the source of truth. Persist this projection only after full
// payment verification, and never overwrite a newer checkout generation.
async function recordVerifiedPaidSession(supabase,row,session,verification) {
  if(!verification?.matched || row.state==='paid')return;
  try {
    const result=await supabase.from(TABLE).update({state:'paid',updated_at:new Date().toISOString()})
      .eq('booking_id',row.booking_id).eq('generation',row.generation)
      .eq('stripe_session_id',session.id).eq('state',row.state)
      .eq('identity_email',row.identity_email).eq('apartment_id',row.apartment_id)
      .eq('check_in',row.check_in).eq('check_out',row.check_out)
      .eq('amount_cents',row.amount_cents).eq('currency',row.currency).select('*').maybeSingle();
    if(result.error||!result.data)console.warn(JSON.stringify({event:'checkin_payment_projection',code:result.error?'PAID_STATE_NOT_PERSISTED':'LEDGER_REALIGN_CONFLICT'}));
  } catch {
    // A reporting failure must not make a freshly verified guest pay again.
    console.warn(JSON.stringify({event:'checkin_payment_projection',code:'PAID_STATE_NOT_PERSISTED'}));
  }
}
// Called by public verification and final submission as well as checkout recovery.
// Resolve only Stripe's server metadata; browser-supplied booking IDs cannot
// select a ledger row. Older payments without a durable claim remain supported.
async function syncVerifiedTouristTaxSession(supabase,session,verification) {
  if(!verification?.matched)return;
  const bookingId=text(session?.metadata?.beds24_booking_id);
  if(!/^\d+$/.test(bookingId))return;
  const row=await readLedger(supabase,bookingId);
  if(!row)return;
  const checked=evaluateLedgerSession(row,session);
  if(!checked.matched)throw failure('PAYMENT_REQUIRES_REVIEW','Pagamento da verificare. Non pagare nuovamente.');
  await recordVerifiedPaidSession(supabase,row,session,checked);
  const stored=await readLedger(supabase,bookingId);
  if(!stored||stored.state!=='paid'||stored.generation!==row.generation||stored.stripe_session_id!==session.id)throw unavailable();
}
async function verifiedResultForSession(supabase,row,session) {
  const result=resultForSession(row,session);
  if(result.alreadyPaid)await recordVerifiedPaidSession(supabase,row,session,result.verification);
  return result;
}
function resultForSession(row,session) {
  assertLedgerSessionIdentity(row,session);
  if(session.status==='complete'||session.payment_status==='paid') {
    const verification=evaluateLedgerSession(row,session);
    if(!verification.matched)throw failure('PAYMENT_REQUIRES_REVIEW','Il pagamento richiede una verifica. Contatta l’assistenza senza pagare nuovamente.');
    return {session,alreadyPaid:true,resumeFlow:row.resume_flow,url:text(row.request_json.successUrl).replace('{CHECKOUT_SESSION_ID}',session.id),verification};
  }
  if(session.status!=='open'||session.payment_status==='paid'||!session.url)throw failure('PAYMENT_REQUIRES_REVIEW','Stato del pagamento da verificare. Non effettuare un secondo pagamento.');
  return {session,alreadyPaid:false,resumeFlow:row.resume_flow,url:session.url};
}
async function createOrReuseTouristTaxCheckout({supabase,booking,payload,amount,currency,request,secretKey,nowMs=Date.now(),createSession=createStripeCheckoutSession,retrieveSession=retrieveStripeCheckoutSession,expireSession=expireStripeCheckoutSession}) {
  const bookingId=text(booking?.beds24_booking_id);
  if(!/^\d+$/.test(bookingId))throw unavailable();
  let row=await readLedger(supabase,bookingId);
  if(!row) {
    const candidate={booking_id:bookingId,apartment_id:booking.apartment_id,check_in:payload.data_checkin,check_out:payload.data_checkout,identity_email:text(payload.email).toLowerCase(),amount_cents:Math.round(amount*100),currency,generation:0,idempotency_key:idempotencyKey(bookingId,0),resume_flow:resumeFlowForBooking(bookingId),request_json:request,stripe_session_id:null,state:'creating',creation_started_at:new Date(nowMs).toISOString()};
    const inserted=await supabase.from(TABLE).insert(candidate).select('*').maybeSingle();
    if(inserted.error) {
      // A timed-out INSERT may have committed. Read the unique claim before any Stripe call.
      row=await readLedger(supabase,bookingId);if(!row)throw unavailable();
    } else row=inserted.data;
    if(!row)throw unavailable();
  }
  assertBookingBinding(row,{booking,payload,amount,currency});
  if(!emailMatches(row,payload)) row=await correctUnpaidCheckoutEmail({supabase,row,booking,payload,amount,currency,request,secretKey,nowMs,retrieveSession,expireSession});
  assertBinding(row,{booking,payload,amount,currency});
  for(let attempt=0;attempt<3;attempt++) {
    if(row.stripe_session_id) {
      const session=await retrieveSession({secretKey,sessionId:row.stripe_session_id,expandPaymentIntent:true});
      assertLedgerSessionIdentity(row,session);
      // An open or paid session always wins over another create request.
      if(session.status!=='expired')return verifiedResultForSession(supabase,row,session);
      if(session.payment_status==='paid')return verifiedResultForSession(supabase,row,session);
      assertSafeUnpaidSession(row,session,{mustBeExpired:true});
      const generation=row.generation+1;
      const next=await supabase.from(TABLE).update({generation,idempotency_key:idempotencyKey(bookingId,generation),stripe_session_id:null,state:'creating',creation_started_at:new Date(nowMs).toISOString(),updated_at:new Date(nowMs).toISOString()}).eq('booking_id',bookingId).eq('generation',row.generation).eq('stripe_session_id',row.stripe_session_id).select('*').maybeSingle();
      if(next.error)throw unavailable();
      row=next.data||await readLedger(supabase,bookingId);if(!row)throw unavailable();
      assertBinding(row,{booking,payload,amount,currency});
      continue;
    }
    // Stripe may discard idempotency keys after 24 hours. Keep an unresolved
    // durable claim blocked rather than risk charging a session whose ID was lost.
    const age=nowMs-Date.parse(row.creation_started_at);
    if(!Number.isFinite(age)||age<0||age>23*60*60*1000)throw failure('PAYMENT_OUTCOME_UNKNOWN','Un precedente tentativo di pagamento deve essere verificato dall’assistenza. Non pagare nuovamente.');
    const session=await createSession({...row.request_json,secretKey,idempotencyKey:row.idempotency_key});
    row=await storeSession(supabase,row,session);
    // An idempotent POST can replay an old OPEN response after payment or
    // expiration. Only a fresh GET establishes the state returned to the guest.
    const checked=await retrieveSession({secretKey,sessionId:session.id,expandPaymentIntent:true});
    return verifiedResultForSession(supabase,row,checked);
  }
  throw unavailable();
}
async function findPaidTouristTaxCheckout({supabase,booking,payload,secretKey,retrieveSession=retrieveStripeCheckoutSession}) {
  const row=await readLedger(supabase,booking?.beds24_booking_id);if(!row)return null;
  assertBookingBinding(row,{booking,payload,amount:payload.tourist_tax_payment?.amount,currency:payload.tourist_tax_payment?.currency||'EUR'});
  if(!emailMatches(row,payload)) {
    // Booking id, apartment and stay dates are present on the public check-in
    // link, so a mismatched email must not unlock documents. Return a masked
    // hint only after the ledger row is bound to this stay.
    if(row.state==='paid') throw identityChanged(row,{paid:true});
    correctionHistory(row);
    if(!row.stripe_session_id||!Number.isFinite(payload.tourist_tax_payment?.amount))throw identityChanged(row);
    const session=await retrieveSession({secretKey,sessionId:row.stripe_session_id,expandPaymentIntent:true});
    if(session?.status==='complete'||session?.payment_status==='paid') throw identityChanged(row,{paid:true});
    assertSafeUnpaidSession(row,session);
    // This preflight deliberately does not expire, update, or authorize.
    return null;
  }
  if(!row.stripe_session_id)return null;
  const session=await retrieveSession({secretKey,sessionId:row.stripe_session_id,expandPaymentIntent:true});
  if(session.status!=='complete'||session.payment_status!=='paid')return null;
  const verification=evaluateLedgerSession(row,session);
  if(!verification.matched)throw failure('PAYMENT_REQUIRES_REVIEW','Il pagamento richiede una verifica. Contatta l’assistenza senza pagare nuovamente.');
  await recordVerifiedPaidSession(supabase,row,session,verification);
  return {sessionId:session.id,bookingId:row.booking_id,amount:row.amount_cents/100,currency:row.currency,apartmentRef:row.request_json.metadata.apartment_ref,email:row.identity_email,verification};
}
module.exports={createOrReuseTouristTaxCheckout,findPaidTouristTaxCheckout,maskEmailHint,resumeFlowForBooking,syncVerifiedTouristTaxSession};
