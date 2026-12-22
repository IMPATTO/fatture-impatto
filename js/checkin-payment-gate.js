/* Server-authorized sequence: tourist tax, identity documents, personal portal. */
(function installCheckinPaymentGate(){
  'use strict';
  var gate={token:'',expires:0,scope:'',payment:null,quote:null,busy:null,generation:0,error:'',taxOutstanding:false,complete:false};
  var fields=['nome','cognome','email','telefono','checkin','checkout','numeroPersone','touristTaxAmount','touristTaxConfirm'];
  var originalPayload=buildPayload;
  var originalRequired=isBookingTouristTaxRequired;
  var originalFiles=handleGuestFiles;
  var originalOcr=fetchGuestOcrResponse;
  var originalUpload=ensureDirectCheckinDocumentsUploaded;
  var originalSubmit=submitForm;
  var originalReview=goToStep2;
  var originalLock=updateSubmitButtonLockState;
  var originalSuccess=showSuccessfulCheckinSubmission;
  var originalLanguage=setLang;
  var originalClearReturn=clearTouristTaxStripeReturnParams;
  var originalRemoveFile=removeGuestFile;
  var originalStripe=startTouristTaxStripeCheckout;
  var expiryTimer=null;
  var saveTimer=null;
  var copy={
    it:{steps:['Tassa','Documenti','Portale'],contact:'Dati della prenotazione',title:'Prima la tassa, poi i documenti',locked:'Conferma i dati della prenotazione e verifica la tassa di soggiorno. Se hai già pagato, usa la stessa email del pagamento e premi il pulsante di verifica qui sotto per riprendere il check-in.',ready:'Tassa verificata. Invia i dati e i documenti disponibili per aprire le istruzioni. Puoi continuare anche se alcuni dettagli sono da correggere.',action:'Verifica tassa e continua ai documenti',busy:'Verifico il pagamento…',changed:'Hai modificato i dati della prenotazione o del pagamento. Verifica nuovamente prima di proseguire; gli allegati restano selezionati.',missing:'Prima di proseguire inserisci nome, cognome, email, telefono, date del soggiorno e numero di ospiti.',failed:'Non è stato possibile verificare il pagamento. Riprova: i documenti restano bloccati.',pending:'Il check-in non è ancora completo. I dati restano disponibili: riprova senza pagare di nuovo.',taxTitle:'TASSA DI SOGGIORNO',taxIntro:'Paga con carta la tassa dovuta per questo soggiorno prima di caricare i documenti. Se la piattaforma l’ha già riscossa, confermeremo la prenotazione senza chiedere un altro pagamento.',amount:'Importo tassa di soggiorno',amountNote:'L’importo compare da solo dopo aver compilato i dati e premuto “Verifica tassa e continua ai documenti”.',cardRequired:'Per la tassa di soggiorno è richiesto il pagamento con carta. Le ricevute di bonifico non sbloccano i documenti.',confirm:'Confermo di aver controllato l’importo della tassa di soggiorno.'},
    en:{steps:['Tourist tax','Documents','Portal'],contact:'Booking details',title:'Tourist tax first, then documents',locked:'Confirm your booking details and verify the tourist tax. If you already paid, use the same email address you used to pay and select the verification button below to resume check-in.',ready:'Tourist tax verified. Submit the details and documents you have to open the instructions. You can continue even if some details need correcting.',action:'Verify tax and continue to documents',busy:'Verifying payment…',changed:'Booking or payment details changed. Verify them again before continuing; your selected files are retained.',missing:'Enter first name, surname, email, phone, stay dates and guest count before continuing.',failed:'Payment could not be verified. Try again; identity documents remain locked.',pending:'Check-in is not complete yet. Your details are retained: try again without paying again.',taxTitle:'TOURIST TAX',taxIntro:'Pay tourist tax by card before uploading identity documents. If the booking platform already collected it, we will confirm the booking without asking you to pay again.',amount:'Tourist tax amount',amountNote:'The amount appears automatically after you fill in your details and tap “Verify tax and continue to documents”.',cardRequired:'Tourist tax must be paid by card. Bank transfer receipts do not unlock identity documents.',confirm:'I confirm that I checked the tourist tax amount.'}
  };
  function text(){
    var words=copy[lang]||copy.en;
    if(typeof getResidenceCheckinContact==='function'&&getResidenceCheckinContact())return Object.assign({},words,{steps:[words.steps[0],words.steps[1],lang==='it'?'Contatta Serena':'Contact Serena'],ready:lang==='it'?'Tassa verificata. Invia i dati e i documenti disponibili. Poi contatta Serena su WhatsApp per concordare l’arrivo e il check-in.':'Tourist tax verified. Submit the details and documents you have. Then contact Serena on WhatsApp to arrange your arrival and check-in.'});
    return words;
  }
  function val(id){var el=document.getElementById(id);return el?String(el.value||'').trim():'';}
  function scope(){return JSON.stringify({apt:getResolvedApartmentRef(),nome:val('nome').toLowerCase(),cognome:val('cognome').toLowerCase(),email:val('email').toLowerCase(),telefono:val('telefono'),checkin:val('checkin'),checkout:val('checkout'),people:getNumeroPersone(),amount:val('touristTaxAmount'),confirmed:!!document.getElementById('touristTaxConfirm')?.checked,method:getTouristTaxPaymentMethod(),proofs:getTouristTaxProofEntries().map(function(row){return [row.name,row.size,row.file&&row.file.size,row.file&&row.file.lastModified];})});}
  function authorized(){return !!gate.token&&gate.expires>Date.now()+1000&&gate.scope===scope();}
  function gateError(message){var error=new Error(message||text().locked);error.code='DOCUMENT_PAYMENT_AUTHORIZATION_REQUIRED';error.fieldId='documentAuthorizationCard';return error;}
  function invalidate(message){gate.token='';gate.expires=0;gate.scope='';gate.payment=null;gate.complete=false;gate.taxOutstanding=false;gate.generation++;gate.error=message||'';if(expiryTimer)clearTimeout(expiryTimer);render();}
  function ensureUi(){
    if(document.getElementById('documentAuthorizationCard'))return;
    var tax=document.getElementById('touristTaxCard');if(!tax)return;
    var contact=document.createElement('section');contact.className='card';contact.id='checkinBookingContact';
    contact.innerHTML='<div class="card-header"><span class="card-title" id="checkinBookingContactTitle"></span></div><div class="card-body" id="checkinBookingContactBody"></div>';
    tax.parentNode.insertBefore(contact,tax);
    var banner=document.createElement('section');banner.id='checkinPaymentSuccess';banner.hidden=true;
    banner.setAttribute('role','status');banner.setAttribute('aria-live','polite');
    banner.style.cssText='background:#e9f8ef;border:2px solid #238650;border-radius:16px;padding:22px;margin:0 0 22px;color:#155d36;';
    banner.innerHTML='<strong id="checkinPaymentSuccessTitle" style="display:block;font-size:22px;line-height:1.3"></strong><p id="checkinPaymentSuccessNext" style="font-size:17px;line-height:1.5;margin:12px 0"></p><button type="button" class="btn-primary" id="checkinPaymentDocumentsBtn"></button>';
    contact.insertAdjacentElement('beforebegin',banner);
    banner.querySelector('button').addEventListener('click',function(){
      if(!authorized())return;
      var input=document.getElementById('mainFileInput');
      var target=input?.closest('.card')||input;
      if(target)target.scrollIntoView({behavior:'smooth',block:'start'});
      if(input)input.focus({preventScroll:true});
    });
    var nameRow=document.getElementById('nome')?.closest('.field-row');if(nameRow)contact.querySelector('.card-body').appendChild(nameRow);
    ['email','telefono'].forEach(function(id){var field=document.getElementById(id)?.closest('.field');if(field)contact.querySelector('.card-body').appendChild(field);});
    var stay=document.getElementById('checkin')?.closest('.card');if(stay)tax.parentNode.insertBefore(stay,tax);
    var card=document.createElement('section');card.id='documentAuthorizationCard';card.className='card';card.setAttribute('aria-live','polite');
    card.innerHTML='<div class="card-header"><span class="card-title" id="documentAuthorizationTitle"></span></div><div class="card-body"><p id="documentAuthorizationStatus"></p><button class="btn-primary" type="button" id="authorizeDocumentsBtn"></button></div>';
    tax.insertAdjacentElement('afterend',card);
    card.querySelector('button').addEventListener('click',function(){authorizeCheckinDocuments().catch(function(){});});
    var steps=document.querySelector('.steps');if(steps)steps.innerHTML='<div class="step" id="s1"><div class="step-num">1</div><span class="step-label" id="checkinTaxStep"></span></div><div class="step-line"></div><div class="step" id="s2"><div class="step-num">2</div><span class="step-label" id="checkinDocumentsStep"></span></div><div class="step-line"></div><div class="step" id="s3"><div class="step-num">3</div><span class="step-label" id="checkinPortalStep"></span></div>';
  }
  function render(){
    ensureUi();var words=text();if(gate.token&&!authorized()){invalidate(words.changed);return;}var ready=authorized();
    var focusWasInDocuments=!!document.activeElement?.closest('[data-document-stage]');
    document.body.classList.toggle('checkin-documents-authorized',ready);
    if(!ready&&document.getElementById('panel2')?.classList.contains('active'))goToStep(1);
    ['checkinTaxStep','checkinDocumentsStep','checkinPortalStep'].forEach(function(id,index){var el=document.getElementById(id);if(el)el.textContent=words.steps[index];var step=document.getElementById('s'+(index+1));if(step)step.classList.toggle('active',gate.complete?index===2:ready?index===1:index===0);});
    var title=document.getElementById('checkinBookingContactTitle');if(title)title.textContent=words.contact;
    var banner=document.getElementById('checkinPaymentSuccess');
    if(banner){
      banner.hidden=!ready||gate.complete;
      var platform=gate.quote?.taxCollectedByPlatform===true;
      var zero=gate.quote?.explicitZero===true||(!platform&&Number(gate.quote?.amount)===0);
      var paidTitle=lang==='it'?'✓ PAGATO — Tassa di soggiorno':'✓ PAID — Tourist tax';
      if(platform)paidTitle=lang==='it'?'✓ Tassa già riscossa dalla piattaforma':'✓ Tourist tax collected by your booking platform';
      else if(zero)paidTitle=lang==='it'?'✓ Nessuna tassa da pagare':'✓ No tourist tax due';
      else if(gate.quote&&Number(gate.quote.amount)>0)paidTitle+=' · '+Number(gate.quote.amount).toLocaleString(lang==='it'?'it-IT':'en-GB',{style:'currency',currency:gate.quote.currency||'EUR'});
      document.getElementById('checkinPaymentSuccessTitle').textContent=paidTitle;
      document.getElementById('checkinPaymentSuccessNext').textContent=lang==='it'?'Ora continua e inserisci i documenti di tutti gli ospiti. Il check-in non è ancora completo. Non devi pagare di nuovo.':'Now continue and upload the identity documents for every guest. Your check-in is not complete yet. You do not need to pay again.';
      document.getElementById('checkinPaymentDocumentsBtn').textContent=lang==='it'?'Continua: inserisci i documenti':'Continue: upload documents';
    }
    var heading=document.getElementById('documentAuthorizationTitle');if(heading)heading.textContent=ready?(lang==='it'?'Ora inserisci i documenti di tutti gli ospiti':'Now upload documents for every guest'):words.title;
    var status=document.getElementById('documentAuthorizationStatus');if(status)status.textContent=gate.error||(ready?words.ready:words.locked);
    var button=document.getElementById('authorizeDocumentsBtn');if(button){button.disabled=!!gate.busy;button.textContent=gate.busy?words.busy:words.action;button.style.display=ready?'none':'';}
    document.querySelectorAll('input[type="file"]').forEach(function(input){if(input.id!=='touristTaxProofInput'){input.disabled=!ready;input.setAttribute('aria-disabled',String(!ready));}});
    document.querySelectorAll('button[data-t="continua"]').forEach(function(button){button.disabled=!ready;});
    var submit=document.getElementById('submitBtn');if(submit&&!ready)submit.disabled=true;
    if(!ready&&focusWasInDocuments)document.getElementById('authorizeDocumentsBtn')?.focus();
    var tax=document.getElementById('touristTaxCard');if(tax)tax.style.display=gate.taxOutstanding?'':'none';
    var amount=document.getElementById('touristTaxAmount');if(amount){amount.readOnly=true;amount.setAttribute('aria-readonly','true');}
  }
  function validateBooking(){
    var required=['nome','cognome','email','telefono','checkin','checkout'];
    var missing=required.find(function(id){return !val(id);});
    if(!missing&&!isValidEmail(val('email')))missing='email';

    if(!missing&&val('checkout')<=val('checkin'))missing='checkout';
    if(!missing&&(!Number.isInteger(Number(val('numeroPersone')))||Number(val('numeroPersone'))<1))missing='numeroPersone';
    if(missing){setFieldError(missing,text().missing);focusField(missing);throw gateError(text().missing);}
  }
  function request(input,init){
    return typeof fetchPublicCheckinRequest==='function'?fetchPublicCheckinRequest(input,init):fetchWithPublicTimeout(input,init,30000,text().failed,'document_authorization_timeout');
  }
  function applyQuote(data){
    var quote=data&&data.tax_quote;
    if(!quote||!Number.isFinite(Number(quote.amount))||Number(quote.amount)<0)return;
    gate.quote=quote;
    var input=document.getElementById('touristTaxAmount');if(input){input.value=formatTouristTaxAmountInputValue(Number(quote.amount));markFilled(input);}
    var note=document.querySelector('[data-t="touristTaxAmountNote"]');if(note)note.textContent=lang==='it'?'Importo verificato per la tua prenotazione.':'Amount verified for your booking.';
  }
  function saveResumeDraft(){
    if(!window.saveCheckinFlowDraft)return;
    var url=new URL(window.location.href);
    if(!url.searchParams.has('token')&&!url.searchParams.has('portale_token')&&!url.searchParams.has('checkin_flow')){
      url.searchParams.set('checkin_flow',crypto.randomUUID());
      window.history.replaceState({},document.title,url.pathname+url.search+url.hash);
    }
    window.checkinFlowDraftSaved=window.saveCheckinFlowDraft().catch(function(){return false;});
  }
  window.getCheckinDocumentRequestAuthorization=function(){if(!authorized())throw gateError();return {document_authorization_token:gate.token};};
  window.saveCheckinCheckoutResumeDraft=async function(data){
    var flow=String(data&&data.resume_flow||'');
    if(!/^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/.test(flow)||!window.saveCheckinFlowDraft)throw gateError(text().failed);
    var previous=new URL(window.location.href),next=new URL(previous);
    next.searchParams.set('checkin_flow',flow);
    window.history.replaceState({},document.title,next.pathname+next.search+next.hash);
    try{await window.saveCheckinFlowDraft();}
    catch(error){window.history.replaceState({},document.title,previous.pathname+previous.search+previous.hash);throw gateError(lang==='it'?'Non è stato possibile conservare i dati. Riprova senza chiudere la pagina.':'Unable to save your details. Keep this page open and try again.');}
  };
  window.authorizeCheckinDocuments=async function(options){
    if(gate.busy)return gate.busy;
    if(gate.token&&!authorized())invalidate(text().changed);
    try{validateBooking();}catch(error){gate.error=error.message;render();if(!options?.quiet)showTopAlert(error.message);throw error;}
    var startScope=scope(),generation=gate.generation;
    gate.error='';
    var requestId=crypto.randomUUID();
    gate.busy=(async function(){
      var payload=originalPayload();
      if(!payload.tourist_tax_payment&&gate.payment)payload.tourist_tax_payment=gate.payment;
      // Stored payment verification is never treated as authorization: the server
      // resolves the booking and validates Stripe or the original receipt again.
      payload.source_channel_hint=bookingSourceHint||'';
      var response=await request('/.netlify/functions/authorize-public-checkin-documents',{method:'POST',headers:{'Content-Type':'application/json','X-Checkin-Request-Id':requestId},body:JSON.stringify(payload)});
      var data=await response.json().catch(function(){return {};});
      if(generation!==gate.generation||startScope!==scope())throw gateError(text().changed);
      applyQuote(data);
      if(!response.ok||data.ok!==true||!data.document_authorization_token||!Number.isFinite(Date.parse(data.expires_at))){
        var paidOrReview=response.status===409||data.requirements?.tourist_tax_required===false
          ||data.code==='PAYMENT_IDENTITY_CHANGED'||data.code==='PREVIOUS_PAYMENT_REVIEW_REQUIRED';
        if(paidOrReview)gate.taxOutstanding=false;
        else if(data.requirements?.tourist_tax_required===true||response.status===402)gate.taxOutstanding=true;
        var first=Array.isArray(data.fields)?data.fields.find(function(field){return field&&field.field&&field.message;}):null;
        if(first)setFieldError(mapServerFieldId(first.field),first.message);
        var message=first?.message||data.error||data.message||text().failed;
        if(data.email_hint&&String(message).indexOf(data.email_hint)<0){
          message+=' '+(lang==='it'?'Email del pagamento: ':'Payment email: ')+data.email_hint+'.';
        }
        throw gateError(message);
      }
      if(Date.parse(data.expires_at)<=Date.now()+1000)throw gateError(text().failed);
      gate.token=data.document_authorization_token;gate.expires=Date.parse(data.expires_at);gate.scope=scope();
      gate.payment=payload.tourist_tax_payment?Object.assign({},payload.tourist_tax_payment):null;gate.taxOutstanding=false;
      if(gate.payment&&gate.quote)gate.payment.amount=Number(gate.quote.amount);
      if(window.invalidateCheckinUploadAuthorization)window.invalidateCheckinUploadAuthorization();
      if(data.meta?.source_channel_hint)bookingSourceHint=normalizePublicSourceChannel(data.meta.source_channel_hint);
      if(expiryTimer)clearTimeout(expiryTimer);
      expiryTimer=setTimeout(function(){invalidate(text().changed);},Math.max(1,gate.expires-Date.now()-1000));
      saveResumeDraft();
      clearTopAlert();return data;
    })().catch(function(error){gate.token='';gate.expires=0;gate.error=(error.message||text().failed)+(lang==='it'?' Riferimento assistenza: ':' Support reference: ')+requestId;if(!options?.quiet)showTopAlert(gate.error);throw error;}).finally(function(){gate.busy=null;render();updateSubmitButtonLockState();});
    render();return gate.busy;
  };
  isBookingTouristTaxRequired=function(){return gate.taxOutstanding;};
  buildPayload=function(){var payload=originalPayload();if(authorized()){payload.document_authorization_token=gate.token;if(gate.payment)payload.tourist_tax_payment=gate.payment;}return payload;};
  handleGuestFiles=async function(index,files){if(!authorized()){var input=document.getElementById(Number(index)===0?'mainFileInput':'additionalGuest_'+(Number(index)-1)+'_file');if(input)input.value='';showTopAlert(text().locked);render();return;}try{return await originalFiles(index,files);}finally{saveResumeDraft();}};
  removeGuestFile=function(index,fileIndex){originalRemoveFile(index,fileIndex);saveResumeDraft();};
  fetchGuestOcrResponse=async function(images){var current=gate.token;getCheckinDocumentRequestAuthorization();var result=await originalOcr(images);if(!authorized()||gate.token!==current)throw gateError(text().changed);return result;};
  ensureDirectCheckinDocumentsUploaded=async function(payload){getCheckinDocumentRequestAuthorization();payload.document_authorization_token=gate.token;return originalUpload(payload);};
  updateSubmitButtonLockState=function(){originalLock();render();};
  goToStep2=async function(){if(!authorized()){showTopAlert(text().locked);render();return;}await originalReview();render();};
  submitForm=async function(){if(!authorized()){showTopAlert(text().locked);render();return;}await originalSubmit();render();};
  startTouristTaxStripeCheckout=async function(){
    if(!gate.quote){try{await authorizeCheckinDocuments();}catch(error){/* An unpaid response supplies the verified amount. */}}
    if(authorized()){render();return;}
    if(!gate.quote||!Number.isFinite(Number(gate.quote.amount))||Number(gate.quote.amount)<=0){showTopAlert(gate.error||text().failed);return;}
    return originalStripe();
  };
  showSuccessfulCheckinSubmission=function(data,emergency){
    if(data?.checkin_complete!==true||data.documents_required===true||!data.portal_url){
      var incomplete=Object.assign({},data||{},{checkin_complete:false});originalSuccess(incomplete,false);gate.complete=false;gate.error=text().pending;render();return;
    }
    gate.complete=true;originalSuccess(data,false);render();
  };
  // Retain the Stripe session on the return URL until final completion. Reload
  // restores only this scoped draft and verifies that session on the server again.
  clearTouristTaxStripeReturnParams=function(){
    var current=new URL(window.location.href);
    if(current.searchParams.get('stripe_session_id')){current.searchParams.delete('stripe_checkout');window.history.replaceState({},document.title,current.pathname+current.search+current.hash);return;}
    originalClearReturn();
  };
  handleTouristTaxProofFiles=function(){showTopAlert(text().cardRequired);};
  removeTouristTaxProofFile=function(){};
  setLang=function(value){originalLanguage(value);render();};
  document.addEventListener('input',changed,true);document.addEventListener('change',changed,true);
  function changed(event){
    if(['nome','cognome','email','telefono','checkin','checkout','numeroPersone'].indexOf(event.target?.id)>=0){gate.quote=null;var amount=document.getElementById('touristTaxAmount');if(amount)amount.value='';}
    if(fields.indexOf(event.target?.id)>=0||event.target?.name==='touristTaxMethod'){if(gate.token||gate.busy)invalidate(text().changed);else render();}
    if(new URLSearchParams(location.search).has('checkin_flow')||new URLSearchParams(location.search).get('resume')==='1'){
      if(saveTimer)clearTimeout(saveTimer);saveTimer=setTimeout(saveResumeDraft,250);
    }
  }
  var observer=new MutationObserver(function(mutations){if(mutations.some(function(mutation){return Array.from(mutation.addedNodes).some(function(node){return node.nodeType===1&&(node.matches?.('input[type="file"]')||node.querySelector?.('input[type="file"]'));});}))render();});
  observer.observe(document.getElementById('panel1'),{childList:true,subtree:true});
  ['it','en'].forEach(function(code){var w=copy[code];Object.assign(T[code],{touristTaxTitle:w.taxTitle,touristTaxIntro:w.taxIntro,touristTaxAmountLabel:w.amount,touristTaxAmountNote:w.amountNote,touristTaxConfirmLabel:w.confirm,touristTaxStripeIntro:code==='it'?'Paga online con carta tramite Stripe. Dopo il pagamento torni qui e continui con i documenti.':'Pay online by card through Stripe. Return here after payment to continue with identity documents.'});});
  var amountNotes={de:'Der Betrag erscheint automatisch, nachdem Sie Ihre Daten ausgefüllt und auf “Verify tax and continue to documents” getippt haben.',fr:'Le montant apparaît automatiquement après avoir renseigné vos données et appuyé sur « Verify tax and continue to documents ».',es:'El importe aparece solo después de completar tus datos y pulsar “Verify tax and continue to documents”.',ru:'Сумма появится автоматически после заполнения данных и нажатия « Verify tax and continue to documents ».'};
  Object.keys(amountNotes).forEach(function(code){if(T[code])T[code].touristTaxAmountNote=amountNotes[code];});
  setLang(lang);
  loadTouristTaxStripeAvailability().catch(function(){});
  Promise.resolve(window.checkinUploadDraftReady).then(function(){return window.existingGuestCompletionReady;}).then(async function(){
    var params=new URLSearchParams(location.search);
    if((params.get('token')||params.get('portale_token'))&&originalRequired()===false)gate.taxOutstanding=false;
    render();
    var canResumeQuietly=['nome','cognome','email','telefono','checkin','checkout'].every(function(id){return !!val(id);});
    if(params.has('stripe_session_id')||params.has('checkin_flow')||params.get('resume')==='1'||params.get('token')||params.get('portale_token')||(params.get('booking_id')&&canResumeQuietly)){try{await authorizeCheckinDocuments({quiet:true});}catch(error){/* The visible gate gives a retry action; no file operation is authorized. */}}
  });
  window.addEventListener('pageshow',function(){render();});
  document.addEventListener('visibilitychange',function(){if(!document.hidden)render();});
  render();
})();
