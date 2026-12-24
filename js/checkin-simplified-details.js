/* Save guest declarations without requiring OCR or official code resolution.
 * Tax payment remains authorized by the server and bound to this stay. */
(function installSimplifiedGuestDetails(){
  'use strict';
  var originalPayload=buildPayload;
  buildPayload=function(){
    var payload=originalPayload();
    payload.booking_id=new URLSearchParams(location.search).get('booking_id')||'';
    payload.document_upload_issue=false;
    return payload;
  };
  shouldUseDocumentEmergencyFlow=function(){return false;};
  isDocumentFlowReadyForSubmit=function(){return true;};
  validateClientData=function(){
    clearAllErrors();
    var errors=[];
    if(!getResolvedApartmentRef())errors.push({id:'submitBtn',msg:msg('invalidApartment')});
    if(!document.getElementById('privacyCheck').checked)errors.push({id:'privacyCheck',msg:t('errPrivacy')});
    // The database requires an Italian CF for Italian residence, including
    // company invoices. Do not infer residence from citizenship or birthplace.
    if(document.getElementById('paeseResidenza').value==='IT'){
      var cf=String(document.getElementById('cf').value||'').trim().toUpperCase();
      if(!/^[A-Z]{6}[0-9LMNPQRSTUV]{2}[ABCDEHLMPRST][0-9LMNPQRSTUV]{2}[A-Z][0-9LMNPQRSTUV]{3}[A-Z]$/.test(cf)){
        errors.push({id:'paeseResidenza',msg:lang==='it'
          ? 'Controlla il Paese di residenza: se risiedi all’estero seleziona il tuo Paese (ad esempio Cina). Se risiedi in Italia, inserisci il codice fiscale italiano. Non ripetere un pagamento già effettuato.'
          : 'Check your country of residence: if you live abroad, select your country (for example China). If you live in Italy, enter your Italian tax code. Do not repeat a payment already made.'});
      }
      ['indirizzo','citta','cap'].forEach(function(id){
        if(!String(document.getElementById(id).value||'').trim()){
          errors.push({id:id,msg:lang==='it'
            ? 'Completa l’indirizzo di residenza: via e numero civico, città e CAP. Non ripetere un pagamento già effettuato.'
            : 'Complete your home address: street and house number, city and postal code. Do not repeat a payment already made.'});
        }
      });
      var cap=String(document.getElementById('cap').value||'').trim();
      if(cap&&!/^\d{5}$/.test(cap))errors.push({id:'cap',msg:lang==='it'?'Inserisci un CAP italiano di 5 cifre.':'Enter a five-digit Italian postal code.'});
    }
    ['nome','cognome','email','telefono','checkin','checkout','numeroPersone'].forEach(function(id){
      if(!String(document.getElementById(id).value||'').trim())errors.push({id:id,msg:t('errRequired')});
    });
    if(document.getElementById('vuoiFattura').checked){
      ['ragioneSociale','piva','indirizzoAz'].forEach(function(id){
        if(!String(document.getElementById(id).value||'').trim())errors.push({id:id,msg:t('errRequired')});
      });
    }
    if(document.getElementById('email').value&&!isValidEmail(document.getElementById('email').value))errors.push({id:'email',msg:msg('invalidEmail')});
    if(!isCheckoutAfterCheckin(document.getElementById('checkin').value,document.getElementById('checkout').value))errors.push({id:'checkout',msg:msg('invalidCheckout')});
    var people=Number(document.getElementById('numeroPersone').value);
    if(!Number.isInteger(people)||people<1||people>1000)errors.push({id:'numeroPersone',msg:t('errRequired')});
    if(errors.length){errors.forEach(function(error){setFieldError(error.id,error.msg);});showTopAlert(errors[0].msg);focusField(errors[0].id);}
    return errors;
  };
  var originalLang=setLang;
  setLang=function(value){
    originalLang(value);
    var italian=lang==='it';
    var note=document.querySelector('[data-t="documentFlowNote"]');
    if(note)note.textContent=italian?'Invia i dati e i documenti che hai. Puoi continuare anche se alcuni dettagli sono da correggere. Le istruzioni si aprono dopo la verifica della tassa.':'Send the details and documents you have. You can continue even if some details need correcting. Access instructions open after the tourist tax is verified.';
    document.querySelectorAll('[data-document-stage] .req').forEach(function(el){el.style.display='none';});
    document.querySelectorAll('#indirizzoCard .req').forEach(function(el){el.style.display='';});
    var emergency=document.getElementById('documentEmergencyBtn');if(emergency)emergency.style.display='none';
  };
  var observer=new MutationObserver(function(){
    document.querySelectorAll('[data-document-stage] .req').forEach(function(el){el.style.display='none';});
    document.querySelectorAll('#indirizzoCard .req').forEach(function(el){el.style.display='';});
  });
  observer.observe(document.getElementById('panel1'),{childList:true,subtree:true});
  setLang(lang);
  updateSubmitButtonLockState();
})();
