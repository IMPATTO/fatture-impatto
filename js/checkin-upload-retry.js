/* Only upload preparation and idempotent chunks are retried. Never submit a check-in here. */
// Allow both bounded OCR providers to finish. Reading remains optional; originals stay attached.
if(!window.__CHECKIN_OCR_TIMEOUT_MS)OCR_REQUEST_TIMEOUT_MS=15000;
Object.keys(T).forEach(function(code){
  var copy={
    it:['Documento selezionato. Lettura dei dati in corso: puoi continuare a compilare.','Documento allegato. Compila a mano i dati che non sono stati letti.'],
    en:['Document selected. Reading its details: you can continue filling in the form.','Document attached. Enter any details that were not read manually.'],
    de:['Dokument ausgewählt. Daten werden gelesen; Sie können das Formular weiter ausfüllen.','Dokument angehängt. Ergänzen Sie nicht erkannte Daten manuell.'],
    fr:['Document sélectionné. Lecture des données : vous pouvez continuer le formulaire.','Document joint. Saisissez manuellement les données non reconnues.'],
    es:['Documento seleccionado. Leyendo los datos: puedes seguir rellenando el formulario.','Documento adjunto. Completa a mano los datos que no se han leído.'],
    ru:['Документ выбран. Читаем данные: вы можете продолжить заполнение формы.','Документ прикреплён. Заполните нераспознанные данные вручную.']
  }[code];
  if(copy){T[code].ocrLoading=copy[0];T[code].ocrErr=copy[1];}
});
function checkinUploadError(message){
  var error=new Error(message||(typeof lang!=='undefined'&&lang==='en'
    ? 'Document upload interrupted. Press Submit again without closing this page. Your details and selected documents are still here.'
    : 'Caricamento documenti interrotto. Premi di nuovo Invia senza chiudere questa pagina. I dati e i documenti selezionati sono ancora nel modulo.'));
  error.recoveryDisabled=true;
  return error;
}
async function fetchCheckinUploadWithRetry(input,init,timeoutMs){
  var duration=Number(timeoutMs)||60000;
  for(var attempt=0;attempt<3;attempt++){
    var options=Object.assign({},init||{});
    var controller=typeof AbortController==='function'?new AbortController():null;
    var timeout=controller?setTimeout(function(){controller.abort();},duration):null;
    if(controller)options.signal=controller.signal;
    try{
      var response=await fetch(input,options);
      if(![408,425,429,500,502,503,504].includes(response.status)||attempt===2){
        // A mobile connection can stop after headers arrive. Keep the same timeout
        // active until the small gateway/preparation response has been received.
        var body=await response.arrayBuffer();
        return new Response(body.byteLength?body:null,{status:response.status,statusText:response.statusText,headers:response.headers});
      }
      if(response.body&&response.body.cancel)await response.body.cancel().catch(function(){});
    }catch(error){
      if(!(error instanceof TypeError)&&error.name!=='AbortError')throw error;
      if(attempt===2)throw checkinUploadError();
    }finally{if(timeout)clearTimeout(timeout);}
    await new Promise(function(resolve){setTimeout(resolve,500*(attempt+1));});
  }
}

(function installCheckinDocumentGateway(){
  var originalEnsure=ensureDirectCheckinDocumentsUploaded;
  var originalEntries=buildGuestDocumentUploadEntries;
  var originalValidate=validateGuestFiles;
  var originalFlowUi=updateDocumentFlowUi;
  var pendingBatch=null;
  window.invalidateCheckinUploadAuthorization=function(){
    // Renew the signed batch with the current grant without discarding completed
    // chunks, the manifest or the original files.
    if(pendingBatch)pendingBatch.result.expires_at='';
    if(directDocumentUploadState.uploadBatchToken)directDocumentUploadState.uploadBatchExpiresAt='';
  };
  var chunkBytes=1024*1024;
  MAX_GUEST_DOCUMENT_SIZE_BYTES=20000000; // Matches the live private Storage bucket (20 MB).
  var mimeByExtension={pdf:'application/pdf',gif:'image/gif',heic:'image/heic',heif:'image/heif',jpg:'image/jpeg',jpeg:'image/jpeg',png:'image/png',webp:'image/webp'};
  var acceptedMimes=Object.keys(mimeByExtension).map(function(key){return mimeByExtension[key];});
  function normalizeMime(entry){
    var mime=String(entry.mime_type||'').toLowerCase();
    if(mime==='image/jpg')mime='image/jpeg';
    if(acceptedMimes.indexOf(mime)>=0)return mime;
    var extension=String(entry.file_name||'').toLowerCase().split('.').pop();
    return mimeByExtension[extension]||mime;
  }
  function normalizeEntries(entries){
    return (entries||[]).map(function(entry){
      // Keep the signed descriptor of an already uploaded file unchanged.
      return entry.storage_path?entry:Object.assign({},entry,{mime_type:normalizeMime(entry)});
    });
  }
  function isFresh(result){return Date.parse(result&&result.expires_at||'')>Date.now()+60000;}
  function batchKey(payload,entries){return getDirectDocumentUploadCacheKey(payload,entries);}
  function localFiles(entries){return entries.map(function(entry){var item=findGuestDocumentEntryByClientId(entry.client_id);return item&&item.file;});}
  shouldUseDirectCheckinDocumentUpload=function(){return true;};
  buildGuestDocumentUploadEntries=function(){return normalizeEntries(originalEntries());};
  validateGuestFiles=function(index,selected){
    var empty=(selected||[]).filter(function(file){return !file||!Number(file.size);});
    var result=originalValidate(index,(selected||[]).filter(function(file){return file&&Number(file.size)>0;}));
    if(empty.length)result.errors.unshift(typeof lang!=='undefined'&&lang==='en'
      ? 'This file is empty. Select the original photo or PDF again.'
      : 'Questo file è vuoto. Seleziona nuovamente la foto o il PDF originale.');
    return result;
  };
  updateDocumentFlowUi=function(){
    var result=originalFlowUi();
    var note=document.getElementById('documentFlowNote');
    if(note&&hasAllRequiredGuestDocuments())note.textContent=lang==='en'
      ? 'Your documents are selected. Press Submit to upload them securely. Keep this page open until submission is complete.'
      : 'I documenti sono selezionati. Premi Invia per caricarli in sicurezza. Tieni aperta questa pagina fino alla conferma dell invio.';
    return result;
  };
  async function prepareTargets(payload,entries,existingToken){
    var body={apartment_ref:payload.apartment_ref,email:payload.email,telefono:payload.telefono,nome:payload.nome,cognome:payload.cognome,numero_persone:payload.numero_persone,
      data_checkin:payload.data_checkin,data_checkout:payload.data_checkout,document_uploads:entries,upload_transport:'gateway'};
    if(payload.document_authorization_token)body.document_authorization_token=payload.document_authorization_token;
    if(payload.existing_portal_token)body.existing_portal_token=payload.existing_portal_token;
    if(existingToken)body.existing_upload_batch_token=existingToken;
    var response=await fetchCheckinUploadWithRetry('/.netlify/functions/create-public-checkin-upload-urls',{
      method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)
    });
    var result=await response.json().catch(function(){return {};});
    if(!response.ok||!result.upload_batch_token||!Array.isArray(result.uploads)){
      var error=checkinUploadError(result.fields&&result.fields[0]&&result.fields[0].message||result.error);
      error.status=response.status;throw error;
    }
    return result;
  }
  requestPublicCheckinUploadTargets=async function(payload,entries,options){
    entries=normalizeEntries(entries);
    var key=batchKey(payload,entries);
    var files=localFiles(entries);
    var sameBatch=pendingBatch&&pendingBatch.key===key&&files.every(function(file,index){return file===pendingBatch.files[index];});
    if(!(options&&options.existingUploadBatchToken)&&sameBatch&&isFresh(pendingBatch.result))return pendingBatch.result;
    var result;var previousTargets=[];
    if(sameBatch){
      try{
        result=await prepareTargets(payload,pendingBatch.result.uploads,pendingBatch.result.upload_batch_token);
        previousTargets=pendingBatch.result.uploads;
      }catch(error){
        // Retry transient failures later. Invalid signatures/bindings require a fresh authorized batch.
        if(error.status!==400&&error.status!==403)throw error;
      }
    }
    if(!result)result=await prepareTargets(payload,entries,options&&options.existingUploadBatchToken);
    var uploads=result.uploads||[];
    if(uploads.length!==entries.length||entries.some(function(entry){return uploads.filter(function(target){return target.client_id===entry.client_id;}).length!==1;})){
      throw checkinUploadError(lang==='en'?'Unable to prepare every document. Press Submit again.':'Impossibile preparare tutti i documenti. Premi nuovamente Invia.');
    }
    uploads.forEach(function(target,index){
      var previous=previousTargets.find(function(old){return old.client_id===target.client_id&&old.storage_path===target.storage_path;});
      target.gateway_batch_token=result.upload_batch_token;
      target.gateway_next_chunk=previous&&previous.gateway_next_chunk||0;
      target.gateway_complete=!!(previous&&previous.gateway_complete);
      target.gateway_file=previous&&previous.gateway_file;
      target.gateway_document_number=index+1;
      target.gateway_document_total=uploads.length;
    });
    pendingBatch={key:key,files:files,result:result};
    return result;
  };
  ensureDirectCheckinDocumentsUploaded=async function(payload,options){
    var currentEntries=buildGuestDocumentUploadEntries();
    var currentKey=batchKey(payload,currentEntries);
    if(!pendingBatch&&directDocumentUploadState.uploadBatchToken&&directDocumentUploadState.cacheKey===currentKey
      &&Array.isArray(directDocumentUploadState.documents)&&directDocumentUploadState.documents.length===currentEntries.length){
      // Resume a fully uploaded batch restored after the Stripe roundtrip. Its signature is rechecked by the server.
      var restoredTargets=directDocumentUploadState.documents.map(function(entry,index){var item=findGuestDocumentEntryByClientId(entry.client_id);return Object.assign({},entry,{
        gateway_batch_token:directDocumentUploadState.uploadBatchToken,gateway_next_chunk:Math.ceil(entry.size_bytes/chunkBytes),
        gateway_complete:true,gateway_file:item&&item.file,gateway_document_number:index+1,gateway_document_total:currentEntries.length
      });});
      pendingBatch={key:currentKey,files:localFiles(currentEntries),result:{uploads:restoredTargets,upload_batch_token:directDocumentUploadState.uploadBatchToken,expires_at:directDocumentUploadState.uploadBatchExpiresAt||''}};
    }
    // The older production runtime cached completed batches indefinitely.
    if(directDocumentUploadState.uploadBatchToken&&pendingBatch&&!isFresh(pendingBatch.result)){
      var hasOnlyPrepared=buildGuestDocumentUploadEntries().some(function(entry){var item=findGuestDocumentEntryByClientId(entry.client_id);return item&&item.preparedUpload&&!item.file;});
      if(!hasOnlyPrepared)clearDirectDocumentUploadState();
    }
    try{
      var result=await originalEnsure(payload,options);
      if(pendingBatch&&pendingBatch.result.upload_batch_token===result.upload_batch_token){
        result.expires_at=pendingBatch.result.expires_at;
        directDocumentUploadState.uploadBatchExpiresAt=result.expires_at;
      }
      return result;
    }catch(error){error.recoveryDisabled=true;throw error;}
  };
  async function gatewayRequest(body){
    var res=await fetchCheckinUploadWithRetry('/.netlify/functions/upload-public-checkin-chunk',{
      method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)
    },45000);
    var data=await res.json().catch(function(){return {};});
    if(!res.ok||!data.ok){
      if(res.status===403&&pendingBatch)pendingBatch.result.expires_at='';
      throw checkinUploadError(data.error);
    }
    return data;
  }
  function progress(target,uploaded,total){
    var btn=document.getElementById('submitBtn');
    if(!btn||typeof submitRequestInFlight==='undefined'||!submitRequestInFlight)return;
    var number=target.gateway_document_number||1;
    var count=target.gateway_document_total||1;
    var percent=Math.min(100,Math.round(uploaded/total*100));
    btn.textContent=lang==='en'?'Uploading document '+number+' of '+count+' · '+percent+'%':'Caricamento documento '+number+' di '+count+' · '+percent+'%';
  }
  function encodeChunk(blob){
    return new Promise(function(resolve,reject){
      var reader=new FileReader();
      reader.onload=function(){resolve(String(reader.result).split(',')[1]);};
      reader.onerror=reader.onabort=function(){reject(checkinUploadError(lang==='en'
        ? 'Unable to read this file. Select the original photo or PDF again.'
        : 'Impossibile leggere questo file. Seleziona nuovamente la foto o il PDF originale.'));};
      reader.readAsDataURL(blob);
    });
  }
  uploadGuestDocumentToSignedUrl=async function(target,file){
    if(!target||!target.gateway_batch_token||!file||file.size<1||file.size>MAX_GUEST_DOCUMENT_SIZE_BYTES||Number(target.size_bytes)!==file.size)throw checkinUploadError();
    if(target.gateway_file&&target.gateway_file!==file)throw checkinUploadError();
    target.gateway_file=file;
    if(target.gateway_complete)return;
    var count=Math.ceil(file.size/chunkBytes);
    progress(target,(target.gateway_next_chunk||0)*chunkBytes,file.size);
    for(var index=target.gateway_next_chunk||0;index<count;index++){
      var encoded=await encodeChunk(file.slice(index*chunkBytes,Math.min((index+1)*chunkBytes,file.size)));
      await gatewayRequest({action:'chunk',batch_token:target.gateway_batch_token,client_id:target.client_id,chunk_index:index,data:encoded});
      target.gateway_next_chunk=index+1;
      progress(target,Math.min((index+1)*chunkBytes,file.size),file.size);
    }
    await gatewayRequest({action:'complete',batch_token:target.gateway_batch_token,client_id:target.client_id});
    target.gateway_complete=true;
  };

  // OCR is optional. Resize only the OCR copy; upload the original document unchanged.
  prepareGuestFileForOcr=async function(file){
    var image=await loadImageFromBlob(file);
    var width=Math.max(1,Number(image.naturalWidth||image.width||1));
    var height=Math.max(1,Number(image.naturalHeight||image.height||1));
    var scale=Math.min(1,1800/Math.max(width,height));
    var canvas=document.createElement('canvas');
    canvas.width=Math.max(1,Math.round(width*scale));canvas.height=Math.max(1,Math.round(height*scale));
    var context=canvas.getContext('2d',{alpha:false});
    if(!context)throw new Error('image_context_unavailable');
    context.fillStyle='#ffffff';context.fillRect(0,0,canvas.width,canvas.height);context.drawImage(image,0,0,canvas.width,canvas.height);
    var blob=await canvasToBlob(canvas,'image/jpeg',0.85);
    canvas.width=canvas.height=1;
    return new File([blob],buildGuestOcrFilename(file&&file.name),{type:'image/jpeg',lastModified:Number(file.lastModified||Date.now())});
  };
  buildGuestOcrImages=async function(files){
    var encoded=[];var heicFailure=false;var encodedBytes=0;
    for(var index=0;index<(files||[]).length;index++){
      try{
        var image=await readFileAsBase64(files[index]);
        // Stay below the function request limit, even with several large camera photos.
        if(encodedBytes+image.data.length>3*1024*1024)continue;
        encodedBytes+=image.data.length;encoded.push(image);
      }catch(error){if(isHeicGuestDocumentFile(files[index]))heicFailure=true;}
    }
    return {encoded:encoded,heicFailure:heicFailure};
  };
  updateDocumentFlowUi();
})();

(function installCheckinReturnRecovery(){
  var originalPayload=buildPayload;
  var params=new URLSearchParams(window.location.search);
  var existingPortalToken=params.get('token')||params.get('portale_token')||'';
  // A generic apartment link can be used by many guests. Only remember a
  // completed portal on this browser for the same booking, unit and stay dates.
  var bookingId=params.get('booking_id')||'';
  var bookingApartment=(params.get('apt')||params.get('aptId')||params.get('apartment_ref')||params.get('apartment_id')||params.get('key')||'').toLowerCase();
  var arrival=params.get('checkin')||'';
  var departure=params.get('checkout')||'';
  var datePattern=/^\d{4}-\d{2}-\d{2}$/;
  var bookingKey=/^\d+$/.test(bookingId)&&bookingApartment&&datePattern.test(arrival)&&datePattern.test(departure)&&arrival<departure
    ? JSON.stringify([bookingApartment,bookingId,arrival,departure]) : '';
  var portalStorageKey='checkin.completed-booking.v1';
  var stayEnd=Date.parse(departure+'T23:59:59.999Z');
  function parsePersonalPortalUrl(value){
    if(!value)return null;
    try{
      var url=new URL(value,window.location.origin);
      var token=url.searchParams.get('token')||'';
      if(url.origin!==window.location.origin||url.pathname!=='/portale.html'||url.username||url.password
          || !/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i.test(token))return null;
      return url;
    }catch(_error){return null;}
  }
  function rememberCompletedPortal(data){
    if(!bookingKey||Date.now()>=stayEnd||data?.checkin_complete!==true||data.documents_required===true)return;
    // Save only if the submitted dates still match the original booking link.
    if(document.getElementById('checkin')?.value!==arrival||document.getElementById('checkout')?.value!==departure)return;
    if(typeof getResidenceCheckinContact==='function'&&getResidenceCheckinContact())return;
    var portalUrl=String(data.portal_url||'').replace(/^https?:\/\/[^/]+/,PORTAL_BASE_URL.replace(/\/+$/,''));
    var url=parsePersonalPortalUrl(portalUrl);
    if(!url)return;
    try{
      window.localStorage.setItem(portalStorageKey,JSON.stringify({key:bookingKey,url:url.href,expires:stayEnd}));
    }catch(_error){}
  }
  function getRememberedPortal(){
    try{
      var record=JSON.parse(window.localStorage.getItem(portalStorageKey)||'null');
      if(!record)return null;
      if(!Number.isFinite(record.expires)||record.expires<=Date.now()){
        window.localStorage.removeItem(portalStorageKey);
        return null;
      }
      if(!bookingKey||record.key!==bookingKey||record.expires!==stayEnd)return null;
      return parsePersonalPortalUrl(record.url);
    }catch(_error){return null;}
  }
  if(!existingPortalToken&&!params.has('checkin_flow')&&!params.has('stripe_session_id')&&!params.has('stripe_checkout')){
    var rememberedPortal=getRememberedPortal();
    if(rememberedPortal)window.location.replace(rememberedPortal.href);
  }
  buildPayload=function(){
    var payload=originalPayload();
    if(existingPortalToken)payload.existing_portal_token=existingPortalToken;
    return payload;
  };
  // Both page versions use this one draft path. Avoid duplicate legacy drafts or uploads.
  if(typeof prepareCheckinStripeReturnDraftBeforeStripe==='function')prepareCheckinStripeReturnDraftBeforeStripe=async function(){return true;};
  if(typeof syncCheckinDocumentDraft==='function')syncCheckinDocumentDraft=async function(){return true;};
  var originalStripe=startTouristTaxStripeCheckout;
  var originalSuccess=showSuccessfulCheckinSubmission;
  var draftDb=null;
  var maxAge=12*60*60*1000;
  function draftKey(){
    var flow=new URLSearchParams(window.location.search).get('checkin_flow')||'';
    return String(getResolvedApartmentRef()||'').toLowerCase()+'::'+(existingPortalToken||(/^[a-f0-9-]{36}$/i.test(flow)?'flow:'+flow:''));
  }
  function openDraftDb(){
    if(draftDb)return draftDb;
    draftDb=new Promise(function(resolve,reject){
      if(!window.indexedDB){reject(new Error('draft_storage_unavailable'));return;}
      var timeout=setTimeout(function(){reject(new Error('draft_storage_timeout'));},8000);
      var request=window.indexedDB.open('checkin-stripe-file-return',1);
      request.onupgradeneeded=function(){var db=request.result;if(!db.objectStoreNames.contains('drafts'))db.createObjectStore('drafts',{keyPath:'key'});};
      request.onsuccess=function(){clearTimeout(timeout);resolve(request.result);};
      request.onerror=request.onblocked=function(){clearTimeout(timeout);reject(new Error('draft_storage_unavailable'));};
    });
    return draftDb;
  }
  async function draftOperation(mode,action){
    var db=await openDraftDb();
    return new Promise(function(resolve,reject){
      var transaction=db.transaction('drafts',mode);var result;
      var timeout=setTimeout(function(){try{transaction.abort();}catch(error){}reject(new Error('draft_storage_timeout'));},8000);
      transaction.oncomplete=function(){clearTimeout(timeout);resolve(result);};
      transaction.onerror=transaction.onabort=function(){clearTimeout(timeout);reject(new Error('draft_storage_failed'));};
      var request=action(transaction.objectStore('drafts'));
      if(request)request.onsuccess=function(){result=request.result;};
    });
  }
  async function clearDraft(){return draftOperation('readwrite',function(store){return store.delete(draftKey());});}
  async function saveDraft(){
    var fields={};
    Array.prototype.forEach.call(document.querySelectorAll('input[id],select[id],textarea[id]'),function(field){
      if(['button','file','image','reset','submit'].indexOf(field.type)>=0)return;
      fields[field.id]=field.type==='checkbox'||field.type==='radio'?!!field.checked:field.value;
    });
    var documents={};
    // WebKit can reject File/Blob values in IndexedDB. Store their bytes and
    // rebuild Files on return; the original document is never converted.
    var guestKeys=Object.keys(guestDocumentStore);
    for(var guestIndex=0;guestIndex<guestKeys.length;guestIndex++){
      var key=guestKeys[guestIndex];documents[key]=[];
      var items=(guestDocumentStore[key]||[]).filter(function(item){return item&&item.file;});
      for(var itemIndex=0;itemIndex<items.length;itemIndex++){
        var item=items[itemIndex];
        var stored=Object.assign({},item,{fileBytes:await item.file.arrayBuffer(),lastModified:Number(item.file.lastModified||Date.now())});
        delete stored.file;documents[key].push(stored);
      }
    }
    var record={key:draftKey(),savedAt:Date.now(),fields:fields,documents:documents,language:lang,source:bookingSourceHint,uploadState:JSON.parse(JSON.stringify(directDocumentUploadState))};
    await draftOperation('readwrite',function(store){
      // Remove expired records on each save; nothing is retained after successful submission.
      var cursor=store.openCursor();cursor.onsuccess=function(){var entry=cursor.result;if(!entry)return;if(!entry.value.savedAt||Date.now()-entry.value.savedAt>maxAge)entry.delete();entry.continue();};
      return store.put(record);
    });
    return true;
  }
  function applyField(id,value){
    var field=document.getElementById(id);if(!field)return;
    if(field.type==='checkbox'||field.type==='radio')field.checked=!!value;
    else{field.value=value==null?'':String(value);if(field.type!=='hidden')markFilled(field);}
  }
  async function restoreDraft(){
    if(!params.has('stripe_checkout')&&!params.has('stripe_session_id')&&!params.has('checkin_flow')&&!(existingPortalToken&&params.get('resume')==='1'))return false;
    var record=await draftOperation('readonly',function(store){return store.get(draftKey());});
    if(!record)return false;
    if(!record.savedAt||Date.now()-record.savedAt>maxAge){await clearDraft();return false;}
    if(record.language&&T[record.language])setLang(record.language);
    if(record.source)bookingSourceHint=normalizePublicSourceChannel(record.source);
    applyField('paeseResidenza',record.fields.paeseResidenza);onPaeseChange();
    applyField('numeroPersone',record.fields.numeroPersone||'1');handleNumeroPersoneChange();
    Object.keys(record.fields).forEach(function(id){if(id!=='numeroPersone'&&id!=='paeseResidenza')applyField(id,record.fields[id]);});
    guestDocumentStore={0:[]};
    Object.keys(record.documents||{}).forEach(function(key){
      if(key===getGuestStoreKey(TOURIST_TAX_STORE_KEY))return;
      guestDocumentStore[key]=(record.documents[key]||[]).filter(function(item){
        var size=item&&(item.fileBytes instanceof ArrayBuffer?item.fileBytes.byteLength:item.file instanceof Blob?item.file.size:0);
        return size>0&&size<=MAX_GUEST_DOCUMENT_SIZE_BYTES;
      }).map(function(item){
        var file=item.file instanceof File?item.file:new File([item.fileBytes||item.file],item.name||'documento',{type:item.type||(item.file&&item.file.type)||'',lastModified:Number(item.lastModified||Date.now())});
        var restored=Object.assign({},item,{file:file});delete restored.fileBytes;
        return restored;
      });
    });
    clearDirectDocumentUploadState();
    if(record.uploadState&&typeof record.uploadState==='object')Object.assign(directDocumentUploadState,record.uploadState);
    updateBirthOriginUi();updatePrimaryGuestUi();onPaeseChange();
    for(var index=0;index<getNumeroPersone();index++)renderGuestUploads(index);
    updateBookingTouristTaxUi();updateSubmitButtonLockState();
    return true;
  }
  window.saveCheckinFlowDraft=saveDraft;
  startTouristTaxStripeCheckout=async function(){
    var payload=buildPayload();
    var missing=!payload.data_checkin?'checkin':!payload.data_checkout?'checkout':!String(payload.cognome||'').trim()?'cognome':!String(payload.email||'').trim()?'email':'';
    if(!missing&&!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(payload.email))missing='email';
    if(!missing&&String(payload.data_checkout)<=String(payload.data_checkin))missing='checkout';
    if(missing){
      var requiredMessage=lang==='en'
        ? 'Before paying, enter your check-in and check-out dates, surname and a valid email in the form below.'
        : 'Prima di pagare, inserisci nel modulo qui sotto le date di arrivo e partenza, il cognome e un email valida.';
      if(currentStep!==1)goToStep(1);
      setFieldError(missing,requiredMessage);showTopAlert(requiredMessage);focusField(missing);return;
    }
    try{await saveDraft();}catch(error){
      var message=lang==='en'
        ? 'The browser could not save your selected documents before opening Stripe. Keep this page open and try again, or contact support.'
        : 'Il browser non riesce a conservare i documenti prima di aprire Stripe. Tieni aperta questa pagina e riprova, oppure contatta l’assistenza.';
      showTopAlert(message);showToast(message);return;
    }
    return originalStripe();
  };
  showSuccessfulCheckinSubmission=function(data,usedEmergencyFlow){
    if(data&&(data.checkin_complete===false||data.documents_required===true||(!data.portal_url&&data.checkin_url))){
      // An acknowledged assistance/recovery draft is not a completed check-in.
      // Retain selected files and bind the next submission to the saved guest.
      var savedToken=data.record&&data.record.portale_token;
      if(!savedToken&&data.checkin_url){try{savedToken=new URL(data.checkin_url,window.location.href).searchParams.get('token');}catch(error){}}
      if(savedToken){
        existingPortalToken=String(savedToken);
        var resumeUrl=new URL(window.location.href);
        resumeUrl.searchParams.set('token',existingPortalToken);
        resumeUrl.searchParams.set('mode','checkin');
        resumeUrl.searchParams.set('resume','1');
        window.history.replaceState({},document.title,resumeUrl.pathname+resumeUrl.search+resumeUrl.hash);
        window.checkinFlowDraftSaved=saveDraft().catch(function(){return false;});
      }
      documentEmergencyBypass=false;clearDocumentEmergencyToken();
      var message=lang==='en'
        ? 'Your details are saved. Complete the documents for every guest and any tourist tax verification below, then press Submit again. Access instructions remain locked.'
        : 'I dati sono salvati. Completa qui sotto i documenti di tutti gli ospiti e la verifica della tassa di soggiorno dovuta, poi premi nuovamente Invia. Le istruzioni di accesso restano bloccate.';
      if(data.code==='CHECKIN_VERIFICATION_UNAVAILABLE')message=lang==='en'
        ? 'Your details are saved. We could not verify the documents and payment yet. Do not pay again. Keep this page open and press Submit again in a moment; access instructions remain locked.'
        : 'I dati sono salvati, ma la verifica di documenti e pagamento non è ancora disponibile. Non pagare di nuovo. Tieni aperta questa pagina e riprova a inviare tra poco; le istruzioni di accesso restano bloccate.';
      document.getElementById('mainContent').style.display='';
      document.getElementById('successScreen').style.display='none';
      if(currentStep!==1)goToStep(1);
      updateDocumentFlowUi();showTopAlert(message);showToast(message);
      return;
    }
    rememberCompletedPortal(data);
    clearDraft().catch(function(){});
    return originalSuccess(data,usedEmergencyFlow);
  };
  // Restore files and fields before payment verification reads email, amount and stay dates.
  window.checkinUploadDraftReady=restoreDraft().catch(function(){return false;}).then(async function(restored){
    if(window.checkinStripeReturnPending){window.checkinStripeReturnPending=false;await handleInitialTouristTaxStripeReturn().catch(function(error){console.error(error);});}
    return restored;
  });
})();

(function clarifyGuestDocumentAssistance(){
  var wording={
    it:{rule:'Le istruzioni restano bloccate finché sono stati caricati i documenti di tutti gli ospiti e risulta verificata la tassa di soggiorno dovuta.',help:'Problemi con i documenti? Chiedi assistenza a Serena',ready:'Documenti selezionati: invia il modulo per completarli.',received:'Dati ricevuti. Nel portale puoi controllare lo stato del check-in.',assistance:'Richiesta di assistenza ricevuta. Contatta Serena per completare i documenti.',status:'Controlla lo stato del check-in'},
    en:{rule:'Access instructions remain locked until all guests have uploaded their identity documents and any tourist tax due is verified.',help:'Document upload problems? Ask Serena for help',ready:'Documents selected: submit the form to complete the upload.',received:'Details received. You can check your check-in status in the portal.',assistance:'Assistance request received. Contact Serena to complete the documents.',status:'Check your check-in status'},
    de:{rule:'Die Zugangshinweise bleiben gesperrt, bis die Ausweisdokumente aller Gäste hochgeladen wurden und die fällige Kurtaxe bestätigt ist.',help:'Probleme beim Hochladen? Serena um Hilfe bitten',ready:'Dokumente ausgewählt: Senden Sie das Formular, um den Upload abzuschließen.',received:'Daten erhalten. Sie können den Check-in-Status im Portal prüfen.',assistance:'Hilfsanfrage erhalten. Kontaktieren Sie Serena, um die Dokumente zu vervollständigen.',status:'Check-in-Status prüfen'},
    fr:{rule:'Les instructions d’accès restent bloquées jusqu’au dépôt des pièces d’identité de tous les voyageurs et à la vérification de la taxe de séjour due.',help:'Problème de documents ? Demandez de l’aide à Serena',ready:'Documents sélectionnés : envoyez le formulaire pour terminer le dépôt.',received:'Données reçues. Vous pouvez consulter le statut du check-in sur le portail.',assistance:'Demande d’aide reçue. Contactez Serena pour compléter les documents.',status:'Consulter le statut du check-in'},
    es:{rule:'Las instrucciones de acceso seguirán bloqueadas hasta que todos los huéspedes hayan subido sus documentos de identidad y se haya verificado la tasa turística correspondiente.',help:'¿Problemas con los documentos? Pide ayuda a Serena',ready:'Documentos seleccionados: envía el formulario para completar la carga.',received:'Datos recibidos. Puedes consultar el estado del check-in en el portal.',assistance:'Solicitud de ayuda recibida. Contacta con Serena para completar los documentos.',status:'Consultar el estado del check-in'},
    ru:{rule:'Инструкции по доступу останутся заблокированными, пока не будут загружены документы всех гостей и подтверждена оплата причитающегося туристического налога.',help:'Проблемы с документами? Обратитесь за помощью к Серене',ready:'Документы выбраны: отправьте форму, чтобы завершить загрузку.',received:'Данные получены. Статус регистрации можно проверить в личном кабинете.',assistance:'Запрос на помощь получен. Свяжитесь с Сереной, чтобы дополнить документы.',status:'Проверить статус регистрации'}
  };
  Object.keys(wording).forEach(function(code){
    var text=wording[code];T[code]=T[code]||{};MESSAGES[code]=MESSAGES[code]||{};
    Object.assign(T[code],{documentFlowNote:text.rule,documentEmergencyBtn:text.help,successMsg:text.received+'<br><br>'+text.rule,successMsgEmergency:text.assistance+'<br><br>'+text.rule});
    Object.assign(MESSAGES[code],{documentsReady:text.ready,documentsEmergency:text.rule,documentsEmergencyActivated:text.rule,documentsEmergencyPending:text.rule,documentsTooLargeAutoEmergency:text.rule,documentsWhatsappCta:text.help,portalCta:text.status,portalAfterEmergencyCta:text.status});
  });
  startDocumentEmergencyFlow=async function(){
    // Guest assistance never authorizes missing identity documents or leaves this form.
    documentEmergencyBypass=false;clearDocumentEmergencyToken();updateDocumentFlowUi();
    var href=buildSupportWhatsappHref();
    var popup=window.open(href,'_blank','noopener');
    if(!popup){
      var button=document.getElementById('documentEmergencyBtn');
      var link=document.getElementById('checkinDocumentSupportLink');
      if(!link&&button){link=document.createElement('a');link.id='checkinDocumentSupportLink';link.target='_blank';link.rel='noopener';link.className='success-link-secondary';button.parentNode.appendChild(link);}
      if(link){link.href=href;link.textContent=(wording[lang]||wording.it).help;}
    }
  };
  var previousFlow=updateDocumentFlowUi;
  updateDocumentFlowUi=function(){
    var result=previousFlow();var text=wording[lang]||wording.it;
    var button=document.getElementById('documentEmergencyBtn');if(button)button.textContent=text.help;
    var note=document.getElementById('documentFlowNote');
    if(note){if(hasAllRequiredGuestDocuments())note.textContent=text.ready+' '+text.rule;else if(shouldUseDocumentEmergencyFlow())note.textContent=text.rule;}
    return result;
  };
  updateDocumentFlowUi();
})();

(function installExistingGuestCompletion(){
  var params=new URLSearchParams(window.location.search);
  var token=params.get('token')||params.get('portale_token');
  if(!token||String(params.get('mode')||'').toLowerCase()!=='checkin')return;
  var paid=false,platformCollected=false,contextError=false;
  var originalRequired=isBookingTouristTaxRequired;
  var originalTaxUi=updateBookingTouristTaxUi;
  var originalSubmit=submitForm;
  var originalStripe=startTouristTaxStripeCheckout;
  var originalPayload=buildPayload;
  isBookingTouristTaxRequired=function(){return paid?false:originalRequired();};
  buildPayload=function(){var payload=originalPayload();payload.existing_portal_token=token;if(bookingSourceHint)payload.source_channel_hint=bookingSourceHint;return payload;};
  updateBookingTouristTaxUi=function(){
    var result=originalTaxUi();
    var status=document.getElementById('checkinStoredTaxStatus');
    var card=document.getElementById('touristTaxCard');
    if(!status&&card){status=document.createElement('div');status.id='checkinStoredTaxStatus';status.className='document-flow-note';card.parentNode.insertBefore(status,card);}
    if(status){status.style.display=paid?'':'none';status.textContent=platformCollected
      ? (lang==='en'?'The booking platform collected the tourist tax. Complete the identity documents; no new payment is needed.':'La tassa di soggiorno risulta incassata dalla piattaforma. Completa i documenti: non serve un nuovo pagamento.')
      : (lang==='en'?'Your tourist tax payment is already verified. Complete the identity documents; no new payment is needed.':'Il pagamento della tassa di soggiorno risulta già verificato. Completa i documenti: non serve un nuovo pagamento.');}
    return result;
  };
  window.existingGuestCompletionReady=(async function(){
    if(window.checkinUploadDraftReady)await window.checkinUploadDraftReady;
    var query=new URLSearchParams({token:token,apt:getResolvedApartmentRef()||'',mode:'checkin'});
    var readContext=typeof fetchPublicCheckinRequest==='function'?fetchPublicCheckinRequest:typeof fetchWithPublicTimeout==='function'?function(input,init){return fetchWithPublicTimeout(input,init,15000,t('errSending'),'checkin_context_timeout');}:fetch;
    var response=await readContext('/.netlify/functions/get-public-portal-data?'+query.toString(),{method:'GET',cache:'no-store'});
    var data=await response.json().catch(function(){return {};});
    if(!response.ok||!data.guest||!data.requirements){contextError=true;throw checkinUploadError(data.error||(lang==='en'?'Unable to load this check-in. Try opening the link again.':'Impossibile leggere questo check-in. Riapri il link e riprova.'));}
    if(data.meta&&data.meta.source_channel_hint)bookingSourceHint=normalizePublicSourceChannel(data.meta.source_channel_hint);
    paid=data.requirements.tourist_tax_required===false;
    platformCollected=data.requirements.tourist_tax_collected_by_platform===true;
    [['nome','nome'],['cognome','cognome'],['email','email'],['telefono','telefono'],['checkin','data_checkin'],['checkout','data_checkout']].forEach(function(pair){
      var field=document.getElementById(pair[0]);if(field&&!String(field.value||'').trim()&&data.guest[pair[1]]){field.value=String(data.guest[pair[1]]);markFilled(field);}
    });
    var count=document.getElementById('numeroPersone');var required=Number(data.requirements.required_people||0);
    if(count&&required>0&&Number(count.value)!==required){count.value=String(required);handleNumeroPersoneChange();}
    initDateParts();updateBookingTouristTaxUi();updateSubmitButtonLockState();
    if(!paid&&bookingSourceHint==='booking')loadTouristTaxStripeAvailability().catch(function(){});
    return true;
  })().catch(function(error){contextError=true;showTopAlert(error.message||t('errSending'));return false;});
  submitForm=async function(){await window.existingGuestCompletionReady;if(contextError)return;return originalSubmit();};
  startTouristTaxStripeCheckout=async function(){await window.existingGuestCompletionReady;if(contextError)return;if(paid){updateBookingTouristTaxUi();return;}return originalStripe();};
})();
