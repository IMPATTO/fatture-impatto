(() => {
 'use strict';
 const panel='https://pannello-illupoaffitta.netlify.app/';
 const path=location.pathname.replace(/\.html$/,'').replace(/\/$/,'');
 const modules={
  '/backoffice-contabilita':['amministrazione','Contabilità','Spese, documenti ricevuti e scadenze.'],
  '/backoffice':['amministrazione','Fatture','Pratiche ospiti, dati fiscali e fatture.'],
  '/backoffice-documenti':['ospiti','Documenti ospiti','Documenti d’identità e adempimenti degli ospiti.'],
  '/backoffice-cerca-documenti':['ospiti','Cerca documenti ospiti','Ricerca delle pratiche ospiti già ricevute.'],
  '/backoffice-calendario':['ospiti','Calendario','Prenotazioni, arrivi e partenze.'],
  '/backoffice-portale':['ospiti','Gestione check-in','Schede alloggi, link e istruzioni per gli ospiti.'],
  '/backoffice-assistente-ospiti':['ospiti','Assistente ospiti','Conversazioni Booking e Airbnb e richieste al team.'],
  '/backoffice-clienti-lupo':['commerciale','Clienti','Archivio clienti, contatti e soggiorni.'],
  '/backoffice-amministrazione-appartamenti':['amministrazione','Appartamenti','Dati amministrativi degli alloggi.'],
  '/backoffice-proprietari-vault':['proprietari','Proprietari','Accordi, scadenze e pagamenti nell’archivio riservato.'],
  '/guida-marcela':['amministrazione','Guida per Marcela','Ogni documento nel posto giusto.'],
 };
 const rootModule = !path || path === '/index' ? ({'assistente-ospiti-lupo.netlify.app':'/backoffice-assistente-ospiti','database.illupoaffitta.com':'/backoffice-clienti-lupo'}[location.hostname]) : null;
 const config=modules[path] || modules[rootModule] || (location.hostname==='vault-proprietari-impatto.netlify.app'?modules['/backoffice-proprietari-vault']:null);
 if(!config)return;
 document.body.classList.add('lupo-workspace');document.body.dataset.lupoModule=path||'vault';
 if(new URLSearchParams(location.search).get('embedded')==='contabilita'){document.body.classList.add('lupo-embedded');return;}
 const make=(tag,text,cls)=>{const n=document.createElement(tag);if(text)n.textContent=text;if(cls)n.className=cls;return n;};
 const header=make('header',null,'lupo-top');header.id='lupoTop';
 const brand=make('a',null,'lupo-brand');brand.href=panel;brand.append(make('span','L','lupo-mark'));const brandCopy=make('span','IL LUPO');brandCopy.append(make('small','Il tuo spazio di lavoro'));brand.append(brandCopy);
 const actions=make('div',null,'lupo-top-actions');const identity=make('span',null,'lupo-identity');identity.id='lupoIdentity';
 const guide=make('a','Guida per Marcela','lupo-guide-link');guide.href='/guida-marcela.html';
 const logout=make('button','Esci dal modulo','lupo-logout');logout.type='button';logout.hidden=true;
 const logoutSelectors=['#btnLogout','#logoutBtn','#logout','#btnSignOut'];
 const originalLogout=()=>logoutSelectors.map(s=>document.querySelector(s)).find(n=>n&&!n.hidden);
 logout.addEventListener('click',()=>originalLogout()?.click());
 actions.append(identity,guide,logout);header.append(brand,actions);
 const nav=make('nav',null,'lupo-side');nav.id='lupoSide';nav.setAttribute('aria-label','Aree di lavoro');nav.append(make('span','IL TUO LAVORO','lupo-navlabel'));
 for(const[id,label]of [['oggi','Oggi'],['ospiti','Ospiti'],['amministrazione','Amministrazione'],['proprietari','Proprietari'],['commerciale','Commerciale']]){
  const a=make('a',label);a.href=panel+(id==='oggi'?'':'?area='+id);if(id===config[0])a.setAttribute('aria-current','page');nav.append(a);
 }
 const help=make('a','Dove metto questo?','lupo-side-help');help.href='/guida-marcela.html#dove';nav.append(help);
 const intro=make('section',null,'lupo-intro');intro.id='lupoIntro';intro.append(make('p',config[0].toUpperCase(),'lupo-eyebrow'),make('h1',config[1]),make('p',config[2]));
 document.body.prepend(header,nav,intro);
 if (['/backoffice','/backoffice-documenti','/backoffice-cerca-documenti'].includes(path)) {
  const local=make('nav',null,'lupo-local');local.setAttribute('aria-label','Strumenti fatture e documenti');
  for(const [route,label] of [['/backoffice.html','Fatture'],['/backoffice-documenti.html','Documenti ospiti'],['/backoffice-cerca-documenti.html','Cerca documenti ospiti']]){const a=make('a',label);a.href=route;if(route.replace('.html','')===path)a.setAttribute('aria-current','page');local.append(a);}
  intro.append(local);
 }

 // Mirror only the already rendered account label. Session and credentials stay in each module.
 const keyboardTabs = new WeakSet();
 const sync=()=>{
  for (const tab of document.querySelectorAll('div.tab')) if (!keyboardTabs.has(tab)) { tab.setAttribute('role','button'); tab.tabIndex=0; tab.addEventListener('keydown',event=>{if(event.key==='Enter'||event.key===' '){event.preventDefault();tab.click();}});keyboardTabs.add(tab); }
  const source=document.querySelector('.section-header-user, .header-user, #navUser, #identity, #sessionEmail');
  const text=source?.textContent?.trim()||'';if(identity.textContent!==text)identity.textContent=text;
  const hidden=!originalLogout();if(logout.hidden!==hidden)logout.hidden=hidden;
  if(path==='/backoffice-contabilita'){
   const tab=document.getElementById('viewDocs');if(tab&&tab.textContent==='Documenti')tab.textContent='Documenti contabili';
   for(const node of document.querySelectorAll('.ops-chip')){const labels={contabilita_documenti:'Documenti contabili',contabilita_bollette:'Bollette',apartment_owner_payments:'Pagamenti proprietari',apartment_maintenance_tasks:'Manutenzioni'};if(labels[node.textContent.trim()])node.textContent=labels[node.textContent.trim()];}
  }
 };
 let scheduled=false;new MutationObserver(records=>{if(records.every(r=>header.contains(r.target)))return;if(!scheduled){scheduled=true;requestAnimationFrame(()=>{scheduled=false;sync();});}}).observe(document.body,{childList:true,subtree:true,characterData:true,attributes:true,attributeFilter:['hidden']});sync();
})();
