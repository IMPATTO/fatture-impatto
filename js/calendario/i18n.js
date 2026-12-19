// Localizzazione del calendario (IT di default, pt-BR per i proprietari in Brasile).
// La lingua per utente arriva da app_metadata.calendar_locale (impostabile solo da admin),
// in alternativa da user_metadata.locale. Prima del login: ?lang=pt-BR, poi localStorage, poi lingua del browser.
// Con lingua italiana questo modulo non tocca il DOM.

const STORAGE_KEY = 'calendario:locale';
const DEFAULT_LOCALE = 'it-IT';

let currentLocale = DEFAULT_LOCALE;
let observer = null;
let alertPatched = false;
const staticOriginals = new Map(); // nodo/attributo statico -> testo italiano originale
const TRANSLATABLE_ATTRIBUTES = ['title', 'aria-label', 'placeholder'];

const PT_BR = {
  // Login e navigazione
  'Backoffice': 'Painel',
  'Calendario': 'Calendário',
  'Accedi con il tuo account operativo per consultare il calendario PMS centrale.': 'Entre com o seu usuário para consultar o calendário do seu imóvel.',
  'Username o email': 'Usuário ou e-mail',
  'es. pulizie.impatto oppure nome@azienda.it': 'ex.: proprietario.salvador ou nome@email.com',
  'Password': 'Senha',
  'Entra': 'Entrar',
  'Esci': 'Sair',
  'Esci dal modulo': 'Sair',
  'ID prenotazione': 'ID da reserva',
  'ID interno': 'ID interno',
  'Apri menu': 'Abrir menu',
  'Accesso non riuscito': 'Não foi possível entrar',
  'Invalid login credentials': 'Usuário ou senha incorretos',
  'Email not confirmed': 'E-mail ainda não confirmado',
  'Lo username puo contenere solo lettere, numeri, punto, trattino e underscore.': 'O usuário pode conter apenas letras, números, ponto, hífen e sublinhado.',
  'Operatore': 'Usuário',
  'Backoffice Calendario · Impatto': 'Calendário · Impatto',

  // Header
  'PMS centrale': 'Calendário',
  'Calendario proprietario': 'Calendário do proprietário',
  'Dal — al —': 'De — a —',
  'Modalita vista': 'Modo de visualização',
  'Tabella': 'Tabela',
  'Disponibile in una fase successiva': 'Disponível em breve',
  'Disponibile in Fase 3': 'Disponível em breve',
  'Navigazione mese': 'Navegação por mês',
  'Mese precedente': 'Mês anterior',
  'Mese successivo': 'Próximo mês',
  'Scegli mese': 'Escolher mês',
  'Cerca': 'Buscar',
  'Appartamento, ospite o ID Beds24': 'Imóvel, hóspede ou ID Beds24',
  'Comprimi tutte le zone': 'Recolher todas as áreas',
  'Espandi tutte le zone': 'Expandir todas as áreas',
  '+ Nuova prenotazione': '+ Nova reserva',
  'Aggiorna da Beds24': 'Atualizar do Beds24',
  'Aggiorna': 'Atualizar',
  'Aggiorna…': 'Atualizando…',
  'Aggiornamento…': 'Atualizando…',
  'Esporta CSV': 'Exportar CSV',
  'Ultimo aggiornamento:': 'Última atualização:',
  'Nessun sync ancora registrato': 'Nenhuma sincronização registrada ainda',
  'meno di un minuto fa': 'há menos de um minuto',
  '1 minuto fa': 'há 1 minuto',
  '1 ora fa': 'há 1 hora',
  'Scorrimento orizzontale calendario': 'Rolagem horizontal do calendário',

  // Filtri
  'Filtri': 'Filtros',
  'Nascondi filtri': 'Ocultar filtros',
  'Mostra filtri': 'Mostrar filtros',
  'Citta': 'Cidade',
  'Filtra le strutture per area operativa. Puoi anche selezionare tutte le citta.': 'Filtre os imóveis por cidade. Você também pode selecionar todas.',
  'Seleziona tutti': 'Selecionar todos',
  'Canale': 'Canal',
  'Canali presenti nel mese visibile.': 'Canais presentes no mês exibido.',
  'Stato': 'Status',
  "Mostra solo i booking che contano per l'occupazione.": 'Mostra apenas as reservas que ocupam o imóvel.',
  'Disponibilita': 'Disponibilidade',
  'Disponibilità': 'Disponibilidade',
  'Mostra solo gli apartment con almeno una unita libera da oggi per il periodo selezionato.': 'Mostra apenas os imóveis livres a partir de hoje pelo período escolhido.',
  'Mostra tutti': 'Mostrar todos',
  'Liberi oggi': 'Livres hoje',
  'Liberi 2 notti': 'Livres 2 noites',
  'Liberi 3 notti': 'Livres 3 noites',
  'Liberi 7 notti': 'Livres 7 noites',
  'Liberi 14 notti': 'Livres 14 noites',

  // Stati e canali
  'Confermata': 'Confirmada',
  'Nuova': 'Nova',
  'Richiesta': 'Solicitação',
  'Blocco': 'Bloqueio',
  'Richiesta info': 'Pedido de informação',
  'Cancellata': 'Cancelada',
  'Diretto': 'Direta',
  'Blocco / interno': 'Bloqueio / interno',
  'Kekko / interno': 'Interno',
  'Altro': 'Outro',

  // Stati pagina
  'Caricamento calendario in corso…': 'Carregando o calendário…',
  'Nessuna prenotazione nel mese selezionato': 'Nenhuma reserva no mês selecionado',
  'Prova a cambiare mese o ad allargare i filtri per visualizzare altre strutture.': 'Tente mudar de mês ou ampliar os filtros.',
  'Errore di caricamento': 'Erro ao carregar',
  'Riprova': 'Tentar novamente',
  'Aggiornamento calendario disponibile': 'Nova versão do calendário disponível',
  'Aggiorna pagina': 'Recarregar página',
  'Controllo dati Beds24 consigliato': 'Dados possivelmente incompletos',
  "Il calendario sta mostrando dati di fallback o parziali, oppure l'ultimo sync prenotazioni ha avuto problemi. Le celle restano visibili, ma conviene ricontrollare questi avvisi.": 'O calendário pode estar mostrando dados parciais. Os dias continuam visíveis; se algo parecer errado, fale com a nossa equipe.',
  'Le celle chiuse non significano che le booking mancano: con i filtri attuali questo mese e vuoto. Se vuoi, cerco io il primo mese utile con prenotazioni.': 'Não há reservas neste mês com os filtros atuais. Podemos ir direto ao próximo mês com reservas.',
  'Cerco il prossimo mese…': 'Procurando o próximo mês…',
  'Vai al prossimo mese con prenotazioni': 'Ir para o próximo mês com reservas',
  'Vai alle prossime booking': 'Ir para as próximas reservas',
  'Nessuna prenotazione trovata nei prossimi 18 mesi con i filtri attuali.': 'Nenhuma reserva encontrada nos próximos 18 meses com os filtros atuais.',
  'Ricerca del prossimo mese con prenotazioni non riuscita': 'Não foi possível procurar o próximo mês com reservas',
  'Questa pagina del calendario e rimasta indietro. Aggiorna la pagina prima di salvare modifiche.': 'Esta página do calendário está desatualizada. Recarregue a página.',

  // Timeline
  'Strutture': 'Imóveis',
  'Heatmap occupazione giornaliera': 'Ocupação diária',
  'Solo int.': 'Só int.',
  'Espandi': 'Expandir',
  'Ospite': 'Hóspede',
  'Prenotazione': 'Reserva',
  'CHIUSURA': 'FECHADO',
  'BLOCCO': 'BLOQUEIO',
  'solo interno': 'somente interno',
  'non vendibile': 'indisponível',
  'disponibile': 'disponível',
  'con prenotazione': 'com reserva',
  'Non disponibile': 'Não disponível',
  'Non inviato da Booking.com (vedi Extranet o app Pulse)': 'Não enviado pelo Booking.com',
  'Fornito dall’ospite nel check-in': 'Informado pelo hóspede no check-in',
  'Email anonima Booking.com: il messaggio arriva all’ospite': 'E-mail anônimo do Booking.com: a mensagem chega ao hóspede',

  // Dettaglio prenotazione
  'Dettagli prenotazione': 'Detalhes da reserva',
  'Chiudi pannello': 'Fechar painel',
  'Chiudi': 'Fechar',
  'Chiudi modale': 'Fechar',
  'Apri dettagli': 'Abrir detalhes',
  'Identita': 'Identificação',
  'Email': 'E-mail',
  'Telefono': 'Telefone',
  'Soggiorno': 'Estadia',
  'Check-in': 'Check-in',
  'Check-out': 'Check-out',
  'Notti': 'Noites',
  'Adulti / bambini': 'Adultos / crianças',
  'Canale e stato': 'Canal e status',
  'Canale raw': 'Canal (origem)',
  'Canale normalizzato': 'Canal',
  'Alloggio': 'Imóvel',
  'Apartment': 'Imóvel',
  'Apartment ID': 'ID do imóvel',
  'Unita': 'Unidade',
  'Apartment unit ID': 'ID da unidade',
  'Tracciamento': 'Histórico',
  'Creato sorgente': 'Criada em',
  'Aggiornato sorgente': 'Atualizada em',
  'Sincronizzato': 'Sincronizada em',
  'Note': 'Observações',
  'Booking non trovata': 'Reserva não encontrada',

  // Conflitti (solo staff, per completezza)
  'Prenotazioni in conflitto': 'Reservas em conflito',
  'Nessun conflitto': 'Nenhum conflito',
  'Nessuna prenotazione in conflitto nel dataset corrente.': 'Nenhuma reserva em conflito.',
  'Motivo': 'Motivo',

  // Form (solo editor; tradotti per sicurezza)
  'Annulla': 'Cancelar',
  'Nuova prenotazione': 'Nova reserva',
  'Crea prenotazione': 'Criar reserva',
  'Adulti': 'Adultos',
  'Bambini': 'Crianças',
  'Nome': 'Nome',
  'Cognome': 'Sobrenome',
  'Appartamento / unità': 'Imóvel / unidade',
  'Le date selezionate sono già occupate.': 'As datas selecionadas já estão ocupadas.',
};

const PT_BR_PATTERNS = [
  [/^Dal (.+) al (.+)$/, (m) => `De ${m[1]} a ${m[2]}`],
  [/^(\d+) strutture$/, (m) => `${m[1]} ${m[1] === '1' ? 'imóvel' : 'imóveis'}`],
  [/^(\d+) unita$/, (m) => `${m[1]} unidades`],
  [/^(\d+|—) ospiti max$/, (m) => `até ${m[1]} hóspedes`],
  [/^(\d+) notti$/, (m) => `${m[1]} ${m[1] === '1' ? 'noite' : 'noites'}`],
  [/^(\d+) minuti fa$/, (m) => `há ${m[1]} minutos`],
  [/^(\d+) ore fa$/, (m) => `há ${m[1]} horas`],
  [/^min stay (\d+)$/, (m) => `estadia mínima ${m[1]}`],
  [/^Nessuna prenotazione visibile in (.+)$/, (m) => `Nenhuma reserva visível em ${m[1]}`],
  [/^Nessuna booking in (.+) per questo residence\.$/, (m) => `Nenhuma reserva em ${m[1]} para este imóvel.`],
  [/^(\d+) occupate su (\d+)(?:, (\d+) non vendibili)?$/, (m) => `${m[1]} ocupadas de ${m[2]}${m[3] ? `, ${m[3]} indisponíveis` : ''}`],
  [/^Espandi (.+)$/, (m) => `Expandir ${m[1]}`],
  [/^Chiudi (.+)$/, (m) => `Recolher ${m[1]}`],
  [/^Telefono: (.*)$/, (m) => `Telefone: ${translateString(m[1])}`],
  [/^(.*) \(dal check-in\)$/, (m) => `${translateString(m[1])} (do check-in)`],
  [/^(.+) \(((?:meno di un minuto|\d+ minut[oi]|\d+ or[ae]) fa)\)$/, (m) => `${m[1]} (${translateString(m[2])})`],
];

function dictionary() {
  return currentLocale === 'pt-BR' ? PT_BR : null;
}

export function normalizeLocale(value) {
  const raw = String(value || '').trim().toLowerCase().replace('_', '-');
  if (!raw) return null;
  if (raw === 'pt' || raw.startsWith('pt-')) return 'pt-BR';
  if (raw === 'it' || raw.startsWith('it-')) return 'it-IT';
  return null;
}

export function getLocaleTag() {
  return currentLocale;
}

export function isDefaultLocale() {
  return currentLocale === DEFAULT_LOCALE;
}

export function translateString(value) {
  const dict = dictionary();
  if (!dict || value == null) return value;
  const text = String(value);
  if (!text.trim()) return text;

  if (text.includes('\n')) {
    return text.split('\n').map((line) => translateString(line)).join('\n');
  }

  const lead = text.match(/^\s*/)[0];
  const trail = text.match(/\s*$/)[0];
  const core = text.trim();

  if (Object.prototype.hasOwnProperty.call(dict, core)) {
    return `${lead}${dict[core]}${trail}`;
  }

  for (const [pattern, replace] of PT_BR_PATTERNS) {
    const match = core.match(pattern);
    if (match) return `${lead}${replace(match)}${trail}`;
  }

  if (core.includes(' · ')) {
    const parts = core.split(' · ');
    const translated = parts.map((part) => translateString(part));
    if (translated.some((part, index) => part !== parts[index])) {
      return `${lead}${translated.join(' · ')}${trail}`;
    }
  }

  return text;
}

export const t = translateString;

function translateTextNode(node, { rememberStatic = false } = {}) {
  const original = node.nodeValue;
  const translated = translateString(original);
  if (translated !== original) {
    if (rememberStatic && !staticOriginals.has(node)) staticOriginals.set(node, original);
    node.nodeValue = translated;
  }
}

function translateElementAttributes(element, { rememberStatic = false } = {}) {
  for (const name of TRANSLATABLE_ATTRIBUTES) {
    if (!element.hasAttribute?.(name)) continue;
    const original = element.getAttribute(name);
    const translated = translateString(original);
    if (translated !== original) {
      if (rememberStatic) {
        const key = `${name}`;
        if (!staticOriginals.has(element)) staticOriginals.set(element, {});
        const store = staticOriginals.get(element);
        if (typeof store === 'object' && !(key in store)) store[key] = original;
      }
      element.setAttribute(name, translated);
    }
  }
}

export function translateTree(root, options = {}) {
  if (!dictionary() || !root) return;
  if (root.nodeType === Node.TEXT_NODE) {
    translateTextNode(root, options);
    return;
  }
  if (root.nodeType !== Node.ELEMENT_NODE && root.nodeType !== Node.DOCUMENT_NODE) return;
  if (root.nodeType === Node.ELEMENT_NODE) {
    if (['SCRIPT', 'STYLE'].includes(root.tagName)) return;
    translateElementAttributes(root, options);
  }
  const walker = document.createTreeWalker(
    root,
    NodeFilter.SHOW_ELEMENT | NodeFilter.SHOW_TEXT,
    {
      acceptNode(node) {
        if (node.nodeType === Node.ELEMENT_NODE && ['SCRIPT', 'STYLE'].includes(node.tagName)) {
          return NodeFilter.FILTER_REJECT;
        }
        return NodeFilter.FILTER_ACCEPT;
      },
    },
  );
  let node = walker.nextNode();
  while (node) {
    if (node.nodeType === Node.TEXT_NODE) translateTextNode(node, options);
    else translateElementAttributes(node, options);
    node = walker.nextNode();
  }
}

function startObserver() {
  if (observer || typeof MutationObserver === 'undefined') return;
  observer = new MutationObserver((mutations) => {
    for (const mutation of mutations) {
      if (mutation.type === 'childList') {
        mutation.addedNodes.forEach((node) => translateTree(node));
      } else if (mutation.type === 'characterData') {
        translateTextNode(mutation.target);
      } else if (mutation.type === 'attributes') {
        translateElementAttributes(mutation.target);
      }
    }
  });
  observer.observe(document.documentElement, {
    childList: true,
    subtree: true,
    characterData: true,
    attributes: true,
    attributeFilter: TRANSLATABLE_ATTRIBUTES,
  });
}

function stopObserver() {
  observer?.disconnect();
  observer = null;
}

function restoreStaticOriginals() {
  staticOriginals.forEach((original, node) => {
    if (node.nodeType === Node.TEXT_NODE) {
      node.nodeValue = original;
    } else if (node.nodeType === Node.ELEMENT_NODE && original && typeof original === 'object') {
      Object.entries(original).forEach(([name, value]) => node.setAttribute(name, value));
    }
  });
  staticOriginals.clear();
}

function patchDialogs() {
  if (alertPatched || typeof window === 'undefined') return;
  alertPatched = true;
  const nativeAlert = window.alert.bind(window);
  const nativeConfirm = window.confirm.bind(window);
  window.alert = (message) => nativeAlert(translateString(String(message ?? '')));
  window.confirm = (message) => nativeConfirm(translateString(String(message ?? '')));
}

function readUrlLocale() {
  try {
    const params = new URLSearchParams(window.location.search);
    return normalizeLocale(params.get('lang') || params.get('lingua'));
  } catch (_error) {
    return null;
  }
}

function readStoredLocale() {
  try {
    return normalizeLocale(window.localStorage.getItem(STORAGE_KEY));
  } catch (_error) {
    return null;
  }
}

function storeLocale(tag) {
  try {
    window.localStorage.setItem(STORAGE_KEY, tag);
  } catch (_error) {
    // storage non disponibile: nessun problema
  }
}

function readBrowserLocale() {
  const languages = Array.isArray(navigator.languages) && navigator.languages.length
    ? navigator.languages
    : [navigator.language];
  return normalizeLocale(languages.find((value) => normalizeLocale(value)) || '');
}

export function detectPreLoginLocale() {
  return readUrlLocale() || readStoredLocale() || readBrowserLocale() || DEFAULT_LOCALE;
}

export function resolveUserLocale(user) {
  return normalizeLocale(user?.app_metadata?.calendar_locale)
    || normalizeLocale(user?.user_metadata?.calendar_locale)
    || normalizeLocale(user?.user_metadata?.locale)
    || null;
}

export function applyLocale(tag, { persist = true } = {}) {
  const next = normalizeLocale(tag) || DEFAULT_LOCALE;
  const previous = currentLocale;
  currentLocale = next;
  document.documentElement.setAttribute('lang', next === 'pt-BR' ? 'pt-BR' : 'it');
  if (persist) storeLocale(next);

  if (next === DEFAULT_LOCALE) {
    stopObserver();
    if (previous !== DEFAULT_LOCALE) restoreStaticOriginals();
    return next;
  }

  patchDialogs();
  translateTree(document.documentElement, { rememberStatic: true });
  document.title = translateString(document.title);
  startObserver();
  return next;
}

export function initLocale() {
  return applyLocale(detectPreLoginLocale(), { persist: false });
}
