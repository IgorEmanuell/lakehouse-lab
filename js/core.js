/* Núcleo: motor (worker), estado salvo, roteamento, editor de código, renderização de saídas e markdown. */
'use strict';
const A = window.A = {};
const $ = (s, r = document) => r.querySelector(s);
const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
A.esc = esc; A.$ = $;
A.uid = () => Math.random().toString(36).slice(2, 10);

/* ---------- ícones ---------- */
const P = {
  home: '<path d="M3 11l9-7 9 7v9a1 1 0 0 1-1 1h-5v-6H9v6H4a1 1 0 0 1-1-1z"/>',
  learn: '<path d="M4 5a2 2 0 0 1 2-2h13v16H6a2 2 0 0 0-2 2z"/><path d="M4 19V5"/><path d="M8 7h7M8 11h5"/>',
  nb: '<rect x="4" y="3" width="16" height="18" rx="2"/><path d="M8 8h8M8 12h8M8 16h5"/>',
  quiz: '<circle cx="12" cy="12" r="9"/><path d="M9.5 9.5a2.5 2.5 0 1 1 3.5 2.3c-.7.3-1 .8-1 1.5V14"/><circle cx="12" cy="17.2" r=".6" fill="currentColor"/>',
  ws: '<rect x="3" y="3" width="7" height="7" rx="1.5"/><rect x="14" y="3" width="7" height="7" rx="1.5"/><rect x="3" y="14" width="7" height="7" rx="1.5"/><rect x="14" y="14" width="7" height="7" rx="1.5"/>',
  play: '<path d="M7 5l12 7-12 7z" fill="currentColor"/>',
  more: '<circle cx="5" cy="12" r="1.6" fill="currentColor"/><circle cx="12" cy="12" r="1.6" fill="currentColor"/><circle cx="19" cy="12" r="1.6" fill="currentColor"/>',
  plus: '<path d="M12 5v14M5 12h14"/>',
  table: '<rect x="3" y="4" width="18" height="16" rx="2"/><path d="M3 9h18M9 9v11"/>',
  folder: '<path d="M3 7a2 2 0 0 1 2-2h4l2 2h8a2 2 0 0 1 2 2v8a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2z"/>',
  file: '<path d="M6 3h8l4 4v14H6z"/><path d="M14 3v4h4"/>',
  db: '<ellipse cx="12" cy="6" rx="7" ry="3"/><path d="M5 6v12c0 1.7 3.1 3 7 3s7-1.3 7-3V6"/><path d="M5 12c0 1.7 3.1 3 7 3s7-1.3 7-3"/>',
  fn: '<path d="M10 20c2 0 2-2 2.5-6S14 4 16 4M8 10h7"/>',
  view: '<path d="M2 12s3.5-6 10-6 10 6 10 6-3.5 6-10 6S2 12 2 12z"/><circle cx="12" cy="12" r="2.5"/>',
  back: '<path d="M15 5l-7 7 7 7"/>',
  up: '<path d="M6 15l6-6 6 6"/>', down: '<path d="M6 9l6 6 6-6"/>',
  trash: '<path d="M4 7h16M9 7V4h6v3M6 7l1 13h10l1-13"/>',
  check: '<path d="M5 12l5 5 9-10"/>',
  term: '<rect x="3" y="4" width="18" height="16" rx="2"/><path d="M7 9l3 3-3 3M12 15h5"/>',
  stream: '<path d="M3 8c3 0 3 3 6 3s3-3 6-3 3 3 6 3M3 15c3 0 3 3 6 3s3-3 6-3 3 3 6 3"/>',
};
A.icon = (n, extra = '') => `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" ${extra}>${P[n] || ''}</svg>`;

/* ---------- toast e folhas ---------- */
let toastT;
A.toast = (m, ms = 2600) => { const t = $('#toast'); t.textContent = m; t.style.display = 'block'; clearTimeout(toastT); toastT = setTimeout(() => t.style.display = 'none', ms); };
A.sheet = (html, onMount) => {
  const bg = document.createElement('div'); bg.className = 'sheet-bg';
  bg.innerHTML = `<div class="sheet" role="dialog" aria-modal="true">${html}</div>`;
  bg.addEventListener('click', e => { if (e.target === bg) bg.remove(); });
  document.body.appendChild(bg);
  const close = () => bg.remove();
  onMount && onMount(bg.firstChild, close);
  return close;
};
A.ask = (title, value, cb) => A.sheet(`<h3>${esc(title)}</h3><input type="text" id="askv" value="${esc(value || '')}" autocapitalize="off" autocorrect="off"><div class="row" style="margin-top:12px;justify-content:flex-end"><button class="btn" data-x>Cancelar</button><button class="btn pri" data-ok>OK</button></div>`,
  (el, close) => { const i = $('#askv', el); i.focus(); i.select(); const ok = () => { const v = i.value.trim(); close(); if (v) cb(v); };
    $('[data-ok]', el).onclick = ok; $('[data-x]', el).onclick = close; i.onkeydown = e => { if (e.key === 'Enter') ok(); }; });
A.confirm = (title, msg, cb, label = 'Confirmar') => A.sheet(`<h3>${esc(title)}</h3><p class="muted">${esc(msg)}</p><div class="row" style="justify-content:flex-end;margin-top:12px"><button class="btn" data-x>Cancelar</button><button class="btn pri" data-ok>${esc(label)}</button></div>`,
  (el, close) => { $('[data-ok]', el).onclick = () => { close(); cb(); }; $('[data-x]', el).onclick = close; });

/* ---------- estado salvo ---------- */
const KEY = 'lakehouse-lab.ui.v1';
A.S = null;
/* O progresso fica em dois lugares: localStorage (rápido) e IndexedDB (sem o limite de ~5 MB e mais
   resistente à limpeza automática do navegador). Ao abrir, vale a cópia salva mais recentemente. */
const UIDB = () => new Promise((res, rej) => { try { const r = indexedDB.open('lakehouse-lab-ui', 1); r.onupgradeneeded = () => r.result.createObjectStore('kv'); r.onsuccess = () => res(r.result); r.onerror = () => rej(r.error); } catch (e) { rej(e); } });
const idbGet = async k => { try { const d = await UIDB(); return await new Promise(res => { const t = d.transaction('kv').objectStore('kv').get(k); t.onsuccess = () => res(t.result || null); t.onerror = () => res(null); }); } catch (e) { return null; } };
const idbSet = async (k, v) => { try { const d = await UIDB(); await new Promise(res => { const t = d.transaction('kv', 'readwrite'); t.objectStore('kv').put(v, k); t.oncomplete = res; t.onerror = res; }); } catch (e) {} };
A.load = async () => {
  let ls = null; try { ls = JSON.parse(localStorage.getItem(KEY) || 'null'); } catch (e) { ls = null; }
  let db = null; try { const raw = await idbGet(KEY); db = raw ? JSON.parse(raw) : null; } catch (e) { db = null; }
  A.S = (db && (!ls || (db.savedAt || 0) >= (ls.savedAt || 0))) ? db : ls;
  try { if (navigator.storage && navigator.storage.persist) navigator.storage.persist().catch(() => {}); } catch (e) {}
};
let saveT;
const slim = S => { const c = JSON.parse(JSON.stringify(S)); for (const nb of Object.values(c.notebooks || {})) for (const cell of nb.cells || []) delete cell.out; return c; };
A.saveNow = () => {
  clearTimeout(saveT); if (!A.S) return;
  A.S.savedAt = Date.now();
  let txt; try { txt = JSON.stringify(A.S); } catch (e) { return; }
  idbSet(KEY, txt);
  try { localStorage.setItem(KEY, txt); } catch (e) { try { localStorage.setItem(KEY, JSON.stringify(slim(A.S))); } catch (_) {} }
};
A.save = () => { clearTimeout(saveT); saveT = setTimeout(A.saveNow, 300); };
document.addEventListener('visibilitychange', () => { if (document.visibilityState === 'hidden') A.saveNow(); });
window.addEventListener('pagehide', () => A.saveNow());

/* ---------- motor ---------- */
let W = null, seq = 0; const pend = new Map();
A.ready = false; A.busy = 0;
A.call = (fn, ...args) => new Promise((res, rej) => {
  if (!W) return rej(new Error('Motor não iniciado'));
  const id = ++seq; pend.set(id, { res, rej }); A.busy++; A.status();
  W.postMessage({ id, fn, args });
});
/* O motor roda num Web Worker criado a partir de um blob (herda as regras da página).
   Se o navegador recusar, roda na própria página como plano B. */
A.engineMode = null; A.engineMsg = 'Iniciando…'; A.engineError = null;
const BASE_URL = new URL('./', location.href).href;
A.SITE = /github\.io$/.test(location.hostname) || ['localhost', '127.0.0.1'].includes(location.hostname);
async function blobWorker() {
  if (A.SITE) return new Worker('worker.js');
  const r = await fetch('worker.js'); if (!r.ok) throw new Error('worker.js ' + r.status);
  const blob = new Blob(['self.ENGINE_BASE=' + JSON.stringify(BASE_URL) + ';\n' + await r.text()], { type: 'text/javascript' });
  return new Worker(URL.createObjectURL(blob));
}
async function pageEngine() {
  if (!window.ENGINE_HANDLE) await new Promise((res, rej) => { const s = document.createElement('script'); s.src = 'worker.js'; s.onload = res; s.onerror = () => rej(new Error('worker.js')); document.head.appendChild(s); });
  const fw = { onmessage: null, onerror: null, terminate() {}, postMessage(d) { setTimeout(() => window.ENGINE_HANDLE(d, m => fw.onmessage && fw.onmessage({ data: m })), 0); } };
  return fw;
}
A.engineLog = []; let lastBeat = 0;
const logEng = m => { A.engineLog.push(new Date().toTimeString().slice(0, 8) + ' ' + m); if (A.engineLog.length > 60) A.engineLog.shift(); };
const bootUI = (msg, pct) => { lastBeat = Date.now(); logEng(msg); A.engineMsg = msg; const m = $('#bootmsg'); if (m) m.textContent = msg; if (pct !== undefined) $('#bootbar').style.width = pct + '%'; const b = $('#engbanner'); if (b) b.querySelector('span').textContent = msg; };
async function bootWith(mode, fresh) {
  if (W) { try { W.terminate(); } catch (e) {} }
  pend.forEach(p => p.rej(new Error('Motor reiniciado'))); pend.clear(); A.busy = 0;
  W = mode === 'page' ? await pageEngine() : await blobWorker();
  A.engineMode = mode;
  W.onmessage = ev => {
    const d = ev.data;
    if (d.type === 'progress') { bootUI(d.msg, d.pct); return; }
    const p = pend.get(d.id); if (!p) return; pend.delete(d.id); A.busy = Math.max(0, A.busy - 1); A.status();
    d.ok ? p.res(d.result) : p.rej(new Error(d.error));
  };
  const crashed = new Promise((_, rej) => { W.onerror = e => { if (e.preventDefault) e.preventDefault(); rej(new Error('O worker parou: ' + (e.message || 'erro desconhecido'))); }; });
  // vigia: se o motor ficar sem dar sinal, desiste deste modo e tenta o outro
  lastBeat = Date.now(); let beats = 0; const started = Date.now();
  const W0 = W;
  const watchdog = new Promise((_, rej) => { const t = setInterval(() => {
    if (W !== W0) return clearInterval(t);
    const quiet = (Date.now() - lastBeat) / 1000;
    const limit = /Baixando/.test(A.engineMsg) ? 150 : A.engineMsg === 'Iniciando…' || /Preparando o modo/.test(A.engineMsg) ? 20 : 120;
    if (quiet > limit) { clearInterval(t); rej(new Error(`travou em "${A.engineMsg}" por ${Math.round(quiet)} s (modo ${mode === 'page' ? 'página' : 'worker'})`)); }
  }, 2000); });
  bootUI(mode === 'page' ? 'Preparando o modo na própria página…' : 'Preparando o modo worker…');
  return Promise.race([A.call('boot', !!fresh), crashed, watchdog]);
}
A.startEngine = async (fresh) => {
  A.ready = false; A.engineError = null; A.status();
  const bootBox = $('#boot'); bootBox.style.display = (!A.S || !A.S.bootSeen) ? 'flex' : 'none';
  $('#bootretry').style.display = 'none';
  bootUI('Iniciando…', 3);
  let pref = null; try { pref = localStorage.getItem('lakehouse-lab.engine'); } catch (e) {}
  const order = pref === 'page' ? ['page', 'worker'] : ['worker', 'page'];
  let lastErr = null;
  for (const mode of order) {
    try {
      const info = await bootWith(mode, fresh);
      A.ready = true; A.status(); bootBox.style.display = 'none';
      try { localStorage.setItem('lakehouse-lab.engine', mode); } catch (e) {}
      if (A.S) { A.S.bootSeen = true; A.save(); }
      A.syncNotebooks(true);
      if (info && info.restoreError) A.toast('Não deu para restaurar o ambiente salvo; comecei um novo.');
      A.onEngine && A.onEngine();
      return info;
    } catch (e) {
      lastErr = e; logEng('Falhou (' + mode + '): ' + e.message); try { console.error('[motor] ' + mode + ': ' + e.message); } catch (_) {}
      bootUI(mode === 'worker' ? 'Tentando outro modo de execução…' : 'Falhou: ' + e.message);
    }
  }
  A.engineError = lastErr ? lastErr.message : 'erro desconhecido';
  bootUI('Falha: ' + A.engineError);
  $('#bootretry').style.display = 'inline-flex';
  A.status(); A.onEngine && A.onEngine();
  throw lastErr;
};
/* chame antes de executar código: mostra o estado do motor em vez de esperar em silêncio */
A.needEngine = () => {
  if (A.ready) return true;
  A.sheet(`<h3>${A.engineError ? 'O motor não conseguiu ligar' : 'O motor está ligando'}</h3>
    <p class="muted">${esc(A.engineError ? A.engineError : A.engineMsg)}</p>
    <details style="margin-top:8px"><summary class="small">Registro do motor (para me mandar se der problema)</summary><pre class="static mono" style="white-space:pre-wrap;font-size:12px;max-height:200px;overflow:auto">${esc(A.engineLog.join('\n'))}</pre><button class="btn sm" data-copy>Copiar registro</button></details>
    ${A.engineError ? '<p class="small muted">O app baixa o Python (cerca de 12 MB) do CDN cdn.jsdelivr.net na primeira vez. Wi-Fi ou 4G estáveis ajudam; depois fica em cache.</p>' : '<p class="small muted">Na primeira abertura leva de 10 a 40 segundos no iPhone. Você pode continuar lendo enquanto isso.</p>'}
    <div class="row" style="justify-content:flex-end;margin-top:12px"><button class="btn" data-x>Fechar</button>${A.engineError ? '<button class="btn pri" data-ok>Tentar de novo</button>' : ''}</div>`,
    (el, close) => { $('[data-x]', el).onclick = close; $('[data-copy]', el).onclick = () => { try { navigator.clipboard.writeText(A.engineLog.join('\n')).then(() => A.toast('Registro copiado'), () => A.toast('Não deu para copiar')); } catch (e) { A.toast('Não deu para copiar'); } }; const ok = $('[data-ok]', el); if (ok) ok.onclick = () => { close(); A.startEngine(false).catch(() => {}); }; });
  return false;
};
A.status = () => {
  const d = $('#engdot'); if (!d) return;
  d.className = 'dot ' + (A.engineError ? 'bad' : !A.ready ? '' : A.busy ? '' : 'ok');
  d.title = A.engineError ? 'Motor com falha' : !A.ready ? 'Motor iniciando' : A.busy ? 'Executando' : 'Motor pronto';
  const lab = $('#englab'); if (lab) lab.textContent = A.engineError ? 'Motor parado' : !A.ready ? 'Ligando…' : A.busy ? 'Executando' : 'Pronto';
  const stop = $('#stopbtn'); if (stop) stop.style.display = A.ready && A.busy ? 'inline-flex' : 'none';
};
A.stop = () => A.confirm('Parar execução', 'O motor será reiniciado e o estado volta ao último salvamento automático. Tabelas criadas depois dele podem se perder.', () => A.startEngine(false).catch(() => {}), 'Parar e reiniciar');
let persistT;
A.persist = () => { clearTimeout(persistT); persistT = setTimeout(() => { if (A.ready) A.call('save').catch(() => {}); }, 2500); };
let nbDirty = true;
A.nbChanged = () => { nbDirty = true; A.save(); };
A.syncNotebooks = (force) => {
  if (!A.ready || (!nbDirty && !force)) return Promise.resolve();
  nbDirty = false;
  const out = {};
  for (const [id, nb] of Object.entries(A.S.notebooks)) out[id] = { name: nb.name, path: '/Workspace/Users/igor@estudo.dev/' + nb.name, cells: nb.cells.map(c => ({ lang: c.lang, code: c.code })) };
  return A.call('set_notebooks', JSON.stringify(out)).catch(() => {});
};
A.run = async (code, lang, nb) => {
  await A.syncNotebooks();
  const r = await A.call('cell', code, lang, nb);
  A.persist();
  A.afterRun(r);
  return r;
};
let tickT = null;
A.afterRun = (r) => {
  const active = (r && r.streams || []).some(s => s.active);
  if (active && !tickT) tickT = setInterval(async () => {
    if (!A.ready || A.busy) return;
    try { const t = await A.call('tick'); if (!(t.streams || []).some(s => s.active)) { clearInterval(tickT); tickT = null; } if (t.n) A.toast(`Streams processaram ${t.n} micro-batch(es) novo(s).`); } catch (e) {}
  }, 5000);
};

/* ---------- destaque de sintaxe ---------- */
const PYK = new Set('False None True and as assert async await break class continue def del elif else except finally for from global if import in is lambda nonlocal not or pass raise return try while with yield print'.split(' '));
const SQLK = new Set(('select from where group by order having limit as and or not in is null like ilike rlike between case when then else end join left right inner outer full cross semi anti on using union all distinct create replace table view temp temporary or if exists drop insert into values overwrite update set delete merge matched source target with recursive describe detail history extended show tables schemas catalogs databases volumes functions grants grant revoke to all privileges use catalog schema database alter add column columns rename comment tblproperties location partitioned clustered cluster zorder optimize vacuum retain hours restore version timestamp of copy fileformat format_options copy_options pattern files stream streaming live materialized refresh constraint expect violation fail drop row primary key foreign check default generated always identity function returns return language sql explain asc desc nulls first last over partition window rows range unbounded preceding following current lateral explode pivot for apply changes auto cdc flow keys sequence stored scd type track mask filter policy volume external managed owner undrop truncate cast try_cast struct array map true false interval at deny tags').split(' '));
function hl(code, lang) {
  const isSql = lang === 'sql' || /^\s*%sql/.test(code);
  const keys = isSql ? SQLK : PYK;
  const re = /(#[^\n]*|--[^\n]*)|("""[\s\S]*?(?:"""|$)|'''[\s\S]*?(?:'''|$)|"(?:\\.|[^"\\\n])*"?|'(?:\\.|[^'\\\n])*'?|`[^`\n]*`?)|(\b\d+(?:\.\d+)?[LDdl]?\b)|(%\w+)|([A-Za-z_][\w]*)(\s*\()?|([\s\S])/g;
  let out = '', m;
  while ((m = re.exec(code))) {
    if (m[1]) { const isCom = isSql ? m[1].startsWith('--') || (m[1].startsWith('#') && false) : m[1].startsWith('#'); out += isCom ? `<span class="tk-c">${esc(m[1])}</span>` : esc(m[1]); }
    else if (m[2]) out += `<span class="tk-s">${esc(m[2])}</span>`;
    else if (m[3]) out += `<span class="tk-n">${esc(m[3])}</span>`;
    else if (m[4]) out += `<span class="tk-m">${esc(m[4])}</span>`;
    else if (m[5]) { const w = m[5]; const k = keys.has(isSql ? w.toLowerCase() : w); out += k ? `<span class="tk-k">${esc(w)}</span>` : (m[6] ? `<span class="tk-f">${esc(w)}</span>` : esc(w)); if (m[6]) out += esc(m[6]); }
    else out += esc(m[7]);
  }
  return out + '\n';
}
A.hl = hl;

/* ---------- editor ---------- */
A.editor = (host, { code = '', lang = 'python', onChange, onRun, placeholder = '' } = {}) => {
  host.classList.add('ed');
  host.innerHTML = `<pre aria-hidden="true"></pre><textarea spellcheck="false" autocapitalize="off" autocomplete="off" autocorrect="off" aria-label="Editor de código"></textarea>${placeholder ? `<div class="ph">${esc(placeholder)}</div>` : ''}`;
  const pre = host.firstChild, ta = host.children[1], ph = host.children[2];
  ta.value = code;
  const paint = () => { pre.innerHTML = hl(ta.value, ed.lang); if (ph) ph.style.display = ta.value ? 'none' : 'block'; };
  const ed = { ta, lang, set(v) { ta.value = v; paint(); }, get: () => ta.value, setLang(l) { ed.lang = l; paint(); }, onRun };
  ta.addEventListener('input', () => { A.fixQuotes(ta); paint(); onChange && onChange(ta.value); });
  ta.addEventListener('keydown', e => {
    if (e.key === 'Tab') { e.preventDefault(); A.insert(ta, '    '); }
    else if (e.key === 'Enter' && (e.shiftKey || e.metaKey || e.ctrlKey)) { e.preventDefault(); ed.onRun && ed.onRun(); }
    else if (e.key === 'Enter') { const s = ta.selectionStart; const line = ta.value.slice(0, s).split('\n').pop(); const ind = (line.match(/^\s*/) || [''])[0] + (/[:(\[{]\s*$/.test(line) && ed.lang !== 'sql' ? '    ' : ''); e.preventDefault(); A.insert(ta, '\n' + ind); }
  });
  ta.addEventListener('focus', () => A.keys.show(ed));
  ta.addEventListener('blur', () => setTimeout(() => { if (document.activeElement !== ta) A.keys.hide(ed); }, 150));
  paint();
  return ed;
};
/* o teclado do iPhone troca aspas retas por “curvas”, o que quebra o código: desfaz na hora */
const SMART = { '\u201c': '"', '\u201d': '"', '\u201e': '"', '\u201f': '"', '\u2033': '"', '\u2018': "'", '\u2019': "'", '\u201a': "'", '\u201b': "'", '\u2032': "'", '\u2013': '-', '\u2014': '--', '\u2026': '...', '\u00a0': ' ' };
const SMART_RE = /[\u201c-\u201f\u2018-\u201b\u2032\u2033\u2013\u2014\u2026\u00a0]/g;
A.fixQuotes = el => {
  const v = el.value; if (!SMART_RE.test(v)) return; SMART_RE.lastIndex = 0;
  const pos = el.selectionStart ?? v.length;
  const fix = t => t.replace(SMART_RE, c => SMART[c]);
  const before = fix(v.slice(0, pos));
  el.value = before + fix(v.slice(pos));
  try { el.selectionStart = el.selectionEnd = before.length; } catch (e) {}
};
document.addEventListener('input', e => { const t = e.target; if (t && t.matches && t.matches('[data-code], .terminput input, textarea.plain.mono, .widgets input')) A.fixQuotes(t); }, true);
A.insert = (ta, text, back = 0) => {
  const s = ta.selectionStart, e = ta.selectionEnd;
  ta.setRangeText(text, s, e, 'end');
  if (back) ta.selectionStart = ta.selectionEnd = ta.selectionStart - back;
  ta.dispatchEvent(new Event('input'));
};

/* barra de símbolos acima do teclado (iPhone) */
A.keys = (() => {
  let cur = null, el, sg;
  const K = [['⇥', '    '], ['(', '()', 1], [')', ')'], ['[', '[]', 1], [']', ']'], ['{', '{}', 1], ['"', '""', 1], ["'", "''", 1], [':', ':'], ['.', '.'], [',', ', '], ['_', '_'], ['=', ' = '], ['*', '*'], ['#', '# '], ['`', '``', 1], ['%', '%'], ['<', '<'], ['>', '>'], ['|', '|']];
  function place() {
    if (!el.classList.contains('on')) return;
    const vv = window.visualViewport;
    const off = vv ? Math.max(0, window.innerHeight - vv.height - vv.offsetTop) : 0;
    el.style.bottom = off + 'px';
    sg.style.bottom = (off + el.offsetHeight + 6) + 'px';
  }
  function init() {
    el = $('#keys'); sg = $('#sugg');
    el.innerHTML = `<button class="run" data-run>▶ Rodar</button><button data-sug title="Sugestões">abc…</button>` + K.map((k, i) => `<button data-k="${i}">${esc(k[0])}</button>`).join('') + `<button data-hide aria-label="Fechar teclado">⌄</button>`;
    el.addEventListener('pointerdown', e => e.preventDefault());
    el.addEventListener('click', e => {
      const b = e.target.closest('button'); if (!b || !cur) return;
      if (b.dataset.run !== undefined) { cur.ta.blur(); cur.onRun && cur.onRun(); return; }
      if (b.dataset.hide !== undefined) { cur.ta.blur(); return; }
      if (b.dataset.sug !== undefined) { suggest(); return; }
      const k = K[+b.dataset.k]; A.insert(cur.ta, k[1], k[2] || 0);
    });
    sg.addEventListener('pointerdown', e => e.preventDefault());
    if (window.visualViewport) { visualViewport.addEventListener('resize', place); visualViewport.addEventListener('scroll', place); }
  }
  async function suggest() {
    const ta = cur.ta; const before = ta.value.slice(0, ta.selectionStart); const m = before.match(/[\w.]+$/); const pref = m ? m[0] : '';
    let items = [];
    try { items = A.ready ? await A.call('complete', pref, cur.nb || 'scratch') : []; } catch (e) {}
    const sqlWords = ['SELECT', 'FROM', 'WHERE', 'GROUP BY', 'ORDER BY', 'CREATE OR REPLACE TABLE', 'MERGE INTO', 'COPY INTO', 'DESCRIBE HISTORY', 'read_files(', 'spark.read', 'spark.readStream', 'spark.table(', 'display(', 'dbutils.fs.ls(', 'from pyspark.sql import functions as F'];
    const low = pref.toLowerCase();
    items = items.concat(sqlWords.filter(w => w.toLowerCase().startsWith(low) && low.length > 0)).slice(0, 25);
    if (!items.length) { A.toast('Sem sugestões para "' + pref + '"'); return; }
    sg.innerHTML = items.map(i => `<button>${esc(i)}</button>`).join('');
    sg.style.display = 'block'; place();
    sg.onclick = e => { const b = e.target.closest('button'); if (!b) return; const v = b.textContent; ta.setSelectionRange(ta.selectionStart - pref.length, ta.selectionStart); A.insert(ta, v); sg.style.display = 'none'; };
  }
  return {
    init,
    show(ed) { cur = ed; el.classList.add('on'); place(); setTimeout(place, 350); },
    hide(ed) { if (cur === ed) { el.classList.remove('on'); sg.style.display = 'none'; } },
  };
})();

/* ---------- saídas ---------- */
const TYPE_LABEL = t => { t = (t || '').toLowerCase(); if (/int|long|short|byte/.test(t)) return '123'; if (/double|float|decimal/.test(t)) return '1.2'; if (/timestamp/.test(t)) return 'ts'; if (/date/.test(t)) return 'date'; if (/bool/.test(t)) return 't/f'; if (/array/.test(t)) return '[ ]'; if (/struct|map/.test(t)) return '{ }'; return 'abc'; };
A.table = (o, limit = 200) => {
  const isNum = (o.types || []).map(t => /int|long|double|float|decimal|short|byte/.test(t || ''));
  const rows = o.rows.slice(0, limit);
  const head = o.cols.map((c, i) => `<th>${esc(c)}<span class="typ">${TYPE_LABEL(o.types && o.types[i])}</span></th>`).join('');
  const body = rows.map(r => '<tr>' + r.map((v, i) => v === null ? '<td class="null">null</td>' : `<td class="${isNum[i] ? 'n' : ''}">${esc(v.length > 300 ? v.slice(0, 300) + '…' : v)}</td>`).join('') + '</tr>').join('');
  return `<div class="tbl"><table class="t"><thead><tr><th>#</th>${head}</tr></thead><tbody>${body.replace(/<tr>/g, (() => { let n = 0; return () => `<tr><td class="n muted">${++n}</td>`; })())}</tbody></table></div>
    <div class="meta"><span>${o.rows.length}${o.trunc ? '+' : ''} linha${o.rows.length === 1 ? '' : 's'}${o.trunc ? ' (exibindo as primeiras 1.000)' : ''}</span>${o.rows.length > limit ? `<button class="btn sm ghost" data-more>Mostrar todas</button>` : ''}</div>`;
};
A.renderOut = (host, r) => {
  if (!r) { host.innerHTML = ''; host.style.display = 'none'; return; }
  const parts = [];
  for (const o of r.outputs || []) {
    if (o.t === 'text') parts.push(`<pre class="txt">${esc(o.v.replace(/\n$/, ''))}</pre>`);
    else if (o.t === 'table') parts.push(`<div data-tbl="${parts.length}">${A.table(o)}</div>`);
    else if (o.t === 'error') parts.push(`<div class="err"><b>${esc(o.ename)}</b><pre>${esc(o.msg)}</pre>${o.where ? `<pre class="muted">${esc(o.where)}</pre>` : ''}</div>`);
    else if (o.t === 'md') parts.push(`<div class="md">${A.md(o.v)}</div>`);
    else if (o.t === 'note') parts.push(`<div class="note">${esc(o.v)}</div>`);
    else if (o.t === 'ok') parts.push(`<div class="note">OK</div>`);
    else if (o.t === 'dfvar') parts.push(`<div class="dfv">${esc(o.v)}</div>`);
    else if (o.t === 'html') parts.push(`<iframe sandbox="" style="width:100%;border:1px solid var(--line);border-radius:8px;min-height:120px;background:#fff" srcdoc="${esc(o.v)}"></iframe>`);
  }
  for (const d of r.dfvars || []) parts.push(`<div class="dfv">▸ <b>${esc(d.name)}</b>: pyspark.sql.connect.DataFrame = [${esc(d.schema)}]${d.stream ? ' <span class="badge acc">streaming</span>' : ''}</div>`);
  const act = (r.streams || []).filter(s => s.active);
  if (act.length) parts.push(`<div class="meta"><span class="badge acc">${act.length} stream${act.length > 1 ? 's' : ''} ativo${act.length > 1 ? 's' : ''}</span><span>novos dados são processados automaticamente a cada 5 s</span></div>`);
  if (r.secs !== undefined) parts.push(`<div class="meta"><span>Comando levou ${r.secs < 1 ? (r.secs * 1000).toFixed(0) + ' ms' : r.secs.toFixed(2) + ' s'}</span>${r.user && r.user !== 'igor@estudo.dev' ? `<span>como ${esc(r.user)}</span>` : ''}</div>`);
  host.innerHTML = parts.join('');
  host.style.display = parts.length ? 'block' : 'none';
  host.querySelectorAll('[data-more]').forEach(b => b.onclick = () => { const wrap = b.closest('[data-tbl]'); const tables = (r.outputs || []).filter(o => o.t === 'table'); const idx = [...host.querySelectorAll('[data-tbl]')].indexOf(wrap); wrap.innerHTML = A.table(tables[idx], 1000); });
};
A.trimOut = r => { if (!r) return r; const c = JSON.parse(JSON.stringify(r)); for (const o of c.outputs || []) { if (o.t === 'table' && o.rows.length > 200) { o.rows = o.rows.slice(0, 200); o.trunc = true; } if (o.t === 'text' && o.v.length > 20000) o.v = o.v.slice(0, 20000) + '\n…'; } delete c.widgets; return c; };

/* ---------- markdown ---------- */
A.inline = s => { const codes = []; let t = esc(s).replace(/`([^`]+)`/g, (m, c) => { codes.push(c); return '\u0000' + (codes.length - 1) + '\u0000'; });
  t = t.replace(/\*\*([^*]+)\*\*/g, '<b>$1</b>').replace(/(^|[\s(>])\*([^*\s][^*]*?)\*(?=[\s.,;:!?)<]|$)/g, '$1<i>$2</i>').replace(/\[([^\]]+)\]\((https?:[^)]+)\)/g, '<a href="$2" target="_blank" rel="noopener">$1</a>');
  return t.replace(/\u0000(\d+)\u0000/g, (m, i) => '<code>' + codes[+i] + '</code>'); };
A.md = (src, opts = {}) => {
  const lines = src.replace(/\r/g, '').split('\n');
  let html = '', i = 0, blocks = [];
  const para = [];
  const flush = () => { if (para.length) { html += `<p>${A.inline(para.join(' '))}</p>`; para.length = 0; } };
  while (i < lines.length) {
    const l = lines[i];
    const fence = l.match(/^```(\w*)\s*(.*)$/);
    if (fence) {
      flush();
      const body = []; i++;
      while (i < lines.length && !/^```\s*$/.test(lines[i])) body.push(lines[i++]);
      i++;
      const lang = fence[1] || 'text', attrs = fence[2] || '';
      const code = body.join('\n');
      if (opts.codeblock && (lang === 'python' || lang === 'sql') && !/norun/.test(attrs)) { blocks.push({ lang, code }); html += `<div data-cb="${blocks.length - 1}"></div>`; }
      else html += `<pre class="static mono">${hl(code, lang === 'sql' ? 'sql' : 'python')}</pre>`;
      continue;
    }
    if (/^#{1,4} /.test(l)) { flush(); const n = l.match(/^#+/)[0].length; html += `<h${n + 1}>${A.inline(l.replace(/^#+ /, ''))}</h${n + 1}>`; i++; continue; }
    if (/^\|/.test(l)) {
      flush(); const rows = [];
      while (i < lines.length && /^\|/.test(lines[i])) rows.push(lines[i++]);
      const cells = r => r.replace(/^\||\|$/g, '').split('|').map(c => c.trim());
      const head = cells(rows[0]); const data = rows.slice(2).map(cells);
      html += `<div class="scroll"><table><thead><tr>${head.map(h => `<th>${A.inline(h)}</th>`).join('')}</tr></thead><tbody>${data.map(r => `<tr>${r.map(c => `<td>${A.inline(c)}</td>`).join('')}</tr>`).join('')}</tbody></table></div>`;
      continue;
    }
    if (/^\s*[-*] /.test(l) || /^\s*\d+\. /.test(l)) {
      flush(); const ordered = /^\s*\d+\. /.test(l); const items = [];
      while (i < lines.length && (/^\s*[-*] /.test(lines[i]) || /^\s*\d+\. /.test(lines[i]) || /^\s{2,}\S/.test(lines[i]))) {
        if (/^\s{2,}[-*] /.test(lines[i]) && items.length) items[items.length - 1] += '<ul><li>' + A.inline(lines[i].replace(/^\s*[-*] /, '')) + '</li></ul>';
        else if (/^\s*([-*]|\d+\.) /.test(lines[i])) items.push(A.inline(lines[i].replace(/^\s*([-*]|\d+\.) /, '')));
        else items[items.length - 1] += ' ' + A.inline(lines[i].trim());
        i++;
      }
      html += `<${ordered ? 'ol' : 'ul'}>${items.map(x => `<li>${x}</li>`).join('').replace(/<\/ul><ul>/g, '')}</${ordered ? 'ol' : 'ul'}>`;
      continue;
    }
    if (/^> /.test(l)) { flush(); const q = []; while (i < lines.length && /^> ?/.test(lines[i])) q.push(lines[i++].replace(/^> ?/, '')); html += `<blockquote>${A.inline(q.join(' '))}</blockquote>`; continue; }
    if (!l.trim()) { flush(); i++; continue; }
    para.push(l.trim()); i++;
  }
  flush();
  return opts.codeblock ? { html, blocks } : html;
};

/* ---------- conteúdo ---------- */
A.C = { lessons: [], labs: [], quiz: [], flash: [], projects: [] };
A.DOMAINS = [
  { n: 1, name: 'Databricks Intelligence Platform', w: 6 },
  { n: 2, name: 'Ingestão e carga de dados', w: 21 },
  { n: 3, name: 'Transformação e modelagem', w: 22 },
  { n: 4, name: 'Lakeflow Jobs', w: 16 },
  { n: 5, name: 'CI/CD', w: 10 },
  { n: 6, name: 'Troubleshooting, monitoramento e otimização', w: 10 },
  { n: 7, name: 'Governança e segurança', w: 15 },
];
const attrs = s => { const o = {}; s.replace(/(\w+)=("([^"]*)"|\S+)/g, (_, k, v, q) => { o[k] = q !== undefined ? q : v; }); return o; };
A.loadContent = async () => {
  const get = async f => { const r = await fetch('content/' + f); if (!r.ok) throw new Error(f); return r.text(); };
  const [les, labs, quiz, proj, games, gout] = await Promise.all([get('lessons.md'), get('labs.md'), get('quiz.md'), get('projects.md').catch(() => ''), get('games.md').catch(() => ''), get('games_out.json').catch(() => '{}')]);
  try { A.C.gameOuts = JSON.parse(gout); A.C.games = A.parseGames ? A.parseGames(games, A.C.gameOuts) : []; } catch (e) { console.error(e); A.C.games = []; }
  A.C.lessons = les.split(/^# @lesson /m).slice(1).map(b => { const nl = b.indexOf('\n'); const a = attrs(b.slice(0, nl)); return { id: a.id, domain: +a.domain, title: a.title, body: b.slice(nl + 1) }; });
  const secsOf = body => { const secs = {}; body.split(/^## /m).slice(1).forEach(s => { const k = s.indexOf('\n'); secs[s.slice(0, k).trim()] = s.slice(k + 1); }); return secs; };
  const fences = t => [...(t || '').matchAll(/```(\w+)([^\n]*)\n([\s\S]*?)```/g)].map(m => ({ lang: m[1], attrs: m[2], code: m[3].replace(/\n$/, '') }));
  const labOf = (a, body) => { const secs = secsOf(body); const chk = fences(secs['Verificação'])[0];
    return { id: a.id, domain: +a.domain || 0, project: a.project, title: a.title, goal: secs['Objetivo'] || '', starter: fences(secs['Código inicial']), hint: secs['Dica'] || '', solution: fences(secs['Solução']), real: secs['Na vida real'] || '', check: chk }; };
  A.C.labs = labs.split(/^# @lab /m).slice(1).map(b => { const nl = b.indexOf('\n'); return labOf(attrs(b.slice(0, nl)), b.slice(nl + 1)); });
  A.C.projects = [];
  proj.split(/^# @(?=project |step )/m).slice(1).forEach(b => {
    const nl = b.indexOf('\n'); const head = b.slice(0, nl); const a = attrs(head); const body = b.slice(nl + 1);
    if (head.startsWith('project ')) { const secs = secsOf(body); A.C.projects.push({ id: a.id, title: a.title, level: a.level, hours: +a.hours || 1, context: secs['Contexto'] || '', skills: secs['Você vai praticar'] || '', steps: [] }); }
    else { const p = A.C.projects.find(x => x.id === a.project); if (p) p.steps.push(labOf(a, body)); }
  });
  const qtext = quiz.split(/\n(?=F d=)/)[0];
  A.C.quiz = qtext.split(/\n(?=Q d=)/).filter(b => b.startsWith('Q d=')).map((b, k) => {
    const ls = b.split('\n'); const d = +ls[0].slice(4);
    const qlines = [], opts = []; let exp = '', ans = -1;
    for (const l of ls.slice(1)) { if (/^- \[[ x]\] /.test(l)) { if (l[3] === 'x') ans = opts.length; opts.push(l.slice(6)); } else if (/^> /.test(l)) exp += l.slice(2) + ' '; else if (!opts.length && l.trim()) qlines.push(l); }
    return { id: 'q' + k, d, q: qlines.join('\n'), opts, ans, exp: exp.trim() };
  });
  if (A.loadCourses) await A.loadCourses();
  A.C.flash = quiz.split('\n').filter(l => l.startsWith('F d=')).map((l, k) => { const p = l.split(' | '); return { id: 'f' + k, d: +p[0].slice(4), front: p[1], back: p.slice(2).join(' | ') }; });
};

/* ---------- roteamento ---------- */
A.views = {};
A.TAB = { jogo: 'praticar', curso: 'trilha', cmod: 'trilha', clicao: 'trilha', aprender: 'trilha', modulo: 'trilha', checkpoint: 'trilha', notebook: 'laboratorio', workspace: 'laboratorio', projeto: 'projetos', etapa: 'projetos' };
A.view = null;
A.go = (name, arg) => {
  if (!A.views[name]) name = 'trilha';
  A.view = name; A.viewArg = arg;
  const tab = A.TAB[name] || name;
  document.querySelectorAll('#tabs button').forEach(b => { b.classList.toggle('on', b.dataset.v === tab); if (b.dataset.v === tab) b.setAttribute('aria-current', 'page'); else b.removeAttribute('aria-current'); });
  document.body.dataset.env = A.ENV_OF ? (A.ENV_OF(name, arg) || '') : '';
  try { if (location.hash !== '#' + name) history.replaceState(null, '', '#' + name); } catch (e) {}
  const main = $('#main'); main.innerHTML = '';
  window.scrollTo(0, 0);
  A.views[name](main, arg);
};
A.setTitle = t => { $('#ttl').textContent = t; };
