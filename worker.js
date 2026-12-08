/* Worker do simulador: Python (Pyodide) + SQLite rodando 100% no aparelho.
   O Pyodide vem do CDN oficial (cdn.jsdelivr.net/pyodide) e fica no cache do navegador. */
(() => {
const IN_WORKER = typeof WorkerGlobalScope !== 'undefined' && self instanceof WorkerGlobalScope;
const BASE = self.ENGINE_BASE || new URL('./', self.location.href).href;
let emit = m => postMessage(m);
async function loadScript(u) {
  if (IN_WORKER) { importScripts(u); return; }
  if (self.loadPyodide && /pyodide/.test(u)) return;
  await new Promise((res, rej) => { const s = document.createElement('script'); s.src = u; s.onload = res; s.onerror = () => rej(new Error('o navegador bloqueou ou não conseguiu baixar ' + u)); document.head.appendChild(s); });
}
const PYO = 'https://cdn.jsdelivr.net/pyodide/v0.27.7/full/';
const SAVE = '/home/pyodide/save.db', RESTORE = '/home/pyodide/restore.db';
const MODS = ['dbx_base', 'dbx_funcs', 'dbx_core', 'dbx_sql', 'dbx_df', 'dbx_nb', 'dbx_pipe', 'dbx_data', 'dbx_api'];
let py = null, api = null;

function progress(msg, pct) { emit({ type: 'progress', msg, pct }); }

/* ---------- IndexedDB ---------- */
function idb() {
  return new Promise((res, rej) => {
    try {
      const r = indexedDB.open('dbx-estudos', 1);
      r.onupgradeneeded = () => r.result.createObjectStore('kv');
      r.onsuccess = () => res(r.result);
      r.onerror = () => rej(r.error);
    } catch (e) { rej(e); }
  });
}
async function kvGet(k) {
  try {
    const d = await idb();
    return await new Promise(res => { const t = d.transaction('kv').objectStore('kv').get(k); t.onsuccess = () => res(t.result); t.onerror = () => res(null); });
  } catch (e) { return null; }
}
async function kvSet(k, v) {
  try {
    const d = await idb();
    await new Promise(res => { const t = d.transaction('kv', 'readwrite'); t.objectStore('kv').put(v, k); t.oncomplete = res; t.onerror = res; });
    return true;
  } catch (e) { return false; }
}
async function kvDel(k) {
  try { const d = await idb(); await new Promise(res => { const t = d.transaction('kv', 'readwrite'); t.objectStore('kv').delete(k); t.oncomplete = res; t.onerror = res; }); } catch (e) {}
}

async function saveAll() {
  const state = api.save();
  api.dump_db(SAVE);
  const bytes = py.FS.readFile(SAVE);
  try { py.FS.unlink(SAVE); } catch (e) {}
  const ok = await kvSet('engine', { v: 2, db: bytes, state, at: Date.now() });
  return { ok, size: bytes.length + state.length };
}

/* ---------- inicialização ---------- */
async function boot(fresh) {
  progress('Baixando Python 3.12 (Pyodide)…', 5);
  try { await loadScript(PYO + 'pyodide.js'); }
  catch (e) { throw new Error('Não consegui baixar o Python (Pyodide) de cdn.jsdelivr.net. Confira a internet e toque em Tentar de novo. Detalhe: ' + ((e && e.message) || e)); }
  progress('Iniciando o Python (WebAssembly)…', 30);
  py = await loadPyodide({ indexURL: PYO });
  progress('Carregando SQLite…', 55);
  await py.loadPackage('sqlite3');
  progress('Instalando o motor Spark/Delta simulado…', 70);
  py.FS.mkdirTree('/home/pyodide/engine');
  for (const m of MODS) {
    const r = await fetch(BASE + 'engine/' + m + '.py');
    if (!r.ok) throw new Error('Falha ao carregar ' + m + '.py (' + r.status + ')');
    py.FS.writeFile('/home/pyodide/engine/' + m + '.py', await r.text());
  }
  progress('Importando o motor (pode levar alguns segundos)…', 78);
  py.runPython('import sys\nsys.path.insert(0, "/home/pyodide/engine")\nsys.setrecursionlimit(3000)');
  let saved = fresh ? null : await kvGet('engine');
  if (saved && !(saved.db instanceof Uint8Array && saved.v === 2)) saved = null;
  progress(saved ? 'Restaurando seu ambiente salvo…' : 'Criando catálogos, volumes e dados de exemplo…', 85);
  if (saved) py.FS.writeFile(RESTORE, saved.db);
  api = py.pyimport('dbx_api');
  let info;
  try {
    info = JSON.parse(api.init(!saved, saved ? saved.state : null));
  } catch (e) {
    try { py.FS.unlink(RESTORE); } catch (_) {}
    info = JSON.parse(api.init(true, null));
    info.restoreError = String(e);
  }
  if (!saved) await saveAll();
  progress('Pronto', 100);
  return info;
}

let busy = Promise.resolve();
function handle(data, reply) {
  const { id, fn, args } = data;
  busy = busy.then(async () => {
    try {
      let result;
      if (fn === 'boot') result = await boot(args && args[0]);
      else if (fn === 'save') result = await saveAll();
      else if (fn === 'wipe') { await kvDel('engine'); result = { ok: true }; }
      else {
        if (!api) throw new Error('motor não iniciado');
        const f = api[fn];
        if (!f) throw new Error('função desconhecida: ' + fn);
        const out = f(...(args || []));
        result = typeof out === 'string' ? JSON.parse(out) : out;
        if (out && out.destroy) out.destroy();
      }
      reply({ id, ok: true, result });
    } catch (e) {
      reply({ id, ok: false, error: String((e && e.message) || e) });
    }
  });
}
if (IN_WORKER) { self.onmessage = ev => handle(ev.data, m => postMessage(m)); postMessage({ type: 'progress', msg: 'Worker iniciado', pct: 3 }); }
else self.ENGINE_HANDLE = (data, reply) => { emit = reply; handle(data, reply); };
})();
