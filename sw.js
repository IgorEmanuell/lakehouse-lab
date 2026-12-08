/* Service worker: guarda o app e o Python (Pyodide) no aparelho para funcionar offline depois do primeiro acesso. */
const VERSION = 'v7';
const APP = 'app-' + VERSION, CDN = 'cdn-' + VERSION;
const SHELL = ['./', 'index.html', 'app.css', 'worker.js', 'manifest.webmanifest', 'icons/apple-touch-icon.png', 'icons/icon-192.png',
  'js/core.js', 'js/notebook.js', 'js/learn.js', 'js/practice.js', 'js/games.js', 'js/courses.js', 'js/workspace.js', 'js/trail.js',
  'content/lessons.md', 'content/labs.md', 'content/quiz.md', 'content/projects.md', 'content/games.md', 'content/games_out.json', 'content/curso_sql.md', 'content/curso_pyspark.md', 'content/games_sql.md', 'content/games_pyspark.md',
  'engine/dbx_api.py', 'engine/dbx_base.py', 'engine/dbx_core.py', 'engine/dbx_data.py', 'engine/dbx_df.py', 'engine/dbx_funcs.py',
  'engine/dbx_nb.py', 'engine/dbx_pipe.py', 'engine/dbx_sql.py'];
self.addEventListener('install', e => { e.waitUntil(caches.open(APP).then(c => c.addAll(SHELL)).then(() => self.skipWaiting())); });
self.addEventListener('activate', e => { e.waitUntil(caches.keys().then(ks => Promise.all(ks.filter(k => k !== APP && k !== CDN).map(k => caches.delete(k)))).then(() => self.clients.claim())); });
self.addEventListener('fetch', e => {
  const req = e.request; if (req.method !== 'GET') return;
  const url = new URL(req.url);
  // Python e fontes: mudam só com a versão, então o cache vem primeiro
  if (url.hostname === 'cdn.jsdelivr.net' || url.hostname.endsWith('gstatic.com') || url.hostname === 'fonts.googleapis.com') {
    e.respondWith(caches.open(CDN).then(async c => { const hit = await c.match(req); if (hit) return hit;
      const r = await fetch(req); if (r.ok || r.type === 'opaque') c.put(req, r.clone()); return r; }));
    return;
  }
  // O próprio app: rede primeiro (para receber atualizações), cache se estiver offline
  if (url.origin === self.location.origin) {
    e.respondWith(fetch(req).then(r => { if (r.ok) { const cp = r.clone(); caches.open(APP).then(c => c.put(req, cp)); } return r; })
      .catch(() => caches.match(req, { ignoreSearch: true }).then(h => h || caches.match('index.html'))));
  }
});
