/* Notebooks: estado padrão, células, execução, widgets e troca de usuário. */
'use strict';
(() => {
const { $, esc } = A;
const C = (lang, code) => ({ id: A.uid(), lang, code });

A.defaultState = () => ({
  v: 1,
  notebooks: {
    bemvindo: { name: 'Bem-vindo', lang: 'python', cells: [
      C('md', '%md\n# Bem-vindo ao Lakehouse Lab\nTudo aqui roda **no seu aparelho**: Python 3.12 com uma simulação de PySpark, Delta Lake e Unity Catalog. Toque em ▶ para rodar uma célula.'),
      C('python', 'display(dbutils.fs.ls("/Volumes/main/default/raw"))'),
      C('sql', 'SELECT product, count(*) AS vendas, round(sum(totalPrice), 2) AS receita\nFROM samples.bakehouse.sales_transactions\nGROUP BY product\nORDER BY receita DESC'),
      C('python', 'from pyspark.sql import functions as F\n\ndf = spark.read.json("/Volumes/main/default/raw/pedidos")\ndf.printSchema()\ndisplay(df.groupBy("canal").agg(F.count("*").alias("pedidos"), F.round(F.sum("valor_total"), 2).alias("total")))'),
      C('python', '# Simula a chegada de um arquivo novo no volume (só existe no simulador)\nlab.help()'),
    ] },
    nb01: { name: '01_ingestao', lang: 'python', cells: [
      C('python', 'dbutils.widgets.text("data_ref", "2025-03-01")\ndata_ref = dbutils.widgets.get("data_ref")\nprint("Data de referência:", data_ref)'),
      C('python', 'df = spark.read.json("/Volumes/main/default/raw/pedidos")\ndf.write.mode("overwrite").saveAsTable("main.default.job_pedidos")\nn = spark.table("main.default.job_pedidos").count()\ndbutils.jobs.taskValues.set(key="linhas", value=n)\nprint(f"{n} pedidos carregados")'),
    ] },
    nb02: { name: '02_validacao', lang: 'python', cells: [
      C('python', 'n = dbutils.jobs.taskValues.get(taskKey="ingestao", key="linhas", debugValue=0)\nprint("Linhas recebidas da tarefa ingestao:", n)\nif n == 0:\n    raise ValueError("Nenhuma linha carregada")'),
    ] },
    nb03: { name: '03_relatorio', lang: 'python', cells: [
      C('python', '# Esta célula tem um erro de propósito para você praticar o Repair run.\n# Corrija a linha abaixo (por exemplo, total = 1) e use "Reparar execução" no job.\ntotal = 1/0'),
      C('sql', 'CREATE OR REPLACE TABLE main.default.job_relatorio AS\nSELECT status, count(*) AS pedidos FROM main.default.job_pedidos GROUP BY status'),
    ] },
    nb04: { name: '04_por_uf', lang: 'python', cells: [
      C('python', 'dbutils.widgets.text("uf", "SP")\nuf = dbutils.widgets.get("uf")\nclientes = spark.read.option("header", True).csv("/Volumes/main/default/raw/clientes")\nn = clientes.filter(f"uf = \'{uf}\'").count()\nprint(f"{uf}: {n} clientes")\ndbutils.notebook.exit(f"{uf}:{n}")'),
    ] },
    utils: { name: 'utils', lang: 'python', cells: [
      C('python', 'def limpa_texto(col):\n    from pyspark.sql import functions as F\n    return F.upper(F.trim(col))\n\nCATALOGO = "main"'),
    ] },
    rascunho: { name: 'Rascunho', lang: 'python', cells: [C('python', '')] },
  },
  nbOrder: ['bemvindo', 'rascunho', 'nb01', 'nb02', 'nb03', 'nb04', 'utils'],
  currentNb: 'bemvindo',
  jobs: [A.defaultJob()],
  jobRuns: [],
  pipelines: [A.defaultPipeline()],
  progress: { lessons: {}, labs: {}, quiz: [], wrong: {}, flash: {}, exams: [], checkpoints: {} },
  cliHistory: [], bundleYaml: null, git: null,
  lastLesson: null,
});

/* ---------- view do notebook ---------- */
A.views.notebook = (main, nbId) => {
  if (nbId && A.S.notebooks[nbId]) A.S.currentNb = nbId;
  let id = A.S.currentNb; if (!A.S.notebooks[id]) id = A.S.currentNb = A.S.nbOrder[0];
  const nb = A.S.notebooks[id];
  A.setTitle('Notebook');
  main.innerHTML = A.envHeader('notebook') + `
  <div class="nbhead">
    <div class="row">
      <select class="chip grow" id="nbsel" aria-label="Notebook">${A.S.nbOrder.map(k => `<option value="${k}" ${k === id ? 'selected' : ''}>${esc(A.S.notebooks[k].name)}</option>`).join('')}</select>
      <button class="btn sm" id="nbmenu" aria-label="Opções do notebook">${A.icon('more', 'width="20" height="20"')}</button>
      <button class="btn sm pri" id="runall">${A.icon('play', 'width="16" height="16"')} Tudo</button>
    </div>
    <div class="row" style="margin-top:8px">
      <select class="chip" id="asuser" aria-label="Executar como">${['igor', 'ana', 'joao', 'etl-sp'].map(u => `<option value="${u}@estudo.dev">${u === 'igor' ? 'igor (admin)' : u === 'ana' ? 'ana (analistas)' : u === 'joao' ? 'joao (engenheiros)' : 'etl-sp (service principal)'}</option>`).join('')}</select>
      <span class="chip">Padrão: <select id="deflang" style="border:0;background:none;font-weight:700"><option value="python">Python</option><option value="sql">SQL</option></select></span>
    </div>
    <div class="widgets" id="wbar"></div>
  </div>
  <div id="cells"></div>
  <div class="row" style="justify-content:center;margin:14px 0"><button class="btn" id="addend">${A.icon('plus', 'width="18" height="18"')} Célula</button></div>`;
  A.wireEnvHeader(main);
  $('#nbsel').onchange = e => A.go('notebook', e.target.value);
  $('#deflang').value = nb.lang || 'python';
  $('#deflang').onchange = e => { nb.lang = e.target.value; A.nbChanged(); };
  $('#asuser').value = A.S.user || 'igor@estudo.dev';
  $('#asuser').onchange = async e => { A.S.user = e.target.value; A.save(); try { await A.call('set_user', e.target.value); A.toast('Executando como ' + e.target.value); } catch (er) { A.toast(er.message); } };
  $('#nbmenu').onclick = () => nbMenu(id);
  $('#runall').onclick = () => runAll(id);
  $('#addend').onclick = () => { nb.cells.push(C(nb.lang || 'python', '')); A.nbChanged(); renderCells(id, nb.cells.length - 1); };
  renderWidgets(id, A.S.widgets && A.S.widgets[id]);
  renderCells(id);
};

function renderWidgets(nbId, w) {
  const bar = $('#wbar'); if (!bar) return;
  A.S.widgets = A.S.widgets || {};
  if (w) A.S.widgets[nbId] = w;
  w = A.S.widgets[nbId] || {};
  const ks = Object.keys(w);
  bar.innerHTML = ks.map(k => { const d = w[k]; const lab = `<span>${esc(d.label || k)}</span>`;
    if (d.choices && d.type !== 'combobox') return `<label>${lab}<select data-w="${esc(k)}">${d.choices.map(c => `<option ${String(c) === String(d.value) ? 'selected' : ''}>${esc(c)}</option>`).join('')}</select></label>`;
    return `<label>${lab}<input data-w="${esc(k)}" value="${esc(d.value)}" autocapitalize="off" autocorrect="off"></label>`; }).join('');
  bar.querySelectorAll('[data-w]').forEach(i => i.onchange = async () => { try { const nw = await A.call('set_widget', nbId, i.dataset.w, i.value); A.S.widgets[nbId] = nw; A.save(); A.toast('Widget atualizado: rode as células de novo'); } catch (e) {} });
}

function cellHtml(c, k) {
  return `<div class="cell" data-c="${c.id}">
    <div class="chead">
      <button class="icbtn run" data-act="run" aria-label="Executar célula">${A.icon('play')}</button>
      <span class="num">[${k + 1}]</span>
      <select class="lang" data-act="lang" aria-label="Linguagem"><option value="python">Python</option><option value="sql">SQL</option><option value="md">Markdown</option></select>
      <span class="grow"></span>
      <button class="icbtn" data-act="up" aria-label="Mover para cima">${A.icon('up')}</button>
      <button class="icbtn" data-act="down" aria-label="Mover para baixo">${A.icon('down')}</button>
      <button class="icbtn" data-act="menu" aria-label="Mais opções">${A.icon('more')}</button>
    </div>
    <div class="edhost"></div>
    <div class="out" style="display:none"></div>
  </div>`;
}

function renderCells(nbId, focus) {
  const nb = A.S.notebooks[nbId]; const host = $('#cells'); if (!host) return;
  host.innerHTML = nb.cells.map((c, k) => cellHtml(c, k) + `<div class="addcell"><button data-add="${k}">+ Código</button><button data-addmd="${k}">+ Texto</button></div>`).join('');
  nb.cells.forEach((c, k) => mountCell(nbId, c, host.querySelector(`[data-c="${c.id}"]`), k === focus));
  host.querySelectorAll('[data-add],[data-addmd]').forEach(b => b.onclick = () => {
    const k = +(b.dataset.add ?? b.dataset.addmd); const md = b.dataset.addmd !== undefined;
    nb.cells.splice(k + 1, 0, C(md ? 'md' : (nb.lang || 'python'), md ? '%md\n' : '')); A.nbChanged(); renderCells(nbId, k + 1);
  });
}

function mountCell(nbId, c, el, focus) {
  const nb = A.S.notebooks[nbId];
  const out = el.querySelector('.out');
  const ed = A.editor(el.querySelector('.edhost'), { code: c.code, lang: c.lang, placeholder: c.lang === 'sql' ? 'SELECT ...' : 'Escreva Python (spark, dbutils, display)…', onChange: v => { c.code = v; A.nbChanged(); }, onRun: () => run() });
  ed.nb = nbId;
  const sel = el.querySelector('[data-act=lang]'); sel.value = c.lang;
  sel.onchange = () => { c.lang = sel.value; ed.setLang(c.lang); if (c.lang === 'md' && !/^%md/.test(c.code)) { c.code = '%md\n' + c.code; ed.set(c.code); } A.nbChanged(); };
  if (c.lang === 'md' && c.code.trim()) {
    // como no Databricks: célula de texto aparece renderizada; toque para editar
    const edh = el.querySelector('.edhost');
    A.renderOut(out, { outputs: [{ t: 'md', v: c.code.replace(/^%md[^\n]*\n?/, '') }] });
    edh.style.display = 'none'; out.style.cursor = 'text'; out.title = 'Toque para editar';
    out.onclick = () => { edh.style.display = ''; out.onclick = null; out.style.cursor = ''; ed.ta.focus(); };
  } else if (c.out) A.renderOut(out, c.out);
  if (focus) setTimeout(() => ed.ta.focus(), 50);
  async function run() {
    if (!A.needEngine()) return;
    el.classList.add('run'); out.style.display = 'block'; out.innerHTML = '<div class="row muted small"><span class="spin"></span> Executando…</div>';
    try {
      const r = await A.run(c.code, c.lang === 'md' ? 'md' : c.lang, nbId);
      c.out = A.trimOut(r); A.renderOut(out, c.out);
      if (r.widgets) renderWidgets(nbId, r.widgets);
    } catch (e) { out.innerHTML = `<div class="err"><b>Motor</b><pre>${esc(e.message)}</pre></div>`; }
    el.classList.remove('run'); A.save();
    return c.out;
  }
  c._run = run;
  el.querySelector('[data-act=run]').onclick = run;
  el.querySelector('[data-act=up]').onclick = () => { const k = nb.cells.indexOf(c); if (k > 0) { nb.cells.splice(k, 1); nb.cells.splice(k - 1, 0, c); A.nbChanged(); renderCells(nbId); } };
  el.querySelector('[data-act=down]').onclick = () => { const k = nb.cells.indexOf(c); if (k < nb.cells.length - 1) { nb.cells.splice(k, 1); nb.cells.splice(k + 1, 0, c); A.nbChanged(); renderCells(nbId); } };
  el.querySelector('[data-act=menu]').onclick = () => A.sheet(`<h3>Célula</h3><div class="list">
      <button data-m="clear"><span class="t">Limpar saída</span></button>
      <button data-m="dup"><span class="t">Duplicar</span></button>
      <button data-m="copy"><span class="t">Copiar código</span></button>
      <button data-m="del"><span class="t" style="color:var(--bad)">Apagar célula</span></button></div>`, (s, close) => {
    s.onclick = e => { const b = e.target.closest('[data-m]'); if (!b) return; close(); const k = nb.cells.indexOf(c);
      if (b.dataset.m === 'clear') { delete c.out; A.renderOut(out, null); A.save(); }
      if (b.dataset.m === 'dup') { nb.cells.splice(k + 1, 0, C(c.lang, c.code)); A.nbChanged(); renderCells(nbId); }
      if (b.dataset.m === 'copy') { navigator.clipboard && navigator.clipboard.writeText(c.code).then(() => A.toast('Copiado'), () => A.toast('Não foi possível copiar')); }
      if (b.dataset.m === 'del') { nb.cells.splice(k, 1); if (!nb.cells.length) nb.cells.push(C(nb.lang || 'python', '')); A.nbChanged(); renderCells(nbId); } };
  });
}

async function runAll(nbId) {
  const nb = A.S.notebooks[nbId];
  for (const c of nb.cells) {
    if (c.lang === 'md') continue;
    const r = c._run ? await c._run() : null;
    if (r && r.error) { A.toast('Parou na célula com erro'); break; }
  }
}

function nbMenu(id) {
  const nb = A.S.notebooks[id];
  A.sheet(`<h3>${esc(nb.name)}</h3><div class="list">
    <button data-m="new"><span class="t">Novo notebook</span></button>
    <button data-m="ren"><span class="t">Renomear</span></button>
    <button data-m="clear"><span class="t">Limpar todas as saídas</span></button>
    <button data-m="detach"><span class="t">Reiniciar estado Python do notebook</span><span class="s">apaga variáveis (como "Detach &amp; re-attach")</span></button>
    <button data-m="del"><span class="t" style="color:var(--bad)">Excluir notebook</span></button></div>`, (s, close) => {
    s.onclick = e => { const b = e.target.closest('[data-m]'); if (!b) return; close(); const m = b.dataset.m;
      if (m === 'new') A.ask('Nome do novo notebook', 'Sem título', name => { const k = 'nb' + A.uid(); A.S.notebooks[k] = { name, lang: 'python', cells: [C('python', '')] }; A.S.nbOrder.unshift(k); A.nbChanged(); A.go('notebook', k); });
      if (m === 'ren') A.ask('Renomear notebook', nb.name, name => { nb.name = name; A.nbChanged(); A.go('notebook', id); });
      if (m === 'clear') { nb.cells.forEach(c => delete c.out); A.save(); A.go('notebook', id); }
      if (m === 'detach') { A.call('clear_ns', id).then(() => A.toast('Estado do notebook reiniciado')); }
      if (m === 'del') { if (A.S.nbOrder.length <= 1) return A.toast('Mantenha ao menos um notebook'); A.confirm('Excluir notebook', `Excluir "${nb.name}"? Não dá para desfazer.`, () => { delete A.S.notebooks[id]; A.S.nbOrder = A.S.nbOrder.filter(x => x !== id); A.S.currentNb = A.S.nbOrder[0]; A.nbChanged(); A.go('notebook'); }, 'Excluir'); } };
  });
}

/* abre código vindo de uma lição em um notebook */
A.toNotebook = (code, lang) => {
  const id = 'rascunho';
  if (!A.S.notebooks[id]) { A.S.notebooks[id] = { name: 'Rascunho', lang: 'python', cells: [] }; A.S.nbOrder.unshift(id); }
  const nb = A.S.notebooks[id];
  if (nb.cells.length === 1 && !nb.cells[0].code.trim()) nb.cells = [];
  nb.cells.push(C(lang, code)); A.nbChanged();
  A.go('notebook', id);
  A.toast('Código adicionado ao notebook Rascunho');
};

/* bloco de código executável (lições e labs) */
A.codeBlock = (host, { code, lang, nb, label, editable = true }) => {
  host.className = 'codeblock';
  host.innerHTML = `<div class="cbar"><span class="lab">${esc(label || (lang === 'sql' ? 'SQL' : 'Python'))}</span>
    <button class="btn sm ghost" data-nb>Abrir no notebook</button>
    <button class="btn sm ok" data-run>${A.icon('play', 'width="14" height="14"')} Rodar</button></div><div class="edh"></div><div class="out" style="display:none"></div>`;
  let cur = code;
  const ed = A.editor(host.querySelector('.edh'), { code, lang, onChange: v => cur = v, onRun: () => run() });
  ed.nb = nb;
  if (!editable) ed.ta.readOnly = true;
  const out = host.querySelector('.out');
  async function run() {
    if (!A.needEngine()) return;
    out.style.display = 'block'; out.innerHTML = '<div class="row muted small"><span class="spin"></span> Executando…</div>';
    try { const r = await A.run(cur, lang, nb); A.renderOut(out, r); return r; } catch (e) { out.innerHTML = `<div class="err"><b>Motor</b><pre>${esc(e.message)}</pre></div>`; }
  }
  host.querySelector('[data-run]').onclick = run;
  host.querySelector('[data-nb]').onclick = () => A.toNotebook(cur, lang);
  return { run, get: () => cur, set: v => { cur = v; ed.set(v); } };
};
})();
