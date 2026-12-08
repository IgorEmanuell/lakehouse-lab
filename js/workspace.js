/* Workspace: Catálogo (Unity Catalog), Jobs, Pipelines (Lakeflow), Spark UI e CLI com bundles. */
'use strict';
(() => {
const { $, esc } = A;

A.defaultJob = () => ({
  id: 101, name: 'job_vendas_diario',
  parameters: [{ name: 'ambiente', default: 'dev' }],
  schedule: { type: 'cron', cron: '0 0 6 * * ?', tz: 'America/Sao_Paulo', paused: true },
  tasks: [
    { task_key: 'ingestao', type: 'notebook', notebook: '01_ingestao', base_parameters: { data_ref: '{{job.start_time.iso_date}}' } },
    { task_key: 'validacao', type: 'notebook', notebook: '02_validacao', depends_on: [{ task_key: 'ingestao' }] },
    { task_key: 'tem_dados', type: 'condition', condition: { left: '{{tasks.ingestao.values.linhas}}', op: 'GREATER_THAN', right: '0' }, depends_on: [{ task_key: 'validacao' }] },
    { task_key: 'relatorio', type: 'notebook', notebook: '03_relatorio', max_retries: 1, depends_on: [{ task_key: 'tem_dados', outcome: 'true' }] },
    { task_key: 'por_uf', type: 'for_each', inputs: '["SP","RJ","MG"]', for_task: { notebook: '04_por_uf', base_parameters: { uf: '{{input}}' } }, depends_on: [{ task_key: 'tem_dados', outcome: 'true' }] },
    { task_key: 'alerta_falha', type: 'sql', sql: "SELECT 'Alguma tarefa falhou no run {{job.run_id}}' AS alerta", run_if: 'AT_LEAST_ONE_FAILED', depends_on: [{ task_key: 'relatorio' }, { task_key: 'por_uf' }] },
  ],
});

A.defaultPipeline = () => ({
  id: 'p1', name: 'vendas_lakeflow', catalog: 'main', schema: 'default', mode: 'triggered', configuration: {},
  sources: [
    { name: 'transformations/vendas.sql', lang: 'sql', code: `-- Bronze: Auto Loader lendo JSON do volume (streaming table)
CREATE OR REFRESH STREAMING TABLE pedidos_bronze
COMMENT 'pedidos brutos'
AS SELECT *, _metadata.file_path AS arquivo
FROM STREAM read_files('/Volumes/main/default/raw/pedidos', format => 'json');

-- Silver: tipagem + expectations
CREATE OR REFRESH STREAMING TABLE pedidos_silver (
  CONSTRAINT valor_valido EXPECT (valor_total > 0) ON VIOLATION DROP ROW,
  CONSTRAINT status_ok EXPECT (status IN ('PAGO','ENVIADO'))
) AS SELECT id_pedido, id_cliente, CAST(data_pedido AS TIMESTAMP) AS data_pedido,
       status, CAST(valor_total AS DOUBLE) AS valor_total
FROM STREAM(pedidos_bronze);

-- Gold: materialized view
CREATE OR REFRESH MATERIALIZED VIEW vendas_por_status AS
SELECT status, count(*) AS n, round(sum(valor_total), 2) AS total
FROM pedidos_silver
GROUP BY status;
` },
    { name: 'transformations/clientes_cdc.py', lang: 'python', code: `from pyspark import pipelines as dp
from pyspark.sql.functions import col, expr

@dp.temporary_view
def cdc_raw():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.inferColumnTypes", "true")
            .load("/Volumes/main/default/raw/cdc_clientes"))

# SCD tipo 1: mantém só a versão atual
dp.create_streaming_table("clientes_scd1")
dp.create_auto_cdc_flow(
    target="clientes_scd1", source="cdc_raw", keys=["id_cliente"],
    sequence_by=col("seq"), apply_as_deletes=expr("operacao = 'DELETE'"),
    except_column_list=["operacao", "_rescued_data"])

# SCD tipo 2: guarda o histórico (__START_AT / __END_AT)
dp.create_streaming_table("clientes_scd2")
dp.create_auto_cdc_flow(
    target="clientes_scd2", source="cdc_raw", keys=["id_cliente"],
    sequence_by="seq", apply_as_deletes=expr("operacao = 'DELETE'"),
    except_column_list=["operacao", "_rescued_data"], stored_as_scd_type=2)
` },
  ],
});

const SEG = [['catalogo', 'Catálogo'], ['jobs', 'Jobs'], ['pipelines', 'Pipelines'], ['sparkui', 'Spark UI'], ['cli', 'CLI']];
A.views.workspace = (main, arg) => {
  const [sec, ...rest] = String(arg || A.S.wsTab || 'catalogo').split(':');
  A.S.wsTab = sec; A.save();
  const env = A.ENVS.find(e => e.k === sec) || A.ENVS[1];
  A.setTitle(env.name);
  main.innerHTML = A.envHeader(env.k) + `<div id="wbody" style="margin-top:12px"></div>`;
  A.wireEnvHeader(main);
  const body = $('#wbody');
  const need = () => { if (!A.ready) { body.innerHTML = A.engineError ? `<div class="callout bad"><b>O motor não ligou.</b> ${esc(A.engineError)}<div class="row" style="margin-top:8px"><button class="btn pri" id="eretry">Tentar de novo</button></div></div>` : `<div class="empty"><span class="spin"></span><br>${esc(A.engineMsg)}</div>`; const rb = document.getElementById('eretry'); if (rb) rb.onclick = () => A.startEngine(false).catch(() => {}); if (!A.engineError) { const t = setInterval(() => { if (A.ready || A.engineError || A.view !== 'workspace') { clearInterval(t); if (A.view === 'workspace' && A.viewArg === arg) A.go('workspace', arg); } }, 700); } return false; } return true; };
  ({ catalogo: () => need() && catalogView(body, rest.join(':')), jobs: () => jobsView(body, rest.join(':')), pipelines: () => pipesView(body, rest.join(':')), sparkui: () => need() && sparkView(body), cli: () => cliView(body) }[sec] || (() => catalogView(body)))();
};
const back = (label, to) => `<div class="crumbs"><button data-back="${esc(to)}">${A.icon('back', 'width="16" height="16"')} ${esc(label)}</button></div>`;
const wireBack = host => host.querySelectorAll('[data-back]').forEach(b => b.onclick = () => A.go('workspace', b.dataset.back));
const sz = n => n > 1048576 ? (n / 1048576).toFixed(1) + ' MB' : n > 1024 ? (n / 1024).toFixed(1) + ' KB' : n + ' B';
const pre = (t, cls = '') => `<pre class="static mono ${cls}" style="background:var(--code-bg);border:1px solid var(--line);border-radius:10px;padding:10px;overflow-x:auto;font-size:12.5px;white-space:pre">${esc(t)}</pre>`;

/* ================= Catálogo ================= */
async function catalogView(body, path) {
  body.innerHTML = '<div class="empty"><span class="spin"></span></div>';
  let cat; try { cat = await A.call('catalog'); } catch (e) { body.innerHTML = `<div class="callout bad">${esc(e.message)}</div>`; return; }
  const parts = path ? path.split('.') : [];
  if (parts[0] === 'vol') return volumeView(body, path.slice(4));
  if (parts[0] === 'tbl') return tableView(body, path.slice(4));
  const c = parts[0] && cat.catalogs.find(x => x.name === parts[0]);
  const s = c && parts[1] && c.schemas.find(x => x.name === parts[1]);
  const crumbs = `<div class="crumbs"><button data-p="">Catálogos</button>${c ? `<span class="muted">/</span><button data-p="${esc(c.name)}">${esc(c.name)}</button>` : ''}${s ? `<span class="muted">/</span><span>${esc(s.name)}</span>` : ''}</div>`;
  let html = crumbs;
  if (!c) {
    html += `<p class="small muted">Unity Catalog: <b>catálogo → schema → tabelas, views, volumes e funções</b>. Você está como <code>${esc(cat.user)}</code>.</p>
    <div class="list">${cat.catalogs.map(x => `<button data-p="${esc(x.name)}"><span class="ico">${A.icon('db')}</span><span class="grow"><span class="t">${esc(x.name)}</span><br><span class="s">${x.schemas.length} schemas${x.owner ? ' · dono ' + esc(x.owner) : ''}</span></span></button>`).join('')}</div>
    <div class="card"><b>Simular chegada de arquivos</b><p class="small muted">No Databricks, arquivos chegam ao volume por outros sistemas. Aqui você controla isso para testar Auto Loader, COPY INTO e gatilhos.</p><div id="arr" class="row"></div><div id="arrout"></div></div>`;
  } else if (!s) {
    html += `<div class="list">${c.schemas.map(x => `<button data-p="${esc(c.name + '.' + x.name)}"><span class="ico">${A.icon('folder')}</span><span class="grow"><span class="t">${esc(x.name)}</span><br><span class="s">${x.tables.length} tabelas/views · ${x.volumes.length} volumes · ${x.functions.length} funções</span></span></button>`).join('')}</div>`;
  } else {
    const kindIco = k => /VIEW/.test(k) ? 'view' : 'table';
    html += `<h3>Tabelas e views</h3>${s.tables.length ? `<div class="list">${s.tables.map(t => `<button data-t="${esc(t.fqn)}"><span class="ico">${A.icon(kindIco(t.kind))}</span><span class="grow"><span class="t">${esc(t.name)}</span><br><span class="s">${esc(t.kind)}</span></span></button>`).join('')}</div>` : '<div class="empty">Nenhuma tabela ainda. Crie uma com CREATE TABLE ou saveAsTable.</div>'}
    ${s.volumes.length ? `<h3>Volumes</h3><div class="list">${s.volumes.map(v => `<button data-v="${esc(v.fqn)}"><span class="ico">${A.icon('folder')}</span><span class="grow"><span class="t">${esc(v.name)}</span><br><span class="s">${esc(v.type)} VOLUME · /Volumes/${esc(v.fqn.replace(/\./g, '/'))}</span></span></button>`).join('')}</div>` : ''}
    ${s.functions.length ? `<h3>Funções</h3><div class="list">${s.functions.map(f => `<div class="it"><span class="ico">${A.icon('fn')}</span><span class="t">${esc(f.name)}</span></div>`).join('')}</div>` : ''}`;
  }
  body.innerHTML = html;
  body.querySelectorAll('[data-p]').forEach(b => b.onclick = () => A.go('workspace', 'catalogo' + (b.dataset.p ? ':' + b.dataset.p : '')));
  body.querySelectorAll('[data-t]').forEach(b => b.onclick = () => A.go('workspace', 'catalogo:tbl.' + b.dataset.t));
  body.querySelectorAll('[data-v]').forEach(b => b.onclick = () => A.go('workspace', 'catalogo:vol./Volumes/' + b.dataset.v.replace(/\./g, '/')));
  if (!c) arrivals();
}
async function arrivals() {
  const host = $('#arr'); if (!host) return;
  const r = await A.call('cell', 'import json; print(json.dumps(lab.pendentes()))', 'python', '__ws');
  let pend = {}; try { pend = JSON.parse((r.outputs.find(o => o.t === 'text') || {}).v || '{}'); } catch (e) {}
  const cnt = k => Array.isArray(pend[k]) ? pend[k].length : +pend[k] || 0; const ks = Object.keys(pend).filter(k => cnt(k) > 0);
  host.innerHTML = ks.length ? ks.map(k => `<button class="btn sm" data-a="${esc(k)}">+ ${esc(k)} (${cnt(k)})</button>`).join('') : '<span class="small muted">Todos os arquivos de exemplo já chegaram. "Recriar dados de exemplo", em Progresso, volta ao começo.</span>';
  host.querySelectorAll('[data-a]').forEach(b => b.onclick = async () => { const o = await A.call('cell', `lab.chegar_arquivo(${JSON.stringify(b.dataset.a)})`, 'python', '__ws'); A.renderOut($('#arrout'), o); A.persist(); arrivals(); });
}
async function tableView(body, fqn) {
  body.innerHTML = '<div class="empty"><span class="spin"></span></div>';
  const t = await A.call('table', fqn);
  const [c, s] = fqn.split('.');
  if (t.error) { body.innerHTML = back(s, 'catalogo:' + c + '.' + s) + `<div class="callout bad">${esc(t.error)}</div>`; wireBack(body); return; }
  body.innerHTML = back(c + '.' + s, 'catalogo:' + c + '.' + s) + `<h2 style="overflow-wrap:anywhere">${esc(fqn.split('.')[2])}</h2>
  <p class="small muted" style="overflow-wrap:anywhere">${esc(fqn)} · <span class="badge">${esc(t.kind)}</span> ${t.provider ? `<span class="badge">${esc(t.provider)}</span>` : ''} · dono ${esc(t.owner || '-')}</p>
  ${t.comment ? `<p>${esc(t.comment)}</p>` : ''}
  <div class="seg" id="ttab">${['Colunas', 'Amostra', 'Detalhes', 'Histórico', 'Permissões'].map((n, k) => `<button data-k="${k}" class="${k ? '' : 'on'}">${n}</button>`).join('')}</div><div id="tb" style="margin-top:10px"></div>
  <div class="row" style="margin-top:10px"><button class="btn sm" id="q">Consultar no notebook</button></div>`;
  wireBack(body);
  $('#q').onclick = () => A.toNotebook(`SELECT * FROM ${fqn} LIMIT 100`, 'sql');
  const tb = $('#tb');
  const tabs = [
    () => `<div class="tbl" style="border:1px solid var(--line);border-radius:10px;overflow:auto"><table class="t"><thead><tr><th>Coluna</th><th>Tipo</th><th>Info</th></tr></thead><tbody>${t.cols.map(x => `<tr><td><b>${esc(x.name)}</b></td><td class="mono">${esc(x.type)}</td><td class="small">${[x.nullable ? '' : 'NOT NULL', x.mask ? 'máscara: ' + esc(x.mask) : '', x.comment ? esc(x.comment) : ''].filter(Boolean).join(' · ')}</td></tr>`).join('')}</tbody></table></div>`,
    () => t.sample ? `<div class="out" style="border:0;padding:0">${A.table(t.sample, 25)}</div>` : `<div class="callout bad">${esc(t.sample_error || 'Sem amostra')}</div>`,
    () => { const rows = [['Tipo', t.kind], ['Formato', t.provider], ['Local', t.location], ['Arquivos', t.files], ['Tamanho', t.size ? sz(t.size) : null], ['Versão atual', t.version], ['Particionada por', (t.partition || []).join(', ')], ['Liquid clustering', (t.cluster || []).join(', ')], ['Filtro de linhas', t.row_filter], ['Constraints', Object.entries(t.constraints || {}).map(([k, v]) => k + ': ' + v).join('; ')], ['Tags', Object.entries(t.tags || {}).map(([k, v]) => k + '=' + v).join(', ')], ...Object.entries(t.props || {}).map(([k, v]) => [k, v])].filter(r => r[1] !== null && r[1] !== undefined && r[1] !== '');
      return `<div class="list">${rows.map(r => `<div class="it" style="display:block"><span class="s">${esc(r[0])}</span><br><span class="mono small" style="overflow-wrap:anywhere">${esc(r[1])}</span></div>`).join('')}</div>${t.view_sql ? '<h4>Definição</h4>' + pre(t.view_sql) : ''}`; },
    () => t.history.length ? `<div class="list">${t.history.map(h => `<div class="it" style="display:block"><div class="row"><b>v${h.version}</b><span class="badge acc">${esc(h.operation)}</span><span class="small muted grow">${esc(h.timestamp)}</span></div><div class="small muted">${esc(h.user)}</div>${h.params && Object.keys(h.params).length ? `<div class="mono small" style="overflow-wrap:anywhere">${esc(Object.entries(h.params).map(([k, v]) => k + '=' + v).join(', '))}</div>` : ''}${h.metrics && Object.keys(h.metrics).length ? `<div class="mono small muted" style="overflow-wrap:anywhere">${esc(Object.entries(h.metrics).map(([k, v]) => k + '=' + v).join(', '))}</div>` : ''}</div>`).join('')}</div>` : '<div class="empty">Sem histórico (não é uma tabela Delta).</div>',
    () => t.grants.length ? `<div class="list">${t.grants.map(g => `<div class="it"><span class="grow"><span class="t">${esc(g[0])}</span><br><span class="s">${esc(g[1])}</span></span></div>`).join('')}</div><p class="small muted">Permissões herdadas do catálogo e do schema não aparecem aqui. Veja com <code>SHOW GRANTS ON SCHEMA ...</code>.</p>` : '<div class="empty">Nenhuma permissão direta nesta tabela. O dono e os admins têm acesso; outros usuários dependem de GRANT.</div>',
  ];
  const show = k => { body.querySelectorAll('#ttab button').forEach(b => b.classList.toggle('on', +b.dataset.k === k)); tb.innerHTML = tabs[k](); };
  body.querySelectorAll('#ttab button').forEach(b => b.onclick = () => show(+b.dataset.k));
  show(0);
}
async function volumeView(body, path) {
  body.innerHTML = '<div class="empty"><span class="spin"></span></div>';
  const segs = path.split('/').filter(Boolean); // Volumes c s v ...
  const r = await A.call('files', path);
  const up = segs.length > 4 ? '/' + segs.slice(0, -1).join('/') : null;
  body.innerHTML = back(segs.length > 4 ? '..' : segs[1] + '.' + segs[2], up ? 'catalogo:vol.' + up : 'catalogo:' + segs[1] + '.' + segs[2]) +
    `<p class="mono small" style="overflow-wrap:anywhere">${esc(path)}</p>
    ${r.error ? `<div class="callout bad">${esc(r.error)}</div>` : r.items.length ? `<div class="list">${r.items.map(f => `<button data-f="${esc(f.path.replace(/^dbfs:/, ''))}" data-dir="${f.dir ? 1 : ''}"><span class="ico">${A.icon(f.dir ? 'folder' : 'file')}</span><span class="grow"><span class="t" style="overflow-wrap:anywhere">${esc(f.name)}</span><br><span class="s">${f.dir ? 'pasta' : sz(f.size)}</span></span></button>`).join('')}</div>` : '<div class="empty">Pasta vazia.</div>'}
    <div class="row" style="margin-top:12px"><label class="btn sm">Enviar arquivo<input type="file" id="up" accept=".json,.csv,.txt,.log,.xml,.tsv" style="display:none"></label><button class="btn sm" id="newf">Novo arquivo de texto</button><button class="btn sm" id="cp">Copiar caminho</button></div><div id="fv"></div>`;
  wireBack(body);
  body.querySelectorAll('[data-f]').forEach(b => b.onclick = async () => {
    if (b.dataset.dir) return A.go('workspace', 'catalogo:vol.' + b.dataset.f.replace(/\/$/, ''));
    const h = await A.call('head', b.dataset.f);
    $('#fv').innerHTML = `<h4 style="overflow-wrap:anywhere">${esc(b.dataset.f.split('/').pop())}</h4>` + (h.error ? `<div class="callout bad">${esc(h.error)}</div>` : pre(h.text));
    $('#fv').scrollIntoView({ behavior: 'smooth' });
  });
  $('#cp').onclick = () => navigator.clipboard && navigator.clipboard.writeText(path).then(() => A.toast('Caminho copiado'), () => {});
  const put = async (name, text) => { const r2 = await A.call('put_file', path.replace(/\/$/, '') + '/' + name, text); if (r2.error) A.toast(r2.error); else { A.persist(); A.toast('Arquivo salvo'); volumeView(body, path); } };
  $('#up').onchange = e => { const f = e.target.files[0]; if (!f) return; if (f.size > 2e6) return A.toast('Arquivo grande demais (máximo 2 MB)'); f.text().then(t => put(f.name, t)); };
  $('#newf').onclick = () => A.sheet(`<h3>Novo arquivo</h3><input type="text" id="fn" placeholder="pedidos_extra.json" autocapitalize="off" autocorrect="off"><textarea class="plain mono" id="ft" rows="8" style="margin-top:8px;font-size:14px" autocapitalize="off" autocorrect="off" spellcheck="false" placeholder='{"id_pedido": 9001, "valor_total": 10.5}'></textarea><div class="row" style="justify-content:flex-end;margin-top:10px"><button class="btn" data-x>Cancelar</button><button class="btn pri" data-ok>Salvar</button></div>`,
    (s, close) => { $('[data-x]', s).onclick = close; $('[data-ok]', s).onclick = () => { const n = $('#fn', s).value.trim(); if (!n) return; close(); put(n, $('#ft', s).value); }; });
}

/* ================= Jobs ================= */
const jobByName = n => A.S.jobs.find(j => j.name === n);
const syncPipes = () => A.call('sync_pipelines', JSON.stringify(A.S.pipelines)).catch(() => {});
A.runJob = async (job, prevRun, params) => {
  await A.syncNotebooks(true); await syncPipes();
  const clean = JSON.parse(JSON.stringify(job));
  const r = await A.call('job', JSON.stringify(clean), prevRun ? JSON.stringify(prevRun) : null, params ? JSON.stringify(params) : null);
  r.job = job.name; r.jobId = job.id; r.at = Date.now();
  (r.tasks || []).forEach(t => { (t.outputs || []).forEach(o => { if (o.t === 'table') o.rows = o.rows.slice(0, 50); }); });
  A.S.jobRuns.push(r); if (A.S.jobRuns.length > 40) A.S.jobRuns.shift();
  A.save(); A.persist();
  return r;
};
function jobsView(body, arg) {
  const [kind, id, rid] = (arg || '').split(':');
  if (kind === 'job') return jobView(body, +id);
  if (kind === 'run') return runView(body, +id, +rid);
  body.innerHTML = `<div class="row"><h3 class="grow" style="margin:0">Jobs</h3><button class="btn sm pri" id="nj">${A.icon('plus', 'width="16" height="16"')} Criar job</button></div>
  <div class="list" style="margin-top:10px">${A.S.jobs.map(j => { const last = A.S.jobRuns.filter(r => r.jobId === j.id).slice(-1)[0];
    return `<button data-j="${j.id}"><span class="ico">${A.icon('nb')}</span><span class="grow"><span class="t" style="overflow-wrap:anywhere">${esc(j.name)}</span><br><span class="s">${j.tasks.length} tarefas${j.bundle ? ' · bundle ' + esc(j.bundle) : ''}</span></span>${last ? `<span class="state st-${last.state}">${last.state}</span>` : ''}</button>`; }).join('') || '<div class="empty">Nenhum job.</div>'}</div>
  <h3>Execuções recentes</h3>${runList(A.S.jobRuns.slice().reverse().slice(0, 15))}`;
  body.querySelectorAll('[data-j]').forEach(b => b.onclick = () => A.go('workspace', 'jobs:job:' + b.dataset.j));
  wireRuns(body);
  $('#nj').onclick = () => A.ask('Nome do job', 'meu_job', name => { const j = { id: Date.now() % 1e6, name, parameters: [], tasks: [{ task_key: 'tarefa_1', type: 'notebook', notebook: A.S.notebooks[A.S.nbOrder[0]].name }] }; A.S.jobs.push(j); A.save(); A.go('workspace', 'jobs:job:' + j.id); });
}
const runList = runs => runs.length ? `<div class="list">${runs.map(r => `<button data-run="${r.jobId}:${r.run_id}"><span class="grow"><span class="t" style="overflow-wrap:anywhere">${esc(r.job)}${r.repair ? ' · reparo' : ''}</span><br><span class="s">Run ${r.run_id} · ${new Date(r.at).toLocaleString('pt-BR')}</span></span><span class="state st-${r.state}">${r.state}</span></button>`).join('')}</div>` : '<div class="empty">Nenhuma execução ainda.</div>';
const wireRuns = host => host.querySelectorAll('[data-run]').forEach(b => b.onclick = () => A.go('workspace', 'jobs:run:' + b.dataset.run));

function dagSvg(nodes, edges, opts = {}) {
  // nodes: [{id, label, sub, state}] edges: [[from, to, label]]
  const depth = {}; const get = id => { if (depth[id] !== undefined) return depth[id]; depth[id] = 0; const ins = edges.filter(e => e[1] === id); depth[id] = ins.length ? Math.max(...ins.map(e => get(e[0]) + 1)) : 0; return depth[id]; };
  nodes.forEach(n => get(n.id));
  const cols = {}; nodes.forEach(n => { (cols[depth[n.id]] = cols[depth[n.id]] || []).push(n); });
  const W = 150, H = 54, GX = 46, GY = 16, pos = {};
  Object.entries(cols).forEach(([d, ns]) => ns.forEach((n, k) => { pos[n.id] = { x: 12 + d * (W + GX), y: 12 + k * (H + GY) }; }));
  const maxX = Math.max(...Object.values(pos).map(p => p.x)) + W + 12, maxY = Math.max(...Object.values(pos).map(p => p.y)) + H + 12;
  const color = s => ({ SUCCESS: 'var(--ok)', COMPLETED: 'var(--ok)', FAILED: 'var(--bad)', UPSTREAM_FAILED: 'var(--bad)', RUNNING: 'var(--warn)' }[s] || 'var(--line)');
  const e = edges.filter(x => pos[x[0]] && pos[x[1]]).map(([a, b, l]) => { const p = pos[a], q = pos[b]; const x1 = p.x + W, y1 = p.y + H / 2, x2 = q.x, y2 = q.y + H / 2; const mx = (x1 + x2) / 2;
    return `<path d="M${x1} ${y1} C${mx} ${y1} ${mx} ${y2} ${x2 - 4} ${y2}" fill="none" stroke="var(--muted)" stroke-width="1.4" marker-end="url(#ah)"/>${l ? `<text x="${mx}" y="${(y1 + y2) / 2 - 4}" font-size="10" fill="var(--muted)" text-anchor="middle">${esc(l)}</text>` : ''}`; }).join('');
  const n = nodes.map(x => { const p = pos[x.id]; const lab = x.label.length > 19 ? x.label.slice(0, 18) + '…' : x.label;
    return `<g ${opts.click ? `data-node="${esc(x.id)}" style="cursor:pointer"` : ''}><rect x="${p.x}" y="${p.y}" width="${W}" height="${H}" rx="9" fill="var(--panel)" stroke="${color(x.state)}" stroke-width="${x.state ? 2 : 1}"/><text x="${p.x + 10}" y="${p.y + 22}" font-size="12.5" font-weight="700" fill="var(--ink)">${esc(lab)}</text><text x="${p.x + 10}" y="${p.y + 40}" font-size="11" fill="var(--muted)">${esc(x.sub || '')}</text></g>`; }).join('');
  return `<div class="dag"><svg width="${maxX}" height="${maxY}" viewBox="0 0 ${maxX} ${maxY}" role="img" aria-label="Grafo de dependências"><defs><marker id="ah" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M0 0L10 5L0 10z" fill="var(--muted)"/></marker></defs>${e}${n}</svg></div>`;
}
const taskSub = t => t.type === 'notebook' ? 'Notebook · ' + (t.notebook || '') : t.type === 'condition' ? 'If/else' : t.type === 'for_each' ? 'For each' : t.type === 'sql' ? 'SQL' : t.type === 'pipeline' ? 'Pipeline' : t.type;

function jobView(body, id) {
  const j = A.S.jobs.find(x => x.id === id); if (!j) return A.go('workspace', 'jobs');
  const runs = A.S.jobRuns.filter(r => r.jobId === j.id).slice().reverse();
  const edges = []; j.tasks.forEach(t => (t.depends_on || []).forEach(d => edges.push([d.task_key, t.task_key, d.outcome ? d.outcome : ''])));
  const sch = j.schedule || { type: 'manual' };
  body.innerHTML = back('Jobs', 'jobs') + `<h2 style="overflow-wrap:anywhere">${esc(j.name)}</h2>
  <div class="row"><button class="btn pri" id="runnow">${A.icon('play', 'width="16" height="16"')} Executar agora</button><button class="btn" id="runp">Executar com parâmetros</button><button class="btn sm" id="jmenu" aria-label="Mais">${A.icon('more', 'width="20" height="20"')}</button></div>
  <h3>Tarefas</h3>${dagSvg(j.tasks.map(t => ({ id: t.task_key, label: t.task_key, sub: taskSub(t) })), edges, { click: true })}
  <div class="list" style="margin-top:10px">${j.tasks.map(t => `<button data-t="${esc(t.task_key)}"><span class="grow"><span class="t">${esc(t.task_key)}</span><br><span class="s">${esc(taskSub(t))}${t.depends_on && t.depends_on.length ? ' · depende de ' + esc(t.depends_on.map(d => d.task_key + (d.outcome ? ` (${d.outcome})` : '')).join(', ')) : ''}${t.run_if && t.run_if !== 'ALL_SUCCESS' ? ' · run_if ' + t.run_if : ''}${t.max_retries ? ' · retries ' + t.max_retries : ''}</span></span></button>`).join('')}
    <button id="addt"><span class="ico">${A.icon('plus')}</span><span class="t">Adicionar tarefa</span></button></div>
  <h3>Parâmetros do job</h3><div class="list">${(j.parameters || []).map((p, k) => `<div class="it"><span class="grow mono small">${esc(p.name)} = ${esc(p.default)}</span><button class="icbtn" data-dp="${k}" aria-label="Remover">${A.icon('trash')}</button></div>`).join('')}<button id="addp"><span class="ico">${A.icon('plus')}</span><span class="t">Adicionar parâmetro</span></button></div>
  <h3>Gatilho</h3><div class="card" style="margin-top:0"><div class="row"><select class="chip" id="trig"><option value="manual">Manual</option><option value="cron">Agendado (cron)</option><option value="file_arrival">Chegada de arquivo</option><option value="table_update">Atualização de tabela</option><option value="continuous">Contínuo</option></select><label class="small"><input type="checkbox" id="paused" ${sch.paused ? 'checked' : ''}> Pausado</label></div><div id="trigx"></div>
    <p class="small muted" style="margin-bottom:0">No simulador o gatilho fica registrado na definição (veja em JSON), e você dispara a execução manualmente.</p></div>
  <h3>Execuções</h3>${runList(runs)}`;
  wireBack(body); wireRuns(body);
  const trig = $('#trig'); trig.value = sch.type || 'manual';
  const trigx = () => { const t = trig.value; $('#trigx').innerHTML = t === 'cron' ? `<label class="f">Expressão Quartz cron</label><input type="text" id="tv" value="${esc(sch.cron || '0 0 6 * * ?')}"><label class="f">Fuso</label><input type="text" id="tz" value="${esc(sch.tz || 'America/Sao_Paulo')}">` : t === 'file_arrival' ? `<label class="f">URL monitorada (volume ou local externo)</label><input type="text" id="tv" value="${esc(sch.url || '/Volumes/main/default/raw/pedidos/')}">` : t === 'table_update' ? `<label class="f">Tabelas monitoradas</label><input type="text" id="tv" value="${esc(sch.tables || 'main.default.pedidos_silver')}">` : '';
    body.querySelectorAll('#trigx input').forEach(i => i.onchange = saveTrig); };
  const saveTrig = () => { const t = trig.value; const v = $('#tv') && $('#tv').value; j.schedule = { type: t, paused: $('#paused').checked, ...(t === 'cron' ? { cron: v, tz: $('#tz').value } : t === 'file_arrival' ? { url: v } : t === 'table_update' ? { tables: v } : {}) }; A.save(); };
  trig.onchange = () => { trigx(); saveTrig(); }; $('#paused').onchange = saveTrig; trigx();
  const go = async (params) => { const b = $('#runnow'); b.disabled = true; b.innerHTML = '<span class="spin"></span> Executando…'; try { const r = await A.runJob(j, null, params); A.go('workspace', `jobs:run:${j.id}:${r.run_id}`); } catch (e) { A.toast(e.message); b.disabled = false; } };
  $('#runnow').onclick = () => go();
  $('#runp').onclick = () => A.sheet(`<h3>Executar com parâmetros</h3>${(j.parameters || []).map(p => `<label class="f">${esc(p.name)}</label><input type="text" data-pn="${esc(p.name)}" value="${esc(p.default)}" autocapitalize="off">`).join('') || '<p class="muted">Este job não tem parâmetros.</p>'}<div class="row" style="justify-content:flex-end;margin-top:12px"><button class="btn" data-x>Cancelar</button><button class="btn pri" data-ok>Executar</button></div>`,
    (s, close) => { $('[data-x]', s).onclick = close; $('[data-ok]', s).onclick = () => { const p = {}; s.querySelectorAll('[data-pn]').forEach(i => p[i.dataset.pn] = i.value); close(); go(p); }; });
  body.querySelectorAll('[data-t]').forEach(b => b.onclick = () => taskEditor(j, j.tasks.find(t => t.task_key === b.dataset.t)));
  body.querySelectorAll('[data-node]').forEach(g => g.onclick = () => taskEditor(j, j.tasks.find(t => t.task_key === g.dataset.node)));
  $('#addt').onclick = () => taskEditor(j, null);
  $('#addp').onclick = () => A.ask('Nome do parâmetro', 'catalogo', n => A.ask('Valor padrão de ' + n, '', v => { (j.parameters = j.parameters || []).push({ name: n, default: v }); A.save(); jobView(body, id); }));
  body.querySelectorAll('[data-dp]').forEach(b => b.onclick = () => { j.parameters.splice(+b.dataset.dp, 1); A.save(); jobView(body, id); });
  $('#jmenu').onclick = () => A.sheet(`<h3>${esc(j.name)}</h3><div class="list"><button data-m="json"><span class="t">Ver e editar como JSON</span></button><button data-m="ren"><span class="t">Renomear</span></button><button data-m="reset"><span class="t">Restaurar job de exemplo</span></button><button data-m="del"><span class="t" style="color:var(--bad)">Excluir job</span></button></div>`, (s, close) => s.onclick = e => {
    const m = e.target.closest('[data-m]'); if (!m) return; close();
    if (m.dataset.m === 'json') jsonEditor(j, body, id);
    if (m.dataset.m === 'ren') A.ask('Renomear job', j.name, n => { j.name = n; A.save(); jobView(body, id); });
    if (m.dataset.m === 'reset') { const d = A.defaultJob(); d.id = j.id; Object.assign(j, d); A.save(); jobView(body, id); }
    if (m.dataset.m === 'del') A.confirm('Excluir job', `Excluir "${j.name}"?`, () => { A.S.jobs = A.S.jobs.filter(x => x !== j); A.save(); A.go('workspace', 'jobs'); }, 'Excluir');
  });
}
function jsonEditor(j, body, id) {
  A.sheet(`<h3>Definição do job (JSON)</h3><p class="small muted">Formato simplificado inspirado na Jobs API: tasks, depends_on, run_if, outcome, max_retries, condition, for_each.</p><div id="je"></div><div class="row" style="justify-content:flex-end;margin-top:10px"><button class="btn" data-x>Cancelar</button><button class="btn pri" data-ok>Salvar</button></div>`, (s, close) => {
    const copy = JSON.parse(JSON.stringify(j)); delete copy.id;
    const ed = A.editor($('#je', s), { code: JSON.stringify(copy, null, 2), lang: 'python' });
    $('[data-x]', s).onclick = close;
    $('[data-ok]', s).onclick = () => { try { const v = JSON.parse(ed.get()); if (!Array.isArray(v.tasks)) throw new Error('"tasks" precisa ser uma lista'); Object.assign(j, v, { id: j.id }); A.save(); close(); jobView(body, id); } catch (e) { A.toast('JSON inválido: ' + e.message); } };
  });
}
function taskEditor(j, t) {
  const isNew = !t; t = t ? JSON.parse(JSON.stringify(t)) : { task_key: 'tarefa_' + (j.tasks.length + 1), type: 'notebook', notebook: A.S.notebooks[A.S.nbOrder[0]].name, depends_on: [] };
  const nbs = A.S.nbOrder.map(k => A.S.notebooks[k].name);
  const nbSel = (v, idn) => `<select class="inp" id="${idn}">${nbs.map(n => `<option ${n === v ? 'selected' : ''}>${esc(n)}</option>`).join('')}</select>`;
  const others = j.tasks.filter(x => x.task_key !== t.task_key);
  A.sheet(`<h3>${isNew ? 'Nova tarefa' : 'Tarefa ' + esc(t.task_key)}</h3>
    <label class="f">task_key</label><input type="text" id="tk" value="${esc(t.task_key)}" autocapitalize="off">
    <label class="f">Tipo</label><select class="inp" id="ty">${[['notebook', 'Notebook'], ['sql', 'SQL'], ['pipeline', 'Pipeline'], ['condition', 'If/else condition'], ['for_each', 'For each']].map(([v, n]) => `<option value="${v}" ${t.type === v ? 'selected' : ''}>${n}</option>`).join('')}</select>
    <div id="tx"></div>
    <label class="f">Depende de</label><div class="list">${others.map(o => { const d = (t.depends_on || []).find(x => x.task_key === o.task_key); return `<div class="it"><label class="grow"><input type="checkbox" data-dep="${esc(o.task_key)}" ${d ? 'checked' : ''}> ${esc(o.task_key)}</label>${o.type === 'condition' ? `<select class="chip" data-out="${esc(o.task_key)}"><option value="">qualquer</option><option value="true" ${d && d.outcome === 'true' ? 'selected' : ''}>true</option><option value="false" ${d && d.outcome === 'false' ? 'selected' : ''}>false</option></select>` : ''}</div>`; }).join('') || '<div class="it muted small">Nenhuma outra tarefa.</div>'}</div>
    <label class="f">Executar se (run_if)</label><select class="inp" id="ri">${['ALL_SUCCESS', 'AT_LEAST_ONE_SUCCESS', 'NONE_FAILED', 'ALL_DONE', 'AT_LEAST_ONE_FAILED', 'ALL_FAILED'].map(v => `<option ${(t.run_if || 'ALL_SUCCESS') === v ? 'selected' : ''}>${v}</option>`).join('')}</select>
    <label class="f">Tentativas extras (max_retries)</label><input type="text" inputmode="numeric" id="mr" value="${t.max_retries || 0}">
    <div class="row" style="justify-content:space-between;margin-top:14px">${isNew ? '<span></span>' : '<button class="btn" data-del style="color:var(--bad)">Excluir</button>'}<span class="row"><button class="btn" data-x>Cancelar</button><button class="btn pri" data-ok>Salvar</button></span></div>`, (s, close) => {
    const tx = $('#tx', s);
    const extra = () => { const ty = $('#ty', s).value;
      tx.innerHTML = ty === 'notebook' ? `<label class="f">Notebook</label>${nbSel(t.notebook, 'nbp')}<label class="f">Parâmetros (base_parameters, JSON)</label><input type="text" id="bp" value='${esc(JSON.stringify(t.base_parameters || {}))}' autocapitalize="off">`
        : ty === 'sql' ? `<label class="f">Consulta SQL</label><textarea class="plain mono" id="sq" rows="4" style="font-size:14px" autocapitalize="off" spellcheck="false">${esc(t.sql || 'SELECT 1')}</textarea>`
        : ty === 'pipeline' ? `<label class="f">Pipeline</label><select class="inp" id="pp">${A.S.pipelines.map(p => `<option ${p.name === t.pipeline ? 'selected' : ''}>${esc(p.name)}</option>`).join('')}</select><label class="small"><input type="checkbox" id="fr" ${t.full_refresh ? 'checked' : ''}> Full refresh</label>`
        : ty === 'condition' ? `<label class="f">Valor da esquerda</label><input type="text" id="cl" value="${esc((t.condition || {}).left || '{{job.parameters.ambiente}}')}" autocapitalize="off"><label class="f">Operador</label><select class="inp" id="co">${['EQUAL_TO', 'NOT_EQUAL', 'GREATER_THAN', 'GREATER_THAN_OR_EQUAL', 'LESS_THAN', 'LESS_THAN_OR_EQUAL'].map(o => `<option ${(t.condition || {}).op === o ? 'selected' : ''}>${o}</option>`).join('')}</select><label class="f">Valor da direita</label><input type="text" id="cr" value="${esc((t.condition || {}).right || 'prod')}" autocapitalize="off">`
        : `<label class="f">inputs (lista JSON ou referência)</label><input type="text" id="fi" value='${esc(t.inputs || '["SP","RJ"]')}' autocapitalize="off"><label class="f">Notebook de cada iteração</label>${nbSel((t.for_task || {}).notebook, 'fnb')}<label class="f">Parâmetros (use {{input}})</label><input type="text" id="fbp" value='${esc(JSON.stringify((t.for_task || {}).base_parameters || { uf: '{{input}}' }))}' autocapitalize="off">`; };
    $('#ty', s).onchange = extra; extra();
    $('[data-x]', s).onclick = close;
    const del = $('[data-del]', s); if (del) del.onclick = () => { close(); j.tasks = j.tasks.filter(x => x.task_key !== t.task_key); j.tasks.forEach(x => x.depends_on = (x.depends_on || []).filter(d => d.task_key !== t.task_key)); A.save(); A.go('workspace', 'jobs:job:' + j.id); };
    $('[data-ok]', s).onclick = () => {
      try {
        const ty = $('#ty', s).value; const nt = { task_key: $('#tk', s).value.trim().replace(/\s+/g, '_'), type: ty };
        if (!nt.task_key) throw new Error('task_key vazio');
        if (ty === 'notebook') { nt.notebook = $('#nbp', s).value; nt.base_parameters = JSON.parse($('#bp', s).value || '{}'); }
        if (ty === 'sql') nt.sql = $('#sq', s).value;
        if (ty === 'pipeline') { nt.pipeline = $('#pp', s).value; nt.full_refresh = $('#fr', s).checked; }
        if (ty === 'condition') nt.condition = { left: $('#cl', s).value, op: $('#co', s).value, right: $('#cr', s).value };
        if (ty === 'for_each') nt.for_task = { notebook: $('#fnb', s).value, base_parameters: JSON.parse($('#fbp', s).value || '{}') }, nt.inputs = $('#fi', s).value;
        nt.depends_on = [...s.querySelectorAll('[data-dep]:checked')].map(c => { const o = s.querySelector(`[data-out="${c.dataset.dep}"]`); return o && o.value ? { task_key: c.dataset.dep, outcome: o.value } : { task_key: c.dataset.dep }; });
        const ri = $('#ri', s).value; if (ri !== 'ALL_SUCCESS') nt.run_if = ri;
        const mr = parseInt($('#mr', s).value) || 0; if (mr) nt.max_retries = mr;
        if (isNew) { if (j.tasks.some(x => x.task_key === nt.task_key)) throw new Error('Já existe uma tarefa com esse nome'); j.tasks.push(nt); }
        else { const k = j.tasks.findIndex(x => x.task_key === t.task_key); const old = t.task_key; j.tasks[k] = nt; if (old !== nt.task_key) j.tasks.forEach(x => (x.depends_on || []).forEach(d => { if (d.task_key === old) d.task_key = nt.task_key; })); }
        A.save(); close(); A.go('workspace', 'jobs:job:' + j.id);
      } catch (e) { A.toast(e.message); }
    };
  });
}
function runView(body, jobId, runId) {
  const r = A.S.jobRuns.find(x => x.run_id === runId && x.jobId === jobId); const j = A.S.jobs.find(x => x.id === jobId);
  if (!r) return A.go('workspace', 'jobs');
  const edges = []; const defs = j ? j.tasks : [];
  defs.forEach(t => (t.depends_on || []).forEach(d => edges.push([d.task_key, t.task_key, d.outcome || ''])));
  const canRepair = j && r.state === 'FAILED' && !A.S.jobRuns.some(x => x.jobId === jobId && x.at > r.at && x.repair && x.repairOf === r.run_id);
  body.innerHTML = back(j ? j.name : 'Jobs', j ? 'jobs:job:' + j.id : 'jobs') + `<h2>Run ${r.run_id}</h2>
  <div class="row"><span class="state st-${r.state}">${r.state}</span>${r.repair ? '<span class="badge">repair run</span>' : ''}<span class="small muted">${new Date(r.at).toLocaleString('pt-BR')}</span></div>
  ${r.error ? `<div class="callout bad">${esc(r.error)}</div>` : ''}
  ${Object.keys(r.parameters || {}).length ? `<p class="small mono muted">parâmetros: ${esc(Object.entries(r.parameters).map(([k, v]) => k + '=' + v).join(', '))}</p>` : ''}
  ${canRepair ? `<div class="callout"><b>Execução com falha.</b> Corrija o problema (por exemplo no notebook) e use Reparar: só as tarefas que falharam ou não rodaram são executadas de novo.<div class="row" style="margin-top:8px"><button class="btn pri" id="repair">Reparar execução</button><button class="btn sm" id="fix">Abrir notebook com erro</button></div></div>` : ''}
  ${(r.tasks || []).length ? dagSvg(r.tasks.map(t => ({ id: t.key, label: t.key, sub: t.state + (t.reused ? ' · reaproveitada' : ''), state: t.state })), edges) : ''}
  <div class="list" style="margin-top:10px">${(r.tasks || []).map((t, k) => `<button data-k="${k}"><span class="grow"><span class="t">${esc(t.key)}</span><br><span class="s">${esc(t.message || '')}${t.attempts > 1 ? ` · ${t.attempts} tentativas` : ''}${t.reused ? ' · reaproveitada do run anterior' : ''}${t.secs ? ` · ${t.secs}s` : ''}</span></span><span class="state st-${t.state}">${t.state}</span></button>`).join('')}</div>
  <div id="tout"></div>`;
  wireBack(body);
  body.querySelectorAll('[data-k]').forEach(b => b.onclick = () => { const t = r.tasks[+b.dataset.k]; const h = $('#tout');
    h.innerHTML = `<h3>${esc(t.key)}</h3>${t.outcome ? `<p>Resultado da condição: <b>${esc(t.outcome)}</b></p>` : ''}${t.exit ? `<p>dbutils.notebook.exit: <code>${esc(t.exit)}</code></p>` : ''}${Object.keys(t.values || {}).length ? `<p>Task values: <code>${esc(JSON.stringify(t.values))}</code></p>` : ''}${(t.iterations || []).length ? `<div class="list">${t.iterations.map(i => `<div class="it"><span class="grow">input <code>${esc(JSON.stringify(i.input))}</code> · ${esc(i.exit || i.message || '')}</span><span class="state st-${i.state}">${i.state}</span></div>`).join('')}</div>` : ''}<div class="out cell" style="padding:10px"></div>`;
    const o = h.querySelector('.out'); A.renderOut(o, { outputs: t.outputs || [] }); if (!(t.outputs || []).length) o.innerHTML = '<span class="muted small">Sem saída.</span>'; o.style.display = 'block'; h.scrollIntoView({ behavior: 'smooth' }); });
  if (canRepair) {
    $('#repair').onclick = async () => { const b = $('#repair'); b.disabled = true; b.innerHTML = '<span class="spin"></span> Reparando…'; try { const nr = await A.runJob(j, r); nr.repairOf = r.run_id; A.save(); A.go('workspace', `jobs:run:${j.id}:${nr.run_id}`); } catch (e) { A.toast(e.message); } };
    $('#fix').onclick = () => { const f = (r.tasks || []).find(t => t.state === 'FAILED'); const def = f && defs.find(t => t.task_key === f.key); const name = def && (def.notebook || (def.for_task || {}).notebook); const id = name && A.S.nbOrder.find(k => A.S.notebooks[k].name === name); if (id) A.go('notebook', id); else A.toast('A tarefa com falha não é um notebook'); };
  }
}

/* ================= Pipelines ================= */
function pipesView(body, arg) {
  const [kind, name] = (arg || '').split(':');
  if (kind === 'p') return pipeView(body, name);
  body.innerHTML = `<div class="row"><h3 class="grow" style="margin:0">Pipelines declarativos (Lakeflow)</h3><button class="btn sm pri" id="np">${A.icon('plus', 'width="16" height="16"')} Criar</button></div>
  <div class="list" style="margin-top:10px">${A.S.pipelines.map(p => { const last = (A.S.pipeRuns || {})[p.name]; return `<button data-p="${esc(p.name)}"><span class="ico">${A.icon('stream')}</span><span class="grow"><span class="t">${esc(p.name)}</span><br><span class="s">${p.sources.length} arquivos · destino ${esc(p.catalog)}.${esc(p.schema)}</span></span>${last ? `<span class="state st-${last.state}">${last.state}</span>` : ''}</button>`; }).join('')}</div>
  <p class="small muted">Antigo Delta Live Tables (DLT), hoje Lakeflow Spark Declarative Pipelines. Em SQL use <code>CREATE OR REFRESH STREAMING TABLE / MATERIALIZED VIEW</code>; em Python, <code>from pyspark import pipelines as dp</code> (ou <code>import dlt</code>).</p>`;
  body.querySelectorAll('[data-p]').forEach(b => b.onclick = () => A.go('workspace', 'pipelines:p:' + b.dataset.p));
  $('#np').onclick = () => A.ask('Nome do pipeline', 'meu_pipeline', n => { if (A.S.pipelines.some(p => p.name === n)) return A.toast('Já existe'); A.S.pipelines.push({ id: A.uid(), name: n, catalog: 'main', schema: 'default', configuration: {}, sources: [{ name: 'transformations/' + n + '.sql', lang: 'sql', code: "CREATE OR REFRESH MATERIALIZED VIEW exemplo AS\nSELECT 1 AS id;\n" }] }); A.save(); A.go('workspace', 'pipelines:p:' + n); });
}
function pipeView(body, name) {
  const p = A.S.pipelines.find(x => x.name === name); if (!p) return A.go('workspace', 'pipelines');
  A.S.pipeRuns = A.S.pipeRuns || {};
  let cur = 0;
  body.innerHTML = back('Pipelines', 'pipelines') + `<h2>${esc(p.name)}</h2>
  <div class="row"><button class="btn pri" id="start">${A.icon('play', 'width="16" height="16"')} Iniciar</button><button class="btn" id="full">Full refresh</button><button class="btn sm" id="pm" aria-label="Configurações">${A.icon('more', 'width="20" height="20"')}</button></div>
  <p class="small muted">Destino: <b>${esc(p.catalog)}.${esc(p.schema)}</b> · modo ${p.mode === 'continuous' ? 'contínuo' : 'disparado (triggered)'}</p>
  <div class="seg" id="srcs"></div><div id="sed" class="cell" style="margin-top:8px"></div>
  <div id="pres"></div>`;
  wireBack(body);
  const srcs = () => { $('#srcs').innerHTML = p.sources.map((s, k) => `<button data-s="${k}" class="${k === cur ? 'on' : ''}">${esc(s.name.split('/').pop())}</button>`).join('') + `<button data-add>+ arquivo</button>`;
    body.querySelectorAll('#srcs [data-s]').forEach(b => b.onclick = () => { cur = +b.dataset.s; srcs(); });
    body.querySelector('#srcs [data-add]').onclick = () => A.ask('Nome do arquivo (.sql ou .py)', 'transformations/novo.sql', n => { p.sources.push({ name: n, lang: /\.py$/.test(n) ? 'python' : 'sql', code: '' }); cur = p.sources.length - 1; A.save(); srcs(); });
    const s = p.sources[cur]; const h = $('#sed'); h.innerHTML = `<div class="chead"><span class="num grow" style="overflow-wrap:anywhere">${esc(s.name)}</span><button class="icbtn" data-del aria-label="Excluir arquivo">${A.icon('trash')}</button></div><div class="edhost"></div>`;
    A.editor(h.querySelector('.edhost'), { code: s.code, lang: s.lang, onChange: v => { s.code = v; A.save(); }, onRun: () => run(false) });
    h.querySelector('[data-del]').onclick = () => A.confirm('Excluir arquivo', `Excluir ${s.name} do pipeline?`, () => { p.sources.splice(cur, 1); cur = 0; if (!p.sources.length) p.sources.push({ name: 'transformations/novo.sql', lang: 'sql', code: '' }); A.save(); srcs(); }, 'Excluir'); };
  srcs();
  const run = async (full) => {
    if (!A.needEngine()) return;
    const b = $(full ? '#full' : '#start'); const old = b.innerHTML; b.disabled = true; b.innerHTML = '<span class="spin"></span> Atualizando…';
    $('#pres').innerHTML = '<div class="empty"><span class="spin"></span><br>INITIALIZING → SETTING_UP_TABLES → RUNNING</div>';
    try { await syncPipes(); const r = await A.call('pipeline', JSON.stringify(p), !!full, null); r.at = Date.now(); r.events = (r.events || []).slice(-80); A.S.pipeRuns[p.name] = r; A.save(); A.persist(); showRes(r); }
    catch (e) { $('#pres').innerHTML = `<div class="callout bad">${esc(e.message)}</div>`; }
    b.disabled = false; b.innerHTML = old;
  };
  $('#start').onclick = () => run(false);
  $('#full').onclick = () => A.confirm('Full refresh', 'Apaga os dados das streaming tables e reprocessa tudo desde o início (checkpoints zerados).', () => run(true), 'Full refresh');
  $('#pm').onclick = () => A.sheet(`<h3>Configurações</h3><label class="f">Catálogo de destino</label><input type="text" id="pc" value="${esc(p.catalog)}"><label class="f">Schema de destino</label><input type="text" id="ps" value="${esc(p.schema)}"><label class="f">Modo</label><select class="inp" id="pmd"><option value="triggered">Disparado (triggered)</option><option value="continuous" ${p.mode === 'continuous' ? 'selected' : ''}>Contínuo</option></select><label class="f">Configuração (JSON, lida com spark.conf.get)</label><input type="text" id="pcf" value='${esc(JSON.stringify(p.configuration || {}))}'>
    <div class="row" style="justify-content:space-between;margin-top:12px"><span class="row"><button class="btn" data-reset>Restaurar exemplo</button><button class="btn" data-del style="color:var(--bad)">Excluir</button></span><button class="btn pri" data-ok>Salvar</button></div>`, (s, close) => {
    $('[data-ok]', s).onclick = () => { try { p.configuration = JSON.parse($('#pcf', s).value || '{}'); } catch (e) { return A.toast('JSON inválido'); } p.catalog = $('#pc', s).value.trim(); p.schema = $('#ps', s).value.trim(); p.mode = $('#pmd', s).value; A.save(); close(); pipeView(body, name); };
    $('[data-reset]', s).onclick = () => { close(); if (p.name === 'vendas_lakeflow') { Object.assign(p, A.defaultPipeline()); } else return A.toast('Só o pipeline de exemplo pode ser restaurado'); A.save(); pipeView(body, name); };
    $('[data-del]', s).onclick = () => { close(); A.confirm('Excluir pipeline', `Excluir "${p.name}"? As tabelas criadas continuam no catálogo.`, () => { A.S.pipelines = A.S.pipelines.filter(x => x !== p); A.save(); A.go('workspace', 'pipelines'); }, 'Excluir'); };
  });
  const showRes = r => {
    const g = r.graph || [];
    const names = new Set(g.map(x => x.name));
    const short = n => n.split('.').pop();
    const edges = []; g.forEach(x => (x.inputs || []).forEach(i => { if (names.has(i)) edges.push([i, x.name, '']); else if (names.has(short(i))) edges.push([short(i), x.name, '']); }));
    const kindL = k => ({ ST: 'Streaming table', MV: 'Materialized view', STREAMING_TABLE: 'Streaming table', MATERIALIZED_VIEW: 'Materialized view', VIEW: 'View', TEMPORARY_VIEW: 'View temporária', SINK: 'Sink' }[k] || k);
    $('#pres').innerHTML = `<h3>Última atualização <span class="state st-${r.state}">${r.state}</span></h3>
    <p class="small muted">${new Date(r.at).toLocaleString('pt-BR')}${r.full_refresh ? ' · full refresh' : ''} · update ${esc(String(r.update_id || '').slice(0, 8))}</p>
    ${r.error ? `<div class="callout bad"><pre style="white-space:pre-wrap;margin:0;font-size:12.5px">${esc(r.error)}</pre></div>` : ''}
    ${g.length ? dagSvg(g.map(x => ({ id: x.name, label: short(x.name), sub: kindL(x.kind) + (x.rows !== undefined && x.rows !== null ? ' · ' + x.rows + ' linhas' : ''), state: x.status })), edges) : ''}
    <div class="list" style="margin-top:10px">${g.map(x => `<div class="it" style="display:block"><div class="row"><b class="grow" style="overflow-wrap:anywhere">${esc(short(x.name))}</b><span class="state st-${x.status}">${esc(x.status || '')}</span></div>
      <div class="small muted">${kindL(x.kind)}${x.temporary ? ' (temporária)' : ''}${x.rows !== undefined && x.rows !== null ? ' · ' + x.rows + ' linhas escritas' : ''}${x.secs ? ' · ' + x.secs + 's' : ''}</div>
      ${(x.expectations || []).map(e => `<div class="small mono" style="overflow-wrap:anywhere">✓ ${esc(e.name)}: ${e.passed_records ?? 0} ok, <span style="color:${e.failed_records ? 'var(--bad)' : 'inherit'}">${e.failed_records ?? 0} falhas</span> · ${esc(e.action || '')}</div>`).join('')}</div>`).join('')}</div>
    <h3>Event log</h3><div class="list">${(r.events || []).slice().reverse().slice(0, 40).map(e => `<div class="it" style="display:block"><div class="row"><span class="badge ${e.level === 'ERROR' ? 'bad' : e.level === 'WARN' ? 'warn' : ''}">${esc(e.event_type)}</span><span class="small muted">${esc(String(e.timestamp).slice(11, 19))}</span></div><div class="small" style="overflow-wrap:anywhere">${esc(e.message)}</div></div>`).join('')}</div>
    <p class="small muted">Consulte o event log completo com SQL: <code>SELECT * FROM ${esc(p.catalog)}.${esc(p.schema)}.event_log_${esc(p.name)}</code></p>`;
  };
  if (A.S.pipeRuns[p.name]) showRes(A.S.pipeRuns[p.name]);
}

/* ================= Spark UI ================= */
async function sparkView(body) {
  const u = await A.call('sparkui');
  const jobs = (u.jobs || []).slice().reverse();
  body.innerHTML = `<div class="seg" id="su">${['Jobs', 'Streaming', 'Ambiente'].map((n, k) => `<button data-k="${k}" class="${k ? '' : 'on'}">${n}</button>`).join('')}</div><div id="sb" style="margin-top:10px"></div>`;
  const tabs = [
    () => jobs.length ? `<p class="small muted">Cada ação (count, show, display, write) gera um job. Shuffles separam stages. Toque para ver os stages e o plano.</p><div class="list">${jobs.map((j, k) => `<button data-j="${k}"><span class="ico">${j.id}</span><span class="grow"><span class="t" style="overflow-wrap:anywhere">${esc(j.desc)}</span><br><span class="s">${j.stages.length} stage${j.stages.length > 1 ? 's' : ''} · ${j.rows ?? '?'} linhas · ${(j.secs * 1000).toFixed(0)} ms${j.aqe ? ' · AQE' : ''}</span></span></button>`).join('')}</div><div id="jd"></div>` : '<div class="empty">Nenhum job ainda. Rode uma célula com display(), count() ou write.</div>',
    () => `${(u.streams || []).length ? `<div class="list">${u.streams.map(s => `<div class="it" style="display:block"><div class="row"><b class="grow">${esc(s.name || s.id)}</b><span class="state ${s.active ? 'st-RUNNING' : 'st-EXCLUDED'}">${s.active ? 'ATIVO' : 'PARADO'}</span></div><div class="small muted">${s.batches} micro-batches · última leva ${s.lastRows} linhas · sink ${esc(s.sink || '')}</div>${s.error ? `<div class="small" style="color:var(--bad)">${esc(s.error)}</div>` : ''}</div>`).join('')}</div><div class="row" style="margin-top:10px"><button class="btn" id="stopall">Parar todos os streams</button></div>` : '<div class="empty">Nenhuma consulta de streaming nesta sessão.</div>'}`,
    () => `<div class="tbl" style="border:1px solid var(--line);border-radius:10px;overflow:auto"><table class="t"><thead><tr><th>Propriedade</th><th>Valor</th></tr></thead><tbody>${Object.entries(u.conf || {}).map(([k, v]) => `<tr><td class="mono small">${esc(k)}</td><td class="mono small">${esc(v)}</td></tr>`).join('')}</tbody></table></div><p class="small muted">Mude com <code>spark.conf.set("chave", "valor")</code> ou <code>SET chave = valor</code>.</p>`,
  ];
  const show = k => { body.querySelectorAll('#su button').forEach(b => b.classList.toggle('on', +b.dataset.k === k)); $('#sb').innerHTML = tabs[k]();
    body.querySelectorAll('[data-j]').forEach(b => b.onclick = () => { const j = jobs[+b.dataset.j]; $('#jd').innerHTML = `<h3>Job ${j.id}</h3><div class="tbl" style="border:1px solid var(--line);border-radius:10px;overflow:auto"><table class="t"><thead><tr><th>Stage</th><th>Descrição</th><th>Tasks</th><th>Shuffle</th></tr></thead><tbody>${j.stages.map(s => `<tr><td>${s.id}</td><td>${esc(s.name)}</td><td class="n">${s.tasks}</td><td class="n">${s.shuffleRead ? sz(s.shuffleRead) + ' read' : s.shuffleWrite ? sz(s.shuffleWrite) + ' write' : '-'}</td></tr>`).join('')}</tbody></table></div><h4>Operações no plano</h4>${pre((j.plan || []).join(' → '))}`; $('#jd').scrollIntoView({ behavior: 'smooth' }); });
    const sa = $('#stopall'); if (sa) sa.onclick = async () => { await A.call('stop_streams'); A.toast('Streams parados'); sparkView(body); }; };
  body.querySelectorAll('#su button').forEach(b => b.onclick = () => show(+b.dataset.k));
  show(0);
}

/* ================= CLI ================= */
const DEFAULT_YAML = `bundle:
  name: vendas

variables:
  catalogo:
    description: catálogo de destino
    default: dev_catalog

targets:
  dev:
    mode: development
    default: true
    workspace:
      host: https://dbc-dev.cloud.databricks.com
  prod:
    mode: production
    variables:
      catalogo: prod_catalog
    workspace:
      host: https://dbc-prod.cloud.databricks.com
    run_as:
      service_principal_name: etl-sp@estudo.dev

resources:
  jobs:
    job_vendas:
      name: job_vendas
      parameters:
        - name: catalogo
          default: \${var.catalogo}
      tasks:
        - task_key: ingestao
          notebook_task:
            notebook_path: ./src/01_ingestao.ipynb
            base_parameters:
              catalogo: \${var.catalogo}
        - task_key: validacao
          depends_on:
            - task_key: ingestao
          notebook_task:
            notebook_path: ./src/02_validacao.ipynb
      schedule:
        quartz_cron_expression: "0 0 6 * * ?"
        timezone_id: America/Sao_Paulo
`;
// YAML mínimo: mapas por indentação, listas com "- ", escalares e strings entre aspas.
A.yaml = src => {
  const lines = src.replace(/\t/g, '  ').split('\n').map((l, n) => ({ n: n + 1, raw: l })).filter(x => x.raw.trim() && !/^\s*#/.test(x.raw)).map(x => ({ n: x.n, ind: x.raw.match(/^ */)[0].length, t: x.raw.trim().replace(/\s+#.*$/, '') }));
  let i = 0;
  const scalar = v => { v = v.trim(); if (/^".*"$|^'.*'$/.test(v)) return v.slice(1, -1); if (v === 'true') return true; if (v === 'false') return false; if (v === 'null' || v === '~') return null; if (/^-?\d+(\.\d+)?$/.test(v)) return +v; if (/^\[.*\]$/.test(v)) return v.slice(1, -1).split(',').map(s => scalar(s)).filter(s => s !== ''); return v; };
  const block = ind => {
    if (i >= lines.length) return null;
    if (lines[i].t.startsWith('- ')) { const arr = []; while (i < lines.length && lines[i].ind === ind && lines[i].t.startsWith('- ')) { const L = lines[i]; const rest = L.t.slice(2);
        if (/^[\w.-]+:(\s|$)/.test(rest)) { lines[i] = { n: L.n, ind: ind + 2, t: rest }; arr.push(block(ind + 2)); } else { arr.push(scalar(rest)); i++; } } return arr; }
    const obj = {};
    while (i < lines.length && lines[i].ind === ind && !lines[i].t.startsWith('- ')) {
      const L = lines[i]; const m = L.t.match(/^([^:]+):(.*)$/); if (!m) throw new Error(`linha ${L.n}: esperado "chave: valor"`);
      i++; const k = m[1].trim().replace(/^["']|["']$/g, ''), v = m[2].trim();
      if (v) obj[k] = scalar(v); else if (i < lines.length && lines[i].ind > ind) obj[k] = block(lines[i].ind); else if (i < lines.length && lines[i].ind === ind && lines[i].t.startsWith('- ')) obj[k] = block(ind); else obj[k] = null;
    }
    if (i < lines.length && lines[i].ind > ind) throw new Error(`linha ${lines[i].n}: indentação inesperada`);
    return obj;
  };
  const r = block(lines.length ? lines[0].ind : 0);
  if (i < lines.length) throw new Error(`linha ${lines[i].n}: indentação inesperada`);
  return r || {};
};
function bundleResolve(cfg, target, vars) {
  const errs = [], warns = [];
  if (!cfg.bundle || !cfg.bundle.name) errs.push('bundle.name é obrigatório');
  const targets = cfg.targets || {};
  if (!target) target = Object.keys(targets).find(k => targets[k] && targets[k].default) || Object.keys(targets)[0];
  const T = targets[target]; if (!T) { errs.push(`target "${target}" não existe em databricks.yml (targets: ${Object.keys(targets).join(', ') || 'nenhum'})`); return { errs, warns }; }
  const V = {}; const decl = cfg.variables || {};
  for (const [k, d] of Object.entries(decl)) { const env = null; V[k] = vars[k] ?? env ?? ((T.variables || {})[k]) ?? (d && d.default); if (V[k] === undefined || V[k] === null) errs.push(`a variável "${k}" não tem valor: defina default, um valor no target, BUNDLE_VAR_${k} ou --var="${k}=..."`); }
  for (const k of Object.keys(vars)) if (!(k in decl)) errs.push(`variável "${k}" passada em --var não está declarada em variables`);
  const user = (A.S.user || 'igor@estudo.dev');
  const sub = o => JSON.parse(JSON.stringify(o).replace(/\$\{([\w.]+)\}/g, (m, p) => { if (p.startsWith('var.')) { const k = p.slice(4); if (!(k in V)) { errs.push(`referência a variável não declarada: ${m}`); return m; } return String(V[k]); } if (p === 'bundle.target') return target; if (p === 'bundle.name') return cfg.bundle.name; if (p === 'workspace.current_user.userName') return user; if (p === 'workspace.current_user.short_name') return user.split('@')[0]; errs.push('referência desconhecida: ' + m); return m; }));
  const res = sub(cfg.resources || {});
  const mode = T.mode || null;
  if (mode === 'production') { if (!T.run_as && !(cfg.run_as)) warns.push('target de produção sem run_as: recomendável rodar como service principal'); }
  return { errs, warns, target, T, V, mode, res };
}
function bundleJobs(b) {
  const out = []; const short = (A.S.user || 'igor@estudo.dev').split('@')[0];
  for (const [key, jj] of Object.entries((b.res && b.res.jobs) || {})) {
    const name = (b.mode === 'development' ? `[dev ${short}] ` : '') + (jj.name || key);
    const tasks = (jj.tasks || []).map(t => { const o = { task_key: t.task_key }; if (t.depends_on) o.depends_on = t.depends_on.map(d => ({ task_key: d.task_key, ...(d.outcome ? { outcome: String(d.outcome) } : {}) })); if (t.run_if) o.run_if = t.run_if; if (t.max_retries) o.max_retries = t.max_retries;
      if (t.notebook_task) { o.type = 'notebook'; o.notebook = String(t.notebook_task.notebook_path || '').split('/').pop().replace(/\.(ipynb|py|sql)$/, ''); o.base_parameters = t.notebook_task.base_parameters || {}; }
      else if (t.sql_task) { o.type = 'sql'; o.sql = (t.sql_task.query && t.sql_task.query.query) || t.sql_task.query || 'SELECT 1'; }
      else if (t.pipeline_task) { o.type = 'pipeline'; o.pipeline = t.pipeline_task.pipeline_id || t.pipeline_task.pipeline; o.full_refresh = !!t.pipeline_task.full_refresh; }
      else if (t.condition_task) { o.type = 'condition'; o.condition = { left: String(t.condition_task.left), op: t.condition_task.op, right: String(t.condition_task.right) }; }
      else o.type = 'notebook';
      return o; });
    const sch = jj.schedule ? { type: 'cron', cron: jj.schedule.quartz_cron_expression, tz: jj.schedule.timezone_id, paused: b.mode === 'development' || jj.schedule.pause_status === 'PAUSED' } : { type: 'manual' };
    out.push({ key, job: { name, parameters: (jj.parameters || []).map(p => ({ name: p.name, default: String(p.default ?? '') })), tasks, schedule: sch, bundle: b.target, bundleKey: key } });
  }
  return out;
}
function cliView(body) {
  A.S.bundleYaml = A.S.bundleYaml || DEFAULT_YAML;
  A.S.termLog = A.S.termLog || [];
  body.innerHTML = `<div class="seg" id="ct"><button data-k="0" class="on">Terminal</button><button data-k="1">databricks.yml</button></div><div id="cb" style="margin-top:10px"></div>`;
  const show = k => { body.querySelectorAll('#ct button').forEach(b => b.classList.toggle('on', +b.dataset.k === k)); k ? yamlTab() : termTab(); };
  body.querySelectorAll('#ct button').forEach(b => b.onclick = () => show(+b.dataset.k));
  const yamlTab = () => { const h = $('#cb'); h.innerHTML = `<p class="small muted">Arquivo do bundle na raiz do projeto. Os notebooks em <code>./src/</code> correspondem aos notebooks do app com o mesmo nome.</p><div class="cell"><div class="edhost"></div></div><div class="row"><button class="btn sm" id="ry">Restaurar exemplo</button><button class="btn sm" id="chk">Checar sintaxe</button></div><div id="yr"></div>`;
    A.editor(h.querySelector('.edhost'), { code: A.S.bundleYaml, lang: 'python', onChange: v => { A.S.bundleYaml = v; A.save(); } });
    $('#ry').onclick = () => { A.S.bundleYaml = DEFAULT_YAML; A.save(); yamlTab(); };
    $('#chk').onclick = () => { try { A.yaml(A.S.bundleYaml); $('#yr').innerHTML = '<div class="callout ok">YAML válido.</div>'; } catch (e) { $('#yr').innerHTML = `<div class="callout bad">${esc(e.message)}</div>`; } }; };
  const termTab = () => {
    const h = $('#cb');
    h.innerHTML = `<div class="term" id="tm" aria-live="polite"></div><form class="terminput" id="tf"><input type="text" id="ti" autocapitalize="off" autocorrect="off" spellcheck="false" placeholder="databricks bundle validate" enterkeyhint="send"><button class="btn pri">Enter</button></form>
      <div class="row" style="margin-top:8px">${['databricks bundle validate -t dev', 'databricks bundle deploy -t dev', 'databricks bundle run -t dev job_vendas', 'databricks bundle deploy -t prod --var="catalogo=prod_vendas"', 'databricks bundle run -t prod job_vendas', 'databricks bundle summary', 'databricks jobs list', 'help'].map(c => `<button class="chip" data-c="${esc(c)}">${esc(c.replace('databricks ', ''))}</button>`).join('')}</div>`;
    const tm = $('#tm');
    const paint = () => { tm.innerHTML = A.S.termLog.slice(-300).map(l => l.c ? `<span class="${l.c}">${esc(l.t)}</span>` : esc(l.t)).join('\n') || '<span class="w">Terminal simulado da Databricks CLI. Digite help.</span>'; tm.scrollTop = tm.scrollHeight; };
    paint();
    const exec = async cmd => { A.S.termLog.push({ t: '$ ' + cmd, c: 'p' }); paint(); const out = []; const w = (t, c) => out.push({ t, c }); try { await runCli(cmd, w); } catch (e) { w('Error: ' + e.message, 'e'); } A.S.termLog.push(...out); if (A.S.termLog.length > 400) A.S.termLog.splice(0, 100); A.S.cliHistory.push(cmd); if (A.S.cliHistory.length > 200) A.S.cliHistory.shift(); A.save(); paint(); };
    $('#tf').onsubmit = e => { e.preventDefault(); const v = $('#ti').value.trim(); if (!v) return; $('#ti').value = ''; exec(v); };
    h.querySelectorAll('[data-c]').forEach(b => b.onclick = () => exec(b.dataset.c));
  };
  show(0);
}
const argv = s => { const out = []; s.replace(/"([^"]*)"|'([^']*)'|(\S+)/g, (m, a, b, c) => { out.push(a ?? b ?? c); }); return out.map(x => x.replace(/^(--[\w-]+=)"(.*)"$/, '$1$2')); };
async function runCli(cmd, w) {
  const a = argv(cmd.replace(/--var="([^"]*)"/g, '--var=$1'));
  if (a[0] === 'clear') { A.S.termLog = []; return; }
  if (a[0] === 'help' || (a[0] === 'databricks' && (!a[1] || a[1] === '--help' || a[1] === 'help'))) {
    w(`Comandos disponíveis no simulador:
  databricks bundle validate|deploy|run|destroy|summary [-t alvo] [--var="k=v"]
  databricks bundle init
  databricks jobs list | jobs run-now <job_id|nome>
  databricks fs ls <caminho>          databricks catalogs list
  databricks schemas list <catálogo>  databricks tables list <catálogo> <schema>
  databricks secrets list-scopes      databricks secrets list-secrets <escopo>
  databricks current-user me          databricks auth profiles
  git status | git checkout -b <branch> | git add . | git commit -m "msg" | git push | git pull
  clear`); return; }
  if (a[0] === 'git') return gitCmd(a.slice(1), w);
  if (a[0] !== 'databricks') { w(`${a[0]}: comando não encontrado (use "databricks ..." ou "help")`, 'e'); return; }
  const opt = (n, alias) => { const k = a.findIndex(x => x === n || x === alias); if (k >= 0) return a[k + 1]; const e = a.find(x => x.startsWith(n + '=')); return e ? e.slice(n.length + 1) : undefined; };
  const pos = a.filter((x, k) => !x.startsWith('-') && !['-t', '--target', '-p', '--profile', '--var'].includes(a[k - 1]));
  const [, grp, sub, ...rest] = pos;
  if (grp === 'bundle') {
    if (sub === 'init') { w('Template "default-python" aplicado: databricks.yml, src/, resources/ e tests/ criados.', ''); w('Veja e edite o arquivo na aba databricks.yml.', 'w'); return; }
    let cfg; try { cfg = A.yaml(A.S.bundleYaml || DEFAULT_YAML); } catch (e) { w('Error: falha ao ler databricks.yml: ' + e.message, 'e'); return; }
    const vars = {}; a.filter(x => x.startsWith('--var=')).forEach(x => { const [k, ...v] = x.slice(6).split('='); vars[k] = v.join('='); });
    const k = a.indexOf('--var'); if (k >= 0 && a[k + 1]) { const [kk, ...v] = a[k + 1].split('='); vars[kk] = v.join('='); }
    const b = bundleResolve(cfg, opt('-t', '--target'), vars);
    const show = () => { b.warns.forEach(x => w('Warning: ' + x, 'w')); };
    if (b.errs.length) { b.errs.forEach(x => w('Error: ' + x, 'e')); return; }
    const host = (b.T.workspace || {}).host || '(host não definido)';
    const user = A.S.user || 'igor@estudo.dev';
    if (sub === 'validate') { show(); w(`Name: ${cfg.bundle.name}\nTarget: ${b.target}\nWorkspace:\n  Host: ${host}\n  User: ${user}\n  Path: /Workspace/Users/${user}/.bundle/${cfg.bundle.name}/${b.target}\n\nValidation OK!`, ''); return; }
    if (sub === 'deploy') {
      show();
      w(`Uploading bundle files to /Workspace/Users/${user}/.bundle/${cfg.bundle.name}/${b.target}/files...`);
      w('Deploying resources...');
      for (const { key, job } of bundleJobs(b)) {
        const miss = job.tasks.filter(t => t.type === 'notebook' && !Object.values(A.S.notebooks).some(n => n.name === t.notebook));
        if (miss.length) { w(`Error: notebook não encontrado para a tarefa ${miss[0].task_key}: ${miss[0].notebook} (crie um notebook com esse nome)`, 'e'); return; }
        const ex = A.S.jobs.find(x => x.bundle === b.target && x.bundleKey === key);
        if (ex) Object.assign(ex, job); else A.S.jobs.push(Object.assign({ id: 900 + A.S.jobs.length + Math.floor(Math.random() * 1e4) }, job));
        w(`  job ${key} → "${job.name}"${job.schedule.type === 'cron' ? (job.schedule.paused ? ' (agendamento PAUSADO por mode: development)' : ' (agendamento ativo)') : ''}`);
      }
      A.save(); w('Updating deployment state...\nDeployment complete!', 'p'); return;
    }
    if (sub === 'summary') { w(`Name: ${cfg.bundle.name}\nTarget: ${b.target}\nResources:\n  Jobs:`); bundleJobs(b).forEach(({ key, job }) => { const ex = A.S.jobs.find(x => x.bundle === b.target && x.bundleKey === key); w(`    ${key}:\n      Name: ${job.name}\n      URL:  ${ex ? host + '/jobs/' + ex.id : '(not deployed)'}`); }); return; }
    if (sub === 'run') {
      const key = rest[0]; if (!key) { w('Error: informe o recurso, por exemplo: databricks bundle run -t dev job_vendas', 'e'); return; }
      const j = A.S.jobs.find(x => x.bundle === b.target && x.bundleKey === key);
      if (!j) { w(`Error: o recurso "${key}" não está implantado no target ${b.target}. Rode "databricks bundle deploy -t ${b.target}" antes.`, 'e'); return; }
      if (!A.ready) { w('Error: motor ainda carregando', 'e'); return; }
      w(`Run URL: ${host}/jobs/${j.id}/runs/...`);
      const r = await A.runJob(j);
      (r.tasks || []).forEach(t => w(`${new Date().toTimeString().slice(0, 8)} "${j.name}" ${t.key} ${t.state}${t.message ? ' — ' + t.message : ''}`, t.state === 'SUCCESS' ? '' : t.state === 'FAILED' ? 'e' : 'w'));
      w(`Run ${r.state === 'SUCCESS' ? 'completed successfully' : 'failed: ' + r.state}`, r.state === 'SUCCESS' ? 'p' : 'e'); return;
    }
    if (sub === 'destroy') { const before = A.S.jobs.length; A.S.jobs = A.S.jobs.filter(x => x.bundle !== b.target); A.save(); w(`The following resources will be deleted: ${before - A.S.jobs.length} job(s)\nDestroy complete!`, 'p'); return; }
    w(`Error: subcomando desconhecido: bundle ${sub || ''}`, 'e'); return;
  }
  if (grp === 'jobs') {
    if (sub === 'list') { w('ID      Name'); A.S.jobs.forEach(j => w(`${String(j.id).padEnd(8)}${j.name}`)); return; }
    if (sub === 'run-now') { const id = rest[0]; const j = A.S.jobs.find(x => String(x.id) === id || x.name === id); if (!j) { w('Error: job não encontrado: ' + id, 'e'); return; } const r = await A.runJob(j); w(JSON.stringify({ run_id: r.run_id, state: { result_state: r.state } }, null, 2), r.state === 'SUCCESS' ? '' : 'e'); return; }
  }
  if (!A.ready) { w('Error: motor ainda carregando', 'e'); return; }
  if (grp === 'fs' && sub === 'ls') { const p = (rest[0] || '/Volumes/main/default/raw').replace(/^dbfs:/, ''); const r = await A.call('files', p); if (r.error) w('Error: ' + r.error, 'e'); else r.items.forEach(f => w(f.name)); return; }
  if (grp === 'catalogs' && sub === 'list') { const c = await A.call('catalog'); c.catalogs.forEach(x => w(x.name)); return; }
  if (grp === 'schemas' && sub === 'list') { const c = await A.call('catalog'); const cat = c.catalogs.find(x => x.name === rest[0]); if (!cat) w('Error: catálogo não encontrado: ' + (rest[0] || ''), 'e'); else cat.schemas.forEach(s => w(`${cat.name}.${s.name}`)); return; }
  if (grp === 'tables' && sub === 'list') { const c = await A.call('catalog'); const cat = c.catalogs.find(x => x.name === rest[0]); const s = cat && cat.schemas.find(x => x.name === rest[1]); if (!s) w('Error: uso: databricks tables list <catálogo> <schema>', 'e'); else s.tables.forEach(t => w(`${t.fqn.padEnd(48)} ${t.kind}`)); return; }
  if (grp === 'secrets' && sub === 'list-scopes') { w('Scope   Backend Type\nestudo  DATABRICKS'); return; }
  if (grp === 'secrets' && sub === 'list-secrets') { if (rest[0] !== 'estudo') { w(`Error: escopo "${rest[0] || ''}" não existe`, 'e'); return; } w('Key              Last Updated\napi-token        2025-01-10\njdbc-password    2025-01-10'); return; }
  if (grp === 'current-user' && sub === 'me') { w(JSON.stringify({ userName: A.S.user || 'igor@estudo.dev', active: true }, null, 2)); return; }
  if (grp === 'auth' && sub === 'profiles') { w('Name     Host                                   Valid\nDEFAULT  https://dbc-dev.cloud.databricks.com   YES\nPROD     https://dbc-prod.cloud.databricks.com  YES'); return; }
  w(`Error: comando não suportado no simulador: ${a.slice(1).join(' ')}. Digite help.`, 'e');
}
function gitCmd(a, w) {
  const G = A.S.git = A.S.git || { branch: 'main', branches: ['main'], commits: [{ id: 'a1b2c3d', msg: 'Commit inicial', branch: 'main' }], staged: false };
  const [c, ...r] = a;
  if (c === 'status') { w(`On branch ${G.branch}\n${G.staged ? 'Changes to be committed:\n  modified: databricks.yml\n  modified: src/' : 'Changes not staged for commit:\n  modified: src/ (notebooks editados no app)'}`); return; }
  if (c === 'checkout' && r[0] === '-b') { if (!r[1]) return w('Error: informe o nome da branch', 'e'); G.branches.push(r[1]); G.branch = r[1]; w(`Switched to a new branch '${r[1]}'`); A.save(); return; }
  if (c === 'checkout') { if (!G.branches.includes(r[0])) return w(`error: pathspec '${r[0]}' did not match`, 'e'); G.branch = r[0]; w(`Switched to branch '${r[0]}'`); A.save(); return; }
  if (c === 'add') { G.staged = true; A.save(); return; }
  if (c === 'commit') { const m = r[r.indexOf('-m') + 1]; if (!G.staged) return w('nothing added to commit', 'w'); const id = A.uid().slice(0, 7); G.commits.push({ id, msg: m || 'sem mensagem', branch: G.branch }); G.staged = false; w(`[${G.branch} ${id}] ${m || ''}`); A.save(); return; }
  if (c === 'push') { w(`To https://github.com/igor/vendas.git\n   ${G.branch} -> ${G.branch}`); if (G.branch !== 'main') w(`Abra um pull request de ${G.branch} para main. Num fluxo de CI/CD, o merge dispara "databricks bundle deploy -t prod".`, 'w'); return; }
  if (c === 'pull') { w('Already up to date.'); return; }
  if (c === 'log') { G.commits.slice().reverse().forEach(x => w(`${x.id} (${x.branch}) ${x.msg}`)); return; }
  if (c === 'branch') { G.branches.forEach(b => w((b === G.branch ? '* ' : '  ') + b)); return; }
  w(`git: '${c}' não suportado no simulador`, 'e');
}
})();
