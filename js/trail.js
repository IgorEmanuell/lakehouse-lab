/* Trilha guiada (módulo por seção do exame), checkpoints, progresso e a entrada do Laboratório. */
'use strict';
(() => {
const { $, esc } = A;
const P = () => A.S.progress;
const ck = () => (P().checkpoints = P().checkpoints || {});

A.MODS = {
  1: { tag: 'Plataforma', goal: 'Lakehouse, Delta, Unity Catalog e os tipos de compute (serverless, clusters, SQL warehouse).' },
  2: { tag: 'Ingestão', goal: 'Ler arquivos, CTAS, COPY INTO, Auto Loader, streaming e dados semiestruturados.' },
  3: { tag: 'Transformação', goal: 'Limpeza, joins, agregações, MERGE, camadas medallion e pipelines declarativos.' },
  4: { tag: 'Orquestração', goal: 'Lakeflow Jobs: tarefas, dependências, condições, for each, gatilhos e repair.' },
  5: { tag: 'CI/CD', goal: 'Git folders, bundles (databricks.yml), targets, variáveis e a CLI.' },
  6: { tag: 'Operação', goal: 'Monitorar, ler a Spark UI, otimizar tabelas e resolver falhas.' },
  7: { tag: 'Governança', goal: 'Privilégios, ownership, filtros de linha, máscaras e ABAC no Unity Catalog.' },
};
const mins = l => Math.max(5, Math.round(l.body.split(/\s+/).length / 160));

/* etapas de um módulo, na ordem recomendada */
A.steps = n => {
  const out = [];
  A.C.lessons.filter(l => l.domain === n).forEach(l => out.push({ kind: 'lesson', id: l.id, title: l.title, min: mins(l), done: !!P().lessons[l.id], go: () => A.go('aprender', l.id) }));
  A.C.labs.filter(l => l.domain === n).forEach(l => out.push({ kind: 'lab', id: l.id, title: l.title, min: 15, done: !!P().labs[l.id], go: () => A.go('aprender', l.id) }));
  const best = ck()[n];
  out.push({ kind: 'check', id: 'ck' + n, title: 'Checkpoint da seção ' + n, min: 8, done: best !== undefined && best >= 70, best, go: () => A.go('checkpoint', n) });
  return out;
};
A.modProgress = n => { const s = A.steps(n); const d = s.filter(x => x.done).length; return { done: d, total: s.length, pc: Math.round(d * 100 / s.length), started: d > 0 || s.some(x => x.kind === 'lesson' && A.S.lastLesson === x.id) }; };
A.nextStep = () => {
  for (const d of A.DOMAINS) { const s = A.steps(d.n).find(x => !x.done); if (s) return { ...s, mod: d.n }; }
  return null;
};
/* depois de concluir uma etapa: segue para a próxima do mesmo módulo, ou volta ao mapa */
A.goNext = (n, fromId) => {
  const s = A.steps(n); const k = s.findIndex(x => x.id === fromId);
  const nx = s.slice(k + 1).find(x => !x.done) || s.find(x => !x.done);
  if (nx) nx.go(); else { A.toast(`Seção ${n} concluída!`); A.go('trilha'); }
};
const KIND = { lesson: ['Lição', 'learn'], lab: ['Lab prático', 'nb'], check: ['Checkpoint', 'check'] };

/* ---------- Trilha ---------- */
A.views.trilha = (main, arg) => {
  if (arg !== 'cert' && A.S.track && A.S.track !== 'cert' && A.COURSES && A.COURSES[A.S.track]) return A.go('curso', A.S.track);
  A.setTitle('Trilha');
  const nx = A.nextStep();
  const total = A.DOMAINS.reduce((a, d) => { const p = A.modProgress(d.n); return [a[0] + p.done, a[1] + p.total]; }, [0, 0]);
  const un = A.unlocked ? A.unlocked() : new Set(); const dueFlash = A.C.flash.filter(f => (A.S.practiceScope === 'tudo' || un.has(f.d)) && ((P().flash[f.id] || {}).due || 0) <= Date.now()).length;
  const lastEx = P().exams.slice(-1)[0];
  main.innerHTML = `${A.trackSwitch ? A.trackSwitch('cert') : ''}
  <section class="next">
    <div class="small next-k">${nx ? (total[0] ? 'Continue de onde parou' : 'Comece por aqui') : 'Trilha completa'}</div>
    ${nx ? `<h2>${esc(nx.title)}</h2>
    <div class="row next-meta"><span class="pill">${KIND[nx.kind][0]}</span><span class="pill">Seção ${nx.mod} · ${esc(A.MODS[nx.mod].tag)}</span><span class="pill">~${nx.min} min</span></div>
    <button class="btn pri big" id="gonext">${A.icon('play', 'width="18" height="18"')} ${nx.kind === 'lesson' ? 'Estudar agora' : nx.kind === 'lab' ? 'Fazer o lab' : 'Fazer o checkpoint'}</button>`
    : `<h2>Você passou por todas as seções.</h2><p>Agora é treinar no simulado até ficar acima de 80% com folga.</p><button class="btn pri big" id="gosim">Fazer simulado</button>`}
    <div class="next-bar"><i style="width:${Math.round(total[0] * 100 / total[1])}%"></i></div>
    <div class="small next-k">${total[0]} de ${total[1]} etapas da trilha</div>
  </section>
  <div class="quick">
    <button data-q="flash"><b>${dueFlash}</b><span>flashcards para hoje</span></button>
    <button data-q="erros"><b>${Object.keys(P().wrong).length}</b><span>questões para revisar</span></button>
    <button data-q="simulado"><b>${lastEx ? lastEx.score + '%' : '–'}</b><span>${lastEx ? 'último simulado' : 'simulado de 45 questões'}</span></button>
  </div>
  <h3>O caminho até a prova</h3>
  <p class="small muted">Sete módulos, na ordem do guia oficial. Cada um tem lições com código que roda, labs com correção e um checkpoint. O peso mostra quanto a seção vale na prova.</p>
  <ol class="route">${A.DOMAINS.map(d => { const p = A.modProgress(d.n); const cur = nx && nx.mod === d.n; const st = p.done === p.total ? 'done' : cur ? 'cur' : p.done ? 'part' : '';
    return `<li class="stop ${st}"><button data-m="${d.n}">
      <span class="node">${p.done === p.total ? A.icon('check') : d.n}</span>
      <span class="grow"><span class="mod-tag">Módulo ${d.n} · ${esc(A.MODS[d.n].tag)}</span><span class="t">${esc(d.name)}</span>
      <span class="s">${esc(A.MODS[d.n].goal)}</span>
      <span class="row" style="margin-top:6px"><span class="weight">vale ${d.w}% da prova</span><span class="small muted">${p.done ? `${p.done} de ${p.total} etapas feitas` : `${p.total} etapas · não iniciado`}</span>${cur ? '<span class="here">você está aqui</span>' : ''}</span>
      ${p.done ? `<span class="minibar"><i style="width:${p.pc}%"></i></span>` : ''}</span></button></li>`; }).join('')}
    <li class="stop final ${lastEx && lastEx.score >= 80 ? 'done' : ''}"><button data-final><span class="node">${A.icon('quiz')}</span><span class="grow"><span class="mod-tag">Reta final</span><span class="t">Simulado completo</span><span class="s">45 questões em 90 minutos, no peso de cada seção. Repita até passar de 80% com folga.</span></span></button></li>
  </ol>`;
  if (A.wireTrackSwitch) A.wireTrackSwitch(main);
  const g = $('#gonext'); if (g) g.onclick = () => nx.go();
  const gs = $('#gosim'); if (gs) gs.onclick = () => A.go('praticar', 'simulado');
  main.querySelectorAll('[data-m]').forEach(b => b.onclick = () => A.go('modulo', +b.dataset.m));
  main.querySelector('[data-final]').onclick = () => A.go('praticar', 'simulado');
  main.querySelectorAll('[data-q]').forEach(b => b.onclick = () => A.go('praticar', b.dataset.q));
};

/* ---------- Módulo ---------- */
A.views.modulo = (main, n) => {
  n = +n || 1; const d = A.DOMAINS.find(x => x.n === n); const steps = A.steps(n); const p = A.modProgress(n);
  A.setTitle('Módulo ' + n);
  const nxt = steps.find(x => !x.done);
  main.innerHTML = `<div class="crumbs"><button data-back>${A.icon('back', 'width="16" height="16"')} Trilha</button></div>
  <section class="modhead"><span class="mod-tag">Módulo ${n} · vale ${d.w}% da prova</span><h2>${esc(d.name)}</h2><p>${esc(A.MODS[n].goal)}</p>
    <div class="next-bar"><i style="width:${p.pc}%"></i></div><div class="small">${p.done} de ${p.total} etapas</div></section>
  <ol class="steps">${steps.map((s, k) => `<li class="${s.done ? 'done' : s === nxt ? 'cur' : ''}"><button data-k="${k}">
    <span class="node">${s.done ? A.icon('check') : k + 1}</span>
    <span class="grow"><span class="kind k-${s.kind}">${KIND[s.kind][0]}</span><span class="t">${esc(s.title)}</span>
    <span class="s">~${s.min} min${s.kind === 'check' ? (s.best !== undefined ? ` · melhor nota ${s.best}% (precisa de 70%)` : ' · 10 questões, precisa de 70%') : ''}${s === nxt ? ' · próximo passo' : ''}</span></span></button></li>`).join('')}</ol>
  <div class="card"><b>Reforço desta seção</b><p class="small muted">Use depois das lições, em qualquer ordem.</p>
    <div class="row">${A.gameStats(n).total ? `<button class="btn sm pri" id="gm">Desafios de código (${A.gameStats(n).done}/${A.gameStats(n).total})</button>` : ''}<button class="btn sm" id="qz">Quiz livre da seção</button><button class="btn sm" id="fc">Flashcards da seção</button></div></div>
  <div class="row" style="justify-content:space-between">${n > 1 ? `<button class="btn" data-go="${n - 1}">${A.icon('back', 'width="16" height="16"')} Módulo ${n - 1}</button>` : '<span></span>'}${n < 7 ? `<button class="btn" data-go="${n + 1}">Módulo ${n + 1}</button>` : ''}</div>`;
  main.querySelector('[data-back]').onclick = () => A.go('trilha');
  main.querySelectorAll('[data-k]').forEach(b => b.onclick = () => steps[+b.dataset.k].go());
  main.querySelectorAll('[data-go]').forEach(b => b.onclick = () => A.go('modulo', +b.dataset.go));
  $('#qz').onclick = () => A.go('praticar', 'quiz' + n);
  const gm = $('#gm'); if (gm) gm.onclick = () => A.startGames(n);
  $('#fc').onclick = () => { A.S.flashDomain = n; A.go('praticar', 'flash'); };
};

/* ---------- Checkpoint ---------- */
A.views.checkpoint = (main, n) => {
  n = +n || 1; const d = A.DOMAINS.find(x => x.n === n);
  A.setTitle('Checkpoint ' + n);
  const pool = A.C.quiz.filter(q => q.d === n).sort(() => Math.random() - .5).slice(0, 10).map(q => q.id);
  main.innerHTML = `<div class="crumbs"><button data-back>${A.icon('back', 'width="16" height="16"')} Módulo ${n}</button></div>
    <h2>Checkpoint: ${esc(d.name)}</h2><p class="muted">${pool.length} questões no estilo da prova. Acerte 70% ou mais para concluir o módulo. Você vê a explicação de cada uma na hora.</p><div id="cb"></div>`;
  main.querySelector('[data-back]').onclick = () => A.go('modulo', n);
  A.quizRun($('#cb'), pool, 'Checkpoint ' + n, (right, total) => {
    const pc = Math.round(right * 100 / total); const ok = pc >= 70;
    ck()[n] = Math.max(ck()[n] ?? 0, pc); A.save();
    $('#cb').innerHTML = `<div class="callout ${ok ? 'ok' : 'bad'}"><h3 style="margin-top:0">${ok ? 'Módulo concluído' : 'Quase lá'}: ${right} de ${total} (${pc}%)</h3>
      <p>${ok ? 'Você domina o essencial desta seção. As erradas foram para "Revisar erros".' : 'Revise as lições desta seção e tente de novo. As erradas foram para "Revisar erros".'}</p>
      <div class="row">${ok ? `<button class="btn pri" id="nx">${n < 7 ? 'Ir para o módulo ' + (n + 1) : 'Ir para o simulado'}</button>` : '<button class="btn pri" id="again">Tentar de novo</button>'}<button class="btn" id="mod">Voltar ao módulo</button></div></div>`;
    const nx = $('#nx'); if (nx) nx.onclick = () => n < 7 ? A.go('modulo', n + 1) : A.go('praticar', 'simulado');
    const ag = $('#again'); if (ag) ag.onclick = () => A.go('checkpoint', n);
    $('#mod').onclick = () => A.go('modulo', n);
  });
};

/* ---------- Progresso ---------- */
A.views.progresso = main => {
  A.setTitle('Progresso');
  const q = A.quizStats();
  const rows = A.DOMAINS.map(d => ({ d, p: A.modProgress(d.n), q: A.quizStats(d.n) }));
  const weak = rows.filter(r => r.q.n >= 5).sort((a, b) => (a.q.pc - b.q.pc) || (b.d.w - a.d.w))[0];
  main.innerHTML = `<h2>Seu progresso</h2>
  <div class="stats">
    <div class="stat"><b>${Object.keys(P().lessons).length}<small>/${A.C.lessons.length}</small></b><span>lições</span></div>
    <div class="stat"><b>${Object.keys(P().labs).length}<small>/${A.C.labs.length}</small></b><span>labs</span></div>
    <div class="stat"><b>${q.pc === null ? '–' : q.pc + '%'}</b><span>acerto (${q.n} respostas)</span></div>
  </div>
  ${weak ? `<div class="callout"><b>Ponto fraco agora:</b> seção ${weak.d.n} (${esc(weak.d.name)}), com ${weak.q.pc}% de acerto e peso de ${weak.d.w}% na prova. <a href="#modulo" data-m="${weak.d.n}">Revisar o módulo</a></div>` : ''}
  <div class="card"><h3 style="margin-top:0">Por seção</h3>
  ${rows.map(r => `<div class="dom"><span class="nm">${r.d.n}. ${esc(r.d.name)}</span><span class="pc">peso ${r.d.w}%</span>
    <div class="bar"><i style="width:${r.p.pc}%"></i></div>
    <span class="small muted" style="grid-column:1/-1">${r.p.done ? `${r.p.done} de ${r.p.total} etapas` : 'não iniciado'}${r.q.pc !== null ? ` · ${r.q.pc}% de acerto em ${r.q.n} respostas` : ''}</span></div>`).join('')}</div>
  <div class="card"><h3 style="margin-top:0">Sobre a prova</h3>
    <p>45 questões de múltipla escolha que contam nota, mais até 10 sem nota, em 90 minutos. Inscrição de US$ 200, com versão em português do Brasil.</p>
    <p class="small muted">Fonte: <a href="https://www.databricks.com/sites/default/files/2026-10/Databricks-Certified-Data-Engineer-Associate-Exam-Guide-August-2026.pdf" target="_blank" rel="noopener">guia oficial do exame (agosto de 2026)</a>. Confira antes de agendar, porque a prova é atualizada.</p></div>
  <div class="card"><h3 style="margin-top:0">Aparência e dados</h3>
    <label class="f" for="theme">Tema</label><select class="inp" id="theme"><option value="">Igual ao sistema</option><option value="light">Claro</option><option value="dark">Escuro</option></select>
    <div class="row" style="margin-top:12px"><button class="btn sm" id="resetdata">Recriar dados de exemplo</button><button class="btn sm" id="resetprog">Zerar progresso</button></div>
    <p class="small muted">Tudo fica salvo neste aparelho. Usuário padrão: <code>igor@estudo.dev</code> (admin). Simulador de estudo não oficial, sem vínculo com a Databricks.</p></div>`;
  main.querySelectorAll('[data-m]').forEach(a => a.onclick = e => { e.preventDefault(); A.go('modulo', +a.dataset.m); });
  $('#theme').value = A.S.theme || '';
  $('#theme').onchange = e => { A.S.theme = e.target.value; A.applyTheme(); A.save(); };
  $('#resetdata').onclick = () => A.confirm('Recriar dados de exemplo', 'Apaga as tabelas, arquivos e volumes que você criou e volta ao workspace inicial. Notebooks e progresso ficam.', async () => {
    if (!A.needEngine()) return;
    try { await A.call('wipe'); await A.call('reset'); await A.call('save'); A.S.jobRuns = []; A.S.pipeRuns = {}; A.save(); A.toast('Workspace recriado'); } catch (e) { A.toast(e.message); } }, 'Recriar');
  $('#resetprog').onclick = () => A.confirm('Zerar progresso', 'Apaga lições concluídas, labs, checkpoints, respostas, flashcards e simulados.', () => { A.S.progress = A.defaultState().progress; A.S.lastLesson = null; A.save(); A.go('progresso'); }, 'Zerar');
};
A.applyTheme = () => { if (A.S && A.S.theme) document.documentElement.dataset.theme = A.S.theme; else delete document.documentElement.dataset.theme; };

/* ---------- Laboratório: escolha do ambiente ---------- */
A.ENVS = [
  { k: 'notebook', name: 'Notebook', icon: 'nb', color: 'var(--env-nb)', desc: 'Escreva e rode PySpark e SQL célula a célula, com display, dbutils e widgets.', when: 'Ingestão, transformação e testes rápidos', secs: [2, 3, 6] },
  { k: 'catalogo', name: 'Catálogo', icon: 'db', color: 'var(--env-cat)', desc: 'Unity Catalog: catálogos, schemas, tabelas, volumes, histórico Delta e permissões.', when: 'Ver o que suas células criaram', secs: [1, 7] },
  { k: 'jobs', name: 'Jobs', icon: 'ws', color: 'var(--env-job)', desc: 'Orquestre notebooks com dependências, condições, for each, retries e repair run.', when: 'Colocar o trabalho em produção', secs: [4] },
  { k: 'pipelines', name: 'Pipelines', icon: 'stream', color: 'var(--env-pipe)', desc: 'Lakeflow declarativo: streaming tables, materialized views, expectations e CDC.', when: 'Bronze, silver e gold automáticos', secs: [3] },
  { k: 'sparkui', name: 'Spark UI', icon: 'view', color: 'var(--env-ui)', desc: 'Jobs, stages, shuffles, streams ativos e configurações da sessão.', when: 'Entender desempenho e falhas', secs: [6] },
  { k: 'cli', name: 'Terminal', icon: 'term', color: 'var(--env-cli)', desc: 'Databricks CLI, bundles (databricks.yml) com targets dev e prod, e Git.', when: 'CI/CD e deploy', secs: [5] },
];
A.ENV_OF = (view, arg) => view === 'notebook' ? 'notebook' : view === 'workspace' ? String(arg || 'catalogo').split(':')[0] : '';
A.openEnv = k => k === 'notebook' ? A.go('notebook') : A.go('workspace', k);
A.envHeader = k => {
  const e = A.ENVS.find(x => x.k === k) || A.ENVS[0];
  return `<div class="envbar" style="--c:${e.color}"><button class="envback" data-envback aria-label="Voltar ao Laboratório">${A.icon('back', 'width="18" height="18"')}</button>
    <span class="envico">${A.icon(e.icon)}</span><span class="grow"><b>${esc(e.name)}</b><span class="small">${esc(e.when)}</span></span>
    <button class="btn sm ghost" data-envswitch>Trocar</button></div>`;
};
A.wireEnvHeader = host => {
  const b = host.querySelector('[data-envback]'); if (b) b.onclick = () => A.go('laboratorio');
  const s = host.querySelector('[data-envswitch]'); if (s) s.onclick = () => A.sheet(`<h3>Ir para outro ambiente</h3><div class="list">${A.ENVS.map(e => `<button data-e="${e.k}"><span class="envico" style="--c:${e.color}">${A.icon(e.icon)}</span><span class="grow"><span class="t">${esc(e.name)}</span><br><span class="s">${esc(e.when)}</span></span></button>`).join('')}</div>`,
    (el, close) => el.querySelectorAll('[data-e]').forEach(x => x.onclick = () => { close(); A.openEnv(x.dataset.e); }));
};
A.views.laboratorio = main => {
  A.setTitle('Laboratório');
  main.innerHTML = `<h2>Laboratório</h2><p class="muted">Seu workspace simulado. Cada ambiente faz uma coisa, como no Databricks. Tudo o que você cria num aparece nos outros: uma tabela feita no Notebook aparece no Catálogo e pode ser usada por um Job.</p>
  <div class="engcard" id="engcard"></div>
  <div class="envgrid">${A.ENVS.map(e => `<button class="envcard" data-e="${e.k}" style="--c:${e.color}"><span class="envico">${A.icon(e.icon)}</span><b>${esc(e.name)}</b><span class="d">${esc(e.desc)}</span><span class="secs">${e.secs.map(n => `<span>Seção ${n}</span>`).join('')}</span></button>`).join('')}</div>`;
  main.querySelectorAll('[data-e]').forEach(b => b.onclick = () => A.openEnv(b.dataset.e));
  const paint = () => { const c = $('#engcard'); if (!c) return;
    c.className = 'engcard ' + (A.engineError ? 'bad' : A.ready ? 'ok' : '');
    c.innerHTML = A.engineError ? `<b>Motor parado.</b> <span class="small">${esc(A.engineError)}</span><button class="btn sm pri" id="er">Tentar de novo</button>` : A.ready ? `<b>Motor pronto.</b> <span class="small">Python 3.12 com Spark, Delta e Unity Catalog simulados, rodando no aparelho.</span>` : `<span class="spin"></span><b>Ligando o motor…</b> <span class="small">${esc(A.engineMsg)}</span>`;
    const r = $('#er'); if (r) r.onclick = () => { A.startEngine(false).catch(() => {}); paint(); };
    if (!A.ready && !A.engineError) setTimeout(paint, 1000); };
  paint();
};

/* ---------- Projetos (trilha de mercado) ---------- */
const PREP = { p1: [2, 3], p2: [7], p3: [3, 6] };
const pdone = () => (P().proj = P().proj || {});
A.projProgress = p => { const d = p.steps.filter(s => pdone()[s.id]).length; return { done: d, total: p.steps.length, pc: Math.round(d * 100 / p.steps.length) }; };
A.goNextProj = (p, fromId) => {
  const k = p.steps.findIndex(s => s.id === fromId);
  const nx = p.steps.slice(k + 1).find(s => !pdone()[s.id]) || p.steps.find(s => !pdone()[s.id]);
  if (nx) A.go('aprender', nx.id); else { A.toast('Projeto concluído!'); A.go('projeto', p.id); }
};
A.views.projetos = main => {
  A.setTitle('Projetos');
  main.innerHTML = `<section class="next proj-hero"><div class="small next-k">Trilha de mercado</div><h2>Aprenda fazendo o que a vaga pede.</h2>
    <p>Projetos no formato de trabalho real: um contexto de empresa, etapas que constroem umas sobre as outras e correção automática. Complementam a certificação e viram assunto de entrevista.</p></section>
  <div class="projlist">${A.C.projects.map(p => { const g = A.projProgress(p); const prep = PREP[p.id] || []; const ready = prep.every(n => A.modProgress(n).done > 0);
    return `<button class="projcard" data-p="${p.id}"><span class="row"><span class="kind k-proj">${esc(p.level)}</span><span class="small muted">~${String(p.hours).replace('.', ',')} h · ${p.steps.length} etapas</span></span>
      <span class="t">${esc(p.title)}</span>
      <span class="s">${esc(p.context.split('\n')[0].slice(0, 170))}${p.context.length > 170 ? '…' : ''}</span>
      <span class="small ${ready ? 'muted' : ''}" style="${ready ? '' : 'color:var(--warn)'}">${ready ? 'Base recomendada já estudada' : 'Recomendado depois dos módulos ' + prep.join(' e ')}</span>
      <span class="minibar"><i style="width:${g.pc}%"></i></span><span class="small muted">${g.done ? `${g.done} de ${g.total} etapas` : 'não iniciado'}</span></button>`; }).join('')}</div>`;
  main.querySelectorAll('[data-p]').forEach(b => b.onclick = () => A.go('projeto', b.dataset.p));
};
A.views.projeto = (main, id) => {
  const p = A.C.projects.find(x => x.id === id) || A.C.projects[0]; if (!p) return A.go('projetos');
  A.setTitle('Projeto');
  const g = A.projProgress(p); const nxt = p.steps.find(s => !pdone()[s.id]);
  main.innerHTML = `<div class="crumbs"><button data-back>${A.icon('back', 'width="16" height="16"')} Projetos</button></div>
  <section class="modhead"><span class="mod-tag">${esc(p.level)} · ~${String(p.hours).replace('.', ',')} h</span><h2>${esc(p.title)}</h2><div class="md">${A.md(p.context)}</div>
    <div class="next-bar"><i style="width:${g.pc}%"></i></div><div class="small">${g.done} de ${g.total} etapas</div></section>
  ${p.skills ? `<div class="card"><b>Você vai praticar</b><div class="md">${A.md(p.skills)}</div></div>` : ''}
  <ol class="steps">${p.steps.map((s, k) => `<li class="${pdone()[s.id] ? 'done' : s === nxt ? 'cur' : ''}"><button data-s="${s.id}"><span class="node">${pdone()[s.id] ? A.icon('check') : k + 1}</span>
    <span class="grow"><span class="kind k-proj">Etapa ${k + 1}</span><span class="t">${esc(s.title)}</span><span class="s">${s === nxt ? 'próximo passo' : pdone()[s.id] ? 'concluída' : ''}</span></span></button></li>`).join('')}</ol>
  ${nxt ? `<button class="btn pri big" style="width:100%" id="go">${g.done ? 'Continuar o projeto' : 'Começar o projeto'}</button>` : '<div class="callout ok"><b>Projeto concluído.</b> Bom material para contar em entrevista: o problema, as decisões e o que você faria em produção.</div>'}`;
  main.querySelector('[data-back]').onclick = () => A.go('projetos');
  main.querySelectorAll('[data-s]').forEach(b => b.onclick = () => A.go('aprender', b.dataset.s));
  const go = $('#go'); if (go) go.onclick = () => A.go('aprender', nxt.id);
};
})();
