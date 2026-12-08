/* Início, lições e labs. */
'use strict';
(() => {
const { $, esc } = A;
const P = () => A.S.progress;
const domName = n => (A.DOMAINS.find(d => d.n === n) || {}).name || '';

A.quizStats = d => { const q = P().quiz.filter(a => !d || a.d === d); const ok = q.filter(a => a.ok).length; return { n: q.length, ok, pc: q.length ? Math.round(ok * 100 / q.length) : null }; };
A.domainProgress = n => {
  const ls = A.C.lessons.filter(l => l.domain === n), lb = A.C.labs.filter(l => l.domain === n);
  const done = ls.filter(l => P().lessons[l.id]).length + lb.filter(l => P().labs[l.id]).length;
  const tot = ls.length + lb.length; const q = A.quizStats(n);
  return { les: ls.length, lesDone: ls.filter(l => P().lessons[l.id]).length, labs: lb.length, labsDone: lb.filter(l => P().labs[l.id]).length, pc: tot ? Math.round(done * 100 / tot) : 0, quiz: q };
};

/* ---------- Aprender ---------- */
A.views.aprender = (main, arg) => {
  if (arg && (arg.startsWith('lab-') || /^p\d+-\d+$/.test(arg))) return labView(main, arg);
  const les = A.C.lessons.find(l => l.id === arg);
  if (les) return lessonView(main, les);
  if (arg && /^d\d$/.test(arg)) return A.go('modulo', +arg[1]);
  return A.go('trilha');
  A.setTitle('Aprender');
  const sel = arg && /^d\d$/.test(arg) ? +arg[1] : 0;
  main.innerHTML = `<h2>Trilha da certificação</h2>
  <p class="muted">Cada lição tem exemplos que rodam de verdade no simulador. Os labs pedem para você escrever o código e corrigem sozinhos.</p>
  <div class="seg" id="dsel"><button data-d="0">Todas</button>${A.DOMAINS.map(d => `<button data-d="${d.n}">Seção ${d.n}</button>`).join('')}</div>
  <div id="lst"></div>`;
  const render = d => {
    main.querySelectorAll('#dsel button').forEach(b => b.classList.toggle('on', +b.dataset.d === d));
    $('#lst').innerHTML = A.DOMAINS.filter(x => !d || x.n === d).map(x => {
      const ls = A.C.lessons.filter(l => l.domain === x.n), lb = A.C.labs.filter(l => l.domain === x.n);
      return `<h3>${x.n}. ${esc(x.name)} <span class="small muted">· ${x.w}% da prova</span></h3><div class="list">
        ${ls.map(l => `<button data-l="${l.id}"><span class="ico">${P().lessons[l.id] ? A.icon('check', 'style="color:var(--ok)"') : A.icon('learn')}</span><span class="grow"><span class="t">${esc(l.title)}</span><br><span class="s">Lição</span></span></button>`).join('')}
        ${lb.map(l => `<button data-l="${l.id}"><span class="ico" style="color:var(--acc)">${P().labs[l.id] ? A.icon('check', 'style="color:var(--ok)"') : 'LAB'}</span><span class="grow"><span class="t">${esc(l.title)}</span><br><span class="s">Lab prático com correção</span></span></button>`).join('')}
      </div>`; }).join('');
    $('#lst').querySelectorAll('[data-l]').forEach(b => b.onclick = () => A.go('aprender', b.dataset.l));
  };
  main.querySelectorAll('#dsel button').forEach(b => b.onclick = () => render(+b.dataset.d));
  render(sel);
};

function lessonView(main, l) {
  A.S.lastLesson = l.id; A.save();
  A.setTitle(l.title);
  const k = A.C.lessons.indexOf(l), prev = A.C.lessons[k - 1], next = A.C.lessons[k + 1];
  const { html, blocks } = A.md(l.body, { codeblock: true });
  const labs = A.C.labs.filter(x => x.domain === l.domain);
  main.innerHTML = `<div class="crumbs"><button data-back>${A.icon('back', 'width="16" height="16"')} Módulo ${l.domain}</button><span class="muted">/</span><span class="domain-tag">Lição · ${esc(A.MODS[l.domain].tag)}</span></div>
  <article class="lesson"><h2>${esc(l.title)}</h2><div class="md">${html}</div></article>
  <div class="finish">
    <p class="small muted" style="margin:0 0 8px">Rodou os exemplos e entendeu as pegadinhas? Conclua para seguir na trilha.</p>
    <button class="btn ${P().lessons[l.id] ? '' : 'pri'} big" id="done">${P().lessons[l.id] ? 'Concluída. Ir para o próximo passo' : 'Concluir e seguir'}</button>
    ${P().lessons[l.id] ? '<button class="btn sm ghost" id="undo">Marcar como não concluída</button>' : ''}
  </div>
  <div class="row" style="justify-content:space-between">
    ${prev && prev.domain === l.domain ? `<button class="btn" data-go="${prev.id}">${A.icon('back', 'width="16" height="16"')} Lição anterior</button>` : '<span></span>'}
    <button class="btn" id="tomod">Ver o módulo ${l.domain}</button>
  </div>`;
  main.querySelectorAll('[data-cb]').forEach(h => { const b = blocks[+h.dataset.cb]; A.codeBlock(h, { code: b.code, lang: b.lang, nb: 'lesson:' + l.id }); });
  main.querySelector('[data-back]').onclick = () => A.go('modulo', l.domain);
  main.querySelectorAll('[data-go]').forEach(b => b.onclick = () => A.go('aprender', b.dataset.go));
  $('#tomod').onclick = () => A.go('modulo', l.domain);
  const undo = $('#undo'); if (undo) undo.onclick = () => { delete P().lessons[l.id]; A.save(); lessonView(main, l); };
  $('#done').onclick = () => { P().lessons[l.id] = P().lessons[l.id] || Date.now(); A.save(); A.goNext(l.domain, l.id); };
}

/* verificações em JS (estado da interface) */
const JS_CHECKS = {
  'p1-6': ui => {
    const j = (ui.jobs || []).find(x => x.name === 'p1_vendas');
    if (!j) return [false, 'Crie o job p1_vendas em Laboratório → Jobs.'];
    const nbt = j.tasks.filter(t => t.type === 'notebook');
    if (nbt.length < 3) return [false, 'O job precisa de pelo menos 3 tarefas de notebook (bronze, silver, gold).'];
    if (j.tasks.filter(t => (t.depends_on || []).length).length < 2) return [false, 'Encadeie as tarefas: silver depende da bronze e gold depende da silver.'];
    if (!j.tasks.some(t => (t.max_retries || 0) >= 1)) return [false, 'Coloque pelo menos 1 retry (tentativa extra) na tarefa de bronze.'];
    if (!j.schedule || j.schedule.type !== 'cron') return [false, 'Configure um agendamento cron diário no gatilho do job.'];
    if (!(ui.jobRuns || []).some(r => r.job === 'p1_vendas' && r.state === 'SUCCESS')) return [false, 'Execute o job até terminar com sucesso.'];
    return [true, 'Pipeline em produção: tarefas encadeadas, retry e agendamento.'];
  },
  'lab-job': ui => {
    const runs = (ui.jobRuns || []).filter(r => r.job === 'job_vendas_diario');
    if (!runs.length) return [false, 'Execute o job job_vendas_diario primeiro.'];
    if (!runs.some(r => r.state === 'FAILED')) return [false, 'Ainda não houve uma execução com falha.'];
    if (!runs.find(r => r.repair && r.state === 'SUCCESS')) return [false, 'Faça um Repair run que termine com sucesso.'];
    return [true, 'Repair run concluído reaproveitando as tarefas que já tinham dado certo.'];
  },
  'lab-bundle': ui => {
    const h = ui.cliHistory || []; const has = re => h.some(c => re.test(c));
    if (!has(/bundle validate/)) return [false, 'Rode databricks bundle validate.'];
    if (!has(/bundle deploy.*-t dev|bundle deploy(?!.*-t)/)) return [false, 'Faça o deploy no target dev.'];
    if (!has(/bundle deploy.*-t prod.*--var|bundle deploy.*--var.*-t prod/)) return [false, 'Faça o deploy em prod com --var="catalogo=..."'];
    if (!has(/bundle run.*-t prod/)) return [false, 'Rode o job em prod com bundle run -t prod job_vendas.'];
    return [true, 'Bundle validado e implantado em dev e prod, com variável sobrescrita.'];
  },
};

function labView(main, id) {
  const l = A.C.labs.find(x => x.id === id) || A.C.projects.flatMap(p => p.steps).find(x => x.id === id); if (!l) return A.go('trilha');
  const proj = l.project && A.C.projects.find(p => p.id === l.project);
  const doneMap = proj ? (P().proj = P().proj || {}) : P().labs;
  const sk = proj ? proj.steps.indexOf(l) : -1;
  A.setTitle('Lab: ' + l.title);
  const goal = A.md(l.goal);
  main.innerHTML = `<div class="crumbs"><button data-back>${A.icon('back', 'width="16" height="16"')} ${proj ? 'Projeto' : 'Módulo ' + l.domain}</button><span class="muted">/</span><span class="domain-tag">${proj ? `Etapa ${sk + 1} de ${proj.steps.length} · ${esc(proj.title)}` : 'Lab prático · ' + esc(A.MODS[l.domain].tag)}</span></div>
  <h2>${esc(l.title)}</h2>
  <div class="card md" style="margin-top:0"><b>Objetivo</b>${goal}</div>
  <div id="starter"></div>
  <div class="row"><button class="btn sm" id="addc">${A.icon('plus', 'width="16" height="16"')} Mais uma célula</button><button class="btn sm" id="tonb">Levar ao notebook</button></div>
  <div class="card">
    <div class="row"><button class="btn pri grow" id="verify">${A.icon('check', 'width="18" height="18"')} Verificar</button>${doneMap[l.id] ? '<span class="badge ok">Concluído</span>' : ''}</div>
    <div id="vres"></div>
    <div class="row" style="margin-top:10px"><button class="btn sm" id="hint">Ver dica</button><button class="btn sm" id="sol">Ver solução</button></div>
    <div id="hintbox"></div><div id="solbox"></div>
  </div>
  ${l.real ? `<div class="card real"><b>Na vida real</b><div class="md">${A.md(l.real)}</div></div>` : ''}`;
  const nbid = 'lab:' + l.id;
  A.S.labCode = A.S.labCode || {};
  const saved = A.S.labCode[l.id] || l.starter.map(s => ({ lang: s.lang === 'sql' ? 'sql' : 'python', code: s.code }));
  if (!saved.length) saved.push({ lang: 'python', code: '' });
  A.S.labCode[l.id] = saved;
  const host = $('#starter');
  const draw = () => { host.innerHTML = ''; saved.forEach((s, k) => { const d = document.createElement('div'); host.appendChild(d);
    const cb = A.codeBlock(d, { code: s.code, lang: s.lang, nb: nbid, label: `Célula ${k + 1} · ${s.lang === 'sql' ? 'SQL' : 'Python'}` });
    d.querySelector('textarea').addEventListener('input', () => { s.code = cb.get(); A.save(); }); }); };
  draw();
  $('#addc').onclick = () => A.sheet(`<h3>Nova célula</h3><div class="row"><button class="btn grow" data-l="python">Python</button><button class="btn grow" data-l="sql">SQL</button></div>`, (s, close) => s.querySelectorAll('[data-l]').forEach(b => b.onclick = () => { close(); saved.push({ lang: b.dataset.l, code: '' }); A.save(); draw(); }));
  $('#tonb').onclick = () => { const k = 'nb' + A.uid(); A.S.notebooks[k] = { name: 'Lab ' + l.title, lang: 'python', cells: [{ id: A.uid(), lang: 'md', code: '%md\n### ' + l.title + '\n' + l.goal.trim() }, ...saved.map(s => ({ id: A.uid(), lang: s.lang, code: s.code }))] }; A.S.nbOrder.unshift(k); A.nbChanged(); A.go('notebook', k); };
  main.querySelector('[data-back]').onclick = () => proj ? A.go('projeto', proj.id) : A.go('modulo', l.domain);
  $('#verify').onclick = async () => {
    const box = $('#vres'); box.innerHTML = '<div class="row muted small" style="margin-top:10px"><span class="spin"></span> Verificando…</div>';
    let ok = false, msg = '';
    try {
      if (!l.check) { ok = true; msg = 'Este lab não tem verificação automática.'; }
      else if (l.check.lang === 'checkjs') { [ok, msg] = (JS_CHECKS[l.id] || (() => [false, 'Verificação indisponível.']))(A.S); }
      else { if (!A.needEngine()) { box.innerHTML = ''; return; } const r = await A.call('check', l.check.code); ok = r.ok; msg = r.msg; }
    } catch (e) { msg = e.message; }
    box.innerHTML = `<div class="callout ${ok ? 'ok' : 'bad'}"><b>${ok ? 'Correto!' : 'Ainda não.'}</b> ${esc(msg || '')}${ok ? '<div style="margin-top:10px"><button class="btn pri" id="labnext">Seguir para o próximo passo</button></div>' : ''}</div>`;
    const ln = $('#labnext'); if (ln) ln.onclick = () => proj ? A.goNextProj(proj, l.id) : A.goNext(l.domain, l.id);
    if (ok && !doneMap[l.id]) { doneMap[l.id] = Date.now(); A.save(); A.toast('Lab concluído'); }
  };
  $('#hint').onclick = () => { $('#hintbox').innerHTML = `<div class="callout md">${A.md(l.hint || 'Sem dica para este lab.')}</div>`; };
  $('#sol').onclick = () => {
    const box = $('#solbox'); box.innerHTML = '<p class="small muted">Tente antes de olhar. Você pode rodar a solução ou copiá-la para as células acima.</p>';
    if (!l.solution.length) box.innerHTML += A.md(l.hint || '');
    l.solution.forEach(s => { const d = document.createElement('div'); box.appendChild(d);
      if (/norun/.test(s.attrs) || !['python', 'sql'].includes(s.lang)) d.innerHTML = `<pre class="static mono" style="background:var(--code-bg);border:1px solid var(--line);border-radius:10px;padding:12px;overflow-x:auto;font-size:13.5px">${A.hl(s.code, s.lang)}</pre>`;
      else A.codeBlock(d, { code: s.code, lang: s.lang, nb: nbid, label: 'Solução · ' + (s.lang === 'sql' ? 'SQL' : 'Python') }); });
    const cp = document.createElement('button'); cp.className = 'btn sm'; cp.textContent = 'Copiar solução para as células'; box.appendChild(cp);
    cp.onclick = () => { saved.length = 0; l.solution.filter(s => !/norun/.test(s.attrs) && ['python', 'sql'].includes(s.lang)).forEach(s => saved.push({ lang: s.lang === 'sql' ? 'sql' : 'python', code: s.code })); A.save(); draw(); window.scrollTo(0, 0); };
  };
}
})();
