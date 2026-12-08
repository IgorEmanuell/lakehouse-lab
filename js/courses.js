/* Cursos livres de SQL e PySpark: trilhas próprias, separadas da certificação. */
'use strict';
(() => {
const { $, esc } = A;
const P = () => { const p = A.S.progress; p.course = p.course || {}; return p; };
const attrs = s => { const o = {}; s.replace(/(\w+)=("([^"]*)"|\S+)/g, (_, k, v, q) => { o[k] = q !== undefined ? q : v; }); return o; };

A.COURSES = {
  sql: { name: 'SQL', full: 'SQL do básico ao avançado', file: 'curso_sql.md', games: 'games_sql.md',
    pitch: 'Do primeiro SELECT a funções de janela, MERGE, tipos complexos e desempenho. Tudo no dialeto do Databricks SQL, com exemplos que rodam aqui.' },
  pyspark: { name: 'PySpark', full: 'PySpark do básico ao avançado', file: 'curso_pyspark.md', games: 'games_pyspark.md',
    pitch: 'Da SparkSession a janelas, UDFs, particionamento, streaming e testes. Como o Spark pensa por dentro e como se escreve PySpark de produção.' },
};
const TRACKS = [['cert', 'Certificação'], ['sql', 'SQL'], ['pyspark', 'PySpark']];

A.parseCourse = (k, txt) => {
  const c = { key: k, mods: [], lessons: [] };
  txt.split(/^# @(?=module |lesson )/m).slice(1).forEach(b => {
    const nl = b.indexOf('\n'); const head = b.slice(0, nl); const a = attrs(head); const body = b.slice(nl + 1);
    if (head.startsWith('module ')) c.mods.push({ n: +a.n, title: a.title, goal: a.goal || '', intro: body.trim() });
    else { const l = { id: a.id, mod: +a.mod, title: a.title, body, course: k }; c.lessons.push(l); }
  });
  return c;
};
A.loadCourses = async () => {
  A.C.courses = {};
  for (const [k, c] of Object.entries(A.COURSES)) {
    try {
      const r = await fetch('content/' + c.file); if (!r.ok) continue;
      A.C.courses[k] = A.parseCourse(k, await r.text());
      const g = await fetch('content/' + c.games).then(x => x.ok ? x.text() : '').catch(() => '');
      if (g && A.parseGames) A.parseGames(g, A.C.gameOuts || {}).forEach(x => { x.course = k; A.C.games.push(x); });
    } catch (e) { console.error(e); }
  }
};

const mins = l => Math.max(5, Math.round(l.body.split(/\s+/).length / 160));
const lDone = id => !!P().course[id];
const gDone = id => !!((A.S.progress.games || {})[id] || {}).ok;
A.courseGames = (k, n) => A.C.games.filter(g => g.course === k && (!n || g.domain === n));
A.courseProgress = (k, n) => {
  const c = A.C.courses[k]; if (!c) return { done: 0, total: 0, pc: 0 };
  const ls = c.lessons.filter(l => !n || l.mod === n); const gs = A.courseGames(k, n);
  const done = ls.filter(l => lDone(l.id)).length + gs.filter(g => gDone(g.id)).length; const total = ls.length + gs.length;
  return { done, total, pc: total ? Math.round(done * 100 / total) : 0, les: ls.length, lesDone: ls.filter(l => lDone(l.id)).length, games: gs.length, gamesDone: gs.filter(g => gDone(g.id)).length };
};
const nextLesson = k => { const c = A.C.courses[k]; return c && c.lessons.find(l => !lDone(l.id)); };

/* seletor Certificação | SQL | PySpark (topo da aba Trilha) */
A.trackSwitch = cur => `<div class="seg trackseg" role="tablist" aria-label="Trilha de estudo">${TRACKS.map(([k, n]) => `<button role="tab" data-track="${k}" class="${k === cur ? 'on' : ''}" aria-selected="${k === cur}">${n}</button>`).join('')}</div>`;
A.wireTrackSwitch = host => host.querySelectorAll('[data-track]').forEach(b => b.onclick = () => {
  A.S.track = b.dataset.track; A.save();
  if (b.dataset.track === 'cert') A.go('trilha', 'cert'); else A.go('curso', b.dataset.track);
});

/* ---------- mapa do curso ---------- */
A.views.curso = (main, k) => {
  k = A.COURSES[k] ? k : (A.COURSES[A.S.track] ? A.S.track : 'sql');
  A.S.track = k; A.save();
  const meta = A.COURSES[k], c = A.C.courses && A.C.courses[k];
  A.setTitle('Curso de ' + meta.name);
  if (!c) { main.innerHTML = A.trackSwitch(k) + '<div class="card">Não foi possível carregar este curso. Recarregue a página.</div>'; A.wireTrackSwitch(main); return; }
  const nx = nextLesson(k); const all = A.courseProgress(k);
  const nxMod = nx && c.mods.find(m => m.n === nx.mod);
  main.innerHTML = `${A.trackSwitch(k)}
  <section class="next course-hero">
    <div class="small next-k">${nx ? (all.done ? 'Continue de onde parou' : 'Comece por aqui') : 'Curso completo'}</div>
    ${nx ? `<h2>${esc(nx.title)}</h2>
    <div class="row next-meta"><span class="pill">Lição</span><span class="pill">Módulo ${nx.mod} · ${esc(nxMod ? nxMod.title : '')}</span><span class="pill">~${mins(nx)} min</span></div>
    <button class="btn pri big" id="gonext">${A.icon('play', 'width="18" height="18"')} Estudar agora</button>`
    : `<h2>Você terminou todas as lições de ${esc(meta.name)}.</h2><p>Feche os desafios que faltam e refaça os de nível 3 sem consultar.</p>`}
    <div class="next-bar"><i style="width:${all.pc}%"></i></div>
    <div class="small next-k">${all.done} de ${all.total} etapas (lições e desafios)</div>
  </section>
  <h3>${esc(meta.full)}</h3>
  <p class="small muted">${esc(meta.pitch)} Estudo livre: não depende da trilha da certificação e pode ser feito em paralelo.</p>
  <ol class="route">${c.mods.map(m => { const p = A.courseProgress(k, m.n); const cur = nx && nx.mod === m.n; const st = p.total && p.done === p.total ? 'done' : cur ? 'cur' : p.done ? 'part' : '';
    return `<li class="stop ${st}"><button data-m="${m.n}">
      <span class="node">${p.total && p.done === p.total ? A.icon('check') : m.n}</span>
      <span class="grow"><span class="mod-tag">Módulo ${m.n}</span><span class="t">${esc(m.title)}</span><span class="s">${esc(m.goal)}</span>
      <span class="row" style="margin-top:6px"><span class="small muted">${p.les} lições · ${p.games} desafios${p.done ? ` · ${p.done} de ${p.total} feitos` : ''}</span>${cur ? '<span class="here">você está aqui</span>' : ''}</span>
      ${p.done ? `<span class="minibar"><i style="width:${p.pc}%"></i></span>` : ''}</span></button></li>`; }).join('')}</ol>
  <p class="small muted">Conteúdo baseado na documentação oficial do Databricks e do Apache Spark. Os exemplos rodam num simulador: ao fim de cada lição, "Na vida real" conta o que muda num workspace de verdade.</p>`;
  A.wireTrackSwitch(main);
  const g = $('#gonext'); if (g) g.onclick = () => A.go('clicao', nx.id);
  main.querySelectorAll('[data-m]').forEach(b => b.onclick = () => A.go('cmod', k + ':' + b.dataset.m));
};

/* ---------- módulo do curso ---------- */
A.views.cmod = (main, arg) => {
  const [k, ns] = String(arg || '').split(':'); const c = A.C.courses && A.C.courses[k]; const n = +ns;
  const m = c && c.mods.find(x => x.n === n); if (!m) return A.go('curso', k);
  const meta = A.COURSES[k]; const ls = c.lessons.filter(l => l.mod === n); const gs = A.courseGames(k, n); const p = A.courseProgress(k, n);
  A.setTitle(meta.name + ' · módulo ' + n);
  const nxt = ls.find(l => !lDone(l.id));
  main.innerHTML = `<div class="crumbs"><button data-back>${A.icon('back', 'width="16" height="16"')} Curso de ${esc(meta.name)}</button></div>
  <section class="modhead"><span class="mod-tag">${esc(meta.name)} · módulo ${n} de ${c.mods.length}</span><h2>${esc(m.title)}</h2><p>${esc(m.goal)}</p>
    <div class="next-bar"><i style="width:${p.pc}%"></i></div><div class="small">${p.done} de ${p.total} etapas</div></section>
  ${m.intro ? `<div class="card md">${A.md(m.intro)}</div>` : ''}
  <ol class="steps">${ls.map((l, i) => `<li class="${lDone(l.id) ? 'done' : l === nxt ? 'cur' : ''}"><button data-l="${l.id}">
    <span class="node">${lDone(l.id) ? A.icon('check') : i + 1}</span>
    <span class="grow"><span class="kind k-lesson">Lição</span><span class="t">${esc(l.title)}</span><span class="s">~${mins(l)} min${l === nxt ? ' · próximo passo' : ''}</span></span></button></li>`).join('')}
    ${gs.length ? `<li class="${p.gamesDone === gs.length ? 'done' : !nxt ? 'cur' : ''}"><button data-games><span class="node">${p.gamesDone === gs.length ? A.icon('check') : ls.length + 1}</span>
    <span class="grow"><span class="kind k-lab">Desafios</span><span class="t">Desafios de código do módulo</span><span class="s">${p.gamesDone} de ${gs.length} feitos · completar, montar e escrever código</span></span></button></li>` : ''}</ol>
  <div class="row" style="justify-content:space-between">${n > 1 ? `<button class="btn" data-go="${n - 1}">${A.icon('back', 'width="16" height="16"')} Módulo ${n - 1}</button>` : '<span></span>'}${n < c.mods.length ? `<button class="btn" data-go="${n + 1}">Módulo ${n + 1}</button>` : ''}</div>`;
  main.querySelector('[data-back]').onclick = () => A.go('curso', k);
  main.querySelectorAll('[data-l]').forEach(b => b.onclick = () => A.go('clicao', b.dataset.l));
  main.querySelectorAll('[data-go]').forEach(b => b.onclick = () => A.go('cmod', k + ':' + b.dataset.go));
  const gb = main.querySelector('[data-games]'); if (gb) gb.onclick = () => A.startCourseGames(k, n);
};

A.startCourseGames = (k, n) => {
  const gs = A.courseGames(k, n).sort((a, b) => a.level - b.level); if (!gs.length) return A.toast('Sem desafios neste módulo ainda');
  const todo = gs.filter(g => !gDone(g.id)); const ids = (todo.length ? todo : gs).map(g => g.id);
  A.S.gameRun = { ids, k: 0, title: `${A.COURSES[k].name} · módulo ${n}`, right: 0, back: `c:${k}:${n}` }; A.save(); A.go('jogo');
};

/* ---------- lição do curso ---------- */
const findLesson = id => { for (const c of Object.values(A.C.courses || {})) { const l = c.lessons.find(x => x.id === id); if (l) return [c, l]; } return [null, null]; };
A.views.clicao = (main, id) => {
  const [c, l] = findLesson(id || A.S.lastCourseLesson); if (!l) return A.go('curso');
  A.S.lastCourseLesson = l.id; A.save();
  const meta = A.COURSES[c.key]; const ls = c.lessons; const i = ls.indexOf(l); const prev = ls[i - 1], next = ls[i + 1];
  const m = c.mods.find(x => x.n === l.mod);
  A.setTitle(l.title);
  const { html, blocks } = A.md(l.body, { codeblock: true });
  main.innerHTML = `<div class="crumbs"><button data-back>${A.icon('back', 'width="16" height="16"')} Módulo ${l.mod}</button><span class="muted">/</span><span class="domain-tag">${esc(meta.name)} · ${esc(m ? m.title : '')}</span></div>
  <article class="lesson"><h2>${esc(l.title)}</h2><div class="md">${html}</div></article>
  <div class="finish">
    <p class="small muted" style="margin:0 0 8px">Rodou os exemplos e mudou alguma coisa neles para ver o que acontece? Conclua para seguir.</p>
    <button class="btn ${lDone(l.id) ? '' : 'pri'} big" id="done">${lDone(l.id) ? 'Concluída. Ir para o próximo passo' : 'Concluir e seguir'}</button>
    ${lDone(l.id) ? '<button class="btn sm ghost" id="undo">Marcar como não concluída</button>' : ''}
  </div>
  <div class="row" style="justify-content:space-between">
    ${prev ? `<button class="btn" data-go="${prev.id}">${A.icon('back', 'width="16" height="16"')} Lição anterior</button>` : '<span></span>'}
    <button class="btn" id="tomod">Ver o módulo ${l.mod}</button>
  </div>`;
  main.querySelectorAll('[data-cb]').forEach(h => { const b = blocks[+h.dataset.cb]; A.codeBlock(h, { code: b.code, lang: b.lang, nb: 'course:' + l.id }); });
  main.querySelector('[data-back]').onclick = () => A.go('cmod', c.key + ':' + l.mod);
  main.querySelectorAll('[data-go]').forEach(b => b.onclick = () => A.go('clicao', b.dataset.go));
  $('#tomod').onclick = () => A.go('cmod', c.key + ':' + l.mod);
  const undo = $('#undo'); if (undo) undo.onclick = () => { delete P().course[l.id]; A.save(); A.views.clicao(main, l.id); };
  $('#done').onclick = () => {
    P().course[l.id] = P().course[l.id] || Date.now(); A.save();
    const sameMod = ls.filter(x => x.mod === l.mod);
    const nx = sameMod.slice(sameMod.indexOf(l) + 1).find(x => !lDone(x.id));
    if (nx) return A.go('clicao', nx.id);
    if (A.courseGames(c.key, l.mod).some(g => !gDone(g.id))) { A.toast('Lições do módulo concluídas. Agora, os desafios.'); return A.go('cmod', c.key + ':' + l.mod); }
    const after = ls.find(x => !lDone(x.id));
    if (after) { A.toast(`Módulo ${l.mod} concluído!`); return A.go('cmod', c.key + ':' + after.mod); }
    A.toast('Curso concluído!'); A.go('curso', c.key);
  };
  void next;
};

/* aba Praticar → Desafios: blocos dos cursos */
A.courseGamesHome = host => {
  const rows = Object.entries(A.COURSES).map(([k, meta]) => { const gs = A.courseGames(k); if (!gs.length) return ''; const d = gs.filter(g => gDone(g.id)).length;
    return `<button data-cg="${k}"><span class="ico" style="color:var(--acc)">${k === 'sql' ? 'SQL' : 'Py'}</span><span class="grow"><span class="t">Curso de ${esc(meta.name)}</span><br><span class="s">${d} de ${gs.length} feitos · sessão de 6 desafios</span></span><span class="minibar"><i style="width:${Math.round(d * 100 / gs.length)}%"></i></span></button>`; }).join('');
  if (!rows) return;
  host.insertAdjacentHTML('beforeend', `<h3>Cursos livres</h3><div class="list">${rows}</div>`);
  host.querySelectorAll('[data-cg]').forEach(b => b.onclick = () => {
    const k = b.dataset.cg; const studied = new Set(A.C.courses[k].lessons.filter(l => lDone(l.id)).map(l => l.mod));
    let pool = A.courseGames(k).filter(g => studied.has(g.domain)); if (!pool.length) pool = A.courseGames(k, 1);
    const sh = a => a.map(x => [Math.random(), x]).sort((p, q) => p[0] - q[0]).map(x => x[1]);
    const ids = sh(pool.filter(g => !gDone(g.id))).concat(sh(pool.filter(g => gDone(g.id)))).slice(0, 6).map(g => g.id);
    A.S.gameRun = { ids, k: 0, title: 'Curso de ' + A.COURSES[k].name, right: 0 }; A.save(); A.go('jogo');
  });
};
})();
