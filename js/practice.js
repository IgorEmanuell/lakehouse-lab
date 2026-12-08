/* Praticar: simulado cronometrado, quiz por seção, revisão de erros e flashcards. */
'use strict';
(() => {
const { $, esc } = A;
const P = () => A.S.progress;
const shuffle = a => { a = a.slice(); for (let i = a.length - 1; i > 0; i--) { const j = Math.floor(Math.random() * (i + 1)); [a[i], a[j]] = [a[j], a[i]]; } return a; };
const Q = id => A.C.quiz.find(q => q.id === id);
const LET = 'ABCDE';
const record = (q, ok) => { P().quiz.push({ id: q.id, d: q.d, ok, at: Date.now() }); if (P().quiz.length > 3000) P().quiz.splice(0, 500); if (ok) delete P().wrong[q.id]; else P().wrong[q.id] = Date.now(); A.save(); };
const qText = q => A.md(q.q);
/* prática adaptativa: só entram as seções que você já começou a estudar (ou tudo, se escolher) */
A.unlocked = () => { const u = new Set(); const p = P();
  A.C.lessons.forEach(l => { if (p.lessons[l.id] || A.S.lastLesson === l.id) u.add(l.domain); });
  A.C.labs.forEach(l => { if (p.labs[l.id]) u.add(l.domain); });
  Object.keys(p.checkpoints || {}).forEach(n => u.add(+n)); return u; };
const scopeAll = () => A.S.practiceScope === 'tudo';
const inScope = d => scopeAll() || A.unlocked().has(d);
const scoped = () => A.DOMAINS.filter(d => inScope(d.n));

A.views.praticar = (main, arg) => {
  A.setTitle('Praticar');
  let tab = 'simulado';
  if (arg && arg.startsWith('quiz')) tab = 'quiz'; else if (arg === 'erros' || arg === 'flash' || arg === 'jogos') tab = arg;
  if (tab === 'simulado' && A.S.exam && !A.S.exam.done) return examView(main);
  const un = A.unlocked();
  main.innerHTML = `<div class="scopebar"><span class="small"><b>Conteúdo:</b></span><div class="seg sm" id="scope"><button data-s="estudado" class="${scopeAll() ? '' : 'on'}">Só o que estudei (${un.size} de 7)</button><button data-s="tudo" class="${scopeAll() ? 'on' : ''}">Tudo</button></div></div>
  <div class="seg" id="ptab">${[['simulado', 'Simulado'], ['quiz', 'Quiz'], ['jogos', 'Desafios'], ['flash', 'Flashcards'], ['erros', 'Erros']].map(([k, n]) => `<button data-t="${k}" class="${k === tab ? 'on' : ''}">${n}</button>`).join('')}</div><div id="pbody"></div>`;
  main.querySelectorAll('#scope button').forEach(b => b.onclick = () => { A.S.practiceScope = b.dataset.s; A.save(); A.go('praticar', arg); });
  main.querySelectorAll('#ptab button').forEach(b => b.onclick = () => A.go('praticar', b.dataset.t === 'quiz' ? 'quiz0' : b.dataset.t));
  const body = $('#pbody');
  if (!scopeAll() && !un.size && tab !== 'erros') { body.innerHTML = `<div class="card"><h3 style="margin-top:0">Nada liberado ainda</h3><p>As questões e os flashcards aparecem conforme você avança na trilha, para não cair em assunto que você ainda não viu. Comece o módulo 1, ou escolha "Tudo" acima para treinar com o banco inteiro.</p><div class="row"><button class="btn pri" id="totr">Ir para a trilha</button></div></div>`; $('#totr').onclick = () => A.go('trilha'); return; }
  if (tab === 'simulado') simHome(body);
  if (tab === 'quiz') quizHome(body, +(arg || 'quiz0').slice(4) || 0);
  if (tab === 'erros') { const ids = Object.keys(P().wrong).filter(Q); if (!ids.length) body.innerHTML = '<div class="empty">Nenhum erro pendente. As questões que você errar aparecem aqui até acertar.</div>'; else quizRun(body, ids, 'Revisão de erros'); }
  if (tab === 'flash') flashHome(body, A.S.flashDomain || 0);
  if (tab === 'jogos') A.gamesHome(body, d => d === 0 ? scopeAll() : inScope(d));
};

/* ---------- simulado ---------- */
function pickExam(doms = A.DOMAINS) {
  const avail = A.C.quiz.filter(q => doms.some(d => d.n === q.d)).length;
  const total = Math.min(45, avail); const wsum = doms.reduce((a, d) => a + d.w, 0);
  const raw = doms.map(d => ({ n: d.n, x: total * d.w / wsum }));
  raw.forEach(r => { r.c = Math.floor(r.x); r.f = r.x - r.c; });
  let left = total - raw.reduce((s, r) => s + r.c, 0);
  raw.slice().sort((a, b) => b.f - a.f).forEach(r => { if (left > 0) { r.c++; left--; } });
  const ids = [];
  raw.forEach(r => { const pool = A.C.quiz.filter(q => q.d === r.n); const seen = new Set(P().quiz.filter(a => a.d === r.n).map(a => a.id));
    const fresh = shuffle(pool.filter(q => !seen.has(q.id))), old = shuffle(pool.filter(q => seen.has(q.id)));
    ids.push(...fresh.concat(old).slice(0, r.c).map(q => q.id)); });
  return shuffle(ids);
}
function simHome(body) {
  const ex = P().exams.slice().reverse();
  body.innerHTML = `<div class="card"><h3 style="margin-top:0">Simulado da prova</h3>
    <p>45 questões no mesmo peso por seção da prova real, 90 minutos, sem ver a resposta até o fim. Dá para marcar questões para revisar e pular entre elas.</p>
    <p class="small muted">A Databricks não divulga a nota de corte de forma fixa. Mire em 80% ou mais no simulado para ter folga.</p>
    <div class="row"><button class="btn pri" id="start">Simulado completo da prova</button>${!scopeAll() && scoped().length < 7 ? `<button class="btn" id="startp">Simulado só das seções estudadas</button>` : ''}</div>
    ${!scopeAll() && scoped().length < 7 ? `<p class="small muted" style="margin-bottom:0">O completo inclui seções que você ainda não estudou. O parcial usa só ${scoped().map(d => d.n).join(', ')}, com os mesmos pesos relativos.</p>` : ''}</div>
    ${ex.length ? `<h3>Histórico</h3><div class="list">${ex.map((e, k) => `<button data-e="${ex.length - 1 - k}"><span class="ico" style="color:${e.score >= 80 ? 'var(--ok)' : e.score >= 70 ? 'var(--warn)' : 'var(--bad)'}">${e.score}%</span><span class="grow"><span class="t">${e.right}/${e.total} corretas</span><br><span class="s">${new Date(e.at).toLocaleString('pt-BR')} · ${Math.round(e.secs / 60)} min</span></span></button>`).join('')}</div>` : ''}`;
  const begin = ids => { A.S.exam = { ids, ans: {}, flag: {}, perm: Object.fromEntries(ids.map(id => [id, shuffle(Q(id).opts.map((_, i) => i))])), start: Date.now(), cur: 0, done: false, limit: ids.length >= 45 ? 90 : Math.max(10, ids.length * 2) }; A.save(); examView($('#main')); };
  $('#start').onclick = () => begin(pickExam());
  const sp = $('#startp'); if (sp) sp.onclick = () => begin(pickExam(scoped()));
  body.querySelectorAll('[data-e]').forEach(b => b.onclick = () => resultView($('#main'), P().exams[+b.dataset.e]));
}
let timerT;
function examView(main) {
  const E = A.S.exam; A.setTitle('Simulado');
  const LIMIT = (E.limit || 90) * 60 * 1000;
  const draw = () => {
    const id = E.ids[E.cur], q = Q(id), perm = E.perm[id];
    main.innerHTML = `<div class="row"><span class="timer" id="tm"></span><span class="grow"></span><span class="small muted">${Object.keys(E.ans).length}/${E.ids.length} respondidas</span><button class="btn sm pri" id="fin">Entregar</button></div>
    <div class="card"><div class="row"><span class="domain-tag grow">Questão ${E.cur + 1} de ${E.ids.length}</span>
      <button class="btn sm ${E.flag[id] ? 'pri' : ''}" id="flag">${E.flag[id] ? 'Marcada' : 'Marcar para revisar'}</button></div>
      <div class="md" style="font-size:16.5px">${qText(q)}</div>
      ${perm.map((oi, k) => `<button class="opt ${E.ans[id] === oi ? 'sel' : ''}" data-o="${oi}"><span class="l">${LET[k]}</span><span>${A.inline(q.opts[oi])}</span></button>`).join('')}
      <div class="row" style="justify-content:space-between;margin-top:8px"><button class="btn" id="pv" ${E.cur ? '' : 'disabled'}>Anterior</button><button class="btn pri" id="nx">${E.cur < E.ids.length - 1 ? 'Próxima' : 'Revisar'}</button></div></div>
    <div class="card"><div class="qgrid">${E.ids.map((x, k) => `<button data-q="${k}" class="${E.ans[x] !== undefined ? 'ans' : ''} ${E.flag[x] ? 'flag' : ''} ${k === E.cur ? 'cur' : ''}" aria-label="Questão ${k + 1}">${k + 1}</button>`).join('')}</div>
      <p class="small muted" style="margin-bottom:0">Cinza: respondida. Sublinhado amarelo: marcada.</p></div>`;
    main.querySelectorAll('[data-o]').forEach(b => b.onclick = () => { E.ans[id] = +b.dataset.o; A.save(); draw(); });
    main.querySelectorAll('[data-q]').forEach(b => b.onclick = () => { E.cur = +b.dataset.q; A.save(); draw(); });
    $('#flag').onclick = () => { E.flag[id] = !E.flag[id]; A.save(); draw(); };
    $('#pv').onclick = () => { E.cur--; A.save(); draw(); window.scrollTo(0, 0); };
    $('#nx').onclick = () => { if (E.cur < E.ids.length - 1) { E.cur++; A.save(); draw(); window.scrollTo(0, 0); } else document.querySelector('.qgrid').scrollIntoView({ behavior: 'smooth' }); };
    $('#fin').onclick = () => { const miss = E.ids.length - Object.keys(E.ans).length; A.confirm('Entregar simulado', miss ? `Faltam ${miss} questões sem resposta. Entregar mesmo assim?` : 'Entregar e ver o resultado?', finish, 'Entregar'); };
    tick();
  };
  const tick = () => { const left = LIMIT - (Date.now() - E.start); const el = $('#tm'); if (!el) { clearInterval(timerT); return; }
    if (left <= 0) { clearInterval(timerT); A.toast('Tempo esgotado'); return finish(); }
    const m = Math.floor(left / 60000), s = Math.floor(left / 1000) % 60; el.textContent = `${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`; el.style.color = left < 600000 ? 'var(--bad)' : ''; };
  const finish = () => {
    clearInterval(timerT);
    const by = {}; let right = 0;
    E.ids.forEach(id => { const q = Q(id); const ok = E.ans[id] === q.ans; if (ok) right++; by[q.d] = by[q.d] || [0, 0]; by[q.d][1]++; if (ok) by[q.d][0]++; record(q, ok); });
    const res = { at: Date.now(), secs: Math.round((Date.now() - E.start) / 1000), right, total: E.ids.length, score: Math.round(right * 100 / E.ids.length), by, ids: E.ids, ans: E.ans, perm: E.perm };
    P().exams.push(res); if (P().exams.length > 20) P().exams.shift();
    E.done = true; A.S.exam = null; A.save();
    resultView(main, res);
  };
  clearInterval(timerT); timerT = setInterval(tick, 1000);
  draw();
}
function resultView(main, r) {
  A.setTitle('Resultado do simulado');
  main.innerHTML = `<div class="crumbs"><button data-back>${A.icon('back', 'width="16" height="16"')} Simulados</button></div>
  <div class="hero"><span class="small" style="opacity:.75">${new Date(r.at).toLocaleString('pt-BR')}</span><h2>${r.score}% · ${r.right} de ${r.total}</h2>
  <p>${r.score >= 80 ? 'Ótimo resultado. Continue revisando as seções mais fracas.' : r.score >= 70 ? 'Perto do necessário. Revise os erros e as seções abaixo de 70%.' : 'Ainda abaixo do ideal. Volte às lições das seções mais fracas e refaça.'}</p></div>
  <div class="card"><h3 style="margin-top:0">Por seção</h3>${A.DOMAINS.map(d => { const b = r.by[d.n] || [0, 0]; const pc = b[1] ? Math.round(b[0] * 100 / b[1]) : 0;
    return `<div class="dom"><span class="nm">${d.n}. ${esc(d.name)}</span><span class="pc">${b[0]}/${b[1]}</span><div class="bar"><i style="width:${pc}%;background:${pc >= 70 ? 'var(--ok)' : 'var(--bad)'}"></i></div></div>`; }).join('')}</div>
  <h3>Correção</h3><div id="rev"></div>`;
  main.querySelector('[data-back]').onclick = () => A.go('praticar', 'simulado');
  $('#rev').innerHTML = r.ids.map((id, k) => { const q = Q(id); if (!q) return ''; const perm = (r.perm && r.perm[id]) || q.opts.map((_, i) => i); const a = r.ans[id];
    return `<div class="card"><div class="row"><span class="domain-tag grow">${k + 1}. Seção ${q.d}</span><span class="badge ${a === q.ans ? 'ok' : 'bad'}">${a === q.ans ? 'Certa' : a === undefined ? 'Em branco' : 'Errada'}</span></div>
      <div class="md">${qText(q)}</div>${perm.map((oi, j) => `<div class="opt ${oi === q.ans ? 'right' : oi === a ? 'wrong' : ''}"><span class="l">${LET[j]}</span><span>${A.inline(q.opts[oi])}</span></div>`).join('')}
      <div class="callout"><b>Por quê:</b> ${A.inline(q.exp)}</div></div>`; }).join('');
}

/* ---------- quiz por seção ---------- */
function smartPick(n) {
  const doms = new Set(scoped().map(d => d.n)); const hist = {};
  P().quiz.forEach(a => { const h = hist[a.id] = hist[a.id] || { n: 0, bad: 0 }; h.n++; if (!a.ok) h.bad++; });
  const score = q => { const h = hist[q.id]; let s = Math.random() * 2; if (!h) s += 3; else s += 5 * h.bad / h.n - Math.min(h.n, 4) * .4; if (P().wrong[q.id]) s += 3; const st = A.quizStats(q.d); if (st.pc !== null) s += (100 - st.pc) / 40; return s; };
  return A.C.quiz.filter(q => doms.has(q.d)).map(q => [score(q), q.id]).sort((a, b) => b[0] - a[0]).slice(0, n).map(x => x[1]);
}
function quizHome(body, d) {
  const un = A.unlocked();
  body.innerHTML = `<p class="muted">Responda e veja a explicação na hora. As erradas vão para "Revisar erros".</p><div class="list">
    <button data-smart><span class="ico" style="color:var(--acc)">${A.icon('check')}</span><span class="grow"><span class="t">Treino inteligente (15 questões)</span><br><span class="s">Prioriza o que você nunca viu e o que mais erra, nas seções ${scopeAll() ? 'todas' : 'que já estudou'}</span></span></button>
    ${A.DOMAINS.map(x => { const n = A.C.quiz.filter(q => q.d === x.n).length; const st = A.quizStats(x.n); const ok = inScope(x.n);
      return `<button data-d="${x.n}" ${ok ? '' : 'disabled class="locked"'}><span class="ico">${x.n}</span><span class="grow"><span class="t">${esc(x.name)}</span><br><span class="s">${ok ? `${n} questões${st.pc !== null ? ` · você acerta ${st.pc}%` : ''}` : `Libera quando você começar o módulo ${x.n}`}</span></span></button>`; }).join('')}</div>`;
  body.querySelector('[data-smart]').onclick = () => quizRun(body, smartPick(15), 'Treino inteligente');
  body.querySelectorAll('[data-d]').forEach(b => b.onclick = () => { const dd = +b.dataset.d; const pool = A.C.quiz.filter(q => q.d === dd); quizRun(body, shuffle(pool).map(q => q.id), `Seção ${dd}`); });
  if (d && inScope(d)) { const b = body.querySelector(`[data-d="${d}"]`); b && b.click(); }
}
A.quizRun = (...a) => quizRun(...a);
function quizRun(body, ids, title, onDone) {
  let k = 0, right = 0;
  const draw = () => {
    if (k >= ids.length && onDone) return onDone(right, ids.length);
    if (k >= ids.length) { body.innerHTML = `<div class="card"><h3 style="margin-top:0">${esc(title)}: ${right}/${ids.length}</h3><p>${Math.round(right * 100 / ids.length)}% de acerto.</p><div class="row"><button class="btn pri" id="again">Nova rodada</button><button class="btn" id="back">Voltar</button></div></div>`;
      $('#again').onclick = () => { ids = shuffle(ids); k = 0; right = 0; draw(); }; $('#back').onclick = () => A.go('praticar', 'quiz0'); return; }
    const q = Q(ids[k]); const perm = shuffle(q.opts.map((_, i) => i));
    body.innerHTML = `<div class="card"><div class="row"><span class="domain-tag grow">${esc(title)} · ${k + 1}/${ids.length}</span><span class="small muted">${right} certas</span></div>
      <div class="md" style="font-size:16.5px">${qText(q)}</div>
      ${perm.map((oi, j) => `<button class="opt" data-o="${oi}"><span class="l">${LET[j]}</span><span>${A.inline(q.opts[oi])}</span></button>`).join('')}
      <div id="fb"></div></div>`;
    body.querySelectorAll('[data-o]').forEach(b => b.onclick = () => {
      if (body.querySelector('.opt.right')) return;
      const oi = +b.dataset.o, ok = oi === q.ans; if (ok) right++; record(q, ok);
      body.querySelectorAll('[data-o]').forEach(x => { if (+x.dataset.o === q.ans) x.classList.add('right'); else if (x === b) x.classList.add('wrong'); });
      $('#fb').innerHTML = `<div class="callout ${ok ? 'ok' : 'bad'}"><b>${ok ? 'Certo.' : 'Errado.'}</b> ${A.inline(q.exp)}</div><button class="btn pri" id="nx" style="width:100%">${k < ids.length - 1 ? 'Próxima' : 'Ver resultado'}</button>`;
      $('#nx').onclick = () => { k++; draw(); window.scrollTo(0, 0); };
      $('#fb').scrollIntoView({ behavior: 'smooth', block: 'nearest' });
    });
  };
  draw();
}

/* ---------- flashcards (Leitner) ---------- */
const DAYS = [0, 0, 1, 3, 7, 15];
function flashHome(body, d = 0) {
  const now = Date.now();
  const st = id => P().flash[id] || { box: 1, due: 0 };
  if (d && !inScope(d)) d = 0;
  const pool = A.C.flash.filter(f => (!d || f.d === d) && inScope(f.d));
  const due = shuffle(pool.filter(f => st(f.id).due <= now));
  const boxes = [1, 2, 3, 4, 5].map(b => pool.filter(f => st(f.id).box === b).length);
  body.innerHTML = `<div class="row" style="margin:10px 0"><select class="chip" id="fd"><option value="0">${scopeAll() ? 'Todas as seções' : 'Todas as seções estudadas'}</option>${scoped().map(x => `<option value="${x.n}" ${x.n === d ? 'selected' : ''}>Seção ${x.n}</option>`).join('')}</select>
    <span class="small muted grow">${due.length} para hoje · caixas ${boxes.join(' / ')}</span></div><div id="fc"></div>`;
  $('#fd').onchange = e => { A.S.flashDomain = +e.target.value; A.save(); flashHome(body, +e.target.value); };
  let k = 0;
  const draw = () => {
    const box = $('#fc');
    if (k >= due.length) { box.innerHTML = `<div class="empty">Nenhum cartão pendente agora. Cartões que você acerta voltam em 1, 3, 7 e 15 dias.<br><br><button class="btn" id="all">Revisar todos mesmo assim</button></div>`; $('#all').onclick = () => { due.splice(0, due.length, ...shuffle(pool)); k = 0; draw(); }; return; }
    const f = due[k]; let flipped = false;
    box.innerHTML = `<div class="card flash" id="card" role="button" tabindex="0" aria-label="Virar cartão"><div><span class="domain-tag">Seção ${f.d}</span><div style="margin-top:8px">${A.inline(f.front)}</div><div class="small muted" style="margin-top:14px">toque para virar</div></div></div>
      <div class="row" id="grade" style="display:none"><button class="btn grow" data-g="0" style="color:var(--bad)">Errei</button><button class="btn ok grow" data-g="1">Acertei</button></div>
      <p class="small muted" style="text-align:center">${k + 1} de ${due.length}</p>`;
    const card = $('#card');
    const flip = () => { flipped = !flipped; card.classList.toggle('back', flipped); card.firstChild.innerHTML = `<span class="domain-tag">Seção ${f.d}</span><div style="margin-top:8px">${A.inline(flipped ? f.back : f.front)}</div>`; $('#grade').style.display = flipped ? 'flex' : 'none'; };
    card.onclick = flip; card.onkeydown = e => { if (e.key === ' ' || e.key === 'Enter') { e.preventDefault(); flip(); } };
    box.querySelectorAll('[data-g]').forEach(b => b.onclick = () => { const s = st(f.id); const nb = +b.dataset.g ? Math.min(5, s.box + 1) : 1; P().flash[f.id] = { box: nb, due: Date.now() + DAYS[nb] * 86400000 }; A.save(); k++; draw(); });
  };
  draw();
}
})();
