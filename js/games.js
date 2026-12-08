/* Desafios de código: completar com peças, ordenar linhas e escrever o comando. */
'use strict';
(() => {
const { $, esc } = A;
const P = () => { const p = A.S.progress; p.games = p.games || {}; return p; };
const shuffle = a => { a = a.slice(); for (let i = a.length - 1; i > 0; i--) { const j = Math.floor(Math.random() * (i + 1)); [a[i], a[j]] = [a[j], a[i]]; } return a; };
const TYPES = { blanks: ['Complete o código', 'Toque numa peça para encaixar na lacuna selecionada, ou arraste. Toque numa lacuna preenchida para devolver a peça.'],
  order: ['Monte o código', 'Toque nas linhas na ordem em que o código deve rodar. Toque numa linha montada para devolvê-la. Cuidado: pode haver linhas que não servem.'],
  write: ['Escreva o comando', 'Digite o trecho que falta. Espaços extras e aspas simples ou duplas não importam.'] };

/* ---------- conteúdo ---------- */
const attrs = s => { const o = {}; s.replace(/(\w+)=("([^"]*)"|\S+)/g, (_, k, v, q) => { o[k] = q !== undefined ? q : v; }); return o; };
A.parseGames = (txt, outs) => txt.split(/^# @game /m).slice(1).map(b => {
  const nl = b.indexOf('\n'); const a = attrs(b.slice(0, nl)); const body = b.slice(nl + 1);
  const secs = {}; body.split(/^## /m).slice(1).forEach(s => { const k = s.indexOf('\n'); secs[s.slice(0, k).trim()] = s.slice(k + 1).trim(); });
  const fence = t => { const m = (t || '').match(/```(\w+)([^\n]*)\n([\s\S]*?)```/); return m ? { lang: m[1], norun: /norun/.test(m[2]), code: m[3].replace(/\n$/, '') } : null; };
  const code = fence(secs['Código']) || { lang: 'python', code: '' };
  const g = { id: a.id, domain: +a.domain, type: a.type || 'blanks', title: a.title, level: +a.level || 1, prompt: secs['Desafio'] || '', lang: code.lang, norun: !!code.norun, raw: code.code,
    hint: secs['Dica'] || '', why: secs['Explicação'] || '', out: outs[a.id] || null, outText: secs['Saída'] ? (fence(secs['Saída']) || { code: secs['Saída'] }).code : '' };
  if (g.type === 'blanks') {
    g.slots = []; g.parts = [];
    let last = 0; code.code.replace(/\[\[([^\]]+)\]\]/g, (m, inner, idx) => { g.parts.push(code.code.slice(last, idx)); const alts = inner.split('|').map(s => s.trim()); g.slots.push(alts); g.parts.push(null); last = idx + m.length; return m; });
    g.parts.push(code.code.slice(last));
    g.extras = (secs['Peças'] || '').split(',').map(s => s.trim()).filter(Boolean);
    g.solution = code.code.replace(/\[\[([^\]|]+)[^\]]*\]\]/g, '$1');
  } else if (g.type === 'order') {
    g.lines = code.code.split('\n').filter(l => l.trim());
    const ex = fence(secs['Peças']); g.extras = ex ? ex.code.split('\n').filter(l => l.trim()) : [];
    g.solution = code.code;
  } else {
    const m = code.code.match(/\[\[([\s\S]+?)\]\]/);
    g.answer = m ? m[1] : '';
    g.before = m ? code.code.slice(0, m.index) : code.code; g.after = m ? code.code.slice(m.index + m[0].length) : '';
    g.accept = [g.answer, ...(secs['Aceita'] || '').split('\n').map(s => s.replace(/^- /, '').replace(/^`|`$/g, '').trim()).filter(Boolean)];
    g.solution = code.code.replace(/\[\[([\s\S]+?)\]\]/, '$1');
  }
  return g;
});

/* ---------- normalização para respostas digitadas ---------- */
const norm = s => String(s).replace(/[\u2018\u2019\u201A\u2032]/g, "'").replace(/[\u201C\u201D\u201E\u2033]/g, '"').replace(/\u2014|\u2013/g, '--');
const canon = s => norm(s).replace(/'/g, '"').replace(/\s+/g, ' ').replace(/\s*([()\[\],.=:+\-*/<>!{}])\s*/g, '$1').replace(/;$/, '').trim().toLowerCase();
const writeOk = (g, v) => { const c = canon(v); return g.accept.some(a => a.startsWith('re:') ? new RegExp(a.slice(3), 'i').test(norm(v).trim()) : canon(a) === c); };

/* ---------- estado e progresso ---------- */
const gDone = id => !!(P().games[id] && P().games[id].ok);
A.gameStats = d => { const gs = A.C.games.filter(g => !g.course && (!d || g.domain === d)); return { total: gs.length, done: gs.filter(g => gDone(g.id)).length }; };
const xp = () => Object.entries(P().games).reduce((s, [id, r]) => { const g = A.C.games.find(x => x.id === id); return s + (r.ok && g ? (r.tries <= 1 ? 15 : r.tries <= 2 ? 10 : 5) * g.level : 0); }, 0);
const streak = () => { let s = 0; const h = (P().gameLog || []).slice().reverse(); for (const x of h) { if (x) s++; else break; } return s; };
A.gameXP = xp;

/* ---------- lista de desafios (aba Praticar e módulo) ---------- */
A.gamesHome = (body, inScope) => {
  const st = A.gameStats();
  body.innerHTML = `<div class="gamehero"><div><b>${xp()} XP</b><span>pontos</span></div><div><b>${st.done}/${st.total}</b><span>desafios</span></div><div><b>${streak()}</b><span>acertos seguidos</span></div></div>
  <p class="muted">Código de verdade, do jeito que se escreve no trabalho. Acertar de primeira vale mais pontos. Depois de acertar, você vê a saída que o código produz.</p>
  <div class="list"><button data-mix><span class="ico" style="color:var(--acc)">${A.icon('play')}</span><span class="grow"><span class="t">Sessão rápida (5 desafios)</span><br><span class="s">Mistura os que você ainda não fez nas seções ${inScope(0) ? 'todas' : 'liberadas'}</span></span></button>
  ${A.DOMAINS.map(d => { const s = A.gameStats(d.n); const ok = inScope(d.n); return `<button data-d="${d.n}" ${ok && s.total ? '' : 'disabled class="locked"'}><span class="ico">${d.n}</span><span class="grow"><span class="t">${esc(d.name)}</span><br><span class="s">${!s.total ? 'Em breve' : ok ? `${s.done} de ${s.total} feitos` : `Libera quando você começar o módulo ${d.n}`}</span></span>${ok && s.total ? `<span class="minibar"><i style="width:${Math.round(s.done * 100 / s.total)}%"></i></span>` : ''}</button>`; }).join('')}</div>`;
  body.querySelector('[data-mix]').onclick = () => { const pool = A.C.games.filter(g => !g.course && inScope(g.domain)); const todo = shuffle(pool.filter(g => !gDone(g.id))); const ids = todo.concat(shuffle(pool.filter(g => gDone(g.id)))).slice(0, 5).map(g => g.id); if (!ids.length) return A.toast('Nenhum desafio liberado ainda'); A.S.gameRun = { ids, k: 0, title: 'Sessão rápida', right: 0 }; A.save(); A.go('jogo'); };
  body.querySelectorAll('[data-d]').forEach(b => b.onclick = () => A.startGames(+b.dataset.d));
  if (A.courseGamesHome) A.courseGamesHome(body);
};
A.startGames = n => { const gs = A.C.games.filter(g => !g.course && g.domain === n).sort((a, b) => a.level - b.level); const todo = gs.filter(g => !gDone(g.id)); const ids = (todo.length ? todo : gs).map(g => g.id); A.S.gameRun = { ids, k: 0, title: `Desafios do módulo ${n}`, right: 0, back: n }; A.save(); A.go('jogo'); };

/* ---------- tela do desafio ---------- */
A.views.jogo = (main, arg) => {
  let R = A.S.gameRun;
  if (arg) { R = A.S.gameRun = { ids: [arg], k: 0, title: 'Desafio', right: 0 }; }
  if (!R || !R.ids.length) return A.go('praticar', 'jogos');
  const back = () => { A.S.gameRun = null; A.save(); const b = R.back; typeof b === 'string' && b.startsWith('c:') ? A.go('cmod', b.slice(2)) : b ? A.go('modulo', b) : A.go('praticar', 'jogos'); };
  if (R.k >= R.ids.length) {
    A.setTitle('Fim da sessão');
    main.innerHTML = `<div class="hero"><h2>${R.right} de ${R.ids.length} de primeira</h2><p>${R.right === R.ids.length ? 'Perfeito. Você já escreve esse código sem consultar.' : 'Os que exigiram mais tentativas valem uma revisão na lição correspondente.'}</p></div>
      <div class="row"><button class="btn pri" id="again">Mais desafios</button><button class="btn" id="out">Voltar</button></div>`;
    $('#again').onclick = () => { A.S.gameRun = null; A.save(); A.go('praticar', 'jogos'); }; $('#out').onclick = back; return;
  }
  const g = A.C.games.find(x => x.id === R.ids[R.k]); if (!g) { R.k++; A.save(); return A.views.jogo(main); }
  A.setTitle(TYPES[g.type][0]);
  let tries = 0, solved = false;
  main.innerHTML = `<div class="crumbs"><button data-back>${A.icon('back', 'width="16" height="16"')} ${esc(R.title)}</button><span class="grow"></span><span class="small muted">${R.k + 1} de ${R.ids.length}</span></div>
  <div class="next-bar" style="margin:0 0 12px"><i style="width:${Math.round(R.k * 100 / R.ids.length)}%"></i></div>
  <div class="card game"><div class="row"><span class="domain-tag grow">${TYPES[g.type][0]} · ${g.course ? esc(A.COURSES[g.course].name) + ' · ' : ''}módulo ${g.domain}</span><span class="badge">${'●'.repeat(g.level)}${'○'.repeat(3 - g.level)}</span></div>
    <h3 style="margin:6px 0">${esc(g.title)}</h3><div class="md">${A.md(g.prompt)}</div>
    <p class="small muted" style="margin-top:0">${TYPES[g.type][1]}</p>
    <div id="gwork"></div>
    <div class="row" style="margin-top:12px"><button class="btn pri big" id="run">${A.icon('play', 'width="16" height="16"')} Compilar e rodar</button><button class="btn" id="hint">Dica</button><span class="grow"></span><button class="btn ghost sm" id="skip">Pular</button></div>
    <div id="gout"></div></div>`;
  main.querySelector('[data-back]').onclick = back;
  const work = $('#gwork'), out = $('#gout');
  let check, solutionView;

  if (g.type === 'blanks') {
    const fill = g.slots.map(() => null); let sel = 0;
    const chips = shuffle([...g.slots.map(s => s[0]), ...g.extras]).map((t, i) => ({ t, i, used: false }));
    const draw = () => {
      let h = '', si = 0;
      g.parts.forEach(p => { if (p !== null) h += A.hl(p, g.lang).replace(/\n$/, ''); else { const k = si++; const c = fill[k]; h += `<button class="slot ${c ? 'full' : ''} ${k === sel && !solved ? 'sel' : ''}" data-s="${k}">${c ? esc(c.t) : '&nbsp;'.repeat(6)}</button>`; } });
      work.innerHTML = `<pre class="gcode mono">${h}</pre><div class="tray">${chips.map(c => `<button class="chip ${c.used ? 'used' : ''}" data-c="${c.i}" ${c.used || solved ? 'disabled' : ''}>${esc(c.t)}</button>`).join('')}</div>`;
      work.querySelectorAll('[data-s]').forEach(b => b.onclick = () => { if (solved) return; const k = +b.dataset.s; if (fill[k]) { fill[k].used = false; fill[k] = null; } sel = k; draw(); });
      work.querySelectorAll('[data-c]').forEach(b => { b.onclick = () => { if (b._dragged) { b._dragged = false; return; } place(chips.find(c => c.i === +b.dataset.c), sel); }; drag(b); });
    };
    const place = (c, k) => { if (!c || c.used || solved) return; if (fill[k]) fill[k].used = false; fill[k] = c; c.used = true; const nx = fill.findIndex(x => !x); sel = nx < 0 ? k : nx; out.innerHTML = ''; draw(); };
    const drag = el => {
      el.addEventListener('pointerdown', e => {
        if (el.disabled) return; const sx = e.clientX, sy = e.clientY; let ghost = null;
        const move = ev => { if (!ghost && Math.hypot(ev.clientX - sx, ev.clientY - sy) < 8) return;
          if (!ghost) { ghost = el.cloneNode(true); ghost.classList.add('ghost'); document.body.appendChild(ghost); }
          ghost.style.left = ev.clientX + 'px'; ghost.style.top = ev.clientY + 'px'; ev.preventDefault(); };
        const up = ev => { window.removeEventListener('pointermove', move); window.removeEventListener('pointerup', up);
          if (ghost) { ghost.remove(); const t = document.elementFromPoint(ev.clientX, ev.clientY); const s = t && t.closest('[data-s]'); el._dragged = true; setTimeout(() => { el._dragged = false; }, 300); if (s) place(chips.find(c => c.i === +el.dataset.c), +s.dataset.s); } };
        window.addEventListener('pointermove', move, { passive: false }); window.addEventListener('pointerup', up);
      });
    };
    check = () => { if (fill.some(x => !x)) return { msg: 'Ainda há lacunas vazias.' }; const bad = fill.map((c, k) => !g.slots[k].includes(c.t)); return { ok: !bad.some(Boolean), bad, wrong: fill.filter((c, k) => bad[k]).map(c => c.t) }; };
    solutionView = () => { g.slots.forEach((s, k) => { const c = chips.find(x => x.t === s[0] && (!x.used || fill[k] === x)); if (fill[k]) fill[k].used = false; fill[k] = c || { t: s[0] }; if (c) c.used = true; }); draw(); };
    draw();
  } else if (g.type === 'order') {
    const pool = shuffle([...g.lines.map((t, i) => ({ t, i })), ...g.extras.map((t, i) => ({ t, i: 100 + i }))]); const built = [];
    const draw = () => {
      work.innerHTML = `<div class="built mono">${built.length ? built.map((l, k) => `<button class="line" data-b="${k}">${A.hl(l.t, g.lang).replace(/\n$/, '')}</button>`).join('') : '<div class="muted small" style="padding:10px">Toque nas linhas abaixo para montar o código aqui.</div>'}</div>
      <div class="tray lines">${pool.filter(l => !built.includes(l)).map(l => `<button class="line chipl mono" data-p="${l.i}" ${solved ? 'disabled' : ''}>${A.hl(l.t.trim(), g.lang).replace(/\n$/, '')}</button>`).join('')}</div>`;
      work.querySelectorAll('[data-b]').forEach(b => b.onclick = () => { if (solved) return; built.splice(+b.dataset.b, 1); out.innerHTML = ''; draw(); });
      work.querySelectorAll('[data-p]').forEach(b => b.onclick = () => { built.push(pool.find(l => l.i === +b.dataset.p)); out.innerHTML = ''; draw(); });
    };
    check = () => { if (built.length < g.lines.length) return { msg: `Faltam linhas: o código tem ${g.lines.length}.` };
      const bad = built.map((l, k) => l.i !== k && l.t !== g.lines[k]); const extra = built.some(l => l.i >= 100);
      return { ok: !bad.some(Boolean) && built.length === g.lines.length, bad, wrong: extra ? ['uma linha que não faz parte da solução'] : [], firstBad: bad.indexOf(true) }; };
    solutionView = () => { built.length = 0; g.lines.forEach((t, i) => built.push(pool.find(l => l.i === i))); draw(); };
    draw();
  } else {
    work.innerHTML = `<pre class="gcode mono">${A.hl(g.before, g.lang).replace(/\n$/, '')}<textarea id="gin" class="gin mono" rows="${Math.max(1, g.answer.split('\n').length)}" spellcheck="false" autocapitalize="off" autocorrect="off" autocomplete="off" placeholder="digite aqui"></textarea>${A.hl(g.after, g.lang).replace(/\n$/, '')}</pre>`;
    const inp = $('#gin'); inp.addEventListener('input', () => { out.innerHTML = ''; inp.style.height = 'auto'; inp.style.height = inp.scrollHeight + 'px'; });
    check = () => { const v = inp.value.trim(); if (!v) return { msg: 'Digite o comando primeiro.' }; return { ok: writeOk(g, v), wrong: [v] }; };
    solutionView = () => { inp.value = g.answer; inp.readOnly = true; };
  }

  const showOut = () => {
    const box = document.createElement('div'); box.className = 'gres';
    if (g.out) A.renderOut(box, g.out); else if (g.outText) box.innerHTML = `<pre class="txt">${esc(g.outText)}</pre>`; else box.innerHTML = '';
    return box;
  };
  const errText = r => {
    if (g.type === 'write') return `${g.lang === 'sql' ? 'ParseException: [PARSE_SYNTAX_ERROR]' : 'AnalysisException'}: o trecho "${(r.wrong[0] || '').slice(0, 60)}" não produz o resultado pedido.`;
    if (g.type === 'order') return r.wrong.length ? `Erro: o código montado inclui ${r.wrong[0]}.` : `Erro na linha ${r.firstBad + 1}: a ordem não funciona aqui. Lembre do que precisa existir antes desta linha.`;
    const w = r.wrong[0]; return /^[a-z_][\w]*$/i.test(w) ? `AttributeError: o uso de '${w}' neste ponto não funciona (${r.wrong.length} peça${r.wrong.length > 1 ? 's' : ''} errada${r.wrong.length > 1 ? 's' : ''}).` : `Erro: '${w}' não é a peça certa para esta lacuna (${r.wrong.length} peça${r.wrong.length > 1 ? 's' : ''} errada${r.wrong.length > 1 ? 's' : ''}).`;
  };
  const finish = ok => {
    solved = true; const rec = P().games[g.id] = P().games[g.id] || { tries: 0 };
    if (!rec.ok) { rec.tries = tries; rec.ok = ok; } rec.at = Date.now();
    P().gameLog = (P().gameLog || []).concat(ok && tries <= 1).slice(-50); if (ok && tries <= 1) R.right++;
    A.save();
    $('#run').outerHTML = `<button class="btn pri big" id="next">${R.k + 1 < R.ids.length ? 'Próximo desafio' : 'Ver resultado'}</button>`;
    $('#hint').remove(); $('#skip').remove();
    const goNext = () => { R.k++; A.save(); A.views.jogo(main); window.scrollTo(0, 0); };
    $('#next').onclick = goNext;
    setTimeout(() => { const b2 = document.createElement('button'); b2.className = 'btn pri'; b2.style.marginTop = '12px'; b2.textContent = $('#next').textContent; b2.onclick = goNext; out.appendChild(b2); }, 600);
    if (A.ready && !g.norun && ['python', 'sql'].includes(g.lang)) { const rb = document.createElement('button'); rb.className = 'btn'; rb.textContent = 'Rodar no motor'; rb.onclick = async () => { rb.disabled = true; rb.textContent = 'Rodando…'; const box = document.createElement('div'); box.className = 'gres'; out.appendChild(box); try { const r = await A.run(g.solution, g.lang, '__jogos'); A.renderOut(box, r); } catch (e) { box.textContent = e.message; } rb.remove(); }; $('#next').after(rb); }
  };
  $('#run').onclick = () => {
    if (solved) return; const r = check();
    if (r.msg) { out.innerHTML = `<div class="callout">${esc(r.msg)}</div>`; return; }
    tries++;
    out.innerHTML = `<div class="console mono"><span class="spin"></span> Compilando…</div>`;
    setTimeout(() => {
      setTimeout(() => out.scrollIntoView({ behavior: 'smooth', block: 'nearest' }), 30);
      if (r.ok) {
        out.innerHTML = `<div class="callout ok"><b>${tries === 1 ? 'Rodou de primeira!' : 'Rodou!'}</b> ${tries === 1 ? '+' + 15 * g.level + ' XP' : ''}</div>`;
        const o = showOut(); if (o.innerHTML) { const h = document.createElement('div'); h.className = 'small muted'; h.style.margin = '8px 0 4px'; h.textContent = 'Saída:'; out.appendChild(h); out.appendChild(o); }
        if (g.why) out.insertAdjacentHTML('beforeend', `<div class="md gwhy">${A.md(g.why)}</div>`);
        finish(true);
      } else {
        out.innerHTML = `<div class="err"><b>Falhou</b><pre>${esc(errText(r))}</pre></div>${tries >= 2 ? `<div class="row"><button class="btn sm" id="sol">Mostrar a resposta</button></div>` : ''}`;
        if (r.bad) r.bad.forEach((b, k) => { if (!b) return; const el = work.querySelector(g.type === 'blanks' ? `[data-s="${k}"]` : `[data-b="${k}"]`); if (el) { el.classList.add('bad'); setTimeout(() => el.classList.remove('bad'), 900); } });
        const s = $('#sol'); if (s) s.onclick = () => { solutionView(); out.innerHTML = `<div class="callout bad"><b>Resposta</b></div>`; const o = showOut(); if (o.innerHTML) out.appendChild(o); if (g.why) out.insertAdjacentHTML('beforeend', `<div class="md gwhy">${A.md(g.why)}</div>`); finish(false); };
      }
    }, 550);
  };
  $('#hint').onclick = () => { out.innerHTML = `<div class="callout"><b>Dica:</b> ${A.inline(g.hint || 'Releia a lição do módulo ' + g.domain + '.')}</div>`; };
  $('#skip').onclick = () => { R.k++; A.save(); A.views.jogo(main); window.scrollTo(0, 0); };
};
})();
