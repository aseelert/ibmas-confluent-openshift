/* Insurance Bublex: the rows of a streaming round as bubbles that travel through the pipeline.
   Every bubble is a real row the round wrote. What happens to it on the way is drawn from facts:
   - clean or defective is decided here with the same four rules as flink-sql/21-violations, on the real fields
     (the Governance column is the generator's answer key and is not read for this);
   - the row with the wrong shape is a real row that the API damaged and checked against the real Avro schema; it is never sent;
   - a station that is not part of this setup is drawn dashed, and the way through it shows what it would do.
   Next to the drawn numbers (calculated here from the rows of the rounds) the view shows what is really there: GET /api/flow/counts
   reads the customers in PostgreSQL and the events in four topics. Those numbers are marked as measured. */
(function () {
  const stage = document.getElementById('flowStage'); if (!stage) return;
  const W = 1400, H = 448, STEP = 560;
  const P = {gen: [92, 195], pg: [300, 100], dbz: [440, 100], d1: [300, 290], g1: [566, 100], g2: [566, 290], k1: [690, 100], k2: [690, 290],
    or: [300, 385], f1: [800, 140], f2: [800, 250], fl: [880, 195], o1: [985, 140], o2: [985, 250], ok: [1085, 80], gold: [1305, 80], bad: [1085, 310]};
  const RULE = {missingmail: ['e-mail missing', 'EmailAddress'], wrongmail: ['e-mail malformed', 'EmailAddress'],
    missingmarital: ['marital status missing', 'MaritalStatus'], outofrangeage: ['age outside 18 to 90', 'DateOfBirth']};
  const all = [], slots = {ok: [], bad: []}, totals = {ok: 0, bad: 0, pg: 0, k1: 0, k2: 0, blocked: 0, gold: 0, rules: {}};
  let inflight = 0;       // bubbles on their way: with many at once they get smaller and lose their letters
  let timers = [], lastShape = null, lastRound = null, fail = {};     // fail: places that refused this round: {pg|k2|or|gen: {label, message, errors}}
  const still = matchMedia('(prefers-reduced-motion: reduce)').matches;
  const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[c]));
  const live = id => { try { return ['ready', 'attention'].includes(probes[id].state); } catch (e) { return false; } };

  /* ---- what is really there ---- */
  const STN = {pg: 'pg', k2: 'direct', k1: 'cdc', ok: 'curated', bad: 'violations', gold: 'gold'};      // place in the picture -> id of /api/flow/counts
  const NOUN = {pg: 'customer', direct: 'event', cdc: 'event', curated: 'event', violations: 'event', gold: 'update'};
  const meas = {by: {}, open: {}, round: {}, at: null, error: ''};
  let seq = 0, mTimer = null;
  const visible = () => !document.hidden && stage.offsetParent !== null;
  /* compact numbers so 1,000 or a million still fit into a box: 999, 1.2K, 34K, 3.4M */
  const short = n => { const a = Math.abs(n); if (a < 1000) return String(n); const u = a < 1e6 ? [1e3, 'K'] : a < 1e9 ? [1e6, 'M'] : [1e9, 'B'], v = n / u[0];
    return (Math.abs(v) < 10 ? v.toFixed(1).replace(/\.0$/, '') : String(Math.round(v))) + u[1]; };
  const sign = n => (n < 0 ? '\u2212' : '+') + short(Math.abs(n));
  function deltaText(id) {
    const v = meas.by[id].value, a = meas.round[id], o = meas.open[id], parts = [];
    if (a != null && v !== a) parts.push(`${sign(v - a)} last round`);
    if (o != null && v !== o) parts.push(`${sign(v - o)} opened`);
    return parts.length ? parts.join(' \u00b7 ') : 'no change yet';
  }
  async function measure() {
    const mine = ++seq;
    try {
      const r = await j('/api/flow/counts');
      if (mine !== seq) return;
      meas.error = ''; meas.at = Date.now();
      (r.stations || []).forEach(s => {
        const before = meas.by[s.id];
        if (s.measured) {
          // a topic that did not exist yet and now does started at nothing
          const fresh = before && !before.measured && s.id !== 'pg';
          if (meas.open[s.id] == null) meas.open[s.id] = fresh ? 0 : s.value;
          if (meas.round[s.id] == null || fresh) meas.round[s.id] = fresh ? 0 : s.value;
        }
        meas.by[s.id] = s;
      });
    } catch (e) { if (mine !== seq) return; meas.error = e.message; }
    draw();
  }
  /* The change "since the last round" counts from what was known when the round was reported. */
  function markRound() { Object.values(meas.by).forEach(s => { if (s.measured) meas.round[s.id] = s.value; }); }
  function refresh() {
    clearTimeout(mTimer);
    if (!visible()) return;
    measure();
    mTimer = setTimeout(() => { if (visible()) measure(); }, 4000);     // Debezium and Flink need a moment
  }

  const avroOn = () => (window.DATAGEN ? window.DATAGEN.kafkaDefaultFormat : 'json') === 'avro' && live('schema_registry');
  function violations(c) {
    const v = [], mail = c.EmailAddress;
    if (mail == null) v.push('missingmail'); else if (!/^[^@ ]+@[^@ ]+\.[^@ ]+$/.test(mail)) v.push('wrongmail');
    if (c.MaritalStatus == null || c.MaritalStatus === '') v.push('missingmarital');
    if (c.DateOfBirth) {
      const d = new Date(c.DateOfBirth), t = new Date(); let age = t.getFullYear() - d.getFullYear();
      if (t.getMonth() < d.getMonth() || (t.getMonth() === d.getMonth() && t.getDate() < d.getDate())) age--;
      if (age < 18 || age > 90) v.push('outofrangeage');
    }
    return v;
  }

  /* ---- the picture behind the bubbles ---- */
  function box(cls, [x, y], w, h, title, sub, on, rx = 16, key, topic) {
    const f = key && fail[key];
    if (f) {                                   // a target that refused: red, the first error in up to three short lines, the whole text on hover and click
      const words = (f.message.length > 80 ? f.message.slice(0, 79) + '\u2026' : f.message).split(/\s+/), lines = [''];
      words.forEach(w2 => { if ((lines[lines.length - 1] + ' ' + w2).trim().length > 26 && lines[lines.length - 1]) lines.push(w2); else lines[lines.length - 1] = (lines[lines.length - 1] + ' ' + w2).trim(); });
      return `<g class="fs ${cls} err" data-fail="${key}" tabindex="0" role="button"><title>${esc(f.label + ': ' + f.message)}</title><rect x="${x - w / 2}" y="${y - h / 2}" width="${w}" height="${h}" rx="${rx}"/>
        <text class="ft" x="${x}" y="${y - h / 2 - 11}">${esc(title)}</text>${lines.slice(0, 4).map((l, i) => `<text class="fsub ferr" x="${x}" y="${y + h / 2 + 19 + i * 14}">${esc(l)}</text>`).join('')}</g>`;
    }
    const tp = topic ? (topic === 'flink' ? ' data-flink="1"' : '') + ` data-topic="${topic}" tabindex="0" role="button"` : '';
    return `<g class="fs ${cls} ${on ? '' : 'ghost'}${topic ? ' clickable' : ''}"${tp}><title>${topic ? 'Click for details' : ''}</title><rect x="${x - w / 2}" y="${y - h / 2}" width="${w}" height="${h}" rx="${rx}"/>
      <text class="ft" x="${x}" y="${y - h / 2 - 11}">${esc(title)}</text><text class="fsub" x="${x}" y="${y + h / 2 + 19}">${esc(on ? sub : 'not in this setup')}</text></g>`;
  }
  /* Under a station: the measured total in a green chip with the change, or the note that the number drawn there is calculated here. */
  function mark(key, hh) {
    const id = STN[key], [x, y] = P[key], m = meas.by[id], y0 = y + hh;
    if (m && m.measured) {
      const txt = `${short(m.value)} ${NOUN[id]}${m.value === 1 ? '' : 's'}`, w = txt.length * 6.6 + 34, tip = id === 'pg' ? 'Counted in the table' : `Counted in topic ${m.topic}: one event per change, not one per customer`;
      return `<g class="meas"><title>${esc(plural(m.value, NOUN[id]) + '. ' + tip + (meas.at ? ', read at ' + new Date(meas.at).toLocaleTimeString() : ''))}</title>
        <rect class="mchip" x="${x - w / 2}" y="${y0 + 30}" width="${w}" height="20" rx="10"/><circle class="mdot" cx="${x - w / 2 + 12}" cy="${y0 + 40}" r="3.2"/>
        <text class="mnum" x="${x + 5}" y="${y0 + 44}">${esc(txt)}</text><text class="mdelta" x="${x}" y="${y0 + 67}">${esc(deltaText(id))}</text></g>`;
    }
    const why = m && m.reason ? m.reason : meas.error ? 'The numbers could not be read: ' + meas.error : 'Reading the numbers';
    return `<g class="meas"><title>${esc(why)}</title><text class="mcalc" x="${x}" y="${y0 + 42}">${m || meas.error ? 'calculated here' : 'reading \u2026'}</text></g>`;
  }
  function draw() {
    const fmtName = window.DATAGEN ? window.DATAGEN.kafkaDefaultFormat : 'json', avro = fmtName === 'avro' && live('schema_registry');
    const on = {pg: live('postgres'), dbz: live('connect'), kafka: live('kafka'), flink: live('flink')};
    stage.querySelector('svg')?.remove();
    stage.insertAdjacentHTML('afterbegin', `<svg viewBox="0 0 ${W} ${H}" aria-hidden="true">
      <defs><pattern id="brick" width="14" height="12" patternUnits="userSpaceOnUse"><rect width="14" height="12" class="wall-bg"/><path d="M0 0H14M0 6H14M0 12H14M7 0V6M0 6V12M14 6V12" class="wall-line"/></pattern></defs>
      <path class="lane" d="M152 195C215 195 205 100 245 100H615M765 100C815 100 790 140 800 140S820 195 822 195"/>
      <path class="lane" d="M152 195C200 195 195 385 248 385"/>
      <path class="lane" d="M152 195C215 195 205 290 300 290H615M765 290C815 290 790 250 800 250S820 195 822 195"/>
      <path class="lane" d="M938 195C965 195 965 140 985 140S990 80 1000 80M938 195C965 195 965 250 985 250S990 310 1000 310M1173 80H1230"/>
      ${box('gen', P.gen, 120, 66, 'Generator', 'this round', true, 16, 'gen')}
      ${box('', P.pg, 104, 54, 'PostgreSQL', 'tables', on.pg, 16, 'pg')}
      ${box('', P.or, 104, 40, 'Oracle', 'optional target', live('oracle'), 14, 'or')}
      ${box('', P.dbz, 100, 54, 'Debezium', 'reads the change log', on.dbz, 16, null, 'cdc')}
      <text class="fsub" x="${P.d1[0]}" y="${P.d1[1] + 30}">direct, without the database</text>
      <g class="wall ${avro ? '' : 'ghost'}"><rect x="551" y="30" width="30" height="46" rx="4"/><rect x="551" y="124" width="30" height="142" rx="4"/><rect x="551" y="314" width="30" height="40" rx="4"/>
        <text class="ft" x="566" y="18">Schema Registry</text><text class="fsub" x="604" y="373" style="text-anchor:end">${avro ? 'checks the shape of every message' : 'the wall for Avro, not used for JSON here'}</text></g>
      ${box('pipe', P.k1, 150, 52, 'Change topics', 'one event per insert and update', on.kafka && on.dbz, 26, null, 'bronze_customers')}
      ${box('pipe', P.k2, 150, 52, 'Direct topics', 'written by the generator', on.kafka, 26, 'k2', 'direct_customers')}
      ${box('machine', P.fl, 116, 104, 'Flink SQL', 'joins the policy, checks four rules', on.flink, 22, null, 'flink')}
      ${box('bin good', P.ok, 176, 112, 'Silver (correct)', 'only rows that pass every rule', true, 20, null, 'silver_customers')}
      ${box('bin gold', P.gold, 150, 112, 'Gold', 'one row per source', true, 20, null, 'gold_kpis')}
      <text class="fsub fgl" x="1201" y="68">aggregate</text>
      ${box('bin wrong', P.bad, 176, 112, 'Violations', 'rows that break a rule', true, 20, null, 'silver_violations')}
 ${fail.pg ? '' : mark('pg', 27)}${mark('k1', 26)}${fail.k2 ? '' : mark('k2', 26)}${mark('ok', 56)}${mark('gold', 56)}${mark('bad', 56)}
      <text class="fc" id="fcPg" x="342" y="${P.pg[1] + 5}"></text><text class="fc" id="fcK1" x="752" y="${P.k1[1] + 5}"></text><text class="fc" id="fcK2" x="752" y="${P.k2[1] + 5}"></text>
      <text class="fc big good" id="fcOk" x="1163" y="48"></text><text class="fc big wrong" id="fcBad" x="1163" y="278"></text><text class="fc big gold" id="fcGold" x="1366" y="48"></text>
      <g class="fl-in ${on.flink ? '' : 'ghost'}" pointer-events="none">
        <text class="fm fm-h" x="${P.fl[0]}" y="${P.fl[1] - 30}">1 join</text><text class="fm fm-s" x="${P.fl[0]}" y="${P.fl[1] - 16}">customer + policy</text>
        <path class="fm-line" d="M${P.fl[0] - 36} ${P.fl[1] - 6}H${P.fl[0] + 36}"/>
        <text class="fm fm-h" x="${P.fl[0]}" y="${P.fl[1] + 12}">2 check</text>
        ${Object.keys(RULE).map((k, i) => `<rect class="fm-dot r-${k}" x="${P.fl[0] - 33 + i * 18}" y="${P.fl[1] + 20}" width="14" height="14" rx="4"><title>${esc(RULE[k][0])}</title></rect>`).join('')}
        <text class="fm fm-s" x="${P.fl[0]}" y="${P.fl[1] + 46}">4 rules</text>
      </g>
    </svg>`);
    const ghosts = [['PostgreSQL', on.pg], ['Debezium', on.dbz], ['Kafka', on.kafka], ['Schema Registry check', avro], ['Flink SQL', on.flink]];
    const there = ghosts.filter(g => g[1]).map(g => g[0]), not = ghosts.filter(g => !g[1]).map(g => g[0]);
    const mnote = meas.error ? `The real numbers could not be read (${esc(meas.error)}).` : meas.at ? `Real numbers read at ${new Date(meas.at).toLocaleTimeString()}.` : 'Reading the real numbers.';
    document.getElementById('flowNote').innerHTML = (there.length ? `<b>Live here:</b> ${there.join(', ')}. ` : '') +
      (not.length ? `<b>Drawn dashed, shown as it would work:</b> ${not.join(', ')}. ` : '') +
      `<b>Measured</b> (green): customers in PostgreSQL and events in the Kafka topics. ${mnote} A topic holds events, not customers: every insert and update is one event, so the totals grow faster than the number of customers. ` +
      '<b>Calculated here:</b> everything else, counted in this page from the rows of the rounds with the four rules of <code>flink-sql/21-violations</code> on the real fields; the two big numbers at the bins are of this kind. ' +
      'In the real statements a customer that breaks a rule is kept out of silver and produces one violation event per broken rule; only correct customers reach silver and gold.';
    counters();
  }
  function counters() {
    const set = (id, v) => { const el = document.getElementById(id); if (el) el.textContent = v ? short(v) : ''; };
    const real = id => meas.by[id] && meas.by[id].measured;       // a measured station shows its real number below the box instead
    set('fcOk', totals.ok); set('fcGold', totals.gold); set('fcBad', totals.bad); set('fcPg', real('pg') ? 0 : totals.pg); set('fcK1', real('cdc') ? 0 : totals.k1); set('fcK2', real('direct') ? 0 : totals.k2);
    const chips = Object.keys(RULE).map(k => `<span class="pill pill-rule r-${k}">${RULE[k][0]} <b>${totals.rules[k] || 0}</b></span>`).join('');
    document.getElementById('flowLegend').innerHTML = `<span class="lg"><i class="bub ok demo"></i>clean row</span><span class="lg"><i class="bub bad demo"></i>row with a defect</span>
      <span class="lg"><i class="bub odd demo"></i>wrong shape, ${avroOn() ? 'stopped at the wall' : 'an Avro wall would stop it'}</span><span class="lg"><i class="mk on"></i>measured</span><span class="lg"><i class="mk"></i>calculated here</span><span class="grow"></span>${chips}
      <button type="button" class="pill pill-rule r-odd" id="flowBlocked" ${totals.blocked ? '' : 'disabled'} title="${totals.blocked ? 'Show what was wrong with the last one' : 'Counts the rows with a wrong shape'}">${avroOn() ? 'stopped at the wall' : 'wrong shape tried'} <b>${totals.blocked}</b></button>`;
  }

  /* ---- bubbles ---- */
  const at = (el, [x, y]) => { el.style.left = x / W * 100 + '%'; el.style.top = y / H * 100 + '%'; };
  const later = (fn, ms) => timers.push(setTimeout(fn, ms));
  function travel(el, pts, done, i = 0) {
    if (still || stage.offsetParent === null) { at(el, pts[pts.length - 1]); return done && done(); }
    if (i >= pts.length) return done && done();
    at(el, pts[i]); later(() => travel(el, pts, done, i + 1), STEP);
  }
  function bubble(cls, text, title, tag, index) {
    const b = document.createElement('button'); b.type = 'button'; b.className = 'bub ' + cls; b.title = title;
    if (index != null) b.dataset.flow = index;
    const crowd = inflight > 14;                       // many at once: small bubbles without letters and tags, the colour tells the story
    b.innerHTML = `<span>${crowd ? '' : esc(text)}</span><i class="sat"></i>${tag && !crowd ? `<em>${esc(tag)}</em>` : ''}`;
    if (crowd) b.classList.add(inflight > 40 ? 'tiny' : 'small');
    inflight++; b._live = true;
    at(b, P.gen); stage.appendChild(b); return b;
  }
  function landed(el) { if (el._live) { el._live = false; inflight = Math.max(0, inflight - 1); } }
  function rest(el, kind) {
    landed(el);
    const list = slots[kind], n = totals[kind]++ % 15, [cx, cy] = P[kind];
    if (list[n]) list[n].remove();
    list[n] = el; el.classList.add('rest'); at(el, [cx - 62 + (n % 5) * 27, cy - 14 + Math.floor(n / 5) * 27]);
  }
  function send(row, lane, feedsFlink, delay, endsInDb) {
    const c = row.customer, v = violations(c), bad = v.length > 0, i = all.push(row) - 1;
    const name = `${c.FirstName || ''} ${c.LastName || ''}`.trim();
    later(() => {
      const el = bubble(bad ? 'bad' : 'ok', (c.FirstName || '?')[0] + (c.LastName || '')[0], name + (bad ? ' · ' + v.map(k => RULE[k][0]).join(', ') : ' · clean') + ' · click for the row',
        bad ? RULE[v[0]][0] : '', i);
      const first = lane === 'pg' ? (endsInDb ? [P.pg] : [P.pg, P.dbz, P.g1, P.k1]) : [P.d1, P.g2, P.k2];
      travel(el, [P.gen, ...first], () => {
        if (!feedsFlink) { totals[lane === 'pg' ? (endsInDb ? 'pg' : 'k1') : 'k2']++; counters(); landed(el); el.classList.add('gone'); return later(() => el.remove(), 500); }
        totals[lane === 'pg' ? 'k1' : 'k2']++;
        travel(el, [lane === 'pg' ? P.f1 : P.f2, P.fl], () => {
          el.classList.add('joined');
          later(() => { v.forEach(k => { totals.rules[k] = (totals.rules[k] || 0) + 1; }); travel(el, [bad ? P.o2 : P.o1], () => { rest(el, bad ? 'bad' : 'ok'); counters(); if (!bad) toGold(); }); }, still ? 0 : 420);
        });
      });
    }, delay);
  }
  /* Gold is aggregated from the curated topic: a compliant row that lands in Curated sends a small gold dot on to the Gold box, which lights up. */
  let goldAt = 0, goldDots = 0;
  function pulseGold() { const g = stage.querySelector('.fs.gold'); if (!g) return; g.classList.add('lit'); clearTimeout(pulseGold.t); pulseGold.t = setTimeout(() => g.classList.remove('lit'), 1800); }
  function toGold() {
    totals.gold++; counters();                         // the number is exact; the picture is calm: one glow that stays on while rows arrive
    pulseGold();
    // like Curated: a small gold bubble rests in the box, the newest replaces the oldest of the 15 places
    const n = (totals.gold - 1) % 15, list = slots.gold || (slots.gold = []), [cx, cy] = P.gold;
    const rb = bubble('gold', '', 'A gold update', '', null); landed(rb); rb.classList.add('small', 'rest');
    if (list[n]) list[n].remove();
    list[n] = rb; at(rb, [cx - 54 + (n % 5) * 27, cy - 14 + Math.floor(n / 5) * 27]);
    const now = Date.now();
    if (now - goldAt < 700 || goldDots >= 2) return;   // at most a dot every 0.7 s, two at a time, never one per row
    goldAt = now; goldDots++;
    const el = bubble('gold', '', 'The aggregate job updates the gold row of this source system', '', null); at(el, P.ok);
    later(() => travel(el, [P.gold], () => { landed(el); el.classList.add('gone'); goldDots--; later(() => el.remove(), 500); }), 30);
  }
  function sendOdd(test, lane, delay) {
    later(() => {
      const el = bubble('odd', '?', 'A row with the wrong shape · click for the reason', 'wrong shape');
      el.onclick = () => openShape(test);
      const gate = lane === 'pg' ? P.g1 : P.g2;
      travel(el, [P.gen, ...(lane === 'pg' ? [P.pg, P.dbz] : [P.d1]), [gate[0] - 30, gate[1]]], () => {
        el.classList.add('burst'); totals.blocked++; lastShape = test;
        later(() => { el.remove(); counters(); }, still ? 0 : 650);
      });
    }, delay);
  }
  function openShape(t) {
    if (!t || typeof openDlg !== 'function') return;
    const bad = Object.fromEntries(t.problems.filter(p => p.field in t.record).map(p => [p.field, 'missingmail']));
    openDlg({title: t.format === 'avro' && t.registry ? 'Stopped at the wall' : 'What the wall would stop', sub: `Checked against the Avro schema ${t.schema}. ${t.real ? 'Refused, not in the topic.' : 'Nothing was sent.'}`, size: 'xl',
      body: `<div class="rec-note r-missingmail"><b>${t.rejected ? 'Rejected by the schema.' : 'Accepted by the schema.'}</b> ${t.problems.map(p => esc(p.text)).join('. ')}.</div>
        <p class="hint">${t.real ? 'This row was really sent to Kafka: its income was changed to text on purpose (about 0.5 % of the rows), and the Avro serializer refused it against the schema in Schema Registry. It is not in the topic.' : 'This is a real row of the round, damaged on purpose in two places and checked with the schema the producer registers.'} A Schema Registry guards the <i>shape</i> of a message: which fields exist and of which type.
        It does not judge the content. A customer without an e-mail address has a valid shape (the field may be null), passes the wall, and is found later by the governance rules in Flink.
        ${t.format === 'avro' && t.registry ? '' : ' This setup sends JSON to Kafka, where nothing checks the shape: with JSON such a row would arrive in the topic and fail later in a consumer.'}</p>
        <div class="group-title">The damaged row</div>` + recCells(t.record, bad)});
  }

  /* ---- a target that refused the rows: the bubbles travel to it and explode there ---- */
  const KEY = {postgres: ['pg', 'PostgreSQL'], kafka: ['k2', 'Kafka'], oracle: ['or', 'Oracle']};
  const keyOf = sink => KEY[String(sink).replace(/-.*/, '')] || ['gen', String(sink)];
  const clip = (t, n) => { t = String(t || '').replace(/\s+/g, ' ').trim(); return t.length > n ? t.slice(0, n - 1) + '\u2026' : t; };
  function problemsOf(r, sinks, httpError) {
    if (!r) return [{key: 'gen', label: 'The request', message: clip(httpError || 'The request failed.', 300), errors: []}];
    const by = {}, out = [];
    (r.results || []).filter(x => !x.ok).forEach(x => {
      const [key, label] = keyOf(x.sink); let p = by[key];
      if (!p) { p = by[key] = {key, label, message: clip(x.message || 'failed', 300), errors: []}; out.push(p); }
      (x.errors || []).forEach(e => { e = clip(e, 200); if (e && !p.message.includes(e) && !p.errors.includes(e)) p.errors.push(e); });
    });
    sinks.forEach(sn => { const [key, label] = keyOf(sn); if (!by[key] && !(r.results || []).some(x => x.sink === sn)) out.push(by[key] = {key, label, message: 'No answer for this target.', errors: []}); });
    if (!r.ok && !out.length) out.push({key: 'gen', label: 'The round', message: 'The round failed.', errors: []});
    out.forEach(p => { p.errors = p.errors.slice(0, 3); });
    return out;
  }
  function boom(row, p, delay, real) {
    later(() => {
      const c = row ? row.customer : {}, el = bubble('bad boom', row ? (c.FirstName || '?')[0] + (c.LastName || '')[0] : '!', p.label + ' refused this row: ' + p.message, '', null);
      const way = {pg: [P.gen, P.pg], k2: [P.gen, P.d1, P.g2, [P.k2[0] - 90, P.k2[1]]], or: [P.gen, P.or], gen: [P.gen]}[p.key];
      travel(el, way, () => {
        el.classList.add('burst'); if (!fail[p.key]) { fail[p.key] = p; draw(); }
        later(() => el.remove(), still ? 0 : 650);
      });
    }, delay);
  }
  function showErrors(problems) {
    const box = document.getElementById('flowErrors'); if (!box) return;
    box.innerHTML = `<b>Errors in this round</b><ul>` + problems.map(p => `<li><b>${esc(p.label)}</b> ${esc(p.message)}${p.errors.map(e => `<span class="fe-more">${esc(e)}</span>`).join('')}</li>`).join('') + '</ul>';
    box.hidden = false; box._problems = problems;
  }
  function hideErrors() { const box = document.getElementById('flowErrors'); if (box) { box.hidden = true; box.innerHTML = ''; } }
  function openFail(key) {
    const p = fail[key]; if (!p || typeof openDlg !== 'function') return;
    openDlg({title: p.label + ' refused the rows', sub: 'The first answer of the target, and what else it reported.', size: '',
      body: `<div class="rec-note r-missingmail"><b>${esc(p.message)}</b></div>` + (p.errors.length ? '<ul>' + p.errors.map(e => `<li>${esc(e)}</li>`).join('') + '</ul>' : '')});
  }

  /* ---- click a topic: its newest records as a table ---- */
  const MONEYC = /premium|coverage|deductible|income|amount/i, BOOLC = /^(is_|has_|customer_clean)/;
  function cellText(c, v) {
    if (v == null) return '<span class="muted">\u2013</span>';
    if (typeof v === 'boolean' || (BOOLC.test(c) && (v === 'true' || v === 'false'))) return String(v) === 'true' ? 'yes' : 'no';
    if (/_at$|_ms$|^ts/.test(c) && typeof v === 'number' && v > 1e11) return esc(new Date(v).toLocaleString([], {hour12: false}));
    if (typeof v === 'number' && MONEYC.test(c)) return v.toLocaleString('en-US', {minimumFractionDigits: 2, maximumFractionDigits: 2});
    if (typeof v === 'number') return v.toLocaleString('en-US', {maximumFractionDigits: 3});
    if (typeof v === 'string' && /^\d{4}-\d\d-\d\d/.test(v) && /date|_at$/i.test(c)) return esc(v.slice(0, 10));
    return esc(typeof v === 'object' ? JSON.stringify(v) : v);
  }
  let topicTimer = null, topicOpen = null, topicSeen = new Set();
  async function loadTopic(key, keepOpen) {
    const body = document.getElementById('dlgBody'); if (!body) return;
    try {
      const d = await j(`/api/analytics/topic/${encodeURIComponent(key)}?limit=25`);
      if (topicOpen !== key) return;
      if (!d.available) { body.innerHTML = `<div class="note note-bad">${esc(d.reason || 'The topic cannot be read.')}</div>`; return; }
      const cols = d.columns || [], first = !topicSeen.size;
      const rows = (d.rows || []).map(r => {
        const fresh = !first && !topicSeen.has(r.id); topicSeen.add(r.id);
        return `<tr class="${fresh ? 'new' : ''}">${cols.map(c => `<td${typeof r.row[c] === 'number' ? ' class="num"' : ''}>${cellText(c, r.row[c])}</td>`).join('')}</tr>`;
      }).join('');
      body.innerHTML = `<p class="hint">Topic <code>${esc(d.topic)}</code>. The newest ${(d.rows || []).length} records, newest first${keepOpen ? '; the table updates every 3 seconds while this window is open' : ''}.
        Delete markers are left out. Read by the pod ${esc(d.pod || '')}.</p>` +
        ((d.rows || []).length ? `<div class="tablewrap"><table class="data topic-table"><thead><tr>${cols.map(c => `<th>${esc(c)}</th>`).join('')}</tr></thead><tbody>${rows}</tbody></table></div>`
          : `<div class="empty">${esc(d.reason || 'This topic holds no records yet.')}</div>`);
    } catch (e) { if (topicOpen === key) body.innerHTML = `<div class="note note-bad">${esc(e.message)}</div>`; }
  }
  function openTopic(key) {
    const title = {bronze_customers: 'Change topic: customers', direct_customers: 'Direct topic: customers', silver_customers: 'Silver, correct customers',
      gold_kpis: 'Gold: customer KPIs', gold_segments: 'Gold: income by segment', gold_minute: 'Gold: customers per minute', silver_violations: 'Failed: violations'}[key] || key;
    topicOpen = key; topicSeen = new Set(); clearInterval(topicTimer);
    openDlg({title, sub: 'The data in the topic, as a table', size: 'xl', body: '<div class="empty">Reading the topic \u2026</div>'});
    loadTopic(key, true);
    topicTimer = setInterval(() => { if ($('dlg').hidden) { clearInterval(topicTimer); topicOpen = null; } else loadTopic(key, true); }, 3000);
  }

  /* ---- click Flink SQL: what each statement does, per output topic ---- */
  const FLINK = [
    {topic: 'insurance.silver.customers', title: 'Silver: correct customers', rules: ['missingmail', 'wrongmail', 'missingmarital', 'outofrangeage'],
     logic: 'One statement per source (PostgreSQL change stream, direct topic). It reads the raw customer, drops name and e-mail (only <code>email_domain</code> and <code>age</code> stay) and checks the four rules itself. <b>Only rows that pass all four rules are written</b>; a row with a broken rule never reaches silver (it goes to the violations topic). An update replaces the row with the same key.',
     sql: `INSERT INTO \`insurance.silver.customers\`
SELECT '<source>', cust_id,
       SUBSTRING(email FROM POSITION('@' IN email) + 1) AS email_domain,
       marital AS marital_status, dob AS date_of_birth, age, income AS annual_income,
       change_type, ts AS changed_at
FROM (SELECT *, CONCAT_WS(',',
        CASE WHEN email IS NULL THEN 'missingmail'
             WHEN NOT REGEXP(email, '^[^@ ]+@[^@ ]+\\.[^@ ]+$') THEN 'wrongmail' END,
        CASE WHEN marital IS NULL THEN 'missingmarital' END,
        CASE WHEN age NOT BETWEEN 18 AND 90 THEN 'outofrangeage' END) AS gov_calc
      FROM (SELECT *, TIMESTAMPDIFF(YEAR, dob, CURRENT_DATE) AS age FROM events))
WHERE gov_calc = ''`},
    {topic: 'insurance.silver.violations', title: 'Failed: violations', rules: ['missingmail', 'wrongmail', 'missingmarital', 'outofrangeage'],
     logic: 'Reads the same change events and writes <b>one row per broken rule</b>, so a customer with two problems gives two rows. Append only: it is the audit trail of what was wrong and when.',
     sql: `INSERT INTO \`insurance.silver.violations\`
SELECT 'customer', '<source>', cust_id, rule, detail, ts FROM (
  SELECT cust_id, ts, 'missingmail' AS rule, 'e-mail is missing' AS detail
    FROM changes WHERE email IS NULL
  UNION ALL
  SELECT cust_id, ts, 'wrongmail', 'e-mail without valid domain' FROM changes
    WHERE email IS NOT NULL AND NOT REGEXP(email, '^[^@ ]+@[^@ ]+\\.[^@ ]+$')
  UNION ALL
  SELECT cust_id, ts, 'missingmarital', 'marital status is missing' FROM changes
    WHERE marital IS NULL
  UNION ALL
  SELECT cust_id, ts, 'outofrangeage', CONCAT('age ', ..., ' outside 18..90') FROM changes
    WHERE TIMESTAMPDIFF(YEAR, dob, CURRENT_DATE) NOT BETWEEN 18 AND 90)`},
    {topic: 'insurance.silver.policies_enriched', title: 'Policies with their customer (the join)', rules: [],
     logic: 'Turns the Debezium events (before / after / op) into a changelog with <code>FROM_CHANGELOG</code>, converts the day numbers to dates, then <b>left joins</b> the silver customer. A policy stays in either way; <code>customer_clean</code> says whether its customer is in silver (true) or was rejected or not seen yet (false).',
     sql: `INSERT INTO \`insurance.silver.policies_enriched\`
WITH policies AS (
  SELECT * FROM FROM_CHANGELOG(input => TABLE changes, op => DESCRIPTOR(event_kind)))
SELECT p.contract_id, p.cust_id, p.policy_type, p.policy_status,
       p.premium_amount, p.coverage_amount, p.claim_count,
       p.policy_start_date, p.policy_end_date,
       c.age AS customer_age, c.cust_id IS NOT NULL AS customer_clean,
       p.change_type, p.ts AS changed_at
FROM policies AS p
LEFT JOIN (SELECT * FROM \`insurance.silver.customers\`
           WHERE source_system = 'postgres') AS c
       ON p.cust_id = c.cust_id`},
    {topic: 'insurance.gold.customer_kpis', title: 'Gold: customer KPIs', rules: [],
     logic: 'A running <code>GROUP BY source_system</code> over <b>silver</b>, so it only counts what silver kept. Every new clean customer moves the numbers and the topic gets an updated row (upsert, key = source). Rejected rows are not counted here; they live in the Failed topic.',
     sql: `INSERT INTO \`insurance.gold.customer_kpis\`
SELECT source_system,
       COUNT(*)                       AS customers,
       AVG(CAST(age AS DOUBLE))       AS avg_age,
       AVG(annual_income)             AS avg_income,
       SUM(annual_income)             AS total_income,
       UNIX_TIMESTAMP() * 1000        AS updated_at
FROM \`insurance.silver.customers\`
GROUP BY source_system`},
    {topic: 'insurance.gold.income_by_segment', title: 'Gold: income by segment', rules: [],
     logic: 'Two groupings of silver in one topic: by marital status and by age group (18-29, 30-39, ... 70+). <code>segment_type</code> tells which one a row is. Upsert, key = segment_type + segment.',
     sql: `INSERT INTO \`insurance.gold.income_by_segment\`
SELECT segment_type, segment, COUNT(*) AS customers, AVG(annual_income) AS avg_income
FROM (
  SELECT 'marital_status' AS segment_type, marital_status AS segment, annual_income
    FROM \`insurance.silver.customers\`
  UNION ALL
  SELECT 'age_group', CASE WHEN age < 30 THEN '18-29' WHEN age < 40 THEN '30-39'
           WHEN age < 50 THEN '40-49' WHEN age < 60 THEN '50-59'
           WHEN age < 70 THEN '60-69' ELSE '70+' END, annual_income
    FROM \`insurance.silver.customers\`)
GROUP BY segment_type, segment`},
    {topic: 'insurance.gold.customers_per_minute', title: 'Gold: customers per minute', rules: [],
     logic: 'Groups silver by source and by the minute in which the customer changed, so you can draw a curve of new clean customers. Upsert, key = source + window start (epoch milliseconds).',
     sql: `INSERT INTO \`insurance.gold.customers_per_minute\`
SELECT CAST(FLOOR(changed_at / 60000) AS BIGINT) * 60000 AS window_start,
       source_system,
       COUNT(*)                 AS new_customers,
       AVG(CAST(age AS DOUBLE)) AS avg_age,
       AVG(annual_income)       AS avg_income,
       SUM(annual_income)       AS total_income
FROM \`insurance.silver.customers\`
GROUP BY source_system, CAST(FLOOR(changed_at / 60000) AS BIGINT) * 60000`},
  ];
  const RULETXT = {missingmail: 'E-mail is missing', wrongmail: 'E-mail has no valid domain (needs name@domain.tld)', missingmarital: 'Marital status is missing', outofrangeage: 'Age outside 18 to 90'};
  function openFlink() {
    if (typeof openDlg !== 'function') return;
    const rules = '<div class="flink-rules">' + Object.keys(RULETXT).map(k => `<span class="pill pill-rule r-${k}">${esc(RULETXT[k])}</span>`).join('') + '</div>';
    const body = `<p class="flink-lead">Flink SQL reads the raw topics and writes six result topics. The <b>four checks</b> (one colour each) run in the customer and violation statements. A row that passes all four goes to <b>silver</b>; a row that breaks one goes to <b>violations</b> only. <b>Gold only counts what silver kept</b>: it is computed from silver, never from the rejected rows.</p>${rules}` +
      FLINK.map(f => `<section class="flink-st"><h4>${esc(f.title)} <code>${esc(f.topic)}</code></h4><p>${f.logic}</p><details><summary>Show the SQL</summary><pre class="code">${esc(f.sql)}</pre></details></section>`).join('');
    openDlg({title: 'Flink SQL: what happens to a row', sub: 'The statements per output topic, in words and in SQL', size: 'xl', body});
  }
    /* ---- click Debezium: the PostgreSQL objects that change data capture needs (publication, replication slot), as tables ---- */
  const bytes = n => n == null ? 'unknown' : n < 1024 ? n + ' B' : n < 1048576 ? (n / 1024).toFixed(1) + ' KB' : (n / 1048576).toFixed(1) + ' MB';
  async function openCdc() {
    if (typeof openDlg !== 'function') return;
    openDlg({title: 'Debezium: what PostgreSQL keeps for change data capture', sub: 'Internal objects, not business data', size: 'xl', body: '<div class="empty">Reading PostgreSQL \u2026</div>'});
    let d; try { d = await (await fetch('/api/cdc')).json(); } catch (e) { d = {error: e.message}; }
    const tbl = (cols, rows) => rows.length ? `<div class="tablewrap"><table class="data"><thead><tr>${cols.map(c => `<th>${esc(c[0])}</th>`).join('')}</tr></thead><tbody>${rows.map(r => `<tr>${cols.map(c => `<td>${esc(String(c[1](r)))}</td>`).join('')}</tr>`).join('')}</tbody></table></div>` : '<div class="empty">Nothing here yet.</div>';
    const explain = `<p class="hint">Debezium does not poll the tables. It reads PostgreSQL's write-ahead log (WAL) through <b>logical decoding</b>, and PostgreSQL keeps two small objects for it. They are
      <b>internal replication details, not tables with customers</b>: you cannot browse customers in them, only see what is set up.</p>
      <ul class="hint"><li><b>Publication</b> <code>${esc(d.publication_name || 'dbz_insurance')}</code>: the list of tables whose changes PostgreSQL announces (customers and policies). It is created by the app (<code>init-db</code>).</li>
      <li><b>Replication slot</b> <code>${esc(d.slot_name || 'debezium_insurance')}</code>: PostgreSQL's bookmark of how far Debezium has read. It is created by the connector when it starts. While the slot exists, PostgreSQL keeps all WAL after the bookmark, so no change is lost when Connect restarts.</li></ul>
      <div class="note note-bad"><b>Watch the slot.</b> A slot nobody reads keeps WAL until the disk is full. If the connector is deleted for good, drop its slot (<code>SELECT pg_drop_replication_slot('${esc(d.slot_name || 'debezium_insurance')}')</code>).</div>`;
    if (d.error || d.enabled === false) { $('dlgBody').innerHTML = explain + `<div class="note note-bad">${esc(d.error || 'PostgreSQL is not part of this setup.')}</div>`; return; }
    $('dlgBody').innerHTML = explain + `<div class="group-title">Publications (wal_level: ${esc(d.wal_level || '?')})</div>` +
      tbl([['Publication', r => r.name], ['All tables', r => r.all_tables], ['Inserts', r => r.inserts], ['Updates', r => r.updates], ['Deletes', r => r.deletes]], d.publications || []) +
      '<div class="group-title">Tables in the publications</div>' + tbl([['Publication', r => r.publication], ['Schema', r => r.schema], ['Table', r => r.table]], d.publication_tables || []) +
      '<div class="group-title">Replication slots</div>' + (d.slots_error ? `<div class="note">${esc(d.slots_error)}</div>` : '') +
      tbl([['Slot', r => r.slot], ['Plugin', r => r.plugin], ['Type', r => r.type], ['Database', r => r.database], ['Active (Debezium connected)', r => r.active ? 'yes' : 'no'], ['WAL held back', r => bytes(r.wal_held_back_bytes)]], d.slots || []) +
      '<p class="hint">Slots are per PostgreSQL server, so the retail slot <code>debezium_retail</code> is listed too. An insurance slot appears as soon as the connector has started.</p>';
  }
  stage.addEventListener('click', e => { const t = e.target.closest('[data-topic]'); if (t) (t.dataset.topic === 'flink' ? openFlink() : t.dataset.topic === 'cdc' ? openCdc() : openTopic(t.dataset.topic)); });
  stage.addEventListener('keydown', e => { const t = e.target.closest && e.target.closest('[data-topic]'); if (t && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); t.dataset.topic === 'flink' ? openFlink() : t.dataset.topic === 'cdc' ? openCdc() : openTopic(t.dataset.topic); } });

  const Flow = window.Flow = {
    /* r: the answer of POST /api/stream/run with `sample`; sinks: the targets of the round */
    push(r, sinks, httpError) {
      lastRound = {r, sinks, httpError}; fail = {}; hideErrors(); draw();
      const note = document.getElementById('flowRound'), rows = (r && r.sample) || [];
      const problems = problemsOf(r, sinks, httpError);       // one per target that refused: {key, label, message, errors}
      const bad = new Set(problems.map(p => p.key)), results = (r && r.results) || [];
      const done = sinks.filter(sn => results.some(x => x.sink === sn && x.ok)), lanes = [done.includes('postgres') && 'pg', done.includes('kafka') && 'direct'].filter(Boolean);
      let end = 0;
      if (lanes.length && rows.length) {
        note.textContent = `Round at ${new Date().toLocaleTimeString()}: ${rows.length} of ${r.sample_of} new rows shown.` + (problems.length ? ' ' + problems.map(p => p.label).join(', ') + ' refused theirs.' : '');
        // One lane feeds Flink: the change stream when Debezium is there, otherwise the direct topics. Without Debezium the rows of the
        // database lane end in the tables, unless that lane is the only one (then the way on is shown as it would work).
        const cdc = live('connect'), feeder = lanes.includes('pg') && (cdc || lanes.length === 1) ? 'pg' : 'direct';
        rows.forEach((row, n) => lanes.forEach(l => send(row, l, l === feeder, n * 240, l === 'pg' && !cdc && l !== feeder)));
        if (r.shape_test) sendOdd(r.shape_test, lanes.includes('direct') ? 'direct' : 'pg', rows.length * 240 + 200);
        end = rows.length * 240 + 4 * STEP;
      } else if (!problems.length) {
        note.textContent = r && r.ok ? (done.includes('oracle') || sinks.includes('oracle') ? 'Oracle is not part of this picture.' : 'This round wrote no new rows.') : 'This round wrote no new rows.';
      }
      if (problems.length) {
        note.textContent = note.textContent && lanes.length ? note.textContent : `Round at ${new Date().toLocaleTimeString()}: ${problems.map(p => p.label).join(', ')} refused the rows.`;
        const show = rows.length ? rows.slice(0, 8) : [null];
        problems.forEach(p => show.forEach((row, n) => boom(row, p, n * 240 + 150, !!row)));
        end = Math.max(end, show.length * 240 + 3 * STEP);
        later(() => showErrors(problems), still ? 0 : end);
      }
    },
    open(i) { const row = all[i]; if (row && typeof showRecord === 'function') showRecord(row.customer, row.policy, 'row of a streaming round'); },
    replay() { if (lastRound) Flow.push(lastRound.r, lastRound.sinks, lastRound.httpError); },
    fail(message, sinks) { Flow.push(null, sinks || [], message); },
    redraw: draw,
    /* Read the real numbers again; `markRound` makes the change "since the last round" start from what is known now. */
    measure(markRound_) { if (markRound_) markRound(); refresh(); },
  };
  stage.addEventListener('click', e => { const f = e.target.closest('[data-fail]'); if (f) openFail(f.dataset.fail); });
  stage.addEventListener('keydown', e => { const f = e.target.closest && e.target.closest('[data-fail]'); if (f && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); openFail(f.dataset.fail); } });
  stage.addEventListener('click', e => { const b = e.target.closest('[data-flow]'); if (b) Flow.open(+b.dataset.flow); });
  document.addEventListener('click', e => { if (e.target.closest('#flowBlocked')) openShape(lastShape); if (e.target.closest('#flowReplay')) Flow.replay(); });
  document.addEventListener('bublex:route', e => { if (e.detail.view === 'stream') measure(); });
  document.addEventListener('bublex:round', () => { if (visible()) { markRound(); refresh(); } });
  draw();
  if (visible()) measure();                      // app.js reported the first route before this file was loaded
})();
