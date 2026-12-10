/* Insurance Bublex: Streaming Analytics. Plain SVG and CSS, no library. Reads GET /api/analytics/overview and /api/analytics/topic/{key}.
   Uses helpers of app.js: $, esc, fmt, j, clock. The curve is also kept in this browser (localStorage), so a reload keeps it. */
(function () {
  'use strict';
  const NS = 'http://www.w3.org/2000/svg', STORE = 'bublex.analytics.v1', EVERY = 4000, SEEN_MAX = 400;
  const COLORS = {bronze_customers: '#d98a5f', bronze_policies: '#eea58d', direct_customers: '#4a82d4', direct_policies: '#92bbec',
    silver_customers: '#5b53f0', silver_policies: '#b6a6f2', silver_violations: '#c0392b', gold_quality: '#d9a21b'};
  const ML = 46, MR = 8, H = 230;
  let minutes = 15, timer = null, busy = false, data = null, seen = {}, tableKey = null, hover = null;

  const el = (tag, attrs = {}, parent) => { const n = document.createElementNS(NS, tag); for (const k in attrs) n.setAttribute(k, attrs[k]); if (parent) parent.appendChild(n); return n; };
  const nice = max => { if (max <= 0) return 1; const p = Math.pow(10, Math.floor(Math.log10(max))), f = max / p; return (f <= 1 ? 1 : f <= 2 ? 2 : f <= 5 ? 5 : 10) * p; };
  const rate = v => v == null ? 'no data' : v >= 100 ? fmt(Math.round(v)) + '/s' : (Math.round(v * 10) / 10) + '/s';
  const hhmm = (t, sec) => new Date(t * 1000).toLocaleTimeString([], {hour: '2-digit', minute: '2-digit', ...(sec ? {second: '2-digit'} : {})});

  /* ---- the browser copy of the curve ---- */
  function load() {
    try { const s = JSON.parse(localStorage.getItem(STORE) || 'null'); if (s && s.v === 1 && s.byMin && typeof s.byMin === 'object') return s; } catch { /* ignore */ }
    return {v: 1, byMin: {}};
  }
  function keep(min, d) {
    try { const s = load(); s.byMin[min] = {step: d.step, points: d.points}; localStorage.setItem(STORE, JSON.stringify(s)); } catch { /* full or blocked */ }
  }
  /* Points of the server win; points only the browser has (the pod restarted meanwhile) fill the gaps. */
  function merge(cached, d) {
    if (!cached || cached.step !== d.step || !Array.isArray(cached.points)) return d.points;
    const map = new Map(); const from = d.now - d.minutes * 60;
    cached.points.forEach(p => { if (p && typeof p.t === 'number' && p.t >= from && p.rates && typeof p.rates === 'object') map.set(p.t, p); });
    d.points.forEach(p => { if (p.rates || !map.has(p.t)) map.set(p.t, p); });
    return [...map.values()].sort((a, b) => a.t - b.t);
  }

  /* ---- small pieces ---- */
  function arrow(d) {
    if (!d || d.dir == null) return '';
    if (d.dir === 'flat') return '<span class="an-d">no change</span>';
    const up = d.dir === 'up';
    return `<span class="an-d ${d.dir}" title="was ${fmt(d.prev)}">${up ? '▲' : '▼'} ${up ? '+' : '−'}${fmt(Math.abs(d.delta))}</span>`;
  }
  const changed = d => d && d.dir && d.dir !== 'flat';

  function note(html, cls) { $('anNote').innerHTML = html ? `<div class="note ${cls || 'note-warn'}" style="margin-bottom:14px">${html}</div>` : ''; }

  /* ---- KPI cards ---- */
  function kpis(d) {
    const k = d.kpis, items = [['k1', 'Customers merged', k.merged, 'silver.customers'], ['k-bad', 'Violations', k.violations, 'silver.violations'],
      ['k2', 'Policies enriched', k.enriched, 'silver.policies_enriched'], ['k3', 'Gold total', k.gold_total, 'customers in gold']];
    const old = [...$('anKpis').children].map(n => n.dataset.v);
    $('anKpis').innerHTML = items.map(([c, label, v, sub], i) => `<div class="kpi ${c}${changed(v) && old[i] !== String(v.value) ? ' an-flash' : ''}" data-v="${esc(v.value)}"><b class="num">${v.value == null ? '–' : fmt(v.value)}</b><span>${esc(label)}</span>${arrow(v) || '<span class="an-d"></span>'}<span class="muted small" style="display:block">${esc(sub)}</span></div>`).join('');
  }

  /* ---- the rate chart ---- */
  function rateChart(d) {
    const box = $('anRate'); box.innerHTML = '';
    const pts = d.points, keys = Object.keys(d.topics).filter(k => d.topics[k].exists);
    const W = Math.max(320, box.clientWidth || 800), pw = W - ML - MR, ph = H - 12 - 24, n = pts.length;
    const anyVal = pts.some(p => p.rates && keys.some(k => p.rates[k] != null));
    if (!anyVal) { box.innerHTML = '<div class="an-msg">Not enough samples yet. The first rates show after two samples, a few seconds.</div>'; return; }
    let max = 0; pts.forEach(p => keys.forEach(k => { if (p.rates && p.rates[k] > max) max = p.rates[k]; }));
    const top = nice(max * 1.05), x = i => ML + (n < 2 ? pw / 2 : pw * i / (n - 1)), y = v => 12 + ph - ph * v / top;
    const svg = el('svg', {width: W, height: H, viewBox: `0 0 ${W} ${H}`, role: 'img', 'aria-label': 'Events per second per topic'});
    [0, top / 2, top].forEach(t => {
      el('line', {class: t === 0 ? 'base' : 'grid', x1: ML, x2: W - MR, y1: y(t), y2: y(t)}, svg);
      el('text', {x: ML - 8, y: y(t) + 4, 'text-anchor': 'end'}, svg).textContent = t === 0 ? '0' : (Math.round(t * 10) / 10);
    });
    const ticks = Math.min(6, n);
    for (let c = 0; c < ticks; c++) {
      const i = Math.round((n - 1) * c / Math.max(ticks - 1, 1)), t = el('text', {x: Math.min(Math.max(x(i), ML + 14), W - MR - 14), y: H - 4, 'text-anchor': 'middle'}, svg);
      t.textContent = hhmm(pts[i].t, d.step < 60);
    }
    keys.forEach(k => {
      let path = '', run = 0;
      pts.forEach((p, i) => { const v = p.rates && p.rates[k]; if (v == null) { run = 0; return; } path += (run++ ? 'L' : 'M') + x(i).toFixed(1) + ',' + y(v).toFixed(1); });
      if (path) el('path', {class: 'ln', d: path, stroke: COLORS[k]}, svg);
    });
    const hv = el('g', {}, svg);
    box.appendChild(svg);
    const tip = $('chxTip');
    svg.addEventListener('mousemove', e => {
      const r = svg.getBoundingClientRect(), i = Math.max(0, Math.min(n - 1, Math.round((e.clientX - r.left - ML) / (pw || 1) * (n - 1))));
      hv.innerHTML = ''; el('line', {class: 'hv', x1: x(i), x2: x(i), y1: 12, y2: 12 + ph}, hv);
      const p = pts[i];
      tip.innerHTML = `<h4>${esc(hhmm(p.t, true))}</h4>` + keys.map(k => `<div class="tr"><i class="chx-sw" style="--rc:${COLORS[k]}"></i>${esc(d.topics[k].label)}<b>${p.rates && p.rates[k] != null ? esc(rate(p.rates[k])) : '–'}</b></div>`).join('');
      tip.hidden = false; tip.style.left = Math.min(e.clientX + 14, innerWidth - 300) + 'px'; tip.style.top = (e.clientY + 14) + 'px';
    });
    svg.addEventListener('mouseleave', () => { hv.innerHTML = ''; tip.hidden = true; });
  }

  function legend(d) {
    $('anLegend').innerHTML = Object.entries(d.topics).map(([k, t]) => `<div class="an-key${t.exists ? '' : ' off'}" style="--c:${COLORS[k]}"><i></i><b title="${esc(t.label)}">${esc(t.label)}</b><em>${t.exists ? esc(rate(t.rate)) : 'no topic'}</em><small title="${esc(t.topic)}, ${esc(t.writer)}">${esc(t.topic)}${t.end != null ? ' · ' + fmt(t.end) + ' written' : ''}</small></div>`).join('');
    $('anRateSub').textContent = `New records per second per topic. Sampled every ${d.interval} s in pod ${d.pod}, kept in its memory since ${hhmm(d.sampled_since, true)}.`;
  }

  /* ---- silver and gold ---- */
  function gold(d) {
    const g = d.gold, box = $('anGold');
    if (!g.available || !g.sources.length) { box.innerHTML = `<div class="an-msg">${esc(g.reason || 'No data.')}</div>`; $('anGoldSub').textContent = ''; return; }
    const max = Math.max(...g.sources.map(s => s.customers), 1);
    $('anGoldSub').textContent = g.topic;
    box.innerHTML = '<div class="an-bars">' + g.sources.map(s => `<div class="an-row"><div class="an-top"><b>${esc(s.source_system)}</b><span class="num">${fmt(s.customers)} customers${arrow(s.customers_d)} · ${fmt(s.defective)} defective${arrow(s.defective_d)}</span></div>
      <div class="an-track" title="customers"><div class="an-bar c${changed(s.customers_d) ? ' an-flash' : ''}" style="width:${(100 * s.customers / max).toFixed(1)}%"></div></div>
      <div class="an-track" title="defective"><div class="an-bar d${changed(s.defective_d) ? ' an-flash' : ''}" style="width:${(100 * s.defective / max).toFixed(1)}%"></div></div></div>`).join('') +
      '</div><div class="chx-ptitle"><span class="chx-key"><i class="chx-sw" style="--rc:#92bbec"></i>Customers</span><span class="chx-key"><i class="chx-sw" style="--rc:#eea58d"></i>Defective (not compliant)</span></div>';
  }
  function violations(d) {
    const v = d.violations, box = $('anVio');
    if (!v.available) { box.innerHTML = `<div class="an-msg">${esc(v.reason)}</div>`; $('anVioSub').textContent = ''; return; }
    const total = v.rules.reduce((a, r) => a + r.count, 0);
    $('anVioSub').textContent = `newest ${fmt(v.sample)} records of ${v.topic}`;
    if (!total) { box.innerHTML = `<div class="an-msg">${esc(v.reason || 'No violations in the newest records.')}</div>`; return; }
    box.innerHTML = '<div class="an-stack">' + v.rules.map(r => `<span class="r-${esc(r.rule)}" style="flex-grow:${r.count}" title="${esc(r.label)}: ${fmt(r.count)}"></span>`).join('') + '</div>' +
      '<div class="an-rules">' + v.rules.map(r => `<div class="r-${esc(r.rule)}"><i class="chx-sw"></i>${esc(r.label)}<b>${fmt(r.count)}${arrow(r.d)}</b></div>`).join('') + '</div>';
  }

  /* ---- the table of newest records ---- */
  const cell = v => v == null ? '<span class="muted">null</span>' : esc(typeof v === 'object' ? JSON.stringify(v) : v);
  function table(t) {
    const box = $('anTable');
    if (!t.available || !t.rows.length) { box.innerHTML = `<div class="empty">${esc(t.reason || 'No records.')}</div>`; return; }
    const ids = seen[t.key] || (seen[t.key] = new Set()), first = ids.size === 0;
    const fresh = new Set(t.rows.filter(r => !first && !ids.has(r.id)).map(r => r.id));
    t.rows.forEach(r => ids.add(r.id));
    if (ids.size > SEEN_MAX) seen[t.key] = new Set(t.rows.map(r => r.id));
    box.innerHTML = '<div class="tablewrap"><table class="data"><tr><th>Time</th>' + t.columns.map(c => `<th>${esc(c)}</th>`).join('') + '</tr>' +
      t.rows.map(r => `<tr class="${fresh.has(r.id) ? 'an-new' : ''}"><td class="num">${r.ts ? esc(hhmm(r.ts / 1000, true)) : ''}</td>${t.columns.map(c => `<td class="an-cell" title="${esc(typeof r.row[c] === 'object' ? JSON.stringify(r.row[c]) : r.row[c] ?? '')}">${cell(r.row[c])}</td>`).join('')}</tr>`).join('') + '</table></div>';
  }
  async function loadTable() {
    tableKey = $('anTopic').value;
    try { const t = await j(`/api/analytics/topic/${encodeURIComponent(tableKey)}?limit=15`); if (t.key === $('anTopic').value) table(t); }
    catch (e) { $('anTable').innerHTML = `<div class="empty">${esc(e.message)}</div>`; }
  }

  /* ---- the whole page ---- */
  async function refresh() {
    if (busy) return; busy = true;
    try {
      const d = await j('/api/analytics/overview?minutes=' + minutes);
      if (!d.available) {
        note(esc(d.reason || 'No data from Kafka.'));
        ['anKpis', 'anRate', 'anLegend', 'anGold', 'anVio'].forEach(id => { $(id).innerHTML = ''; });
        $('anGold').innerHTML = $('anVio').innerHTML = '';
        setPod(d); return;
      }
      note('');
      const c = load().byMin[minutes]; d.points = merge(c, d); keep(minutes, d);
      data = d; setPod(d); kpis(d); rateChart(d); legend(d); gold(d); violations(d);
      $('anStamp').textContent = 'Updated ' + clock();
      await loadTable();
    } catch (e) { note(esc(e.message), 'note-bad'); }
    finally { busy = false; }
  }
  function setPod(d) { const a = $('podLink'); if (a && d.pod_url) a.href = d.pod_url; }
  function schedule() {
    clearInterval(timer); timer = null;
    if ($('anAuto').checked && location.hash.slice(1) === 'analytics') timer = setInterval(() => { if (!document.hidden) refresh(); }, EVERY);
  }

  $('anWindow').addEventListener('click', e => {
    const b = e.target.closest('button[data-min]'); if (!b) return;
    minutes = Number(b.dataset.min);
    $('anWindow').querySelectorAll('button').forEach(x => x.classList.toggle('on', x === b));
    refresh();
  });
  $('anAuto').addEventListener('change', schedule);
  $('anRefresh').addEventListener('click', refresh);
  $('anTopic').addEventListener('change', () => { $('anTable').innerHTML = '<div class="empty">Reading the topic.</div>'; loadTable(); });
  document.addEventListener('bublex:route', e => { if (e.detail.view === 'analytics') { refresh(); } schedule(); });
  if (location.hash.slice(1) === 'analytics') { refresh(); schedule(); }
  window.addEventListener('resize', () => { if (data && location.hash.slice(1) === 'analytics') rateChart(data); });
})();
