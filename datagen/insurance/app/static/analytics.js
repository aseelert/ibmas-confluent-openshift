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
    const sig = g.sources.map(s => s.source_system).join('|');
    if (box.dataset.sig === sig) {                       // same sources: only move the bars, the CSS transition animates them
      g.sources.forEach((s, i) => { const row = box.querySelectorAll('.an-row')[i]; row.querySelector('.an-top span').innerHTML = `${fmt(s.customers)} customers${arrow(s.customers_d)} · ${fmt(s.defective)} defective${arrow(s.defective_d)}`;
        const bars = row.querySelectorAll('.an-bar'); bars[0].style.width = (100 * s.customers / max).toFixed(1) + '%'; bars[1].style.width = (100 * s.defective / max).toFixed(1) + '%'; });
      return;
    }
    box.dataset.sig = sig;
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
    if (live) return;
    tableKey = $('anTopic').value;
    try { const t = await j(`/api/analytics/topic/${encodeURIComponent(tableKey)}?limit=15`); if (t.key === $('anTopic').value) table(t); }
    catch (e) { $('anTable').innerHTML = `<div class="empty">${esc(e.message)}</div>`; }
  }

  /* ---- the whole page ---- */
  function renderOverview(d) {
    if (!d.available) {
      note(esc(d.reason || 'No data from Kafka.'));
      ['anKpis', 'anRate', 'anLegend', 'anGold', 'anVio'].forEach(id => { $(id).innerHTML = ''; });
      setPod(d); return;
    }
    note('');
    if (!live) { const c = load().byMin[minutes]; d.points = merge(c, d); keep(minutes, d); }
    data = d; setPod(d); kpis(d); rateChart(d); legend(d); gold(d); violations(d);
    $('anStamp').textContent = 'Updated ' + clock();
  }
  async function refresh() {                       // the polling path: used until the stream delivers, and when the stream does not work
    if (busy) return; busy = true;
    try {
      const d = await j('/api/analytics/overview?minutes=' + minutes);
      renderOverview(d);
      if (d.available) await loadTable();
      await vRefresh();
    } catch (e) { note(esc(e.message), 'note-bad'); }
    finally { busy = false; }
  }
  function setPod(d) { const a = $('podLink'); if (a && d.pod_url) a.href = d.pod_url; }
  function schedule(pollOnly) {                      // polling is the fallback: it runs only when the stream does not
    clearInterval(timer); timer = null;
    if (pollOnly && $('anAuto').checked && location.hash.slice(1) === 'analytics') { refresh(); timer = setInterval(() => { if (!document.hidden) refresh(); }, EVERY); }
  }


  /* ================= Business values ================= */
  const VKEY = 'bublex.analytics.values.v1', PAL = ['#5b53f0', '#86cdaa', '#eea58d', '#e8c466', '#92bbec', '#b6a6f2', '#d98a5f', '#8aa0b8'];
  let vdata = null, vspark = (() => { try { const s = JSON.parse(localStorage.getItem(VKEY) || 'null'); if (s && s.v === 1 && s.k && typeof s.k === 'object') return s.k; } catch { /* ignore */ } return {}; })();
  let vprev = {}, vseen = {};
  const money = v => v == null ? '–' : Number(v).toLocaleString('en-US', {minimumFractionDigits: 2, maximumFractionDigits: 2});
  const short = v => v == null ? '–' : Math.abs(v) >= 1e9 ? (v / 1e9).toFixed(2) + ' B' : Math.abs(v) >= 1e6 ? (v / 1e6).toFixed(2) + ' M' : Math.abs(v) >= 1e4 ? (v / 1e3).toFixed(1) + ' k' : fmt(Math.round(v));
  const VK = [['active', 'Active policies', 'k1', fmt], ['premium', 'Total premium', 'k2', money], ['coverage', 'Total coverage', 'k3', money], ['avg_premium', 'Average premium', 'k4', money],
    ['avg_age', 'Average customer age', 'k1', v => v == null ? '–' : v.toFixed(1)], ['compliant_pct', 'Share compliant', 'k3', v => v == null ? '–' : v.toFixed(1) + ' %'], ['claims', 'Total claims', 'k-bad', fmt]];
  const tipShow = (e, html) => { const t = $('chxTip'); t.innerHTML = html; t.hidden = false; t.style.left = Math.min(e.clientX + 14, innerWidth - 300) + 'px'; t.style.top = (e.clientY + 14) + 'px'; };
  const tipHide = () => { $('chxTip').hidden = true; };
  const vNote = (t, cls) => { $('vNote').innerHTML = t ? `<div class="note ${cls || 'note-info'}" style="margin-bottom:14px">${t}</div>` : ''; };

  /* the number runs from the shown value to the new one in 600 ms */
  function tween(node, to, f) {
    if (to == null) { node.textContent = '–'; node._v = null; return; }
    const from = node._v == null ? to : node._v; node._v = to; cancelAnimationFrame(node._raf);
    if (from === to) { node.textContent = f(to); return; }
    const t0 = performance.now();
    const step = now => { const k = Math.min(1, (now - t0) / 600), e = 1 - Math.pow(1 - k, 3); node.textContent = f(from + (to - from) * e); if (k < 1) node._raf = requestAnimationFrame(step); else node.textContent = f(to); };
    node._raf = requestAnimationFrame(step);
  }
  function spark(vals) {
    const v = vals.filter(x => x != null); if (v.length < 2) return '<svg viewBox="0 0 100 30"></svg>';
    const lo = Math.min(...v), hi = Math.max(...v), r = hi - lo || 1;
    return `<svg viewBox="0 0 100 30" preserveAspectRatio="none"><path d="${v.map((x, i) => (i ? 'L' : 'M') + (100 * i / (v.length - 1)).toFixed(1) + ',' + (27 - 24 * (x - lo) / r).toFixed(1)).join('')}"/></svg>`;
  }
  function vKpis(d) {
    VK.forEach(([k]) => { const x = d.kpis[k]; if (x && x.value != null) { const a = vspark[k] = vspark[k] || []; if (a.length === 0 || a[a.length - 1] !== x.value || true) a.push(x.value); if (a.length > 60) a.splice(0, a.length - 60); } });
    try { localStorage.setItem(VKEY, JSON.stringify({v: 1, k: vspark})); } catch { /* full */ }
    const box = $('vKpis');
    if (box.children.length !== VK.length) box.innerHTML = VK.map(([k, label, c]) => `<div class="vk ${c}"><b class="num"></b><span>${esc(label)}</span><span class="an-dx"></span><i class="sp"></i></div>`).join('');
    VK.forEach(([k, label, c, f], i) => {
      const x = d.kpis[k] || {}, tile = box.children[i], b = tile.querySelector('b');
      if (changed(x) && vprev[k] !== x.value) { tile.classList.remove('an-flash'); void tile.offsetWidth; tile.classList.add('an-flash'); }
      tween(b, x.value, f);
      tile.querySelector('.an-dx').innerHTML = arrow(x) || '<span class="an-d"></span>';
      tile.querySelector('.sp').outerHTML = '<i class="sp">' + spark(vspark[k] || []) + '</i>';
    });
    vprev = Object.fromEntries(VK.map(([k]) => [k, (d.kpis[k] || {}).value]));
  }
  const svgBox = (box, W, H) => { box.innerHTML = ''; const s = el('svg', {width: W, height: H, viewBox: `0 0 ${W} ${H}`}); box.appendChild(s); return s; };
  const width = id => Math.max(300, $(id).clientWidth || 520);

  /* vertical bars; groups: [{label, bars:[{v, color, name}]}] */
  function barChart(id, groups, fmtV, opts = {}) {
    const box = $(id); box.classList.add('vc');
    if (!groups.length || groups.every(g => g.bars.every(b => !b.v))) { box.innerHTML = '<div class="an-msg">No data yet.</div>'; return; }
    const W = width(id), H = opts.h || 210, ML2 = 8, top = 22, bot = 26, ph = H - top - bot, max = Math.max(...groups.flatMap(g => g.bars.map(b => b.v)), 1) * 1.05;
    const svg = svgBox_(box, W, H), gw = (W - ML2 * 2) / groups.length, nb = groups[0].bars.length, bw = Math.min(46, gw * 0.8 / nb);
    el('line', {class: 'base', x1: ML2, x2: W - ML2, y1: top + ph, y2: top + ph}, svg);
    if (opts.band) { const [a, b] = opts.band; el('rect', {class: 'band', x: ML2 + gw * a, y: top, width: gw * (b - a), height: ph}, svg); el('text', {x: ML2 + gw * (a + b) / 2, y: top - 8, 'text-anchor': 'middle'}, svg).textContent = opts.bandLabel || ''; }
    groups.forEach((g, gi) => {
      const x0 = ML2 + gi * gw + (gw - bw * nb) / 2;
      g.bars.forEach((b, bi) => {
        const h = ph * b.v / max, x = x0 + bi * bw;
        el('rect', {class: 'b', x: x + 1, y: top + ph - h, width: Math.max(bw - 2, 1), height: h, rx: 3, fill: b.color}, svg);
        if (gw > 34 && b.v) el('text', {class: 'val', x: x + bw / 2, y: top + ph - h - 4, 'text-anchor': 'middle'}, svg).textContent = fmtV(b.v);
      });
      if (gw > 24 || gi % 2 === 0) el('text', {x: ML2 + gi * gw + gw / 2, y: H - 8, 'text-anchor': 'middle'}, svg).textContent = g.label.length > 14 ? g.label.slice(0, 13) + '…' : g.label;
      const hit = el('rect', {class: 'hit', x: ML2 + gi * gw, y: top, width: gw, height: ph}, svg);
      hit.addEventListener('mousemove', e => tipShow(e, `<h4>${esc(g.label)}</h4>` + g.bars.map(b => `<div class="tr"><i class="chx-sw" style="--rc:${b.color}"></i>${esc(b.name)}<b>${esc(fmtV(b.v))}</b></div>`).join('') + (g.extra || '')));
      hit.addEventListener('mouseleave', tipHide);
    });
  }
  const svgBox_ = (box, W, H) => svgBox(box, W, H);

  function vType(d) {
    const t = d.by_type; barChart('vType', t.map(x => ({label: x.type, bars: [{v: x.premium, color: '#5b53f0', name: 'Premium'}, {v: x.coverage, color: '#92bbec', name: 'Coverage'}], extra: `<div class="tr sum">Active policies<b>${fmt(x.policies)}</b></div>`})), short);
    if (t.length) $('vType').insertAdjacentHTML('beforeend', '<div class="chx-ptitle"><span class="chx-key"><i class="chx-sw" style="--rc:#5b53f0"></i>Premium</span><span class="chx-key"><i class="chx-sw" style="--rc:#92bbec"></i>Coverage</span></div>');
  }
  function vStatus(d) {
    const box = $('vStatus'), tot = d.status.reduce((a, s) => a + s.n, 0);
    if (!tot) { box.innerHTML = '<div class="an-msg">No policies yet.</div>'; return; }
    let a0 = -Math.PI / 2, paths = '';
    d.status.forEach((s, i) => { const a1 = a0 + 2 * Math.PI * s.n / tot, big = a1 - a0 > Math.PI ? 1 : 0, R = 80, r = 50, f = a => [Math.cos(a), Math.sin(a)];
      const full = d.status.length === 1, [x0, y0] = f(a0), [x1, y1] = f(full ? a0 + 2 * Math.PI - 0.001 : a1);
      paths += `<path data-i="${i}" d="M${90 + R * x0},${90 + R * y0}A${R},${R} 0 ${big} 1 ${90 + R * x1},${90 + R * y1}L${90 + r * x1},${90 + r * y1}A${r},${r} 0 ${big} 0 ${90 + r * x0},${90 + r * y0}Z" fill="${PAL[i % PAL.length]}" stroke="var(--surface)" stroke-width="2"/>`; a0 = a1; });
    box.className = 'vc vc-donut';
    box.innerHTML = `<svg viewBox="0 0 180 180">${paths}<text x="90" y="88" text-anchor="middle" class="val" style="font-size:20px">${fmt(tot)}</text><text x="90" y="105" text-anchor="middle">policies</text></svg><ul>${d.status.map((s, i) => `<li><i class="chx-sw" style="--rc:${PAL[i % PAL.length]}"></i>${esc(s.status)}<b>${fmt(s.n)} · ${(100 * s.n / tot).toFixed(0)} %</b></li>`).join('')}</ul>`;
    box.querySelectorAll('path').forEach(p => { const s = d.status[+p.dataset.i]; p.addEventListener('mousemove', e => tipShow(e, `<h4>${esc(s.status)}</h4><div class="tr">Policies<b>${fmt(s.n)}</b></div><div class="tr">Share<b>${(100 * s.n / tot).toFixed(1)} %</b></div>`)); p.addEventListener('mouseleave', tipHide); });
  }
  function vAge(d) {
    const h = d.age_hist; $('vAge').className = 'vc';
    barChart('vAge', h.map(b => ({label: b.lo >= 100 ? '100+' : `${b.lo}-${b.lo + 9}`, bars: [{v: b.n, color: b.lo + 9 < 18 || b.lo > 90 ? '#eea58d' : '#86cdaa', name: 'Customers'}]})), fmt, {band: [1.8, 9.1], bandLabel: 'valid 18 to 90'});
  }
  function vIncome(d) {
    const h = d.income_hist; $('vIncome').className = 'vc';
    barChart('vIncome', h.buckets.map(b => ({label: short(b.lo), bars: [{v: b.n, color: '#b6a6f2', name: `Income ${money(b.lo)} to ${money(b.lo + h.width)}`}]})), fmt);
  }
  function vSource(d) {
    const s = d.by_source; $('vSource').className = 'vc';
    if (!s.length) { $('vSource').innerHTML = '<div class="an-msg">The gold topic holds no rows yet.</div>'; return; }
    $('vSource').innerHTML = '<div class="an-bars">' + s.map(x => `<div class="an-row"><div class="an-top"><b>${esc(x.source_system)}</b><span class="num">${fmt(x.compliant)} compliant · ${fmt(x.defective)} not · avg age ${x.avg_age == null ? '–' : x.avg_age}</span></div>
      <div class="an-stack" style="margin-top:0" title="${esc(x.source_system)}"><span style="flex-grow:${x.compliant};--rc:#86cdaa" title="compliant ${fmt(x.compliant)}"></span><span style="flex-grow:${x.defective};--rc:#eea58d" title="not compliant ${fmt(x.defective)}"></span></div></div>`).join('') +
      '</div><div class="chx-ptitle"><span class="chx-key"><i class="chx-sw" style="--rc:#86cdaa"></i>Compliant</span><span class="chx-key"><i class="chx-sw" style="--rc:#eea58d"></i>Not compliant</span></div>';
  }
  /* every value of the gold topic, per source: updates in real time with the stream */
  const GOLDV = [['customers', 'Customers', '#92bbec'], ['compliant', 'Compliant', '#86cdaa'], ['missing_email', 'E-mail missing', '#eea58d'], ['malformed_email', 'E-mail malformed', '#e8c466'],
    ['missing_marital', 'Marital status missing', '#b6a6f2'], ['out_of_range_age', 'Age out of range', '#7fb0e6'], ['flag_mismatch', 'Flag mismatch', '#c0392b']];
  function vGold(d) {
    const s = d.by_source, box = $('vGold'); box.className = 'vc';
    if (!s.length) { box.innerHTML = '<div class="an-msg">The gold topic holds no rows yet.</div>'; return; }
    box.innerHTML = s.map(x => { const max = Math.max(x.customers, 1);
      return `<div class="an-row"><div class="an-top"><b>${esc(x.source_system)}</b><span class="num">avg age ${x.avg_age == null ? '\u2013' : x.avg_age} \u00b7 ${x.customers ? (100 * x.compliant / x.customers).toFixed(1) : '0'} % compliant</span></div>` +
        GOLDV.map(([k, label, c]) => `<div class="an-gv"><span>${esc(label)}</span><div class="an-track"><div class="an-bar" style="width:${(100 * (x[k] || 0) / max).toFixed(1)}%;background:${c}"></div></div><b class="num">${fmt(x[k] || 0)}</b></div>`).join('') + '</div>'; }).join('');
  }
  function vClaims(d) {
    $('vClaims').className = 'vc';
    barChart('vClaims', d.claims_hist.map(b => ({label: b.lo >= 5 ? '5+' : String(b.lo), bars: [{v: b.n, color: '#e8c466', name: 'Policies'}]})), fmt);
  }
  function vTrend(d) {
    const h = d.history || [], box = $('vTrend');
    const defs = [['Active policies', 1, fmt], ['Total premium', 2, short], ['Share compliant', 3, v => v == null ? '–' : v.toFixed(1) + ' %']];
    box.innerHTML = defs.map((x, i) => `<div class="card vt-card"><h4>${x[0]}<span>${h.length ? x[2](h[h.length - 1][x[1]]) : ''}</span></h4><div id="vT${i}" class="vc"></div></div>`).join('');
    defs.forEach(([name, col, f], i) => {
      const b = $('vT' + i), pts = h.filter(r => r[col] != null);
      if (pts.length < 2) { b.innerHTML = '<div class="an-msg">Needs two samples (15 s apart).</div>'; return; }
      const W = Math.max(240, b.clientWidth || 300), H = 120, L = 6, R = 6, t0 = pts[0][0], t1 = pts[pts.length - 1][0] || 1;
      const lo = Math.min(...pts.map(r => r[col])), hi = Math.max(...pts.map(r => r[col])), rg = hi - lo || 1, pad = 14;
      const X = r => L + (W - L - R) * (r[0] - t0) / Math.max(t1 - t0, 1), Y = r => pad + (H - pad - 20) * (1 - (r[col] - lo) / rg);
      const svg = svgBox(b, W, H); el('line', {class: 'base', x1: L, x2: W - R, y1: H - 20, y2: H - 20}, svg);
      el('path', {class: 'ln', d: pts.map((r, k) => (k ? 'L' : 'M') + X(r).toFixed(1) + ',' + Y(r).toFixed(1)).join('')}, svg);
      el('text', {x: L, y: H - 5}, svg).textContent = hhmm(t0); el('text', {x: W - R, y: H - 5, 'text-anchor': 'end'}, svg).textContent = hhmm(t1);
      el('text', {class: 'val', x: L, y: 10}, svg).textContent = f(hi); if (hi !== lo) el('text', {x: W - R, y: 10, 'text-anchor': 'end'}, svg).textContent = 'low ' + f(lo);
      const hit = el('rect', {class: 'hit', x: L, y: 0, width: W - L - R, height: H - 20}, svg);
      hit.addEventListener('mousemove', e => { const rc = svg.getBoundingClientRect(), tt = t0 + (e.clientX - rc.left - L) / (W - L - R) * (t1 - t0); const r = pts.reduce((a, c) => Math.abs(c[0] - tt) < Math.abs(a[0] - tt) ? c : a); tipShow(e, `<h4>${esc(hhmm(r[0], true))}</h4><div class="tr">${esc(name)}<b>${esc(f(r[col]))}</b></div>`); });
      hit.addEventListener('mouseleave', tipHide);
    });
  }

  /* live values table: formatted */
  const MONEY = /premium|coverage|deductible|income|amount/i, DATEC = /date|_at$/i, BOOL = /^(is_|has_|customer_compliant|orphan|governance_match)/;
  function fv(c, v) {
    if (v == null) return '<span class="muted">–</span>';
    if (typeof v === 'boolean' || (BOOL.test(c) && (v === 'true' || v === 'false'))) return String(v) === 'true' ? 'yes' : 'no';
    if (c === 'changed_at' || (/_at$/.test(c) && typeof v === 'number' && v > 1e11)) return esc(new Date(v).toLocaleString([], {hour12: false}));
    if (typeof v === 'number' && MONEY.test(c)) return money(v);
    if (typeof v === 'string' && /^\d{4}-\d\d-\d\d/.test(v) && DATEC.test(c)) return esc(v.slice(0, 10));
    return esc(typeof v === 'object' ? JSON.stringify(v) : v);
  }
  async function vLoadTable() {
    if (live) return;
    const key = $('vTopic').value;
    try { vTable(await j(`/api/analytics/topic/${encodeURIComponent(key)}?limit=50`)); }
    catch (e) { $('vTable').innerHTML = `<div class="empty">${esc(e.message)}</div>`; }
  }
  function vTable(t) {
    {
      const key = t.key;
      if (key !== $('vTopic').value) return;
      const box = $('vTable');
      if (!t.available || !t.rows.length) { box.innerHTML = `<div class="empty">${esc(t.reason || 'No records.')}</div>`; return; }
      const rows = t.rows.slice().sort((a, b) => (b.row.changed_at || b.ts || 0) - (a.row.changed_at || a.ts || 0)).slice(0, 20);
      const ids = vseen[key] || (vseen[key] = new Set()), first = ids.size === 0, fresh = new Set(rows.filter(r => !first && !ids.has(r.id)).map(r => r.id));
      rows.forEach(r => ids.add(r.id)); if (ids.size > SEEN_MAX) vseen[key] = new Set(rows.map(r => r.id));
      const cols = t.columns;
      box.innerHTML = '<div class="tablewrap"><table class="data"><tr>' + cols.map(c => `<th class="${MONEY.test(c) ? 'n' : ''}">${esc(c)}</th>`).join('') + '</tr>' +
        rows.map(r => `<tr class="${fresh.has(r.id) ? 'an-new' : ''}">${cols.map(c => `<td class="an-cell${MONEY.test(c) ? ' n' : ''}">${fv(c, r.row[c])}</td>`).join('')}</tr>`).join('') + '</table></div>';
    }
  }
  function renderValues(d) {
    if (!d.available) { vNote(esc(d.reason || 'No data.')); ['vKpis', 'vType', 'vStatus', 'vAge', 'vIncome', 'vSource', 'vGold', 'vClaims', 'vTrend'].forEach(i => { $(i).innerHTML = ''; }); $('vCaption').textContent = 'Nothing to show yet.'; return; }
    vNote(d.notes && d.notes.length ? esc(d.notes.join(' ')) : '');
    vdata = d; $('vStatus').className = 'vc';
    $('vCaption').textContent = `As of ${hhmm(d.as_of, true)}, ${fmt(d.policies_n)} policies, ${fmt(d.customers_n)} customers read${d.partial ? ' (catching up, the numbers are not complete yet)' : ''}. The arrow shows the change since the last refresh.`;
    vKpis(d); vType(d); vStatus(d); vAge(d); vIncome(d); vSource(d); vGold(d); vClaims(d); vTrend(d);
  }
  async function vRefresh() {
    try { const d = await j('/api/analytics/values?minutes=' + minutes); renderValues(d); if (d.available) await vLoadTable(); }
    catch (e) { vNote(esc(e.message), 'note-bad'); }
  }
  $('vTopic').addEventListener('change', () => { $('vTable').innerHTML = '<div class="empty">Reading the topic.</div>'; if (es) openStream(); else vLoadTable(); });
  document.addEventListener('bublex:analytics-refresh', vRefresh);


  /* ================= live: Server-Sent Events ================= */
  let es = null, fails = 0, live = false, lastEvent = 0, ageTimer = null, got = false;
  function paint(state) {
    const chip = $('anLive'); if (!chip) return;
    const age = lastEvent ? Math.max(0, Math.round((Date.now() - lastEvent) / 1000)) : null;
    chip.className = 'an-live ' + state;
    chip.querySelector('span').textContent = state === 'on' ? (age == null ? 'live' : `live, last update ${age} s ago`) : state === 'paused' ? 'paused (tab hidden)' : state === 'poll' ? 'polling every 4 s' : 'connecting';
  }
  function onEvent(e) {
    let m; try { m = JSON.parse(e.data); } catch { return; }
    fails = 0; got = true; live = true; lastEvent = Date.now();
    if (m.overview && m.overview.minutes && m.overview.minutes !== minutes) return;
    renderOverview(m.overview || {available: false, reason: 'No data.'});
    renderValues(m.values || {available: false});
    if (m.table && m.table.key === $('anTopic').value) table(m.table);
    if (m.vtable && m.vtable.key === $('vTopic').value) vTable(m.vtable);
    const c = m.consumer || {};
    $('anConsumer').textContent = c.state === 'catching_up' ? `Catching up with the topics: ${c.progress_text || ''}` :
      c.state === 'error' ? `Consumer problem: ${c.error || ''}` : `Consumer on pod ${m.pod}: ${fmt(c.assigned || 0)} partitions, lag ${m.lag == null ? '–' : fmt(m.lag)}, ${fmt(c.messages || 0)} records read`;
    if (m.pod) { $('podName').textContent = m.pod; }
    if (m.pod_url) setPod(m);
    paint('on');
  }
  function openStream() {
    closeStream();
    if (!window.EventSource || !$('anAuto').checked || document.hidden || location.hash.slice(1) !== 'analytics') return;
    const q = `minutes=${minutes}&topic=${encodeURIComponent($('anTopic').value)}&vtopic=${encodeURIComponent($('vTopic').value)}`;
    es = new EventSource('/api/analytics/stream?' + q);
    es.addEventListener('state', onEvent);
    es.onerror = () => { fails++; paint('wait'); if (fails >= 3) { closeStream(); live = false; paint('poll'); schedule(true); } };   // EventSource reconnects by itself until then
    clearInterval(ageTimer); ageTimer = setInterval(() => paint(es ? 'on' : 'poll'), 1000);
    paint('wait');
  }
  function closeStream() { if (es) { es.close(); es = null; } clearInterval(ageTimer); live = false; }
  document.addEventListener('visibilitychange', () => {
    if (location.hash.slice(1) !== 'analytics') return;
    if (document.hidden) { closeStream(); paint('paused'); } else { fails = 0; start(); }
  });
  function start() { if ($('anAuto').checked) { openStream(); if (!es) refresh(); } else { paint('poll'); refresh(); } }

  $('anWindow').addEventListener('click', e => {
    const b = e.target.closest('button[data-min]'); if (!b) return;
    minutes = Number(b.dataset.min);
    $('anWindow').querySelectorAll('button').forEach(x => x.classList.toggle('on', x === b));
    start();
  });
  $('anAuto').addEventListener('change', () => { clearInterval(timer); if ($('anAuto').checked) start(); else { closeStream(); paint('poll'); } });
  $('anRefresh').addEventListener('click', refresh);
  $('anTopic').addEventListener('change', () => { $('anTable').innerHTML = '<div class="empty">Reading the topic.</div>'; if (es) openStream(); else loadTable(); });
  document.addEventListener('bublex:route', e => { if (e.detail.view === 'analytics') start(); else { closeStream(); clearInterval(timer); } });
  if (location.hash.slice(1) === 'analytics') start();
  window.addEventListener('resize', () => { if (data && location.hash.slice(1) === 'analytics') rateChart(data); });
})();
