/* Insurance Data Generator UI. Plain JavaScript, no build step, no external resources. */
const $ = id => document.getElementById(id);
const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[c]));
const fmt = n => Number(n ?? 0).toLocaleString('en-US');
const j = async (url, opt) => {
  const r = await fetch(url, opt); const t = await r.text(); let b;
  try { b = JSON.parse(t); } catch { b = {detail: t}; }
  if (!r.ok) throw new Error(typeof b.detail === 'string' ? b.detail : (b.detail || []).map(d => d.msg).join('; ') || r.statusText);
  return b;
};
const send_ = (method, url, body) => j(url, {method, headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body || {})});
const post = (url, body) => send_('POST', url, body);
const busy = (btn, on) => { if (btn) { btn.classList.toggle('busy', on); btn.disabled = on; } };
const clock = () => new Date().toLocaleTimeString([], {hour: '2-digit', minute: '2-digit', second: '2-digit'});

let conn = null, probes = {}, jobId = null, poll = null, autoTimer = null, sample = null, sampleTab = 'customers', lastJob = null;

/* ---- navigation ------------------------------------------------------------------------------------------------------- */
const VIEWS = ['connections', 'generate', 'stream', 'validate', 'runs', 'guide'];
function route() {
  const h = location.hash.slice(1);
  const view = VIEWS.includes(h) ? h : h.startsWith('g-') ? 'guide' : 'connections';
  if ($('drawer')) $('drawer').hidden = true;
  document.querySelectorAll('.view').forEach(v => v.classList.toggle('on', v.id === 'view-' + view));
  document.querySelectorAll('#nav a[data-view]').forEach(a => a.classList.toggle('on', a.dataset.view === view));
  if (view === 'runs') loadRuns();
  if (h.startsWith('g-')) { const el = $(h); if (el) el.scrollIntoView(); } else window.scrollTo(0, 0);
}
window.addEventListener('hashchange', route);

/* ---- connections ------------------------------------------------------------------------------------------------------ */
const ICON = {
  postgres: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round"><ellipse cx="12" cy="6" rx="7" ry="3"/><path d="M5 6v6c0 1.700 3.100 3 7 3s7-1.300 7-3V6M5 12v6c0 1.700 3.100 3 7 3s7-1.300 7-3v-6"/></svg>',
  kafka: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round"><circle cx="8" cy="12" r="2.300"/><circle cx="8" cy="4.500" r="1.800"/><circle cx="8" cy="19.500" r="1.800"/><circle cx="16.500" cy="8" r="1.800"/><circle cx="16.500" cy="16" r="1.800"/><path d="M8 6.300v3.400M8 14.300v3.400M10 11l4.900-2.200M10 13l4.900 2.200"/></svg>',
  schema_registry: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="M7 3.500h7.500L19 8v12.500H7z"/><path d="M14.500 3.500V8H19M10 12.500h6M10 16h6"/></svg>',
  oracle: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.700"><rect x="3.500" y="7.500" width="17" height="9" rx="4.500"/></svg>',
  connect: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="M9 3.500v4M15 3.500v4M6.500 7.500h11V12a5.500 5.500 0 0 1-11 0zM12 17.500v3"/></svg>',
  flink: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="M4 7h6l4 10h6M4 17h6l1.200-3M14 7h6M12.800 10l1.200-3"/></svg>',
};
const STATE_LABEL = {ready: 'Ready', attention: 'Needs attention', down: 'Not working', disabled: 'Off', unconfigured: 'Not configured', checking: 'Checking'};
const DOWN_LABEL = {config: 'Settings incomplete', network: 'Unreachable', auth: 'Login failed'};
const stateLabel = p => p.state === 'down' ? (DOWN_LABEL[(p.stages.find(s => s.status === 'fail') || {}).id] || 'Not working') : STATE_LABEL[p.state];
const sourceOf = svc => svc.overridden.length ? ['ui', 'Changed here'] : svc.fields.some(f => f.source === 'env') ? ['env', 'Environment'] : ['', 'Default'];

function stepper(p) {
  const st = p ? p.stages : [{label: 'Configured'}, {label: 'Reachable'}, {label: 'Authenticated'}, {label: 'Ready'}];
  const reached = s => s && ['ok', 'warn', 'fail'].includes(s.status);
  const col = s => s.status === 'fail' ? 'var(--bad)' : 'var(--ok)';
  return '<ol class="steps">' + st.map((s, i) => {
    const l = reached(s) ? `--l:${col(s)};` : '', r = reached(st[i + 1]) ? `--r:${col(st[i + 1])};` : '';
    return `<li class="${p ? esc(s.status) : 'loading'}" style="${l}${r}" title="${esc(s.detail || '')}"><i></i>${esc(s.label)}</li>`;
  }).join('') + '</ol>';
}
function stageList(p) {
  return '<ul class="stage-list">' + p.stages.map(s =>
    `<li class="${esc(s.status)}"><b><span class="dot"></span>${esc(s.label)}</b><span class="d">${esc(s.detail || (s.status === 'skip' ? 'not checked' : ''))}</span><span class="t num">${s.ms != null ? s.ms + ' ms' : ''}</span></li>`).join('') + '</ul>';
}
// The generator writes to PostgreSQL, Kafka and Oracle. The other three are never written to: they are only looked at.
const INFO_ONLY = {schema_registry: 'Only needed for Avro', connect: 'Read only', flink: 'Read only'};
function serviceCard(svc) {
  const p = probes[svc.id], state = p ? p.state : 'checking', [srcCls, srcTxt] = sourceOf(svc);
  const target = p && p.target ? p.target : '';
  const provision = p && p.actions.includes('provision') && conn.editable;
  return `<article class="card svc s-${state}" data-svc="${svc.id}">
    <div class="svc-top"><div class="svc-icon">${ICON[svc.id] || ''}</div>
      <div class="grow"><h3>${esc(svc.label)}${p && p.facts.flavor_label && svc.id === 'kafka' ? ` <span class="tag">${esc(p.facts.flavor_label)}</span>` : ''}${INFO_ONLY[svc.id] ? ` <span class="tag">${INFO_ONLY[svc.id]}</span>` : ''}</h3><p class="svc-role">${esc(svc.role)}</p></div>
      <span class="pill pill-${state}">${esc(p ? stateLabel(p) : 'Checking')}</span></div>
    <div class="svc-target"><span class="mono" title="${esc(target)}">${esc(target || 'no address set')}</span><span class="tag ${srcCls ? 'tag-' + srcCls : ''}">${srcTxt}</span></div>
    ${stepper(p)}
    <p class="svc-msg">${esc(p ? p.headline : 'Checking the connection …')}</p>
    ${p && !['disabled', 'unconfigured'].includes(state) ? `<details class="more"><summary>All four steps</summary>${stageList(p)}</details>` : ''}
    <div class="svc-foot">
      <button class="btn btn-sm" type="button" data-act="edit">${conn.editable ? 'Configure' : 'View settings'}</button>
      <button class="btn btn-sm btn-ghost" type="button" data-act="check">Check</button>
      ${provision ? `<button class="btn btn-sm btn-primary" type="button" data-act="provision">${p.stages.some(s => s.id === 'auth' && s.status === 'fail') ? 'Create user and database' : 'Create database and tables'}</button>` : ''}
      <span class="ms num">${p ? p.ms + ' ms' : ''}</span></div>
  </article>`;
}
function renderServices() {
  if (!conn) return;
  const open = new Set([...document.querySelectorAll('.svc details[open]')].map(d => d.closest('.svc').dataset.svc));
  $('svcGrid').innerHTML = conn.services.filter(s => !INFO_ONLY[s.id]).map(serviceCard).join('');
  $('infoGrid').innerHTML = conn.services.filter(s => INFO_ONLY[s.id]).map(serviceCard).join('');
  open.forEach(id => { const d = document.querySelector(`.svc[data-svc="${id}"] details`); if (d) d.open = true; });
  $('readonlyBanner').hidden = conn.editable;
  $('overrideBanner').hidden = !conn.overrides;
  $('overrideText').innerHTML = `<b>${conn.overrides} setting${conn.overrides === 1 ? '' : 's'} changed here</b> instead of the environment: ` +
    conn.services.filter(s => s.overridden.length).map(s => esc(s.label)).join(', ') + '.';
  const list = Object.values(probes), c = k => list.filter(p => p.state === k).length;
  const badge = $('navBadge');
  if (badge && list.length) {
    const bad = c('down'), warn = c('attention'), ok = c('ready');
    badge.hidden = !(bad || warn); badge.className = 'nav-badge ' + (bad ? 'bad' : 'warn');
    badge.textContent = bad || warn; badge.title = bad ? bad + ' not working' : warn + ' to check';
  }
  renderDash(); renderSendTargets(); renderStreamSinks();
}
/* ---- dashboard: status numbers, animated data flow, list of problems --------------------------------------------------- */
let lastCheck = '';
const FLOW = {w: 132, h: 56, nodes: [
  {id: 'gen', x: 8, y: 90, t: 'Generator'}, {id: 'postgres', x: 160, y: 12, t: 'PostgreSQL'}, {id: 'connect', x: 312, y: 12, t: 'Debezium'},
  {id: 'kafka', x: 312, y: 90, t: 'Kafka'}, {id: 'flink', x: 464, y: 90, t: 'Flink SQL'}, {id: 'oracle', x: 160, y: 168, t: 'Oracle'},
  {id: 'schema_registry', x: 312, y: 168, t: 'Schema Registry'}],
  edges: [['gen', 'postgres', 'M140 108C152 108 148 40 160 40'], ['postgres', 'connect', 'M292 40H312'], ['connect', 'kafka', 'M378 68V90'],
    ['gen', 'kafka', 'M140 118H312'], ['kafka', 'flink', 'M444 118H464'], ['gen', 'oracle', 'M140 128C152 128 148 196 160 196'],
    ['kafka', 'schema_registry', 'M378 146V168']]};
const GEN_ICON = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M12 3 5 5.800v5.400c0 4.300 2.900 7.700 7 9.300 4.100-1.600 7-5 7-9.300V5.800L12 3z"/></svg>';
const nodeState = id => id === 'gen' ? 'gen' : !probes[id] ? 'checking' : ['ready', 'attention', 'down'].includes(probes[id].state) ? probes[id].state : 'off';
const NODE_TEXT = {gen: 'this pod', checking: 'checking …', ready: 'ready', attention: 'check', off: 'not in use'};
function renderFlow() {
  const box = $('flow'); if (!box) return;
  const up = s => ['gen', 'ready', 'attention'].includes(s);
  const edges = FLOW.edges.map(([a, b, d]) => {
    const sa = nodeState(a), sb = nodeState(b);
    return `<path class="fe ${sb === 'down' && up(sa) ? 'fe-bad' : up(sa) && up(sb) ? 'fe-on' : 'fe-off'}" d="${d}"/>`;
  }).join('');
  const nodes = FLOW.nodes.map(n => {
    const s = nodeState(n.id), p = probes[n.id];
    const sub = s === 'down' ? (DOWN_LABEL[(p.stages.find(x => x.status === 'fail') || {}).id] || 'not working').toLowerCase() : NODE_TEXT[s];
    const icon = (n.id === 'gen' ? GEN_ICON : ICON[n.id]).replace('<svg ', '<svg class="fn-i" x="11" y="19" width="18" height="18" ');
    return `<g class="fn fn-${s}${INFO_ONLY[n.id] ? ' fn-info' : ''}" data-node="${n.id}" transform="translate(${n.x} ${n.y})"><title>${esc(p ? p.headline : n.t)}</title><rect width="${FLOW.w}" height="${FLOW.h}" rx="16"/>${icon}<text class="fn-t" x="35" y="25">${n.t}</text><text class="fn-s" x="35" y="41">${esc(sub)}</text></g>`;
  }).join('');
  box.innerHTML = `<svg viewBox="0 0 604 236" role="img" aria-label="Data flow from the generator to PostgreSQL, Kafka, Oracle and Flink with the state of every step">${edges}<text class="fl" x="226" y="111" text-anchor="middle">direct</text><text class="fl" x="302" y="32" text-anchor="middle"></text>${nodes}</svg>`;
}
function renderDash() {
  const list = Object.values(probes), c = k => list.filter(p => p.state === k).length, checking = !list.length;
  const set = (id, n) => { const el = $(id); el.textContent = checking ? '–' : n; el.parentElement.classList.toggle('zero', !checking && !n); };
  set('hReady', c('ready')); set('hWarn', c('attention')); set('hDown', c('down'));
  const unused = c('disabled') + c('unconfigured');
  $('probeMeta').textContent = checking ? 'Checking …' : (unused ? `${unused} not in use · ` : '') + lastCheck;
  const bad = list.filter(p => ['down', 'attention'].includes(p.state)).sort((a, b) => (a.state === 'down' ? 0 : 1) - (b.state === 'down' ? 0 : 1));
  $('issueCount').hidden = !bad.length; $('issueCount').textContent = bad.length;
  $('issues').innerHTML = checking ? '<div class="all-good">Checking the connections …</div>' : !bad.length
    ? '<div class="all-good"><i><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><path d="m5 12.500 4.500 4.500L19 7.500"/></svg></i><b>Nothing to fix</b>Every service in use answered and is ready for data.</div>'
    : bad.map(p => { const st = p.stages.find(s => s.status === 'fail') || p.stages.find(s => s.status === 'warn') || {label: ''};
        const create = p.actions.includes('provision') && conn && conn.editable;
        return `<div class="issue ${p.state}" data-svc="${p.service}"><div class="dot">${esc(p.label.slice(0, 2).toUpperCase())}</div>
          <div><b>${esc(p.label)} · ${esc(st.label === 'Ready' ? 'not ready' : st.label === 'Configured' ? 'settings' : st.label === 'Reachable' ? 'unreachable' : st.label === 'Authenticated' ? 'login failed' : stateLabel(p))}</b><span title="${esc(p.headline)}">${esc(p.headline)}</span></div>
          <button class="btn btn-sm ${create ? 'btn-primary' : ''}" type="button" data-fix="${create ? 'provision' : 'edit'}">${create ? 'Create' : 'Fix'}</button></div>`; }).join('');
  renderFlow();
}
$('issues').addEventListener('click', e => { const b = e.target.closest('[data-fix]'); if (!b) return;
  b.dataset.fix === 'provision' ? openProvision() : openEditor(b.closest('.issue').dataset.svc); });
$('flow').addEventListener('click', e => { const g = e.target.closest('[data-node]'); if (!g) return;
  if (g.dataset.node === 'gen') location.hash = 'generate'; else openEditor(g.dataset.node); });
async function loadConnections() {
  try { conn = await j('/api/connections'); if ($('podName')) $('podName').textContent = conn.pod; renderServices(); }
  catch (e) { $('svcGrid').innerHTML = `<div class="note note-bad">Cannot read the connection settings: ${esc(e.message)}</div>`; }
}
async function runProbe(only) {
  const btn = $('probeBtn'); busy(btn, true);
  (only || Object.keys(probes)).forEach(id => delete probes[id]);
  if (!only) probes = {};
  renderServices();
  try {
    const r = await j('/api/probe' + (only ? '?service=' + only.join(',') : ''));
    r.services.forEach(p => probes[p.service] = p);
    lastCheck = `checked ${clock()} in ${r.ms} ms`;
  } catch (e) { lastCheck = 'check failed: ' + e.message; }
  busy(btn, false); renderServices();
}
$('probeBtn').onclick = () => runProbe();
$('resetAllBtn').onclick = async () => {
  if (!confirm('Remove every change made here and use the environment values again?')) return;
  conn = await j('/api/connections', {method: 'DELETE'}); toast('Environment values are active again'); runProbe();
};
['svcGrid', 'infoGrid'].forEach(g => $(g).addEventListener('click', e => {
  const b = e.target.closest('button[data-act]'); if (!b) return;
  const id = b.closest('.svc').dataset.svc;
  if (b.dataset.act === 'edit') openEditor(id);
  if (b.dataset.act === 'check') runProbe([id]);
  if (b.dataset.act === 'provision') openProvision();
}));

/* ---- connection editor (drawer) --------------------------------------------------------------------------------------- */
let draft = {}, group = [], drawerMode = 'edit';
const fieldsOf = () => group.flatMap(id => conn.services.find(s => s.id === id).fields);
const fieldByKey = k => fieldsOf().find(f => f.key === k);
const inputOf = k => document.querySelector(`#drawerBody [data-key="${k}"]`);
const groupOf = id => ['kafka', 'schema_registry'].includes(id) ? ['kafka', 'schema_registry'] : [id];
const FLAVOR_NAMES = {auto: 'Detect', kafka: 'Apache Kafka', confluent_platform: 'Confluent Platform', confluent_cloud: 'Confluent Cloud'};

function fieldHtml(f) {
  const ro = conn.editable ? '' : 'disabled', v = f.value ?? '';
  let control;
  if (f.kind === 'bool') control = `<label class="switch"><input type="checkbox" data-key="${f.key}" ${f.value ? 'checked' : ''} ${ro}><span>${esc(f.label)}</span></label>`;
  else if (f.kind === 'flavor') control = `<div class="seg" data-key="${f.key}" data-value="${esc(v)}">${f.options.map(o => `<button type="button" data-v="${o}" class="${o === v ? 'on' : ''}" ${ro}>${FLAVOR_NAMES[o]}</button>`).join('')}</div><div class="flavor-blurb" id="flavorBlurb"></div>`;
  else if (f.kind === 'select') control = `<select data-key="${f.key}" ${ro}>${f.options.map(o => `<option value="${esc(o)}" ${o === String(v) ? 'selected' : ''}>${esc(o || '(default)')}</option>`).join('')}</select>`;
  else if (f.secret) control = `<input type="password" autocomplete="new-password" data-key="${f.key}" ${ro} placeholder="${f.is_set ? '•••••••• is set, leave empty to keep it' : 'not set'}">`;
  else control = `<input type="${f.kind === 'int' ? 'number' : 'text'}" class="${f.kind === 'int' ? '' : 'mono'}" spellcheck="false" autocomplete="off" data-key="${f.key}" value="${esc(v)}" placeholder="${esc(f.placeholder || '')}" data-ph="${esc(f.placeholder || '')}" ${ro}>`;
  const label = f.kind === 'bool' ? '' : `<label class="lbl"><span data-label="${f.key}" data-base="${esc(f.label)}">${esc(f.label)}</span></label>`;
  return `<div class="${f.wide || f.kind === 'bool' ? 'wide' : ''}" data-field="${f.key}">${label}${control}<div class="envline" data-env="${f.key}"></div>${f.help ? `<div class="hint">${esc(f.help)}</div>` : ''}</div>`;
}
function envLine(f) {
  const el = document.querySelector(`[data-env="${f.key}"]`); if (!el) return;
  if (f.kind === 'jdbc') { el.innerHTML = ''; return; }
  const resetting = draft[f.key] === null, changed = f.key in draft && !resetting;
  const src = changed ? 'ui' : resetting ? 'env' : f.source;
  const tag = src === 'ui' ? '<span class="tag tag-ui">changed here</span>' : src === 'env' ? '<span class="tag tag-env">environment</span>' : '<span class="tag">default</span>';
  let extra = '';
  if ((f.source === 'ui' || changed) && !resetting && conn.editable) {
    const envTxt = f.secret ? (f.env_set ? 'a value is set' : 'not set') : (f.env_value === '' || f.env_value == null ? 'empty' : String(f.env_value));
    extra = `<span>environment:</span><span class="mono" title="${esc(envTxt)}">${esc(envTxt)}</span><button type="button" data-useenv="${f.key}">use it</button>`;
  }
  el.innerHTML = tag + `<span class="var">${f.key}</span>` + extra;
}
function setDraft(key, value) {
  const f = fieldByKey(key), el = inputOf(key);
  const same = f.secret ? value === '' : String(value ?? '') === String(f.value ?? '');
  if (same) delete draft[key]; else draft[key] = value;
  if (el && el.classList) el.classList.toggle('changed', !same);
  envLine(f);
}
function composeJdbc() {
  const val = k => (inputOf(k) || {}).value || '';
  const pg = inputOf('POSTGRES_JDBC_URL'), ora = inputOf('ORACLE_JDBC_URL');
  if (pg) {
    const q = [['sslmode', val('POSTGRES_SSLMODE')], ['currentSchema', val('POSTGRES_SCHEMA')]].filter(x => x[1]).map(x => x[0] + '=' + encodeURIComponent(x[1])).join('&');
    pg.value = `jdbc:postgresql://${val('POSTGRES_HOST')}:${val('POSTGRES_PORT')}/${val('POSTGRES_DB')}${q ? '?' + q : ''}`;
  }
  if (ora) ora.value = 'jdbc:oracle:thin:@//' + val('ORACLE_CONNECTION_STRING');
}
function parseJdbc(key, text) {
  const set = (k, v) => { const el = inputOf(k); if (el && v != null && v !== '') { el.value = v; setDraft(k, el.type === 'number' ? Number(v) : v); } };
  const err = msg => { document.querySelector(`[data-env="${key}"]`).innerHTML = msg ? `<span style="color:var(--bad)">${esc(msg)}</span>` : ''; };
  if (key === 'POSTGRES_JDBC_URL') {
    const m = text.trim().match(/^(?:jdbc:)?postgres(?:ql)?:\/\/(?:([^:@\/]+)(?::([^@\/]*))?@)?(\[[^\]]+\]|[^\/:?#]+)(?::(\d+))?\/([^?#]+)(?:\?(.*))?$/i);
    if (!m) return err('Expected jdbc:postgresql://host:5432/database');
    const q = new URLSearchParams(m[6] || '');
    set('POSTGRES_HOST', m[3].replace(/^\[|\]$/g, '')); set('POSTGRES_PORT', m[4] || '5432'); set('POSTGRES_DB', decodeURIComponent(m[5]));
    set('POSTGRES_SSLMODE', q.get('sslmode') || (q.get('ssl') === 'true' ? 'require' : '')); set('POSTGRES_SCHEMA', q.get('currentSchema'));
    set('POSTGRES_USER', m[1] ? decodeURIComponent(m[1]) : q.get('user')); set('POSTGRES_PASSWORD', m[2] ? decodeURIComponent(m[2]) : q.get('password'));
    err('');
  } else {
    const m = text.trim().match(/^jdbc:oracle:thin:(?:([^\/@]+)\/([^@]*))?@(?:\/\/)?([^\/:()]+)(?::(\d+))?\/(.+)$/i);
    if (!m) return err('Expected jdbc:oracle:thin:@//host:1521/service');
    set('ORACLE_CONNECTION_STRING', `${m[3]}:${m[4] || '1521'}/${m[5]}`); set('ORACLE_USERNAME', m[1]); set('ORACLE_PASSWORD', m[2]);
    err('');
  }
}
function applyFlavor(flavor, withPreset) {
  const eff = flavor === 'auto' ? conn.kafka_flavor : flavor, spec = conn.flavors[eff] || {fields: {}, preset: {}};
  document.querySelectorAll('#drawerBody [data-label]').forEach(l => { const o = spec.fields[l.dataset.label] || {}; l.textContent = o.label || l.dataset.base; });
  document.querySelectorAll('#drawerBody [data-field]').forEach(d => { d.hidden = !!(spec.fields[d.dataset.field] || {}).hidden; });
  document.querySelectorAll('#drawerBody input[data-ph]').forEach(i => { const o = spec.fields[i.dataset.key] || {}; i.placeholder = o.placeholder || i.dataset.ph; });
  const blurb = $('flavorBlurb');
  if (blurb) blurb.innerHTML = (flavor === 'auto' ? `Detected from the addresses: <b>${esc(spec.label || eff)}</b>. ` : '') + esc(spec.blurb || '');
  if (withPreset && flavor !== 'auto') Object.entries(spec.preset).forEach(([k, v]) => { const el = inputOf(k); if (el) { el.value = v; setDraft(k, v); } });
}
function openEditor(id) {
  drawerMode = 'edit'; group = groupOf(id); draft = {};
  const svcs = group.map(g => conn.services.find(s => s.id === g));
  $('drawerTitle').textContent = svcs.map(s => s.label).join(' and ');
  $('drawerRole').textContent = svcs[0].role;
  $('drawerBody').innerHTML = '<div id="drawerResult"></div>' + svcs.map(s =>
    `<div><div class="group-title">${esc(s.label)}${s.overridden.length ? '<span class="tag tag-ui">changed here</span>' : ''}</div><div class="fields">${s.fields.map(fieldHtml).join('')}</div></div>`).join('');
  fieldsOf().forEach(envLine);
  const fl = inputOf('KAFKA_FLAVOR'); if (fl) applyFlavor(fl.dataset.value, false);
  $('drawerSave').hidden = $('drawerReset').hidden = !conn.editable; $('drawerTest').hidden = false;
  $('drawerSave').textContent = 'Save and use'; $('drawerReset').disabled = !svcs.some(s => s.overridden.length);
  $('drawer').hidden = false;
  const focus = id === 'schema_registry' ? inputOf('KAFKA_SCHEMA_REGISTRY_URL') : document.querySelector('#drawerBody input[type=text]');
  if (focus) { focus.focus(); if (id === 'schema_registry') focus.scrollIntoView({block: 'center'}); }
}
function closeDrawer() { $('drawer').hidden = true; }
$('drawer').addEventListener('click', e => { if (e.target.closest('[data-close]')) closeDrawer(); });
document.addEventListener('keydown', e => { if (e.key === 'Escape' && !$('drawer').hidden) closeDrawer(); });
$('drawerBody').addEventListener('input', e => {
  const el = e.target.closest('[data-key]'); if (!el || drawerMode !== 'edit') return;
  const key = el.dataset.key, f = fieldByKey(key);
  if (f.kind === 'jdbc') return parseJdbc(key, el.value);
  setDraft(key, el.type === 'checkbox' ? el.checked : el.type === 'number' ? (el.value === '' ? '' : Number(el.value)) : el.value);
  composeJdbc();
});
$('drawerBody').addEventListener('click', e => {
  const seg = e.target.closest('.seg[data-key] button');
  if (seg && !seg.disabled) {
    const box = seg.parentElement; box.dataset.value = seg.dataset.v;
    box.querySelectorAll('button').forEach(b => b.classList.toggle('on', b === seg));
    setDraft(box.dataset.key, seg.dataset.v); applyFlavor(seg.dataset.v, true); composeJdbc();
  }
  const use = e.target.closest('[data-useenv]');
  if (use) {
    const f = fieldByKey(use.dataset.useenv), el = inputOf(f.key);
    if (f.kind === 'flavor') { el.dataset.value = f.env_value; el.querySelectorAll('button').forEach(b => b.classList.toggle('on', b.dataset.v === f.env_value)); applyFlavor(f.env_value, false); }
    else if (el.type === 'checkbox') el.checked = !!f.env_value; else el.value = f.secret ? '' : (f.env_value ?? '');
    if (f.source === 'ui') draft[f.key] = null; else delete draft[f.key];
    el.classList && el.classList.toggle('changed', f.source === 'ui'); envLine(f); composeJdbc();
  }
});
const showResult = html => { $('drawerResult').innerHTML = html; $('drawerBody').scrollTop = 0; };
$('drawerTest').onclick = async () => {
  const btn = $('drawerTest'); busy(btn, true);
  try {
    const r = await post('/api/probe', {services: group, values: conn.editable ? draft : {}, force: true});
    showResult(r.services.map(p => `<div style="margin-bottom:12px"><div class="row" style="margin-bottom:6px"><b>${esc(p.label)}</b><span class="pill pill-${p.state}">${esc(stateLabel(p))}</span><span class="muted small">${esc(p.target)}</span></div>${stageList(p)}</div>`).join('') +
      (Object.keys(draft).length ? '<p class="hint">Tested with the values in this form. Nothing is saved yet.</p>' : ''));
  } catch (e) { showResult(`<div class="note note-bad">${esc(e.message)}</div>`); }
  busy(btn, false);
};
$('drawerSave').onclick = async () => {
  if (drawerMode === 'provision') return runProvision();
  if (!Object.keys(draft).length) return closeDrawer();
  const btn = $('drawerSave'); busy(btn, true);
  try {
    conn = await send_('PUT', '/api/connections', {values: draft});
    closeDrawer(); toast('Saved. This page and the API now use these settings'); runProbe(group);
  } catch (e) { showResult(`<div class="note note-bad"><b>Not saved.</b> ${esc(e.message)}</div>`); }
  busy(btn, false);
};
$('drawerReset').onclick = async () => {
  if (!confirm('Remove the changes made here for ' + $('drawerTitle').textContent + ' and use the environment again?')) return;
  for (const g of group) conn = await j('/api/connections?service=' + g, {method: 'DELETE'});
  closeDrawer(); toast('Environment values are active again'); runProbe(group);
};

/* ---- PostgreSQL: create database and tables ----------------------------------------------------------------------------- */
function openProvision() {
  drawerMode = 'provision'; group = ['postgres'];
  const p = probes.postgres || {target: '', facts: {}};
  $('drawerTitle').textContent = 'Create database and tables';
  $('drawerRole').textContent = p.target;
  $('drawerBody').innerHTML = `<div id="drawerResult"></div>
    <div class="note"><b>What happens.</b> The database is created when it is missing, then the schema <code>${esc(p.facts.schema || '')}</code> with the tables
      <code>customers</code>, <code>policies</code> and <code>generator_runs</code>, their sequences, and the publication for Debezium.
      Existing objects are kept. A role that already exists keeps its password.</div>
    <div><div class="group-title">Administrator (optional)</div>
      <p class="hint" style="margin:-6px 0 12px">Leave both empty to try with the configured user <code>${esc(p.facts.user || '')}</code>. Creating a database or a role usually needs an administrator such as <code>postgres</code>. The password is used for this one call and is not stored.</p>
      <div class="fields"><div><label class="lbl">Administrator user</label><input type="text" id="pvUser" class="mono" autocomplete="off" placeholder="postgres"></div>
      <div><label class="lbl">Administrator password</label><input type="password" id="pvPass" autocomplete="new-password"></div></div></div>`;
  $('drawerSave').hidden = false; $('drawerSave').textContent = 'Create'; $('drawerReset').hidden = true; $('drawerTest').hidden = true;
  $('drawer').hidden = false;
}
async function runProvision() {
  const btn = $('drawerSave'); busy(btn, true);
  try {
    const r = await post('/api/postgres/provision', {admin_user: $('pvUser').value.trim() || null, admin_password: $('pvPass').value || null});
    showResult(`<div class="note ${r.ok ? 'note-ok' : 'note-bad'}" style="margin-bottom:10px"><b>${r.ok ? 'Done.' : 'Stopped.'}</b> ${esc(r.target)}</div>
      <ul class="stage-list">${r.steps.map(s => `<li class="${esc(s.status)}"><b><span class="dot"></span>${esc(s.step)}</b><span class="d">${esc(s.detail)}</span><span></span></li>`).join('')}</ul>`);
    $('pvPass').value = ''; if (r.ok) $('drawerSave').hidden = true; runProbe(['postgres']);
  } catch (e) { showResult(`<div class="note note-bad">${esc(e.message)}</div>`); }
  busy(btn, false);
}

/* ---- generate: options, impact, examples -------------------------------------------------------------------------------- */
const RULES = [
  {key: 'missing_emails', flag: 'missingmail', label: 'Missing e-mail', def: 5, field: 'EmailAddress', what: 'have no e-mail address (the field is null)'},
  {key: 'malformed_emails', flag: 'wrongmail', label: 'Malformed e-mail', def: 2, field: 'EmailAddress', what: 'have an address without top-level domain, like anna.berg@example'},
  {key: 'missing_marital_status', flag: 'missingmarital', label: 'Missing marital status', def: 3, field: 'MaritalStatus', what: 'have no marital status (the field is null)'},
  {key: 'out_of_range_ages', flag: 'outofrangeage', label: 'Age out of range', def: 1, field: 'DateOfBirth', what: 'have a date of birth outside the normal age range'},
];
const PG_COL = {CustID: 'cust_id', FirstName: 'first_name', LastName: 'last_name', Gender: 'gender', DateOfBirth: 'date_of_birth', StreetAddress: 'street_address',
  City: 'city', PhoneNumber: 'phone_number', EmailAddress: 'email_address', MaritalStatus: 'marital_status', Occupation: 'occupation', DateJoined: 'date_joined',
  AnnualIncome: 'annual_income', HealthStatus: 'health_status', PreferredContact: 'preferred_contact', Governance: 'governance'};
let locale = 'en_US';
const pct = key => Math.max(0, Math.min(100, parseFloat($(key).value) || 0));
const count = () => Math.max(10, Math.min(100000, parseInt($('record_count').value) || 10));

$('rules').innerHTML = RULES.map(r => `<div class="rule">
  <div class="rule-head"><span class="sw c-${r.flag}"></span><b>${r.label}</b><input type="number" id="${r.key}" value="${r.def}" min="0" max="100" step="0.5" class="num" aria-label="${r.label} in percent"><span class="pct">%</span></div>
  <input type="range" id="${r.key}_r" min="0" max="30" step="0.5" value="${r.def}" aria-label="${r.label}">
  <div class="impact" id="${r.key}_i"></div></div>`).join('');

function expected() {
  const n = count(), p = Object.fromEntries(RULES.map(r => [r.flag, pct(r.key) / 100]));
  const e = {missingmail: n * p.missingmail, wrongmail: n * (1 - p.missingmail) * p.wrongmail, missingmarital: n * p.missingmarital, outofrangeage: n * p.outofrangeage};
  e.clean = n * (1 - p.missingmail) * (1 - p.wrongmail) * (1 - p.missingmarital) * (1 - p.outofrangeage);
  return {n, e};
}
function renderImpact() {
  const {n, e} = expected(), r0 = Math.round, lo = +$('age_min').value || 18, hi = +$('age_max').value || 90;
  RULES.forEach(r => {
    const k = r0(e[r.flag]), what = r.flag === 'outofrangeage' ? `have a date of birth that makes them younger than ${lo} or older than ${hi}` : r.what;
    $(r.key + '_i').innerHTML = pct(r.key) === 0 ? '<span class="muted">Off: no customer gets this defect.</span>' :
      `About <b>${fmt(k)}</b> of ${fmt(n)} customers ${what}. The info column <code>Governance</code> names them: <code>${r.flag}</code>.`;
  });
  const clean = r0(e.clean), bad = n - clean, sum = RULES.reduce((a, r) => a + e[r.flag], 0) || 1;
  $('mixTitle').textContent = `About ${fmt(clean)} of ${fmt(n)} customers are clean, ${fmt(bad)} carry at least one defect`;
  $('mixbar').innerHTML = `<i class="c-clean" style="flex:0 0 ${clean / n * 100}%"></i>` +
    RULES.map(r => `<i class="c-${r.flag}" style="flex:0 0 ${(bad / n * 100) * e[r.flag] / sum}%"></i>`).join('');
  $('legend').innerHTML = `<div><span class="sw c-clean"></span>Clean<b>${fmt(clean)}</b></div>` +
    RULES.map(r => `<div><span class="sw c-${r.flag}"></span>${r.label}<b>${fmt(r0(e[r.flag]))}</b></div>`).join('');
  $('localeHint').textContent = locale === 'de' ? 'German names, cities and values. CSV with German headers and dd.mm.yyyy dates. Oracle writes to the _DE tables. Kafka and PostgreSQL always get English field names and ISO dates.'
    : 'US names, cities and values. CSV with English headers and ISO dates. Oracle writes to the _EN tables.';
  renderSample();
}
const cell = (v, cls = '') => v === null || v === '' ? `<td class="null ${cls}">null</td>` : typeof v === 'number' ? `<td class="n ${cls}">${esc(v)}</td>` : `<td class="${cls}">${esc(v)}</td>`;
const KEY_COLS = ['CustID', 'FirstName', 'LastName', 'DateOfBirth', 'EmailAddress', 'MaritalStatus', 'Governance', 'ContractID', 'PolicyType', 'PremiumAmount', 'PolicyStatus', 'PaymentFrequency'];
let allCols = false;
const shown = rows => Object.keys(rows[0]).filter(k => k !== '_example' && (allCols || KEY_COLS.includes(k)));
const colsNote = rows => { const all = Object.keys(rows[0]).filter(k => k !== '_example').length, n = shown(rows).length;
  return `<div class="cols-note"><span>${allCols ? `All ${all} columns` : `${n} of ${all} columns: the keys and every field a defect can touch`}</span><button type="button" class="chip" data-cols>${allCols ? 'Show key columns' : `Show all ${all} columns`}</button></div>`; };
document.addEventListener('click', e => { if (e.target.closest('[data-cols]')) { allCols = !allCols; renderSample(); renderPreview(); } });
function sampleTable(rows) {
  const cols = shown(rows);
  return `<div class="tablewrap"><table class="data ${allCols ? '' : 'fit'}"><tr><th>Example</th>${cols.map(c => `<th>${esc(c)}</th>`).join('')}</tr>` + rows.map(r => {
    const rule = RULES.find(x => x.flag === r._example), off = rule && pct(rule.key) === 0;
    return `<tr style="${off ? 'opacity:.42' : ''}" title="${off ? 'This rule is at 0 %, such rows will not be generated' : ''}"><td>${rule ? `<span class="pill pill-fail">${rule.flag}</span>` : '<span class="pill pill-ok">clean</span>'}</td>` +
      cols.map(c => cell(r[c], (rule && 'FirstName' in r && c === rule.field ? 'defect' : rule && 'FirstName' in r && c === 'Governance' ? 'flag' : '') + (c === 'EmailAddress' || c === 'Governance' ? ' w' : ''))).join('') + '</tr>';
  }).join('') + '</table></div>' + colsNote(rows);
}
const jsonBlock = (obj, mark) => esc(JSON.stringify(obj, null, 2)).replace(/&quot;([A-Za-z]+)&quot;: /g, (m, k) => `<span class="k">&quot;${k}&quot;</span>: `)
  .split('\n').map(l => mark && mark.some(k => l.includes('&quot;' + k + '&quot;')) ? `<span class="x">${l.replace(/<\/?span[^>]*>/g, '')}</span>` : l).join('\n');
function renderSample() {
  const pane = $('samplePane'); if (!sample) { pane.innerHTML = '<div class="card-pad muted">Loading examples …</div>'; return; }
  const strip = o => Object.fromEntries(Object.entries(o).filter(([k]) => k !== '_example'));
  const active = RULES.find(r => pct(r.key) > 0), bad = active && sample.customers.find(c => c._example === active.flag);
  let html = '', note = 'Three clean customers and one example per defect. Red is the value that is wrong; Governance only names it for the reader and is not meant as input for a rule. Dimmed rows belong to a rule that is at 0 %.';
  if (sampleTab === 'customers') html = sampleTable(sample.customers);
  else if (sampleTab === 'policies') { html = sampleTable(sample.policies); note = 'One policy per customer, joined by CustID. Policies never carry a defect: the defects live on the customer.'; }
  else if (sampleTab === 'kafka') {
    const k = sample.kafka;
    html = `<div class="card-pad stack"><div><div class="lbl">Topic <code>${esc(k.customer_topic)}</code> · key <code>${esc(k.customer_key)}</code> · clean customer</div><pre class="code">${jsonBlock(strip(sample.customers[0]))}</pre></div>` +
      (bad ? `<div><div class="lbl">Same topic · customer with <code>${active.flag}</code></div><pre class="code">${jsonBlock(strip(bad), [active.field, 'Governance'])}</pre></div>` : '') +
      `<div><div class="lbl">Topic <code>${esc(k.policy_topic)}</code> · key <code>${esc(k.policy_key)}</code></div><pre class="code">${jsonBlock(strip(sample.policies[0]))}</pre></div></div>`;
    note = `The message key is the customer id (policies: the contract id), so all changes of one customer stay in one partition. As Avro the same fields are sent with the schemas com.ibm.insurance.Customer and Policy; EmailAddress, MaritalStatus and Governance are nullable. Configured format: ${k.format.toUpperCase()}.`;
  } else if (sampleTab === 'csv') {
    const line = a => a.map(v => /[",\n]/.test(String(v)) ? '"' + String(v).replace(/"/g, '""') + '"' : v).join(',');
    html = `<div class="card-pad stack"><div><div class="lbl">customers.csv</div><pre class="code"><span class="k">${esc(line(sample.csv.customers.header))}</span>\n${esc(line(sample.csv.customers.row))}</pre></div>
      <div><div class="lbl">policies.csv</div><pre class="code"><span class="k">${esc(line(sample.csv.policies.header))}</span>\n${esc(line(sample.csv.policies.row))}</pre></div></div>`;
    note = locale === 'de' ? 'German CSV: translated headers and dates as dd.mm.yyyy. Only the download is localized.' : 'English CSV: headers equal the field names, dates as yyyy-mm-dd.';
  } else {
    const c = bad || sample.customers[0], cols = Object.keys(PG_COL).filter(k => k !== 'CustID');
    const val = v => v === null || v === '' ? 'NULL' : typeof v === 'number' ? v : "'" + String(v).replace(/'/g, "''") + "'";
    const pg = conn && conn.services.find(s => s.id === 'postgres'), sch = pg ? pg.fields.find(f => f.key === 'POSTGRES_SCHEMA').value : 'insurance';
    html = `<div class="card-pad stack"><div><div class="lbl">PostgreSQL${bad ? ` · customer with <code>${active.flag}</code>` : ''}</div><pre class="code"><span class="k">INSERT INTO</span> ${esc(sch)}.customers\n  (cust_id, ${cols.map(k => PG_COL[k]).join(', ')}, locale, source_system)\n<span class="k">VALUES</span>\n  (<span class="c">nextval('${esc(sch)}.customer_seq')</span>, ${cols.map(k => bad && (k === active.field || k === 'Governance') ? `<span class="x">${esc(val(c[k]))}</span>` : esc(val(c[k]))).join(', ')}, '${esc(sample.locale)}', 'postgres');</pre></div></div>`;
    note = 'PostgreSQL and Oracle assign the ids from a sequence, so several pods can write at once; a policy gets the new id of its customer. Oracle uses the same columns in <SCHEMA>.<TABLE>_EN, and German column names in <SCHEMA>.<TABLE>_DE.';
  }
  pane.innerHTML = html; $('sampleNote').textContent = note;
}
let sampleTimer = null;
function loadSample() {
  clearTimeout(sampleTimer);
  sampleTimer = setTimeout(async () => {
    try {
      sample = await post('/api/sample', {locale, age_ranges: {normal: {min: +$('age_min').value || 18, max: +$('age_max').value || 90}}});
      renderSample();
    } catch (e) { $('samplePane').innerHTML = `<div class="card-pad"><div class="note note-bad">${esc(e.message)}</div></div>`; }
  }, 200);
}
RULES.forEach(r => {
  $(r.key).oninput = () => { $(r.key + '_r').value = Math.min(30, pct(r.key)); renderImpact(); };
  $(r.key + '_r').oninput = e => { $(r.key).value = e.target.value; renderImpact(); };
});
$('record_count').oninput = renderImpact;
$('countChips').onclick = e => { const b = e.target.closest('[data-n]'); if (b) { $('record_count').value = b.dataset.n; renderImpact(); } };
$('localeSeg').onclick = e => { const b = e.target.closest('[data-v]'); if (!b) return; locale = b.dataset.v;
  $('localeSeg').querySelectorAll('button').forEach(x => x.classList.toggle('on', x === b)); renderImpact(); loadSample(); };
['age_min', 'age_max'].forEach(id => $(id).oninput = () => { renderImpact(); loadSample(); });
$('sampleTabs').onclick = e => { const b = e.target.closest('[data-t]'); if (!b) return; sampleTab = b.dataset.t;
  $('sampleTabs').querySelectorAll('button').forEach(x => x.classList.toggle('on', x === b)); renderSample(); };

/* ---- generate: job, result, send ---------------------------------------------------------------------------------------- */
function formData(preview) {
  const lo = +$('age_min').value || 18, hi = +$('age_max').value || 90;
  return {locale, record_count: preview ? 10 : count(), quality_rules: Object.fromEntries(RULES.map(r => [r.key, pct(r.key)])),
    age_ranges: {normal: {min: Math.min(lo, hi), max: Math.max(lo, hi)}}};
}
function setStep(name, cls, text) {
  const li = document.querySelector(`#genSteps [data-s="${name}"]`); if (!li) return;
  li.className = cls; if (text != null) { const s = li.querySelector('span'); s.textContent = text; s.title = text; }
}
const setBar = p => { $('bar').style.width = p + '%'; $('progressText').textContent = Math.round(p) + '%'; };
async function startGeneration(preview) {
  clearInterval(poll); $('result').hidden = true; $('sendLog').innerHTML = '';
  $('progress').hidden = false; setBar(0); busy($('genBtn'), true); $('pvBtn').disabled = true;
  setStep('choose', 'done'); setStep('generate', 'busy', 'Running …'); setStep('send', '', 'Pick a target afterwards');
  const done = () => { busy($('genBtn'), false); $('pvBtn').disabled = false; };
  try {
    const s = await post('/generate', formData(preview)); jobId = s.job_id;
    poll = setInterval(async () => {
      try {
        const st = await j('/status/' + jobId); setBar(st.progress);
        if (st.status === 'completed') { clearInterval(poll); done(); $('progress').hidden = true; showJob(st); }
        if (st.status === 'failed') { clearInterval(poll); done(); $('progressText').textContent = 'Generation failed: ' + (st.error || 'see the pod log'); setStep('generate', 'error', st.error || 'Failed, see the pod log'); }
      } catch (e) { clearInterval(poll); done(); $('progressText').textContent = e.message; setStep('generate', 'error', e.message); }
    }, 500);
  } catch (e) { done(); $('progressText').textContent = 'Error: ' + e.message; setStep('generate', 'error', e.message); }
}
let pvData = null, pvTab = 'c';
async function showJob(st) {
  lastJob = st; $('result').hidden = false;
  setStep('generate', 'done', `${fmt(st.customers)} customers, ${fmt(Object.values(st.governance || {}).reduce((a, b) => a + b, 0))} defects`); setStep('send', 'active', 'Pick a target below');
  const gov = st.governance || {};
  $('resultMeta').textContent = `Job ${jobId}, ${locale === 'de' ? 'German' : 'English'} locale`;
  $('kpis').innerHTML = `<div class="kpi"><b>${fmt(st.customers)}</b><span>customers</span></div><div class="kpi"><b>${fmt(st.policies)}</b><span>policies</span></div>` +
    RULES.map(r => `<div class="kpi"><b>${fmt(gov[r.flag] || 0)}</b><span>${r.flag}</span></div>`).join('');
  $('downloads').innerHTML = ['customers', 'policies'].map(k => `<a class="btn btn-sm" href="/download/${jobId}/${k}">${k}.csv</a>`).join('') + `<a class="btn btn-sm" href="/download/${jobId}">ZIP</a>`;
  renderSendTargets();
  pvData = await j(`/preview/${jobId}?limit=10`); renderPreview();
  $('result').scrollIntoView({behavior: 'smooth', block: 'start'});
}
function renderPreview() {
  const rows = pvData ? (pvTab === 'c' ? pvData.customers : pvData.policies) : [];
  const cols = rows.length ? shown(rows) : [];
  $('pvPane').innerHTML = rows.length ? `<div class="tablewrap"><table class="data ${allCols ? '' : 'fit'}"><tr>` + cols.map(k => `<th>${esc(k)}</th>`).join('') + '</tr>' +
    rows.map(r => '<tr>' + cols.map(k => cell(r[k], (k === 'Governance' && r[k] ? 'flag' : '') + (k === 'EmailAddress' || k === 'Governance' ? ' w' : ''))).join('') + '</tr>').join('') + '</table></div>' + colsNote(rows) : '';
}
$('pvTabs').onclick = e => { const b = e.target.closest('[data-t]'); if (!b) return; pvTab = b.dataset.t;
  $('pvTabs').querySelectorAll('button').forEach(x => x.classList.toggle('on', x === b)); renderPreview(); };
function renderSendTargets() {
  const box = $('sendTargets'); if (!box || !conn) return;
  const fmtSel = $('kafkaFormat') ? $('kafkaFormat').value : window.DATAGEN.kafkaDefaultFormat;
  box.innerHTML = ['postgres', 'kafka', 'oracle'].map(id => {
    const svc = conn.services.find(s => s.id === id), p = probes[id], state = p ? p.state : 'checking', can = ['ready', 'attention'].includes(state);
    const why = state === 'disabled' ? 'Switched off.' : state === 'down' ? p.headline : state === 'checking' ? 'Checking …' : '';
    return `<div class="target"><h4>${esc(svc.label)}<span class="pill pill-${state}">${esc(p ? stateLabel(p) : 'Checking')}</span></h4>
      <div class="mono" title="${esc(p ? p.target : '')}">${esc(p ? p.target : '')}</div>
      ${id === 'kafka' ? `<select id="kafkaFormat" onchange="formatWarn()" ${can ? '' : 'disabled'}><option value="json" ${fmtSel === 'json' ? 'selected' : ''}>JSON</option><option value="avro" ${fmtSel === 'avro' ? 'selected' : ''}>Avro with Schema Registry</option></select>` : ''}
      ${can ? '' : `<div class="hint">${esc(why)} <a href="#connections">Connections</a></div>`}
      <button class="btn btn-primary" type="button" id="send_${id}" onclick="send('${id}')" ${can && jobId ? '' : 'disabled'}>Send ${lastJob ? fmt(lastJob.customers) + ' customers' : ''}</button></div>`;
  }).join('');
  formatWarn();
}
function formatWarn() {
  const s = $('kafkaFormat'); if (s) $('formatWarn').hidden = !(window.DATAGEN.kafkaDefaultFormat === 'avro' && s.value === 'json' && !s.disabled);
}
async function send(sink) {
  const btn = $('send_' + sink); busy(btn, true);
  const add = (cls, html) => $('sendLog').insertAdjacentHTML('afterbegin', `<div class="note note-${cls}"><time>${clock()}</time><span>${html}</span></div>`);
  try {
    const r = await post(`/send/${sink}/${jobId}`, sink === 'kafka' ? {message_format: $('kafkaFormat').value} : {});
    add(r.ok ? 'ok' : 'bad', `<b>${esc(sink)}</b>: ${esc(r.message)}${r.errors && r.errors.length ? '<br>' + r.errors.map(esc).join('<br>') : ''}`);
    setStep('send', r.ok ? 'done' : 'error', `${sink}: ${r.ok ? fmt(r.customers) + ' customers delivered' : r.message}`);
  } catch (e) { add('bad', `<b>${esc(sink)}</b>: ${esc(e.message)}`); setStep('send', 'error', `${sink}: ${e.message}`); }
  busy(btn, false);
}

/* ---- live stream ------------------------------------------------------------------------------------------------------ */
function renderStreamSinks() {
  const box = $('streamSinks'); if (!box || !conn) return;
  const checked = new Set([...box.querySelectorAll('input:checked')].map(i => i.value)), first = !box.children.length;
  box.innerHTML = ['postgres', 'kafka', 'oracle'].map(id => {
    const svc = conn.services.find(s => s.id === id), p = probes[id], off = !svc.enabled;
    const on = !off && (first ? id === 'postgres' : checked.has(id));
    return `<label class="switch" title="${off ? 'Switched off under Connections' : ''}" style="${off ? 'opacity:.5' : ''}"><input type="checkbox" class="ssink" value="${id}" ${on ? 'checked' : ''} ${off ? 'disabled' : ''}><span>${esc(svc.label)}${p && p.state === 'down' ? ' <span class="pill pill-down">down</span>' : ''}</span></label>`;
  }).join('');
}
async function streamOnce() {
  const sinks = [...document.querySelectorAll('.ssink:checked')].map(c => c.value), log = $('streamLog');
  const add = (cls, html) => { if (log.firstElementChild && log.firstElementChild.tagName === 'P') log.innerHTML = '';
    log.insertAdjacentHTML('afterbegin', `<div class="note note-${cls}"><time>${clock()}</time><span>${html}</span></div>`); while (log.children.length > 30) log.lastChild.remove(); };
  if (!sinks.length) return add('warn', 'Select at least one target.');
  busy($('streamBtn'), true);
  try {
    const r = await post('/api/stream/run', {sinks, customers: parseInt($('sCust').value) || 0, updates: parseInt($('sUpd').value) || 0});
    add(r.ok ? 'ok' : 'bad', `<b>+${r.customers} customers, ${r.updates} updates, ${r.deleted || 0} trimmed</b> in ${r.duration_ms} ms on ${esc(r.pod)}<br>` +
      r.results.map(x => `${esc(x.sink)}: ${x.ok ? 'ok' : 'failed'}, ${esc(x.message)}`).join('<br>'));
  } catch (e) { add('bad', esc(e.message)); }
  busy($('streamBtn'), false);
}
function toggleAuto() {
  if (autoTimer) { clearInterval(autoTimer); autoTimer = null; $('autoBtn').textContent = 'Repeat every 10 s'; $('autoHint').textContent = ''; return; }
  streamOnce(); autoTimer = setInterval(streamOnce, 10000); $('autoBtn').textContent = 'Stop repeating'; $('autoHint').textContent = 'Runs while this tab stays open.';
}

/* ---- validate, runs ---------------------------------------------------------------------------------------------------- */
async function validate() {
  busy($('valBtn'), true); $('valSummary').innerHTML = '<p class="muted">Running the checks, this takes up to a minute …</p>'; $('valCard').hidden = true;
  try {
    const r = await j('/api/validate?canary=' + $('canary').checked);
    $('valSummary').innerHTML = `<div class="kpi"><b style="color:var(--${r.ok ? 'ok' : 'bad'})">${r.ok ? 'Passed' : 'Failed'}</b><span>${r.duration_ms} ms on ${esc(r.pod)}</span></div>` +
      [['pass', 'passed'], ['warn', 'warnings'], ['fail', 'failed'], ['skip', 'skipped']].map(([k, l]) => `<div class="kpi"><b>${r.counts[k]}</b><span>${l}</span></div>`).join('');
    let last = '', rows = '<tr><th>Area</th><th>Check</th><th>Result</th><th>Detail</th></tr>';
    r.checks.forEach(c => { rows += `<tr><td>${c.group !== last ? `<b>${esc(c.group.replace('_', ' '))}</b>` : ''}</td><td class="mono">${esc(c.name)}</td><td><span class="pill pill-${c.status}">${c.status}</span></td><td class="wrap">${esc(c.detail)}</td></tr>`; last = c.group; });
    $('valTable').innerHTML = rows; $('valCard').hidden = false;
  } catch (e) { $('valSummary').innerHTML = `<div class="note note-bad">${esc(e.message)}</div>`; }
  busy($('valBtn'), false);
}
async function loadRuns() {
  try {
    const r = await j('/api/runs?limit=40');
    $('runStats').innerHTML = r.stats ? `<div class="kpi"><b>${fmt(r.stats.customers)}</b><span>customers in PostgreSQL</span></div><div class="kpi"><b>${fmt(r.stats.policies)}</b><span>policies</span></div>
      <div class="kpi"><b>${fmt(r.stats.runs_last_hour)}</b><span>rounds in the last hour</span></div><div class="kpi"><b style="${r.stats.failed_last_hour ? 'color:var(--bad)' : ''}">${fmt(r.stats.failed_last_hour)}</b><span>failed</span></div>`
      : `<div class="note">${r.error ? esc(r.error) : 'PostgreSQL is switched off, so there is no run history. Enable it under <a href="#connections">Connections</a>.'}</div>`;
    $('runTable').innerHTML = '<tr><th>#</th><th>Started</th><th>Pod</th><th>Trigger</th><th>Targets</th><th>Customers</th><th>Updates</th><th>ms</th><th>Result</th><th>Error</th></tr>' +
      r.runs.map(x => `<tr><td class="n">${x.run_id}</td><td>${new Date(x.started_at).toLocaleTimeString()}</td><td class="mono">${esc(x.pod)}</td><td>${esc(x.trigger)}</td><td>${esc(x.sinks)}</td><td class="n">${x.customers}</td><td class="n">${x.updates}</td><td class="n">${x.duration_ms}</td><td><span class="pill pill-${x.ok ? 'pass' : 'fail'}">${x.ok ? 'ok' : 'failed'}</span></td><td class="wrap">${esc(x.error)}</td></tr>`).join('');
  } catch (e) { $('runStats').innerHTML = `<div class="note note-bad">${esc(e.message)}</div>`; }
}

/* ---- toast, start ------------------------------------------------------------------------------------------------------ */
function toast(text) {
  const t = document.createElement('div'); t.className = 'toast'; t.textContent = text; document.body.appendChild(t);
  setTimeout(() => t.classList.add('out'), 2600); setTimeout(() => t.remove(), 3000);
}
route(); renderImpact(); loadSample();
loadConnections().then(() => runProbe());
setInterval(() => { if (document.visibilityState === 'visible' && $('drawer').hidden) loadConnections().then(() => runProbe()); }, 60000);
