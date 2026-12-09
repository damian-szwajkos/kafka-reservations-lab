// Kafka Flow Lab: draws the records the app reports (via /api/flow/stream) onto partition lanes,
// and polls the broker (via /api/playground/*) for offsets, lag and partition ownership.
const CELLS_PER_LANE = 14;
const GROUP_COLORS = {
  'availability-service': 'var(--g-availability)',
  'reservation-service': 'var(--g-reservation)',
  'notification-service': 'var(--g-notification)',
  'dlt-inspector': 'var(--g-dlt)',
};
const TOPIC_COLORS = {
  'reservation.requested': 'var(--g-availability)',
  'reservation.status': 'var(--g-reservation)',
  'reservation.requested.DLT': 'var(--g-dlt)',
  'reservation.status.DLT': 'var(--g-dlt)',
};

const lanes = new Map();      // "topic#p" -> Map(offset -> cell)
const topicMeta = new Map();  // topic -> [{partition, endOffset}]
let listeners = {};

const $ = (sel) => document.querySelector(sel);
const byId = (id) => document.getElementById(id);
const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const shortId = (id) => (id || '').slice(0, 8);

async function api(path, options = {}) {
  const res = await fetch(path, { headers: { 'Content-Type': 'application/json' }, ...options });
  const text = await res.text();
  const body = text ? JSON.parse(text) : null;
  if (!res.ok) throw new Error(body?.error || body?.detail || res.statusText);
  return body;
}

// ---------- topics & lanes ----------
function lane(topic, partition) {
  const key = `${topic}#${partition}`;
  if (!lanes.has(key)) lanes.set(key, new Map());
  return lanes.get(key);
}

function renderTopic(topic) {
  const el = byId(`topic-${topic}`);
  const parts = topicMeta.get(topic) || [];
  if (!el) return;
  el.style.borderLeftColor = TOPIC_COLORS[topic];
  el.innerHTML = `
    <div class="card-head"><strong>${esc(topic)}</strong>
      <span class="meta">${parts.length} partitions · last ${CELLS_PER_LANE} offsets per partition</span></div>
    ${parts.map((p) => `
      <div class="lane" id="lane-${esc(topic)}-${p.partition}">
        <span class="lane-name">P${p.partition}</span>
        <div class="cells"></div>
        <span class="lane-end" title="log end offset: the offset the next record will get">end ${p.endOffset}</span>
      </div>`).join('')}`;
  parts.forEach((p) => renderLane(topic, p.partition));
}

function renderLane(topic, partition, newOffset) {
  const row = byId(`lane-${topic}-${partition}`);
  if (!row) return;
  const cells = [...lane(topic, partition).values()].sort((a, b) => a.offset - b.offset).slice(-CELLS_PER_LANE);
  row.querySelector('.cells').innerHTML = cells.map((c) => `
    <div class="cell ${c.failedBy.size ? 'failed' : ''} ${c.offset === newOffset ? 'new' : ''}"
         title="${esc(`offset ${c.offset} · key ${c.key ?? '∅'}\n${c.summary ?? ''}${
           c.consumedBy.size ? `\nprocessed by: ${[...c.consumedBy].join(', ')}` : ''}${
           c.failedBy.size ? `\nfailed in: ${[...c.failedBy].join(', ')} (${c.failures}×)` : ''}`)}">
      <span>${c.offset}</span>
      <span class="dots">${[...c.consumedBy].map((g) => `<i class="dot" style="background:${GROUP_COLORS[g] || 'var(--muted)'}"></i>`).join('')}</span>
    </div>`).join('');
  const meta = (topicMeta.get(topic) || []).find((p) => p.partition === partition);
  if (meta) row.querySelector('.lane-end').textContent = `end ${meta.endOffset}`;
}

function onFlow(ev) {
  appendLog(ev);
  if (ev.topic == null || ev.partition == null || ev.offset == null) return;
  const cells = lane(ev.topic, ev.partition);
  let cell = cells.get(ev.offset);
  if (!cell) {
    if (ev.kind !== 'PRODUCED') return; // an old record from before the page was opened
    cell = { offset: ev.offset, key: ev.key, summary: ev.summary, consumedBy: new Set(), failedBy: new Set(), failures: 0 };
    cells.set(ev.offset, cell);
    const meta = (topicMeta.get(ev.topic) || []).find((p) => p.partition === ev.partition);
    if (meta) meta.endOffset = Math.max(meta.endOffset, ev.offset + 1);
    // keep memory bounded
    if (cells.size > CELLS_PER_LANE * 3) cells.delete(Math.min(...cells.keys()));
  }
  if (ev.kind === 'CONSUMED') cell.consumedBy.add(ev.group);
  if (ev.kind === 'FAILED') { cell.failedBy.add(ev.group); cell.failures += 1; }
  renderLane(ev.topic, ev.partition, ev.kind === 'PRODUCED' ? ev.offset : undefined);
}

// ---------- groups ----------
function renderGroup(g) {
  const el = byId(`group-${g.group}`);
  if (!el) return;
  const l = listeners[g.group] || {};
  const paused = l.pauseRequested || l.paused;
  const maxLag = Math.max(10, ...g.partitions.map((p) => p.lag));
  el.style.setProperty('--gc', GROUP_COLORS[g.group]);
  el.innerHTML = `
    <div class="card-head">
      <strong style="color:${GROUP_COLORS[g.group]}">${esc(g.group)}</strong>
      <span class="meta"><span class="state">${esc(g.state)}</span> · ${g.members} member${g.members === 1 ? '' : 's'}
        · lag <b>${g.totalLag}</b>${l.running === false ? ' · <b>stopped</b>' : paused ? ' · <b>paused</b>' : ''}</span>
      <span class="actions">
        <button class="small" data-listener="${esc(g.group)}" data-action="${paused ? 'resume' : 'pause'}">${paused ? 'Resume' : 'Pause'}</button>
        <button class="small" data-listener="${esc(g.group)}" data-action="${l.running === false ? 'start' : 'stop'}">${l.running === false ? 'Start' : 'Stop'}</button>
        <button class="small" data-listener="${esc(g.group)}" data-action="rewind" title="Reset committed offsets to the beginning and re-read everything">Rewind</button>
      </span>
    </div>
    ${g.partitions.map((p) => `
      <div class="prow" title="committed = next offset this group will read">
        <span class="lane-name">${g.partitions.some((x) => x.topic !== p.topic) ? esc(p.topic.replace('reservation.', '').replace('.DLT', '·DLT ')) : ''}P${p.partition}</span>
        <span class="owner ${p.owner ? '' : 'none'}">${p.owner ? esc(p.owner) : 'no consumer assigned'}</span>
        <span class="nums">${p.committed ?? '–'}/${p.endOffset} · lag ${p.lag}</span>
      </div>
      <div class="lagbar" aria-hidden="true"><span style="width:${(p.lag / maxLag) * 100}%"></span></div>`).join('')}`;
}

// ---------- side panels ----------
function renderReservations(list) {
  byId('res-count').textContent = list.length ? `(${list.length})` : '';
  byId('reservations').innerHTML = list.slice(0, 60).map((r) => `
    <li><span class="chip ${r.status}">${r.status}</span> <b>${esc(r.guest)}</b> · ${esc(r.resourceId)} · ${esc(r.date)}
      <div class="sub">${shortId(r.id)}${r.reason ? ` · ${esc(r.reason)}` : ''}</div></li>`).join('') || '<li class="sub">None yet</li>';
}

function renderAvailability(resources) {
  byId('availability').innerHTML = resources.map((r) => {
    const days = Object.entries(r.bookings);
    return `<li><b>${esc(r.id)}</b> <span class="sub">capacity ${r.capacity}/day</span>
      <div class="sub">${days.length ? days.map(([d, b]) => `${esc(d)}: ${b.length}/${r.capacity} (${b.map((x) => esc(x.guest)).join(', ')})`).join('<br>') : 'no bookings'}</div></li>`;
  }).join('');
}

function renderDlt(letters) {
  byId('dlt').innerHTML = letters.slice(0, 20).map((d) => `
    <li><b>${esc(d.topic)}</b> <span class="sub">P${d.partition}@${d.offset}</span>
      <div class="sub">from ${esc(d.originalTopic)} P${esc(d.originalPartition)}@${esc(d.originalOffset)}</div>
      <div class="sub">${esc((d.exception || '').split('.').pop())}: ${esc(d.message)}</div></li>`).join('') || '<li class="sub">Empty. Try the failing guest or the poison pill.</li>';
}

function appendLog(ev) {
  const li = document.createElement('li');
  li.className = ev.kind;
  const where = ev.topic != null ? `${ev.topic}-P${ev.partition}@${ev.offset}` : '';
  li.innerHTML = `<span>${new Date(ev.at).toLocaleTimeString()}</span><span class="kind">${ev.kind}</span>
    <span class="text">${esc(where)}${ev.group ? ` <b>[${esc(ev.group)}]</b>` : ''}${ev.key ? ` key=${esc(ev.key.length > 12 ? shortId(ev.key) : ev.key)}` : ''} ${esc(ev.summary)}</span>`;
  const log = byId('log');
  log.prepend(li);
  while (log.children.length > 150) log.lastChild.remove();
}

// ---------- polling ----------
async function refreshTopics() {
  const topics = await api('/api/playground/topics');
  topics.forEach((t) => {
    topicMeta.set(t.name, t.partitions.map((p) => ({ partition: p.partition, endOffset: p.endOffset })));
    renderTopic(t.name);
  });
}

async function poll() {
  const [groups, ls, res, avail] = await Promise.allSettled([
    api('/api/playground/groups'), api('/api/playground/listeners'), api('/api/reservations'), api('/api/availability'),
  ]);
  if (ls.status === 'fulfilled') listeners = Object.fromEntries(ls.value.map((l) => [l.id, l]));
  if (groups.status === 'fulfilled') {
    groups.value.forEach(renderGroup);
    setBroker(true);
  } else {
    setBroker(false, groups.reason.message);
  }
  if (res.status === 'fulfilled') renderReservations(res.value);
  if (avail.status === 'fulfilled') renderAvailability(avail.value);
}

function setBroker(ok, message) {
  const b = byId('broker');
  b.className = `badge ${ok ? 'ok' : 'bad'}`;
  b.textContent = ok ? 'broker connected' : 'broker unreachable';
  const err = byId('error');
  err.hidden = ok;
  if (!ok) err.textContent = `Can't reach Kafka: ${message}. Is "docker compose up -d" running?`;
}

// ---------- actions ----------
function tomorrow(offset = 1) {
  const d = new Date();
  d.setDate(d.getDate() + offset);
  return d.toISOString().slice(0, 10);
}

const scenarios = {
  ordering: () => api(`/api/playground/burst?count=3&resourceId=room-b&date=${tomorrow(7)}&guest=Racer`, { method: 'POST' }),
  burst: () => api('/api/playground/burst?count=30', { method: 'POST' }),
  flaky: () => api('/api/reservations', { method: 'POST', body: JSON.stringify({ resourceId: 'desk-7', date: tomorrow(), guest: 'flaky Grace' }) }),
  fail: () => api('/api/reservations', { method: 'POST', body: JSON.stringify({ resourceId: 'room-a', date: tomorrow(), guest: 'fail Ken' }) }),
  poison: () => api('/api/playground/poison-pill', { method: 'POST' }),
};

function wire() {
  byId('date').value = tomorrow();
  byId('book').addEventListener('submit', async (e) => {
    e.preventDefault();
    const body = Object.fromEntries(new FormData(e.target));
    await run(() => api('/api/reservations', { method: 'POST', body: JSON.stringify(body) }));
  });
  document.querySelectorAll('[data-scenario]').forEach((b) =>
    b.addEventListener('click', () => run(scenarios[b.dataset.scenario])));
  document.addEventListener('click', (e) => {
    const b = e.target.closest('[data-listener]');
    if (b) run(() => api(`/api/playground/listeners/${b.dataset.listener}/${b.dataset.action}`, { method: 'POST' }).then(poll));
  });
  const delay = byId('delay');
  delay.addEventListener('input', () => { byId('delay-out').textContent = `${delay.value} ms`; });
  delay.addEventListener('change', () => run(() => api('/api/availability/settings', { method: 'PUT', body: JSON.stringify({ processingDelayMs: Number(delay.value) }) })));
  byId('idempotent').addEventListener('change', (e) => run(() => api('/api/availability/settings', { method: 'PUT', body: JSON.stringify({ idempotent: e.target.checked }) })));
  byId('reset-availability').addEventListener('click', () => run(() => api('/api/availability/reset', { method: 'POST' })));
}

async function run(fn) {
  try { await fn(); } catch (err) { alert(err.message); }
}

async function init() {
  wire();
  const [resources, settings] = await Promise.all([api('/api/availability'), api('/api/availability/settings')]);
  byId('resource').innerHTML = resources.map((r) => `<option>${esc(r.id)}</option>`).join('');
  byId('delay').value = settings.processingDelayMs;
  byId('delay-out').textContent = `${settings.processingDelayMs} ms`;
  byId('idempotent').checked = settings.idempotent;

  try { await refreshTopics(); } catch (err) { setBroker(false, err.message); }
  (await api('/api/flow?limit=400')).forEach(onFlow);

  const source = new EventSource('/api/flow/stream');
  source.addEventListener('flow', (e) => onFlow(JSON.parse(e.data)));

  await poll();
  setInterval(poll, 1000);
  setInterval(() => api('/api/playground/dlt').then(renderDlt).catch(() => {}), 2000);
  setInterval(() => refreshTopics().catch(() => {}), 10000);
  api('/api/playground/dlt').then(renderDlt).catch(() => {});
}

init();
