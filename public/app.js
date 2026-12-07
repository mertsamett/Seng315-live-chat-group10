'use strict';

// User interface - plain JavaScript, no build step.
// Every action uses the REST API; the open room receives live updates through
// Server-Sent Events (GET /api/rooms/:id/events). The band at the top draws the
// message pipeline and animates each message on its way:
//   browser --POST 202--> Redis Stream --XREADGROUP--> consumer group --INSERT/XACK--> PostgreSQL --SSE--> browsers
//                                                          \--> dead-letter stream (failed)

const state = {
  users: [],
  rooms: [],
  userId: null, // the user of THIS tab (sessionStorage), so two tabs can be two people
  room: null, // currently opened room (with members)
  events: null, // EventSource for the open room
  pollTimer: null,
  openSeq: 0, // increases on every room click; only the latest click is applied
  roomToken: 0, // increases when another room is shown; late answers for an older room are ignored
  sending: false,
  recs: new Map(), // streamId -> { msg, status: 'stored'|'queued'|'failed', error, startedAt, ms }
  order: [], // streamIds in display order
  selected: null, // streamId shown in the inspector
  unseenLog: 0,
};

const $ = (id) => document.getElementById(id);
const SVG_NS = 'http://www.w3.org/2000/svg';
const ICONS = {
  check: '<path d="M3.5 8.5l3 3 6-7"/>',
  clock: '<circle cx="8" cy="8" r="5.5"/><path d="M8 5v3.2l2 1.3"/>',
  x: '<path d="M4.5 4.5l7 7M11.5 4.5l-7 7"/>',
  copy: '<rect x="5.5" y="5.5" width="8" height="8" rx="1.5"/><path d="M3 10.5V3.5a1 1 0 0 1 1-1h6.5"/>',
};
const AVATAR_COLORS = ['#2f6fed', '#1f9d55', '#b97c0c', '#d64545', '#0e7490', '#6d4fc2', '#4a5266'];

// ---------- small helpers ----------
function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined && text !== null) node.textContent = text;
  return node;
}

function icon(name) {
  const svg = document.createElementNS(SVG_NS, 'svg');
  svg.setAttribute('viewBox', '0 0 16 16');
  svg.setAttribute('aria-hidden', 'true');
  svg.innerHTML = ICONS[name]; // constant markup defined above
  return svg;
}

function avatar(user) {
  const node = el('span', 'avatar');
  if (!user) { node.textContent = '?'; return node; }
  const words = String(user.displayName || user.username).trim().split(/\s+/);
  node.textContent = words.slice(0, 2).map((w) => w[0]).join('').toLocaleUpperCase();
  node.style.setProperty('--c', AVATAR_COLORS[user.id % AVATAR_COLORS.length]);
  return node;
}

async function api(method, url, body) {
  const res = await fetch(url, {
    method,
    headers: body ? { 'Content-Type': 'application/json' } : {},
    body: body ? JSON.stringify(body) : undefined,
  });
  if (res.status === 204) return null;
  const json = await res.json().catch(() => ({}));
  if (!res.ok && res.status !== 202) {
    const err = json.error || {};
    const detail = err.details ? ` (${err.details.map((d) => d.message).join('; ')})` : '';
    throw new Error(`${err.message || res.statusText}${detail}`);
  }
  return json.data !== undefined ? json.data : json;
}

function toast(text, type = 'info') {
  const node = el('div', `toast ${type}`, text);
  $('toasts').appendChild(node);
  setTimeout(() => node.remove(), 5000);
}

const store = {
  get(area, key) { try { return window[area].getItem(key); } catch { return null; } },
  set(area, key, value) { try { window[area].setItem(key, value); } catch { /* storage not available */ } },
};

function formatTime(iso) {
  return new Date(iso).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
}
function formatClock(iso) {
  return new Date(iso).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false });
}

const userById = (id) => state.users.find((u) => u.id === id) || null;
const me = () => userById(state.userId);
const isMember = () => Boolean(state.room && state.userId && state.room.members.some((m) => m.id === state.userId));

// ---------- event log ----------
function log(tag, parts) {
  const list = $('log');
  const idle = list.querySelector('.idle');
  if (idle) idle.remove();
  const li = el('li');
  li.dataset.tag = tag;
  const txt = el('span', 'txt');
  for (const part of [].concat(parts)) {
    txt.append(typeof part === 'string' ? document.createTextNode(part) : el('b', '', part.b));
  }
  li.append(el('span', 't', formatClock(new Date())), el('span', 'tag', tag), txt);
  list.appendChild(li);
  while (list.children.length > 120) list.firstElementChild.remove();
  list.scrollTop = list.scrollHeight;
  if ($('tab-log').getAttribute('aria-selected') !== 'true') {
    state.unseenLog += 1;
    $('log-count').textContent = `(${state.unseenLog})`;
  }
}

function resetLog() {
  $('log').replaceChildren(el('li', 'idle', 'Nothing yet. Send a message and its XADD, SSE and status events appear here.'));
}

// ---------- side panel tabs ----------
function selectTab(name) {
  const tabs = { inspect: [$('tab-inspect'), $('panel-inspect')], log: [$('tab-log'), $('panel-log')] };
  for (const [key, [tab, panel]] of Object.entries(tabs)) {
    const on = key === name;
    tab.setAttribute('aria-selected', String(on));
    tab.tabIndex = on ? 0 : -1;
    panel.hidden = !on;
  }
  if (name === 'log') {
    state.unseenLog = 0;
    $('log-count').textContent = '';
    $('log').scrollTop = $('log').scrollHeight;
  }
}
$('tab-inspect').addEventListener('click', () => selectTab('inspect'));
$('tab-log').addEventListener('click', () => selectTab('log'));
document.querySelector('.side-tabs').addEventListener('keydown', (e) => {
  if (e.key !== 'ArrowLeft' && e.key !== 'ArrowRight') return;
  const next = $('tab-inspect').getAttribute('aria-selected') === 'true' ? 'log' : 'inspect';
  selectTab(next);
  $(next === 'log' ? 'tab-log' : 'tab-inspect').focus();
});
$('clear-log').addEventListener('click', resetLog);

// ---------- pipeline band ----------
const NEXT_NODE = { post: 'stream', read: 'group', insert: 'pg', sse: 'clients', dead: 'dead' };

function ping(nodeName, kind) {
  const node = document.querySelector(`.pipeline [data-node="${nodeName}"]`);
  if (!node) return;
  const cls = kind === 'ok' ? 'ping-ok' : kind === 'bad' ? 'ping-bad' : 'ping';
  node.classList.add(cls);
  setTimeout(() => node.classList.remove(cls), 650);
}

// Sends a packet along the given edges one after another.
function fire(edges, kind = '') {
  edges.forEach((name, i) => {
    setTimeout(() => {
      const edge = document.querySelector(`.pipeline [data-edge="${name}"]`);
      if (!edge) return;
      const packet = el('span', `packet ${kind}`);
      packet.addEventListener('animationend', () => {
        packet.remove();
        ping(NEXT_NODE[name], kind);
      });
      edge.appendChild(packet);
    }, i * 420);
  });
}

function setPipeline(key, value) {
  document.querySelectorAll(`.pipeline [data-k="${key}"]`).forEach((node) => { node.textContent = value; });
}

function setSse(mode) {
  const node = $('pl-sse');
  node.className = `node-v ${mode}`;
  node.textContent = mode === 'live' ? 'SSE connected' : mode === 'polling' ? 'polling every 4 s' : 'not connected';
}

function renderPipelineContext() {
  const user = me();
  $('pl-tab').textContent = user ? `@${user.username}` : 'this tab';
  $('pl-room').textContent = state.room ? `#${state.room.name}` : '–';
  let stored = 0;
  state.recs.forEach((r) => { if (r.status === 'stored') stored += 1; });
  $('pl-rows').textContent = state.room ? stored : '–';
}

async function refreshStreamInfo() {
  try {
    const info = await api('GET', '/api/stream/info');
    const group = info.consumerGroup;
    setPipeline('stream', info.stream);
    setPipeline('length', info.length);
    setPipeline('group', group ? group.name : 'no group');
    setPipeline('pending', group ? group.pending : '–');
    setPipeline('consumers', group ? group.consumers : '–');
    setPipeline('dead', info.deadLetter.length);
    document.querySelector('[data-node="group"]').classList.toggle('warn', Boolean(group && group.pending > 0));
    document.querySelector('[data-node="dead"]').classList.toggle('bad', info.deadLetter.length > 0);
  } catch {
    ['length', 'pending', 'consumers', 'dead'].forEach((k) => setPipeline(k, '–'));
  }
}

async function refreshHealth() {
  let services = { api: 'down', database: 'down', redis: 'down' };
  try {
    const res = await fetch('/api/health');
    services = (await res.json()).services;
  } catch { /* API unreachable */ }
  document.querySelectorAll('#health li').forEach((li) => {
    li.className = services[li.dataset.service] === 'up' ? 'up' : 'down';
  });
}

// ---------- identity (per tab) ----------
async function loadUsers() {
  state.users = await api('GET', '/api/users');
}

function renderMe() {
  const user = me();
  const badge = avatar(user);
  badge.id = 'me-avatar';
  badge.setAttribute('aria-hidden', 'true');
  $('me-avatar').replaceWith(badge);
  $('me-name').textContent = user ? user.displayName : 'choose user';
  $('me-btn').setAttribute('aria-label', user ? `This tab chats as ${user.displayName}. Change user` : 'Choose who chats in this tab');
}

function setIdentity(userId) {
  state.userId = userId;
  store.set('sessionStorage', 'chat.tabUser', userId || '');
  if (userId) store.set('localStorage', 'chat.lastUser', userId);
  renderMe();
  renderRoomBar();
  renderFeed();
  renderInspector();
  renderPipelineContext();
}

function renderWhoList() {
  const list = $('who-list');
  list.replaceChildren();
  const last = Number(store.get('localStorage', 'chat.lastUser'));
  for (const user of state.users) {
    const li = el('li');
    const pick = el('button', 'who-pick');
    pick.type = 'button';
    if (user.id === state.userId) pick.setAttribute('aria-current', 'true');
    pick.append(avatar(user), el('span', '', user.displayName), el('span', 'h', user.id === last && user.id !== state.userId ? `@${user.username} · last used` : `@${user.username}`));
    pick.addEventListener('click', () => {
      setIdentity(user.id);
      $('who-dialog').close();
      log('info', ['this tab is now ', { b: `@${user.username}` }]);
    });
    const tab = el('a', 'who-tab', 'new tab');
    tab.href = `/?as=${encodeURIComponent(user.username)}`;
    tab.target = '_blank';
    tab.rel = 'noopener';
    tab.setAttribute('aria-label', `Open a new tab as ${user.displayName}`);
    li.append(pick, tab);
    list.appendChild(li);
  }
}

function openWho() {
  renderWhoList();
  $('register-error').hidden = true;
  if (!$('who-dialog').open) $('who-dialog').showModal();
}
$('me-btn').addEventListener('click', openWho);

$('register-form').addEventListener('submit', async (e) => {
  e.preventDefault();
  const error = $('register-error');
  try {
    const user = await api('POST', '/api/users', {
      username: $('reg-username').value.trim(),
      displayName: $('reg-display').value.trim(),
    });
    await loadUsers();
    e.target.reset();
    error.hidden = true;
    setIdentity(user.id);
    $('who-dialog').close();
    log('info', ['user created ', { b: `@${user.username}` }]);
    toast(`Welcome, ${user.displayName}!`, 'success');
  } catch (err) {
    error.textContent = err.message;
    error.hidden = false;
  }
});

// Identity of this tab: ?as=username link, then this tab's earlier choice.
function resolveIdentity() {
  const asName = new URLSearchParams(location.search).get('as');
  const fromLink = asName && state.users.find((u) => u.username === asName);
  const saved = Number(store.get('sessionStorage', 'chat.tabUser'));
  const id = fromLink ? fromLink.id : saved && userById(saved) ? saved : null;
  if (id) setIdentity(id);
  else openWho();
}

// ---------- rooms ----------
async function loadRooms() {
  state.rooms = await api('GET', '/api/rooms');
  const tabs = $('room-tabs');
  tabs.replaceChildren();
  for (const room of state.rooms) {
    const tab = el('button', 'room-tab');
    tab.type = 'button';
    tab.setAttribute('role', 'tab');
    tab.dataset.id = room.id;
    const on = Boolean(state.room && state.room.id === room.id);
    tab.setAttribute('aria-selected', String(on));
    tab.tabIndex = on || (!state.room && room === state.rooms[0]) ? 0 : -1;
    const n = el('span', 'n', String(room.memberCount));
    n.title = `${room.memberCount} member${room.memberCount === 1 ? '' : 's'}`;
    tab.append(el('span', 'hash', '#'), document.createTextNode(room.name), n);
    tab.addEventListener('click', () => openRoom(room.id));
    tabs.appendChild(tab);
  }
}

$('room-tabs').addEventListener('keydown', (e) => {
  if (e.key !== 'ArrowLeft' && e.key !== 'ArrowRight') return;
  const tabs = [...$('room-tabs').children];
  const i = tabs.indexOf(document.activeElement);
  if (i < 0) return;
  const next = tabs[(i + (e.key === 'ArrowRight' ? 1 : tabs.length - 1)) % tabs.length];
  next.focus();
  next.click();
});

function markActiveTab() {
  document.querySelectorAll('.room-tab').forEach((tab) => {
    const on = Boolean(state.room) && Number(tab.dataset.id) === state.room.id;
    tab.setAttribute('aria-selected', String(on));
    tab.tabIndex = on ? 0 : -1;
  });
}

$('new-room-btn').addEventListener('click', () => {
  if (!state.userId) { toast('Choose who you are first', 'error'); openWho(); return; }
  $('room-error').hidden = true;
  $('room-dialog').showModal();
});

$('room-form').addEventListener('submit', async (e) => {
  e.preventDefault();
  const error = $('room-error');
  try {
    const room = await api('POST', '/api/rooms', {
      name: $('room-name').value.trim(),
      description: $('room-desc-input').value.trim(),
      createdBy: state.userId,
    });
    e.target.reset();
    error.hidden = true;
    $('room-dialog').close();
    await loadRooms();
    await openRoom(room.id);
    log('info', ['room created ', { b: `#${room.name}` }]);
    toast(`Room #${room.name} created`, 'success');
  } catch (err) {
    error.textContent = err.message;
    error.hidden = false;
  }
});

// Opening a room loads its details and history and subscribes to its live events.
// Only the latest click is applied, so rooms never mix. The current room (and its
// live connection) is replaced only when the new room has loaded.
async function openRoom(roomId) {
  const seq = ++state.openSeq;
  let room;
  let messages;
  try {
    [room, messages] = await Promise.all([
      api('GET', `/api/rooms/${roomId}`),
      api('GET', `/api/rooms/${roomId}/messages?limit=100`),
    ]);
  } catch (err) {
    if (seq === state.openSeq) toast(err.message, 'error');
    return;
  }
  if (seq !== state.openSeq) return; // another room was clicked in the meantime
  const token = ++state.roomToken;
  state.room = room;
  state.selected = null;
  store.set('sessionStorage', 'chat.room', room.id);
  markActiveTab();
  setRecords(messages);
  renderRoomBar();
  renderFeed();
  renderInspector();
  renderPipelineContext();
  subscribe(roomId, token); // closes the previous room's connection
}

function renderRoomBar() {
  const room = state.room;
  const title = $('room-title');
  title.replaceChildren();
  if (room) title.append(el('span', 'hash', '#'), document.createTextNode(room.name));
  else title.textContent = 'No room selected';
  $('room-desc').textContent = room ? room.description || 'No description' : 'Pick a room from the tabs above.';

  const avatars = $('room-avatars');
  avatars.replaceChildren();
  if (room) room.members.slice(0, 5).forEach((m) => avatars.appendChild(avatar(m)));
  $('room-members').textContent = room
    ? `${room.members.length} member${room.members.length === 1 ? '' : 's'}`
    : '';
  $('room-members').title = room ? room.members.map((m) => m.displayName).join(', ') : '';

  const member = isMember();
  $('leave-btn').hidden = !member;
  $('composer').hidden = !member;
  $('composer-hint').hidden = !member;
  $('join-bar').hidden = !room || member;
  if (room && !member) {
    const user = me();
    $('join-text').textContent = user
      ? `You are reading #${room.name} as ${user.displayName}. Join to write here.`
      : `Choose who you are in this tab to write in #${room.name}.`;
    $('join-btn').textContent = user ? `Join #${room.name}` : 'Choose user';
  }
  if (member) $('message-input').placeholder = `Message #${room.name}`;
}

$('join-btn').addEventListener('click', async () => {
  if (!state.userId) return openWho();
  try {
    const roomId = state.room.id;
    const token = state.roomToken;
    await api('POST', `/api/rooms/${roomId}/members`, { userId: state.userId });
    const room = await api('GET', `/api/rooms/${roomId}`);
    loadRooms().then(markActiveTab);
    if (token !== state.roomToken) return; // the user opened another room meanwhile
    state.room = room;
    renderRoomBar();
    $('message-input').focus();
    log('info', ['joined ', { b: `#${room.name}` }]);
  } catch (err) {
    toast(err.message, 'error');
  }
});

$('leave-btn').addEventListener('click', async () => {
  try {
    const roomId = state.room.id;
    const token = state.roomToken;
    await api('DELETE', `/api/rooms/${roomId}/members/${state.userId}`);
    const room = await api('GET', `/api/rooms/${roomId}`);
    loadRooms().then(markActiveTab);
    if (token !== state.roomToken) return;
    state.room = room;
    renderRoomBar();
    log('info', ['left ', { b: `#${room.name}` }]);
    toast(`You left #${room.name}`);
  } catch (err) {
    toast(err.message, 'error');
  }
});

// ---------- messages (records + feed) ----------
function setRecords(messages) {
  state.recs = new Map();
  state.order = [];
  for (const msg of messages) {
    state.recs.set(msg.streamId, { msg, status: 'stored' });
    state.order.push(msg.streamId);
  }
}

function addRecord(rec) {
  state.recs.set(rec.msg.streamId, rec);
  state.order.push(rec.msg.streamId);
  const feed = $('feed');
  const empty = feed.querySelector('.feed-empty');
  if (empty) empty.remove();
  const nearBottom = feed.scrollHeight - feed.scrollTop - feed.clientHeight < 120;
  feed.appendChild(rowElement(rec, previousRecord(rec.msg.streamId)));
  if (nearBottom || rec.msg.userId === state.userId) feed.scrollTop = feed.scrollHeight;
  renderPipelineContext();
}

function previousRecord(streamId) {
  const i = state.order.indexOf(streamId);
  return i > 0 ? state.recs.get(state.order[i - 1]) : null;
}

function rowElement(rec, prev) {
  const { msg } = rec;
  const author = msg.author || userById(msg.userId);
  const li = el('li', `m ${rec.status}`);
  li.dataset.sid = msg.streamId;
  li.tabIndex = 0;
  const sameAuthor = prev && prev.msg.userId === msg.userId
    && new Date(msg.sentAt || msg.createdAt) - new Date(prev.msg.sentAt || prev.msg.createdAt) < 5 * 60 * 1000;
  if (sameAuthor) li.classList.add('cont');
  if (msg.userId === state.userId) li.classList.add('mine');
  if (state.selected === msg.streamId) li.classList.add('selected');

  const head = el('div', 'm-head');
  head.append(el('span', 'm-author', author ? author.displayName : `User ${msg.userId}`));
  if (author) head.append(el('span', 'm-handle', `@${author.username}`));
  if (msg.userId === state.userId) head.append(el('span', 'm-you', 'you'));

  const side = el('div', 'm-side');
  const label = rec.status === 'stored' ? 'stored in PostgreSQL' : rec.status === 'queued' ? 'queued in the Redis Stream' : 'not stored (dead-letter)';
  side.title = label;
  side.append(el('span', '', formatTime(msg.sentAt || msg.createdAt)), icon(rec.status === 'stored' ? 'check' : rec.status === 'queued' ? 'clock' : 'x'));
  li.setAttribute('aria-label', `${author ? author.displayName : 'User'}: ${msg.content} (${label})`);

  li.append(avatar(author), head, el('div', 'm-body', msg.content), side);
  if (rec.status === 'failed') li.append(el('div', 'm-note', `not stored · ${rec.error || 'processing failed'}`));
  return li;
}

function renderFeed() {
  const feed = $('feed');
  feed.replaceChildren();
  if (!state.room) return;
  if (!state.order.length) {
    const empty = el('li', 'feed-empty');
    empty.append(el('strong', '', `#${state.room.name} is quiet`), 'The first message will travel the whole pipeline above.');
    feed.appendChild(empty);
    return;
  }
  let prev = null;
  for (const sid of state.order) {
    const rec = state.recs.get(sid);
    feed.appendChild(rowElement(rec, prev));
    prev = rec;
  }
  feed.scrollTop = feed.scrollHeight;
}

function updateRow(streamId, { arrived = false } = {}) {
  const old = document.querySelector(`.m[data-sid="${streamId}"]`);
  const rec = state.recs.get(streamId);
  if (!old || !rec) return;
  const node = rowElement(rec, previousRecord(streamId));
  if (arrived) node.classList.add('arrived');
  old.replaceWith(node);
  renderPipelineContext();
  if (state.selected === streamId) renderInspector();
}

function selectMessage(streamId) {
  state.selected = state.selected === streamId ? null : streamId;
  document.querySelectorAll('.m').forEach((li) => li.classList.toggle('selected', li.dataset.sid === state.selected));
  renderInspector();
  selectTab('inspect');
}

$('feed').addEventListener('click', (e) => {
  const row = e.target.closest('.m');
  if (row) selectMessage(row.dataset.sid);
});
$('feed').addEventListener('keydown', (e) => {
  const row = e.target.closest('.m');
  if (row && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); selectMessage(row.dataset.sid); }
});

// Adds a stored message, or turns this tab's "queued" message into "stored".
// source: 'sse' (pushed by the server), 'poll' (status check / gap fill) or 'sync' (silent).
function showStoredMessage(msg, source = 'sync') {
  if (!state.room || msg.roomId !== state.room.id) return;
  const rec = state.recs.get(msg.streamId);
  const who = msg.author ? `@${msg.author.username}` : `user ${msg.userId}`;
  if (rec) {
    if (rec.status === 'stored') return;
    rec.msg = { ...rec.msg, ...msg };
    rec.status = 'stored';
    if (rec.startedAt) rec.ms = Math.round(performance.now() - rec.startedAt);
    updateRow(msg.streamId, { arrived: true });
  } else {
    addRecord({ msg, status: 'stored' });
    if (source === 'sync') return;
    const row = document.querySelector(`.m[data-sid="${msg.streamId}"]`);
    if (row) row.classList.add('arrived');
  }
  fire(['read', 'insert', 'sse'], 'ok');
  log(source === 'sync' ? 'sse' : source, ['stored ', { b: msg.streamId }, ` · ${who}`]);
}

// Marks a queued message as failed (the entry ended in the dead-letter stream).
function showFailedMessage(streamId, reason) {
  const rec = state.recs.get(streamId);
  if (!rec || rec.status !== 'queued') return;
  rec.status = 'failed';
  rec.error = reason || 'processing failed';
  updateRow(streamId);
  fire(['read', 'dead'], 'bad');
  log('fail', ['dead-letter ', { b: streamId }, ` · ${rec.error}`]);
  refreshStreamInfo();
}

// ---------- inspector ----------
function step(status, title, detail, time) {
  const li = el('li', `step ${status}`);
  const dot = el('span', 'step-dot');
  if (status === 'done') dot.appendChild(icon('check'));
  if (status === 'fail') dot.appendChild(icon('x'));
  li.append(dot, el('span', 'step-title', title), el('span', 'step-time', time || ''));
  if (detail) li.append(el('span', 'step-detail', detail));
  return li;
}

function renderInspector() {
  const panel = $('panel-inspect');
  panel.replaceChildren();
  const rec = state.selected && state.recs.get(state.selected);
  if (!rec) {
    const empty = el('div', 'insp-empty');
    const list = el('ol');
    ['POST /api/rooms/:id/messages → 202', 'XADD to the Redis Stream', 'consumer group reads the entry', 'INSERT into PostgreSQL, XACK', 'SSE pushes it to every open tab']
      .forEach((t) => list.appendChild(el('li', '', t)));
    empty.append(el('strong', '', 'Select a message'), 'Click any message to follow its trip through the system and check it with the API.', list);
    panel.appendChild(empty);
    return;
  }

  const { msg, status } = rec;
  const author = msg.author || userById(msg.userId);
  const room = state.room;

  const head = el('div', 'insp-head');
  const pill = el('span', `pill ${status}`, status === 'stored' ? 'stored' : status === 'queued' ? 'queued' : 'dead-letter');
  const sid = el('span', 'sid', msg.streamId);
  const copy = el('button', 'icon-btn');
  copy.type = 'button';
  copy.setAttribute('aria-label', 'Copy streamId');
  copy.title = 'Copy streamId';
  copy.appendChild(icon('copy'));
  copy.addEventListener('click', () => {
    navigator.clipboard.writeText(msg.streamId).then(() => toast('streamId copied', 'success'), () => toast('Could not copy', 'error'));
  });
  sid.appendChild(copy);
  head.append(pill, sid);

  const quote = el('div', 'insp-msg', msg.content);
  const meta = el('p', 'insp-meta', `${author ? author.displayName : `User ${msg.userId}`} · #${room ? room.name : msg.roomId} · ${new Date(msg.sentAt || msg.createdAt).toLocaleString()}`);

  const steps = el('ol', 'steps');
  const sent = formatClock(msg.sentAt || msg.createdAt);
  const stored = status === 'stored';
  steps.append(
    step('done', `POST /api/rooms/${msg.roomId}/messages`, '202 Accepted, the API does not wait for the database', sent),
    step('done', 'XADD chat:messages', `entry ${msg.streamId}`),
    status === 'queued'
      ? step('active', 'consumer group', 'waiting to be read by a consumer')
      : status === 'failed'
        ? step('fail', 'consumer group', `moved to the dead-letter stream · ${rec.error}`)
        : step('done', 'consumer group', 'entry read and processed'),
    step(stored ? 'done' : 'todo', 'INSERT INTO messages · XACK', stored && msg.id ? `row #${msg.id}` : stored ? 'row written' : null,
      stored && msg.createdAt ? formatClock(msg.createdAt) : ''),
    step(stored ? 'done' : 'todo', 'SSE event "message"', stored ? `pushed to every tab in #${room ? room.name : msg.roomId}` : null)
  );

  panel.append(head, quote, meta, steps);
  if (rec.ms !== undefined) {
    const latency = el('p', 'latency');
    latency.append('This tab saw it stored ', el('b', '', `${rec.ms} ms`), ' after sending.');
    panel.appendChild(latency);
  }

  const verify = el('div', 'verify');
  const btn = el('button', '');
  btn.type = 'button';
  btn.append('Verify with ', el('code', '', 'GET /api/messages/:streamId'));
  const out = el('pre');
  out.hidden = true;
  btn.addEventListener('click', () => verifyMessage(msg.streamId, out, btn));
  verify.append(btn, out);
  panel.appendChild(verify);
}

async function verifyMessage(streamId, out, btn) {
  btn.disabled = true;
  try {
    const res = await fetch(`/api/messages/${streamId}`);
    const json = await res.json().catch(() => ({}));
    const body = json.data || json.error || {};
    out.replaceChildren(
      el('span', `http${res.status === 200 ? '' : ' bad'}`, `GET /api/messages/${streamId}\nHTTP ${res.status}\n\n`),
      document.createTextNode(JSON.stringify(body, null, 2))
    );
    out.hidden = false;
    log('api', [`GET /api/messages/`, { b: streamId }, ` → ${res.status} ${body.status || ''}`]);
    if (res.status === 200 && body.status === 'stored') showStoredMessage(body.message, 'poll');
  } catch (err) {
    toast(err.message, 'error');
  } finally {
    btn.disabled = false;
  }
}

// ---------- live updates ----------
async function syncLatest(roomId, token, source = 'sync') {
  const latest = await api('GET', `/api/rooms/${roomId}/messages?limit=100`).catch(() => []);
  if (token !== state.roomToken) return;
  latest.forEach((msg) => showStoredMessage(msg, source));
}

function closeSubscription() {
  if (state.events) state.events.close();
  state.events = null;
  clearInterval(state.pollTimer);
  state.pollTimer = null;
  setSse('idle');
}

// Server-Sent Events: the server pushes every message as soon as the consumer has
// stored it. "ready" arrives on every (re)connection; then the latest history is
// read again to fill any gap. If SSE fails we fall back to polling.
function subscribe(roomId, token) {
  closeSubscription();
  const roomName = state.room ? state.room.name : roomId;
  const events = new EventSource(`/api/rooms/${roomId}/events`);
  state.events = events;
  events.addEventListener('message', (e) => {
    showStoredMessage(JSON.parse(e.data), 'sse');
    refreshStreamInfo();
  });
  events.addEventListener('failed', (e) => {
    const data = JSON.parse(e.data);
    showFailedMessage(data.streamId, data.error);
  });
  events.addEventListener('ready', () => {
    if (token !== state.roomToken) return;
    clearInterval(state.pollTimer);
    state.pollTimer = null;
    setSse('live');
    log('sse', ['connected to ', { b: `#${roomName}` }]);
    syncLatest(roomId, token);
  });
  events.onerror = () => {
    if (token !== state.roomToken || state.pollTimer) return;
    setSse('polling');
    log('err', ['live connection lost · polling every 4 s']);
    state.pollTimer = setInterval(() => syncLatest(roomId, token, 'poll'), 4000);
  };
}

// Safety net for this tab's own queued messages: asks GET /api/messages/:streamId
// until the message is stored or has failed, so nothing stays "queued" forever.
async function checkQueuedMessages() {
  for (const [streamId, rec] of state.recs) {
    if (rec.status !== 'queued') continue;
    try {
      const res = await fetch(`/api/messages/${streamId}`);
      const json = await res.json().catch(() => ({}));
      if (res.status === 200 && json.data.status === 'stored') showStoredMessage(json.data.message, 'poll');
      else if (res.status === 200 && json.data.status === 'failed') showFailedMessage(streamId, json.data.error);
      else if (res.status === 404) showFailedMessage(streamId, 'message not found');
    } catch { /* network problem: try again on the next tick */ }
  }
}

// ---------- composer ----------
const input = $('message-input');

function resizeInput() {
  input.style.height = 'auto';
  input.style.height = `${Math.min(input.scrollHeight, 160)}px`;
  const len = input.value.length;
  const count = $('char-count');
  count.textContent = len > 800 ? `${len} / 1000` : '';
  count.classList.toggle('limit', len >= 1000);
}
input.addEventListener('input', resizeInput);
input.addEventListener('keydown', (e) => {
  if (e.key === 'Enter' && !e.shiftKey) {
    e.preventDefault();
    $('composer').requestSubmit();
  }
});

$('composer').addEventListener('submit', async (e) => {
  e.preventDefault();
  const content = input.value;
  if (!content.trim()) return toast('Message cannot be empty', 'error');
  if (state.sending) return; // Enter pressed twice: send the message only once
  state.sending = true;
  const roomId = state.room.id;
  const startedAt = performance.now();
  try {
    const queued = await api('POST', `/api/rooms/${roomId}/messages`, { userId: state.userId, content });
    fire(['post']);
    log('xadd', ['202 Accepted · ', { b: queued.streamId }]);
    // Show the message right away as "queued"; SSE turns it into "stored".
    if (state.room && state.room.id === roomId && !state.recs.has(queued.streamId)) {
      addRecord({ msg: queued, status: 'queued', startedAt });
    }
    // Clear the input only if it still holds the text that was sent in the same room.
    if (state.room && state.room.id === roomId && input.value === content) {
      input.value = '';
      resizeInput();
    }
    setTimeout(refreshStreamInfo, 600);
  } catch (err) {
    toast(err.message, 'error');
  } finally {
    state.sending = false;
  }
});

// ---------- start ----------
(async function init() {
  resetLog();
  renderInspector();
  setSse('idle');
  refreshHealth();
  setInterval(refreshHealth, 15000);
  setInterval(refreshStreamInfo, 5000);
  setInterval(checkQueuedMessages, 3000);
  try {
    await loadUsers();
    resolveIdentity();
    await loadRooms();
    await refreshStreamInfo();
    const savedRoom = Number(store.get('sessionStorage', 'chat.room'));
    const first = state.rooms.find((r) => r.id === savedRoom) || state.rooms[0];
    if (first) await openRoom(first.id);
    else renderRoomBar();
  } catch (err) {
    toast(`Could not load data: ${err.message}`, 'error');
  }
})();
