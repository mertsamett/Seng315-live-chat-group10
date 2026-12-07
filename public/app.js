'use strict';

// User interface - plain JavaScript, no build step.
// Every action uses the REST API; the open room receives live updates through
// Server-Sent Events (GET /api/rooms/:id/events). The band at the top draws the
// message pipeline and animates each message on its way:
//   browser --POST/XADD--> Redis Stream --XREADGROUP--> consumer group --INSERT, then XACK--> PostgreSQL --SSE--> browsers
//                                                          \--> dead-letter stream (invalid, or failed 3 times)

const state = {
  users: [],
  rooms: [],
  userId: null, // the user of THIS tab (sessionStorage), so two tabs can be two people
  room: null, // currently opened room (with members)
  events: null, // EventSource for the open room
  sseMode: 'idle', // idle | live | polling
  pollTimer: null,
  openSeq: 0, // increases on every room click; only the latest click is applied
  roomToken: 0, // increases when another room is shown; late answers for an older room are ignored
  sending: false,
  recs: new Map(), // streamId -> { msg, status: 'stored'|'queued'|'failed', error, startedAt, ms }
  order: [], // streamIds in display order
  selected: null, // streamId shown in the inspector
  unseenLog: 0,
  newBelow: 0, // new messages that arrived while the user was scrolled up
  titleUnread: 0, // messages from others while this tab was in the background
  health: { api: 'up', database: 'up', redis: 'up' },
  bannerAction: null,
  replyTo: null, // the stored message the next message answers
  wide: false, // wide chat: pipeline and details panel hidden
  sound: true, // chime for new messages while this tab is in the background
};

const $ = (id) => document.getElementById(id);
const SVG_NS = 'http://www.w3.org/2000/svg';
const ICONS = {
  check: '<path d="M3.5 8.5l3 3 6-7"/>',
  clock: '<circle cx="8" cy="8" r="5.5"/><path d="M8 5v3.2l2 1.3"/>',
  x: '<path d="M4.5 4.5l7 7M11.5 4.5l-7 7"/>',
  copy: '<rect x="5.5" y="5.5" width="8" height="8" rx="1.5"/><path d="M3 10.5V3.5a1 1 0 0 1 1-1h6.5"/>',
  reply: '<path d="M6.5 4L3 7.5 6.5 11"/><path d="M3 7.5h6.5a4 4 0 0 1 4 4V13"/>',
};
const AVATAR_COLORS = ['#e8590c', '#2b6cb0', '#1f7a4a', '#b7791f', '#a3355f', '#0f766e', '#6b665d'];
const coarsePointer = window.matchMedia('(pointer: coarse)').matches;
const smallScreen = () => window.matchMedia('(max-width: 860px)').matches;
const reducedMotion = () => window.matchMedia('(prefers-reduced-motion: reduce)').matches;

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

function kbd(text) { return el('kbd', '', text); }

function avatar(user) {
  const node = el('span', 'avatar');
  if (!user) { node.textContent = '?'; return node; }
  const words = String(user.displayName || user.username).trim().split(/\s+/);
  node.textContent = words.slice(0, 2).map((w) => w[0]).join('').toLocaleUpperCase();
  node.style.setProperty('--c', AVATAR_COLORS[user.id % AVATAR_COLORS.length]);
  return node;
}

class ApiError extends Error {
  constructor(message, status) { super(message); this.status = status; }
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
    throw new ApiError(`${err.message || res.statusText}${detail}`, res.status);
  }
  return json.data !== undefined ? json.data : json;
}

// Toasts never take focus; an optional action (Undo, Try again) stays a little longer.
function toast(text, type = 'info', action = null) {
  const node = el('div', `toast ${type}`);
  node.append(el('span', '', text));
  if (action) {
    const btn = el('button', '', action.label);
    btn.type = 'button';
    btn.addEventListener('click', () => { node.remove(); action.run(); });
    node.append(btn);
  }
  $('toasts').appendChild(node);
  setTimeout(() => node.remove(), action ? 8000 : 4500);
}

const store = {
  get(area, key) { try { return window[area].getItem(key); } catch { return null; } },
  set(area, key, value) { try { window[area].setItem(key, value); } catch { /* storage not available */ } },
};

const msgTime = (msg) => msg.sentAt || msg.createdAt;
function formatTime(iso) {
  return new Date(iso).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
}
function formatClock(iso) {
  return new Date(iso).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false });
}
const dayKey = (iso) => new Date(iso).toDateString();
function dayLabel(iso) {
  const d = new Date(iso);
  const today = new Date();
  const yesterday = new Date(Date.now() - 86400000);
  if (d.toDateString() === today.toDateString()) return 'Today';
  if (d.toDateString() === yesterday.toDateString()) return 'Yesterday';
  return d.toLocaleDateString([], { weekday: 'long', day: 'numeric', month: 'long' });
}

const userById = (id) => state.users.find((u) => u.id === id) || null;
const me = () => userById(state.userId);
const isMember = () => Boolean(state.room && state.userId && state.room.members.some((m) => m.id === state.userId));

function updateTitle() {
  const base = state.room ? `#${state.room.name} · Live Chat` : 'Live Chat · Group 10';
  document.title = state.titleUnread ? `(${state.titleUnread}) ${base}` : base;
  $('favicon').href = state.titleUnread ? '/img/favicon-unread.svg' : '/img/favicon.svg';
}

// ---------- sound for new messages ----------
// A short two-note chime made with the Web Audio API (no sound file needed).
// Browsers only allow audio after the user has interacted with the page once,
// so the audio context is created on the first click or key press.
let audioCtx = null;
let lastChime = 0;
function unlockAudio() {
  if (audioCtx || !(window.AudioContext || window.webkitAudioContext)) return;
  audioCtx = new (window.AudioContext || window.webkitAudioContext)();
}
document.addEventListener('pointerdown', unlockAudio, { once: true });
document.addEventListener('keydown', unlockAudio, { once: true });

function playChime() {
  if (!state.sound || !audioCtx || Date.now() - lastChime < 1500) return;
  lastChime = Date.now();
  if (audioCtx.state === 'suspended') audioCtx.resume();
  const t = audioCtx.currentTime;
  [[880, 0], [1318.5, 0.11]].forEach(([freq, delay]) => {
    const osc = audioCtx.createOscillator();
    const gain = audioCtx.createGain();
    osc.type = 'sine';
    osc.frequency.value = freq;
    gain.gain.setValueAtTime(0, t + delay);
    gain.gain.linearRampToValueAtTime(0.12, t + delay + 0.015);
    gain.gain.exponentialRampToValueAtTime(0.0001, t + delay + 0.32);
    osc.connect(gain).connect(audioCtx.destination);
    osc.start(t + delay);
    osc.stop(t + delay + 0.34);
  });
}

function setSound(on) {
  state.sound = on;
  store.set('localStorage', 'chat.sound', on ? '1' : '0');
  const btn = $('sound-btn');
  btn.setAttribute('aria-pressed', String(on));
  btn.title = on ? 'Sound on: a chime plays for new messages while this tab is in the background'
    : 'Sound off';
}
$('sound-btn').addEventListener('click', () => {
  unlockAudio();
  setSound(!state.sound);
  toast(state.sound ? 'Sound on for new messages' : 'Sound off');
});

// ---------- wide chat ----------
function setWide(on) {
  state.wide = on;
  store.set('localStorage', 'chat.wide', on ? '1' : '0');
  document.body.classList.toggle('wide', on);
  const btn = $('wide-btn');
  btn.setAttribute('aria-pressed', String(on));
  btn.setAttribute('aria-label', on ? 'Show the pipeline and details' : 'Wide chat');
  btn.title = on ? 'Show the pipeline and the details panel (W)' : 'Wide chat: hide the pipeline and the details panel (W)';
}
$('wide-btn').addEventListener('click', () => setWide(!state.wide));
document.addEventListener('visibilitychange', () => {
  if (!document.hidden) { state.titleUnread = 0; updateTitle(); }
});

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

// ---------- side panel: tabs and (on small screens) bottom sheet ----------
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

function openSheet() {
  if (!smallScreen()) return;
  document.body.classList.add('sheet-open');
  $('details-btn').setAttribute('aria-expanded', 'true');
  $('side-close').focus();
}
function closeSheet() {
  if (!document.body.classList.contains('sheet-open')) return;
  document.body.classList.remove('sheet-open');
  $('details-btn').setAttribute('aria-expanded', 'false');
  $('details-btn').focus();
}
$('details-btn').addEventListener('click', openSheet);
$('side-close').addEventListener('click', closeSheet);
document.addEventListener('click', (e) => {
  if (e.target === document.body && document.body.classList.contains('sheet-open')) closeSheet();
});

// ---------- pipeline band ----------
// Each command moves the message from one station to the next.
const EDGES = {
  post: ['tab', 'stream'],
  read: ['stream', 'group'],
  insert: ['group', 'pg'],
  sse: ['pg', 'clients'],
  dead: ['group', 'dead'],
};

function stationOf(name) {
  return document.querySelector(`.pipeline [data-node="${name}"]`);
}

function ping(nodeName, kind) {
  const node = stationOf(nodeName);
  if (!node) return;
  const cls = kind === 'bad' && nodeName === 'dead' ? 'ping-bad' : 'ping';
  node.classList.add(cls);
  setTimeout(() => node.classList.remove(cls), 650);
}

// Centre of a station's dot, relative to the pipeline band.
function dotPoint(nodeName) {
  const node = stationOf(nodeName);
  const band = $('pipeline');
  if (!node || !band) return null;
  const dot = node.querySelector('.dot').getBoundingClientRect();
  const box = band.getBoundingClientRect();
  return { x: dot.left + dot.width / 2 - box.left, y: dot.top + dot.height / 2 - box.top };
}

// The train seen from above, like the map it runs on: a carriage and a locomotive
// with a rounded nose. Body parts use currentColor, so the colour can be animated.
function trainElement() {
  const train = el('span', 'train');
  train.setAttribute('aria-hidden', 'true');
  const svg = document.createElementNS(SVG_NS, 'svg');
  svg.setAttribute('viewBox', '0 0 48 12');
  const dark = { fill: '#151412', 'fill-opacity': 0.32 };
  const parts = [
    ['rect', { x: 1, y: 1.5, width: 20, height: 9, rx: 3, fill: 'currentColor' }],
    ['rect', { x: 20.5, y: 5.25, width: 4, height: 1.5, fill: 'currentColor' }],
    ['path', { d: 'M24 1.5h14c5 0 9 2 9 4.5s-4 4.5-9 4.5H24z', fill: 'currentColor' }],
    ['rect', { x: 3.5, y: 4.4, width: 15, height: 3.2, rx: 1.4, ...dark }],
    ['rect', { x: 26.5, y: 4.4, width: 10, height: 3.2, rx: 1.4, ...dark }],
    ['path', { d: 'M40.5 3c3 .4 5.1 1.6 5.7 3-.6 1.4-2.7 2.6-5.7 3z', fill: '#151412', 'fill-opacity': 0.5 }],
  ];
  for (const [tag, attrs] of parts) {
    const node = document.createElementNS(SVG_NS, tag);
    for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
    svg.appendChild(node);
  }
  train.appendChild(svg);
  return train;
}

function stationColor(nodeName) {
  const node = stationOf(nodeName);
  return node ? getComputedStyle(node).getPropertyValue('--st').trim() : '';
}

const routeOf = (edges) => [EDGES[edges[0]][0], ...edges.map((name) => EDGES[name][1])];

function canAnimate() {
  const band = $('pipeline');
  return Boolean(band && band.offsetParent !== null && !reducedMotion());
}

function placeTrain(stationName) {
  const start = dotPoint(stationName);
  if (!start) return null;
  const train = trainElement();
  train.style.color = stationColor(stationName);
  train.style.left = `${start.x}px`;
  train.style.top = `${start.y}px`;
  $('pipeline').appendChild(train);
  return train;
}

// Drives the train along the route. Between two stations its colour blends
// from one station's colour into the next; on "dead" it turns down the spur.
// The stop at a station is the animation's own delay (not a timer), so it keeps
// its length even when the browser slows down timers.
const DWELL = 160;
async function runLegs(train, route, kind, firstDelay = 0) {
  for (let i = 1; i < route.length; i += 1) {
    const from = dotPoint(route[i - 1]);
    const to = dotPoint(route[i]);
    if (!from || !to) return;
    const down = route[i] === 'dead';
    const turn = down ? ' rotate(90deg)' : '';
    const fromColor = stationColor(route[i - 1]);
    const toColor = down ? stationColor('dead') : stationColor(route[i]);
    await train.animate([
      { left: `${from.x}px`, top: `${from.y}px`, color: fromColor, transform: `translate(-50%, -50%)${turn}` },
      { left: `${to.x}px`, top: `${to.y}px`, color: toColor, transform: `translate(-50%, -50%)${turn}` },
    ], {
      duration: down ? 420 : 620,
      delay: i === 1 ? firstDelay : DWELL,
      easing: 'cubic-bezier(0.45, 0, 0.25, 1)',
      fill: 'both',
    }).finished;
    train.style.color = toColor;
    ping(route[i], kind);
  }
}

async function retireTrain(train) {
  try {
    await train.animate([{ opacity: 1 }, { opacity: 0 }], { duration: 260, fill: 'forwards' }).finished;
  } finally {
    train.remove();
  }
}

// A whole trip in one go (for example a message sent from another tab:
// this tab first hears about it when it is already in the stream).
async function fire(edges, kind = '') {
  const route = routeOf(edges);
  if (!canAnimate()) { route.slice(1).forEach((name) => ping(name, kind)); return; }
  const train = placeTrain(route[0]);
  if (!train) return;
  try {
    await runLegs(train, route, kind);
  } finally {
    await retireTrain(train);
  }
}

// This tab's own message: one train leaves the browser when the API answers 202,
// waits at the stream while the entry is queued, and goes on when the consumer
// reports it as stored (or failed). streamId -> { train, arrived, timer }
const journeys = new Map();

function departTrain(streamId) {
  if (!canAnimate()) { ping('stream'); return; }
  const train = placeTrain('tab');
  if (!train) return;
  const journey = { train, arrived: runLegs(train, ['tab', 'stream'], '') };
  // if no answer comes (e.g. the page lost its connection) the train leaves quietly
  journey.timer = setTimeout(() => {
    journeys.delete(streamId);
    journey.arrived.finally(() => retireTrain(train));
  }, 20000);
  journeys.set(streamId, journey);
}

async function continueTrain(streamId, edges, kind) {
  const journey = journeys.get(streamId);
  if (!journey) { fire(edges, kind); return; }
  journeys.delete(streamId);
  clearTimeout(journey.timer);
  try {
    await journey.arrived;
    await runLegs(journey.train, routeOf(edges), kind, DWELL);
  } finally {
    await retireTrain(journey.train);
  }
}

function setPipeline(key, value) {
  document.querySelectorAll(`.pipeline [data-k="${key}"]`).forEach((node) => { node.textContent = value; });
}

function setSse(mode) {
  state.sseMode = mode;
  const node = $('pl-sse');
  node.className = `node-v ${mode}`;
  node.textContent = mode === 'live' ? 'SSE connected' : mode === 'polling' ? 'polling every 4 s' : 'not connected';
  updateBanner();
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
  state.health = services;
  document.querySelectorAll('#health li').forEach((li) => {
    li.className = services[li.dataset.service] === 'up' ? 'up' : 'down';
  });
  updateBanner();
}

// ---------- status banner: offline, services down, live connection lost ----------
function updateBanner() {
  let tone = null;
  let text = '';
  let action = null;
  const down = [];
  if (state.health.api !== 'up') down.push('the API');
  if (state.health.database !== 'up') down.push('PostgreSQL');
  if (state.health.redis !== 'up') down.push('Redis');

  if (!navigator.onLine) {
    tone = 'bad';
    text = 'You are offline. Sending is paused until the connection is back.';
  } else if (down.length) {
    tone = 'bad';
    text = `${down.join(' and ')} ${down.length > 1 ? 'are' : 'is'} not reachable. New messages may not be delivered.`;
    action = { label: 'Check again', run: refreshHealth };
  } else if (state.room && state.sseMode === 'polling') {
    tone = 'warn';
    text = 'Live connection lost. New messages are checked every 4 seconds.';
    action = { label: 'Reconnect', run: () => subscribe(state.room.id, state.roomToken) };
  }

  const banner = $('banner');
  banner.hidden = !tone;
  if (!tone) return;
  banner.dataset.tone = tone;
  $('banner-text').textContent = text;
  state.bannerAction = action;
  $('banner-action').hidden = !action;
  if (action) $('banner-action').textContent = action.label;
}
$('banner-action').addEventListener('click', () => { if (state.bannerAction) state.bannerAction.run(); });
window.addEventListener('online', () => { updateBanner(); updateSendState(); refreshHealth(); });
window.addEventListener('offline', () => { updateBanner(); updateSendState(); });

// ---------- form validation (on blur, and again on submit) ----------
const RULES = {
  'reg-username': (v) => (!v ? 'Enter a username.'
    : !/^[a-zA-Z0-9_]+$/.test(v) ? 'Use only letters, digits and _ (no spaces).'
      : v.length < 3 ? 'Use at least 3 characters.' : null),
  'reg-display': (v) => (!v.trim() ? 'Enter a display name.' : null),
  'room-name': (v) => (v.trim().length < 3 ? 'Use at least 3 characters.'
    : state.rooms.some((r) => r.name.toLowerCase() === v.trim().toLowerCase()) ? 'A room with this name already exists.' : null),
  'room-desc-input': (v) => (v.length > 200 ? 'Use at most 200 characters.' : null),
};

function setFieldError(id, message) {
  const input = $(id);
  const hint = $(input.getAttribute('aria-describedby'));
  input.setAttribute('aria-invalid', message ? 'true' : 'false');
  hint.textContent = message || hint.dataset.hint;
  hint.classList.toggle('error', Boolean(message));
}

function validateField(id) {
  const message = RULES[id]($(id).value);
  setFieldError(id, message);
  return !message;
}

function validateForm(ids) {
  const invalid = ids.filter((id) => !validateField(id));
  if (invalid.length) $(invalid[0]).focus();
  return invalid.length === 0;
}

function resetFields(ids) {
  ids.forEach((id) => setFieldError(id, null));
}

for (const id of Object.keys(RULES)) {
  const input = $(id);
  input.addEventListener('blur', () => { if (input.value) validateField(id); });
  // once a field shows an error, re-check while typing so the error disappears as soon as it is fixed
  input.addEventListener('input', () => { if (input.getAttribute('aria-invalid') === 'true') validateField(id); });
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
  cancelReply({ focus: false });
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
    pick.append(avatar(user), el('span', '', user.displayName),
      el('span', 'h', user.id === last && user.id !== state.userId ? `@${user.username} · last used` : `@${user.username}`));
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
  resetFields(['reg-username', 'reg-display']);
  if (!$('who-dialog').open) $('who-dialog').showModal();
  const current = $('who-list').querySelector('[aria-current="true"]') || $('who-list').querySelector('.who-pick');
  if (current) current.focus();
}
$('me-btn').addEventListener('click', openWho);

$('register-form').addEventListener('submit', async (e) => {
  e.preventDefault();
  const error = $('register-error');
  error.hidden = true;
  if (!validateForm(['reg-username', 'reg-display'])) return;
  const btn = e.target.querySelector('button[type="submit"]');
  btn.disabled = true;
  try {
    const user = await api('POST', '/api/users', {
      username: $('reg-username').value.trim(),
      displayName: $('reg-display').value.trim(),
    });
    await loadUsers();
    e.target.reset();
    setIdentity(user.id);
    $('who-dialog').close();
    log('info', ['user created ', { b: `@${user.username}` }]);
    toast(`Welcome, ${user.displayName}!`, 'success');
  } catch (err) {
    if (err.status === 409) {
      setFieldError('reg-username', 'This username is taken. Try another one.');
      $('reg-username').focus();
    } else {
      error.textContent = err.message;
      error.hidden = false;
    }
  } finally {
    btn.disabled = false;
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
    const members = `${room.memberCount} member${room.memberCount === 1 ? '' : 's'}`;
    tab.setAttribute('aria-label', `${room.name}, ${members}`);
    tab.title = room.description ? `${room.description} · ${members}` : members;
    tab.append(el('span', 'hash', '#'), document.createTextNode(room.name), el('span', 'n', String(room.memberCount)));
    tab.addEventListener('click', () => openRoom(room.id));
    tabs.appendChild(tab);
  }
}

function switchRoomBy(step) {
  if (!state.rooms.length) return;
  const i = state.rooms.findIndex((r) => state.room && r.id === state.room.id);
  const next = state.rooms[(i + step + state.rooms.length) % state.rooms.length];
  openRoom(next.id);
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
  resetFields(['room-name', 'room-desc-input']);
  $('room-dialog').showModal();
  $('room-name').focus();
});

$('room-form').addEventListener('submit', async (e) => {
  e.preventDefault();
  const error = $('room-error');
  error.hidden = true;
  if (!validateForm(['room-name', 'room-desc-input'])) return;
  const btn = e.target.querySelector('button[type="submit"]');
  btn.disabled = true;
  try {
    const room = await api('POST', '/api/rooms', {
      name: $('room-name').value.trim(),
      description: $('room-desc-input').value.trim(),
      createdBy: state.userId,
    });
    e.target.reset();
    $('room-dialog').close();
    await loadRooms();
    await openRoom(room.id);
    log('info', ['room created ', { b: `#${room.name}` }]);
    toast(`Room #${room.name} created`, 'success');
  } catch (err) {
    if (err.status === 409) {
      setFieldError('room-name', 'A room with this name already exists.');
      $('room-name').focus();
    } else {
      error.textContent = err.message;
      error.hidden = false;
    }
  } finally {
    btn.disabled = false;
  }
});

function showSkeleton() {
  const feed = $('feed');
  feed.replaceChildren();
  for (let i = 0; i < 4; i += 1) {
    const li = el('li', 'skel');
    li.setAttribute('aria-hidden', 'true');
    li.append(el('i', 'a'), el('i', 'l1'), el('i', 'l2'));
    feed.appendChild(li);
  }
}

// Opening a room loads its details and history and subscribes to its live events.
// Only the latest click is applied, so rooms never mix. The current room (and its
// live connection) is replaced only when the new room has loaded.
async function openRoom(roomId) {
  const seq = ++state.openSeq;
  const feed = $('feed');
  feed.setAttribute('aria-busy', 'true');
  // a skeleton only for slow loads, so fast switches do not flash
  const skeletonTimer = !state.room || state.room.id !== roomId ? setTimeout(showSkeleton, 250) : null;
  let room;
  let messages;
  try {
    [room, messages] = await Promise.all([
      api('GET', `/api/rooms/${roomId}`),
      api('GET', `/api/rooms/${roomId}/messages?limit=100`),
    ]);
  } catch (err) {
    clearTimeout(skeletonTimer);
    if (seq === state.openSeq) {
      feed.removeAttribute('aria-busy');
      renderFeed(); // keep showing the current room
      toast(`Could not open the room: ${err.message}`, 'error', { label: 'Try again', run: () => openRoom(roomId) });
    }
    return;
  }
  clearTimeout(skeletonTimer);
  if (seq !== state.openSeq) return; // another room was clicked in the meantime
  feed.removeAttribute('aria-busy');
  const token = ++state.roomToken;
  state.room = room;
  state.selected = null;
  state.newBelow = 0;
  $('jump-btn').hidden = true;
  cancelReply({ focus: false });
  store.set('sessionStorage', 'chat.room', room.id);
  markActiveTab();
  setRecords(messages);
  renderRoomBar();
  renderFeed();
  renderInspector();
  renderPipelineContext();
  restoreDraft();
  updateTitle();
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
  updateSendState();
}

async function joinRoom(roomId) {
  try {
    await api('POST', `/api/rooms/${roomId}/members`, { userId: state.userId });
    const room = await api('GET', `/api/rooms/${roomId}`);
    loadRooms().then(markActiveTab);
    if (!state.room || state.room.id !== room.id) return; // the user opened another room meanwhile
    state.room = room;
    renderRoomBar();
    refreshRows();
    $('message-input').focus();
    log('info', ['joined ', { b: `#${room.name}` }]);
    toast(`You joined #${room.name}`, 'success');
  } catch (err) {
    toast(err.message, 'error');
  }
}

$('join-btn').addEventListener('click', () => {
  if (!state.userId) return openWho();
  return joinRoom(state.room.id);
});

// Leaving is easy to undo, so it needs no confirmation dialog.
$('leave-btn').addEventListener('click', async () => {
  try {
    const roomId = state.room.id;
    await api('DELETE', `/api/rooms/${roomId}/members/${state.userId}`);
    const room = await api('GET', `/api/rooms/${roomId}`);
    loadRooms().then(markActiveTab);
    if (state.room && state.room.id === room.id) {
      state.room = room;
      renderRoomBar();
      cancelReply({ focus: false });
      refreshRows();
      $('join-btn').focus();
    }
    log('info', ['left ', { b: `#${room.name}` }]);
    toast(`You left #${room.name}`, 'info', { label: 'Undo', run: () => joinRoom(roomId) });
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

function previousRecord(streamId) {
  const i = state.order.indexOf(streamId);
  return i > 0 ? state.recs.get(state.order[i - 1]) : null;
}

function dayDivider(iso) {
  const li = el('li', 'day', dayLabel(iso));
  li.setAttribute('role', 'separator');
  return li;
}

function isNearBottom() {
  const feed = $('feed');
  return feed.scrollHeight - feed.scrollTop - feed.clientHeight < 120;
}

function scrollFeedToBottom(smooth = false) {
  const feed = $('feed');
  feed.scrollTo({ top: feed.scrollHeight, behavior: smooth && !reducedMotion() ? 'smooth' : 'auto' });
}

function showJump() {
  const n = state.newBelow;
  $('jump-text').textContent = `${n} new message${n === 1 ? '' : 's'}`;
  $('jump-btn').hidden = false;
}

$('jump-btn').addEventListener('click', () => scrollFeedToBottom(true));
$('feed').addEventListener('scroll', () => {
  if (state.newBelow && isNearBottom()) {
    state.newBelow = 0;
    $('jump-btn').hidden = true;
  }
}, { passive: true });

function addRecord(rec) {
  const prev = state.order.length ? state.recs.get(state.order[state.order.length - 1]) : null;
  state.recs.set(rec.msg.streamId, rec);
  state.order.push(rec.msg.streamId);
  const feed = $('feed');
  const empty = feed.querySelector('.feed-empty');
  if (empty) empty.remove();
  const nearBottom = isNearBottom();
  if (!prev || dayKey(msgTime(prev.msg)) !== dayKey(msgTime(rec.msg))) feed.appendChild(dayDivider(msgTime(rec.msg)));
  feed.appendChild(rowElement(rec, prev));
  const own = rec.msg.userId === state.userId;
  if (nearBottom || own) {
    scrollFeedToBottom();
  } else {
    state.newBelow += 1;
    showJump();
  }
  renderPipelineContext();
}

function removeRecord(streamId) {
  state.recs.delete(streamId);
  state.order = state.order.filter((id) => id !== streamId);
  const row = document.querySelector(`.m[data-sid="${streamId}"]`);
  if (row) row.remove();
  if (state.selected === streamId) { state.selected = null; renderInspector(); }
  renderPipelineContext();
}

function authorOf(msg) {
  return msg.author || userById(msg.userId);
}

// The message a reply points to: from the API, or from the loaded history.
function replyTarget(msg) {
  if (!msg.replyToId) return null;
  if (msg.replyTo) return msg.replyTo;
  for (const rec of state.recs.values()) if (rec.msg.id === msg.replyToId) return rec.msg;
  return { id: msg.replyToId, missing: true };
}

function quoteElement(target) {
  const author = target.missing ? null : authorOf(target);
  const quote = el('button', `m-quote${target.missing ? ' gone' : ''}`);
  quote.type = 'button';
  quote.dataset.jump = target.id;
  if (author) quote.style.setProperty('--qc', AVATAR_COLORS[author.id % AVATAR_COLORS.length]);
  quote.append(el('b', '', author ? (author.id === state.userId ? 'You' : author.displayName) : 'Message'),
    el('span', '', target.missing ? 'Original message is not loaded' : target.content));
  quote.setAttribute('aria-label', `Reply to ${author ? author.displayName : 'a message'}: ${target.missing ? '' : target.content}. Show the original`);
  return quote;
}

function rowElement(rec, prev) {
  const { msg } = rec;
  const author = authorOf(msg);
  const mine = msg.userId === state.userId;
  const li = el('li', `m ${rec.status}${mine ? ' mine' : ''}`);
  li.dataset.sid = msg.streamId;
  li.tabIndex = 0;
  const sameAuthor = prev && prev.msg.userId === msg.userId
    && dayKey(msgTime(prev.msg)) === dayKey(msgTime(msg))
    && new Date(msgTime(msg)) - new Date(msgTime(prev.msg)) < 5 * 60 * 1000;
  if (sameAuthor) li.classList.add('cont');
  if (state.selected === msg.streamId) {
    li.classList.add('selected');
    li.setAttribute('aria-current', 'true');
  }

  const bubble = el('div', 'bubble');
  if (author) bubble.style.setProperty('--c', AVATAR_COLORS[author.id % AVATAR_COLORS.length]);
  if (!mine && !sameAuthor) {
    const head = el('div', 'm-head');
    head.append(el('span', 'm-author', author ? author.displayName : `User ${msg.userId}`));
    if (author) head.append(el('span', 'm-handle', `@${author.username}`));
    bubble.append(head);
  }
  const target = replyTarget(msg);
  if (target) bubble.append(quoteElement(target));

  const label = rec.status === 'stored' ? 'stored in PostgreSQL' : rec.status === 'queued' ? 'queued in the Redis Stream' : 'not stored (dead-letter)';
  const meta = el('span', 'm-meta');
  const time = el('time', '', formatTime(msgTime(msg)));
  time.dateTime = msgTime(msg);
  time.title = new Date(msgTime(msg)).toLocaleString();
  meta.title = label;
  meta.append(time, icon(rec.status === 'stored' ? 'check' : rec.status === 'queued' ? 'clock' : 'x'));
  const body = el('div', 'm-body', msg.content);
  body.append(meta);
  bubble.append(body);

  const who = mine ? 'You' : (author ? author.displayName : 'User');
  li.setAttribute('aria-label', `${who}, ${formatTime(msgTime(msg))}${target ? ', reply' : ''}: ${msg.content} (${label})`);

  if (rec.status === 'failed') {
    const note = el('div', 'm-note');
    note.append(el('span', '', `Not stored · ${rec.error || 'processing failed'}`));
    if (mine && isMember()) {
      const retry = el('button', 'retry', 'Try again');
      retry.type = 'button';
      retry.setAttribute('aria-label', 'Send this message again');
      retry.addEventListener('click', (e) => { e.stopPropagation(); retryMessage(msg.streamId); });
      note.append(retry);
    }
    bubble.append(note);
  }

  if (!mine) li.append(avatar(author));
  li.append(bubble);
  if (rec.status === 'stored' && isMember()) {
    const reply = el('button', 'icon-btn m-reply');
    reply.type = 'button';
    reply.dataset.reply = msg.streamId;
    reply.tabIndex = -1;
    reply.setAttribute('aria-label', `Reply to ${who}`);
    reply.title = 'Reply (R)';
    reply.append(icon('reply'));
    li.append(reply);
  }
  return li;
}

// Re-draws the rows without moving the scroll position (after joining or leaving).
function refreshRows() {
  const feed = $('feed');
  const top = feed.scrollTop;
  renderFeed();
  feed.scrollTop = top;
}

function renderFeed() {
  const feed = $('feed');
  feed.replaceChildren();
  if (!state.room) return;
  if (!state.order.length) {
    const empty = el('li', 'feed-empty');
    empty.append(el('strong', '', `#${state.room.name} is quiet`),
      isMember() ? 'Write the first message. You will see it travel the whole pipeline above.' : 'No messages yet.');
    feed.appendChild(empty);
    return;
  }
  let prev = null;
  for (const sid of state.order) {
    const rec = state.recs.get(sid);
    if (!prev || dayKey(msgTime(prev.msg)) !== dayKey(msgTime(rec.msg))) feed.appendChild(dayDivider(msgTime(rec.msg)));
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
  const hadFocus = document.activeElement === old;
  old.replaceWith(node);
  if (hadFocus) node.focus();
  renderPipelineContext();
  if (state.selected === streamId) renderInspector();
}

function selectMessage(streamId) {
  state.selected = streamId && state.selected !== streamId ? streamId : null;
  document.querySelectorAll('.m').forEach((li) => {
    const on = li.dataset.sid === state.selected;
    li.classList.toggle('selected', on);
    if (on) li.setAttribute('aria-current', 'true');
    else li.removeAttribute('aria-current');
  });
  renderInspector();
  selectTab('inspect');
  if (state.selected) openSheet();
}

$('feed').addEventListener('click', (e) => {
  const reply = e.target.closest('[data-reply]');
  if (reply) { startReply(reply.dataset.reply); return; }
  const quote = e.target.closest('[data-jump]');
  if (quote) { jumpToMessage(Number(quote.dataset.jump)); return; }
  const bubble = e.target.closest('.bubble');
  if (bubble) selectMessage(bubble.closest('.m').dataset.sid);
});
$('feed').addEventListener('keydown', (e) => {
  const row = e.target.closest('.m');
  if (!row) return;
  if (e.target !== row) return; // keys inside a quote or button act on that control
  if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); selectMessage(row.dataset.sid); }
  if ((e.key === 'r' || e.key === 'R') && !e.ctrlKey && !e.metaKey && !e.altKey) { e.preventDefault(); startReply(row.dataset.sid); }
  if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
    e.preventDefault();
    const rows = [...$('feed').querySelectorAll('.m')];
    const next = rows[rows.indexOf(row) + (e.key === 'ArrowDown' ? 1 : -1)];
    if (next) next.focus();
  }
});

// ---------- replies ----------
function startReply(streamId) {
  const rec = state.recs.get(streamId);
  if (!rec) return;
  if (!isMember()) { toast('Join the room to reply'); return; }
  if (rec.status !== 'stored' || !rec.msg.id) { toast('You can reply once the message is stored'); return; }
  state.replyTo = rec.msg;
  const author = authorOf(rec.msg);
  const bar = $('reply-bar');
  bar.style.setProperty('--qc', author ? AVATAR_COLORS[author.id % AVATAR_COLORS.length] : 'var(--signal)');
  $('reply-who').textContent = `Replying to ${author ? (author.id === state.userId ? 'yourself' : author.displayName) : 'a message'}`;
  $('reply-quote').textContent = rec.msg.content;
  bar.hidden = false;
  closeSheet();
  input.focus();
}

function cancelReply({ focus = true } = {}) {
  if (!state.replyTo && $('reply-bar').hidden) return;
  state.replyTo = null;
  $('reply-bar').hidden = true;
  if (focus && !$('composer').hidden) input.focus();
}
$('reply-cancel').addEventListener('click', () => cancelReply());

// Scrolls to the answered message and highlights it for a moment.
function jumpToMessage(id) {
  let sid = null;
  for (const [key, rec] of state.recs) if (rec.msg.id === id) sid = key;
  const row = sid && document.querySelector(`.m[data-sid="${sid}"]`);
  if (!row) { toast('The original message is older than the loaded history'); return; }
  row.scrollIntoView({ block: 'center', behavior: reducedMotion() ? 'auto' : 'smooth' });
  row.classList.remove('flash');
  void row.offsetWidth; // restart the animation
  row.classList.add('flash');
  row.focus({ preventScroll: true });
}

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
    if (msg.userId !== state.userId) {
      if (document.hidden) {
        state.titleUnread += 1;
        updateTitle();
      }
      if (document.hidden || !document.hasFocus()) playChime();
    }
  }
  continueTrain(msg.streamId, ['read', 'insert', 'sse'], 'ok');
  log(source === 'sync' ? 'sse' : source, ['stored ', { b: msg.streamId }, ` · ${who}`]);
}

// Marks a queued message as failed (the entry ended in the dead-letter stream).
function showFailedMessage(streamId, reason) {
  const rec = state.recs.get(streamId);
  if (!rec || rec.status !== 'queued') return;
  rec.status = 'failed';
  rec.error = reason || 'processing failed';
  updateRow(streamId);
  continueTrain(streamId, ['read', 'dead'], 'bad');
  log('fail', ['dead-letter ', { b: streamId }, ` · ${rec.error}`]);
  toast('A message could not be stored', 'error', { label: 'Try again', run: () => retryMessage(streamId) });
  refreshStreamInfo();
}

function retryMessage(streamId) {
  const rec = state.recs.get(streamId);
  if (!rec || rec.status !== 'failed') return;
  removeRecord(streamId);
  log('info', ['sending again: ', { b: streamId }]);
  sendMessage(rec.msg.content, rec.msg.replyToId ? replyTarget(rec.msg) : null);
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

function shortcutsHelp() {
  const box = el('div', 'shortcuts');
  box.append(el('strong', '', 'Keyboard shortcuts'));
  const dl = el('dl');
  [[['/'], 'write a message'], [['Esc'], 'close the inspector'], [['↑', '↓'], 'move between messages'],
    [['Alt', '↑/↓'], 'previous / next room'], [['R'], 'reply to the focused message'], [['W'], 'wide chat on / off'],
    [['Enter'], 'send · Shift+Enter for a new line']].forEach(([keys, what]) => {
    const dt = el('dt');
    keys.forEach((k, i) => { if (i) dt.append(' '); dt.append(kbd(k)); });
    dl.append(dt, el('dd', '', what));
  });
  box.append(dl);
  return box;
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
    empty.append(el('strong', '', 'Select a message'), `${coarsePointer ? 'Tap' : 'Click'} any message to follow its trip through the system and check it with the API.`, list);
    panel.appendChild(empty);
    if (!coarsePointer) panel.appendChild(shortcutsHelp());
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
    navigator.clipboard.writeText(msg.streamId).then(() => {
      copy.replaceChildren(icon('check'));
      copy.classList.add('copied');
      copy.setAttribute('aria-label', 'Copied');
      setTimeout(() => {
        copy.replaceChildren(icon('copy'));
        copy.classList.remove('copied');
        copy.setAttribute('aria-label', 'Copy streamId');
      }, 1600);
    }, () => toast('Could not copy the streamId', 'error'));
  });
  sid.appendChild(copy);
  head.append(pill, sid);

  const quote = el('div', 'insp-msg', msg.content);
  const meta = el('p', 'insp-meta', `${author ? author.displayName : `User ${msg.userId}`} · #${room ? room.name : msg.roomId} · ${new Date(msgTime(msg)).toLocaleString()}`);

  const steps = el('ol', 'steps');
  const stored = status === 'stored';
  steps.append(
    step('done', `POST /api/rooms/${msg.roomId}/messages`, '202 Accepted, the API does not wait for the database', formatClock(msgTime(msg))),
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
  if (status === 'failed' && msg.userId === state.userId && isMember()) {
    const actions = el('div', 'insp-actions');
    const retry = el('button', 'retry', 'Send again');
    retry.type = 'button';
    retry.addEventListener('click', () => retryMessage(msg.streamId));
    actions.append(retry);
    panel.appendChild(actions);
  }

  const verify = el('div', 'verify');
  const btn = el('button', '');
  btn.type = 'button';
  btn.append('Verify with ', el('code', '', 'GET /api/messages/:streamId'));
  const out = el('pre');
  out.hidden = true;
  out.setAttribute('aria-live', 'polite');
  btn.addEventListener('click', () => verifyMessage(msg.streamId, out, btn));
  verify.append(btn, out);
  panel.appendChild(verify);
}

async function verifyMessage(streamId, out, btn) {
  btn.disabled = true;
  btn.setAttribute('aria-busy', 'true');
  try {
    const res = await fetch(`/api/messages/${streamId}`);
    const json = await res.json().catch(() => ({}));
    const body = json.data || json.error || {};
    out.replaceChildren(
      el('span', `http${res.status === 200 ? '' : ' bad'}`, `GET /api/messages/${streamId}\nHTTP ${res.status}\n\n`),
      document.createTextNode(JSON.stringify(body, null, 2))
    );
    out.hidden = false;
    log('api', ['GET /api/messages/', { b: streamId }, ` → ${res.status} ${body.status || ''}`]);
    if (res.status === 200 && body.status === 'stored') showStoredMessage(body.message, 'poll');
  } catch (err) {
    toast(`Could not reach the API: ${err.message}`, 'error');
  } finally {
    btn.disabled = false;
    btn.removeAttribute('aria-busy');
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
const draftKey = (roomId) => `chat.draft.${roomId}`;

function saveDraft() {
  if (state.room) store.set('sessionStorage', draftKey(state.room.id), input.value);
}
function restoreDraft() {
  input.value = (state.room && store.get('sessionStorage', draftKey(state.room.id))) || '';
  resizeInput();
}

function updateSendState() {
  const btn = $('send-btn');
  btn.disabled = state.sending || !input.value.trim() || !navigator.onLine;
  btn.setAttribute('aria-label', state.sending ? 'Sending…' : 'Send message');
}

function resizeInput() {
  input.style.height = 'auto';
  input.style.height = `${Math.min(input.scrollHeight, 160)}px`;
  const len = input.value.length;
  const count = $('char-count');
  count.textContent = len > 800 ? `${len} / 1000` : '';
  count.classList.toggle('limit', len >= 1000);
  updateSendState();
}
input.addEventListener('input', () => { resizeInput(); saveDraft(); });
input.addEventListener('keydown', (e) => {
  // On touch keyboards Enter adds a line; the arrow button sends.
  if (e.key === 'Enter' && !e.shiftKey && !coarsePointer) {
    e.preventDefault();
    $('composer').requestSubmit();
  }
});

function renderComposerHint() {
  const hint = $('composer-hint');
  hint.replaceChildren();
  if (coarsePointer) {
    hint.textContent = 'Tap the arrow to send · tap a message to inspect it';
    return;
  }
  hint.append(kbd('Enter'), ' send · ', kbd('Shift+Enter'), ' new line · ', kbd('/'), ' focus · click a message to inspect it');
}

// Publishes one message. Returns true when the API accepted it (202).
async function sendMessage(content, replyTo = null) {
  if (!state.room || !isMember() || state.sending) return false;
  state.sending = true;
  const btn = $('send-btn');
  btn.setAttribute('aria-busy', 'true');
  updateSendState();
  const roomId = state.room.id;
  const startedAt = performance.now();
  try {
    const body = { userId: state.userId, content };
    if (replyTo && replyTo.id && !replyTo.missing) body.replyToId = replyTo.id;
    const queued = await api('POST', `/api/rooms/${roomId}/messages`, body);
    if (body.replyToId) queued.replyTo = replyTo; // show the quote while the message is queued
    // the consumer may already have stored it (the SSE event can beat the 202 answer)
    if (state.recs.get(queued.streamId)?.status !== 'stored') departTrain(queued.streamId);
    log('xadd', ['202 Accepted · ', { b: queued.streamId }]);
    // Show the message right away as "queued"; SSE turns it into "stored".
    if (state.room && state.room.id === roomId && !state.recs.has(queued.streamId)) {
      addRecord({ msg: queued, status: 'queued', startedAt });
    }
    setTimeout(refreshStreamInfo, 600);
    return true;
  } catch (err) {
    toast(`Not sent: ${err.message}`, 'error', { label: 'Try again', run: () => sendMessage(content, replyTo) });
    return false;
  } finally {
    state.sending = false;
    btn.removeAttribute('aria-busy');
    updateSendState();
  }
}

$('composer').addEventListener('submit', async (e) => {
  e.preventDefault();
  const content = input.value;
  if (!content.trim() || state.sending) return;
  const roomId = state.room.id;
  const replyTo = state.replyTo;
  const sent = await sendMessage(content, replyTo);
  if (sent && state.replyTo === replyTo) cancelReply({ focus: false });
  // Clear the input only if it still holds the text that was sent in the same room;
  // a new text typed while the request was on its way is kept.
  if (sent && state.room && state.room.id === roomId && input.value === content) {
    input.value = '';
    resizeInput();
    saveDraft();
  }
});

// ---------- keyboard shortcuts ----------
document.addEventListener('keydown', (e) => {
  if (document.querySelector('dialog[open]')) return; // dialogs handle their own keys
  const typing = e.target.closest('input, textarea, select, [contenteditable="true"]');
  if (e.key === '/' && !typing && !e.ctrlKey && !e.metaKey && !e.altKey) {
    e.preventDefault();
    if (!$('composer').hidden) input.focus();
    else if (!$('join-bar').hidden) $('join-btn').focus();
    return;
  }
  if ((e.key === 'w' || e.key === 'W') && !typing && !e.ctrlKey && !e.metaKey && !e.altKey && !e.target.closest('.m')) {
    e.preventDefault();
    setWide(!state.wide);
    return;
  }
  if (e.key === 'Escape') {
    if (document.body.classList.contains('sheet-open')) closeSheet();
    else if (state.replyTo) cancelReply();
    else if (state.selected) {
      const sid = state.selected;
      selectMessage(null);
      const row = document.querySelector(`.m[data-sid="${sid}"]`);
      if (row) row.focus();
    } else if (typing === input) input.blur();
    return;
  }
  if (e.altKey && (e.key === 'ArrowUp' || e.key === 'ArrowDown')) {
    e.preventDefault();
    switchRoomBy(e.key === 'ArrowDown' ? 1 : -1);
  }
});

// ---------- start ----------
(async function init() {
  resetLog();
  setWide(store.get('localStorage', 'chat.wide') === '1');
  setSound(store.get('localStorage', 'chat.sound') !== '0');
  renderInspector();
  renderComposerHint();
  setSse('idle');
  updateBanner();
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
    toast(`Could not load data: ${err.message}`, 'error', { label: 'Reload', run: () => location.reload() });
  }
})();
