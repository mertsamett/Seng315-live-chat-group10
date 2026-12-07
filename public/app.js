'use strict';

// User interface - plain JavaScript. It uses the REST API for every action and
// Server-Sent Events (GET /api/rooms/:id/events) for live updates of the open room.
// Every message shows its trip through the system:
//   XADD (POST -> 202, Redis Stream) -> consumer group -> PostgreSQL (stored)
const state = {
  users: [],
  rooms: [],
  userId: null,
  room: null, // currently opened room (with members)
  events: null, // EventSource for the open room
  pollTimer: null,
  statusTimer: null, // checks the status of this tab's queued messages
  openSeq: 0, // increases on every click on a room; only the latest click is applied
  roomToken: 0, // increases when another room is shown; late answers for an older room are ignored
  sending: false, // a message is being sent
  shownStreamIds: new Set(),
  inflight: new Map(), // streamId -> { msg, startedAt } for messages this tab sent and is waiting for
};

const $ = (id) => document.getElementById(id);

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}

// ---------- helpers ----------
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

function save(key, value) {
  try { localStorage.setItem(key, value); } catch { /* storage not available */ }
}
function load(key) {
  try { return localStorage.getItem(key); } catch { return null; }
}

function formatTime(iso) {
  return new Date(iso).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
}

function clock() {
  return new Date().toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false });
}

function isMember() {
  return Boolean(state.room && state.userId && state.room.members.some((m) => m.id === state.userId));
}

function userById(id) {
  return state.users.find((u) => u.id === id) || null;
}

// ---------- event log (what this tab sent and received) ----------
// parts: strings, or { b: 'text' } for an emphasised part (ids, names).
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
  li.append(el('span', 't', clock()), el('span', 'tag', tag), txt);
  list.appendChild(li);
  while (list.children.length > 80) list.firstElementChild.remove();
  list.scrollTop = list.scrollHeight;
}

function resetLog() {
  $('log').replaceChildren(el('li', 'idle', 'Send a message to see XADD → consumer → PostgreSQL here.'));
}

$('clear-log').addEventListener('click', resetLog);

// ---------- health, live connection and stream monitor ----------
async function refreshHealth() {
  let services = { api: 'down', database: 'down', redis: 'down' };
  try {
    const res = await fetch('/api/health');
    services = (await res.json()).services;
  } catch { /* API unreachable */ }
  document.querySelectorAll('#health .svc[data-service]').forEach((item) => {
    item.className = `svc ${services[item.dataset.service] === 'up' ? 'up' : 'down'}`;
  });
}

function setSse(mode) {
  const item = $('sse-state');
  item.dataset.state = mode;
  item.querySelector('span').textContent = mode === 'polling' ? 'sse · polling' : 'sse';
}

async function refreshStreamInfo() {
  const set = (k, v) => { document.querySelector(`.monitor [data-k="${k}"]`).textContent = v; };
  try {
    const info = await api('GET', '/api/stream/info');
    const group = info.consumerGroup;
    $('stream-name').textContent = info.stream;
    set('length', info.length);
    set('pending', group ? group.pending : '–');
    set('dead', info.deadLetter.length);
    set('consumers', group ? group.consumers : '–');
    set('group', group ? group.name : '–');
    set('last', group ? group.lastDeliveredId : '–');
    document.querySelector('[data-metric="pending"]').classList.toggle('hot', Boolean(group && group.pending > 0));
    document.querySelector('[data-metric="dead"]').classList.toggle('hot', info.deadLetter.length > 0);
  } catch {
    document.querySelectorAll('.monitor [data-k]').forEach((dd) => { dd.textContent = '–'; });
  }
}

// ---------- users ----------
async function loadUsers() {
  state.users = await api('GET', '/api/users');
  const select = $('user-select');
  select.length = 1;
  for (const u of state.users) {
    const opt = el('option', '', `${u.displayName} (@${u.username})`);
    opt.value = u.id;
    select.appendChild(opt);
  }
  const saved = Number(load('chat.userId'));
  if (saved && state.users.some((u) => u.id === saved)) {
    select.value = String(saved);
    state.userId = saved;
  }
}

$('user-select').addEventListener('change', (e) => {
  state.userId = Number(e.target.value) || null;
  save('chat.userId', state.userId || '');
  renderRoomHeader();
  renderMessagesOwnership();
});

$('register-form').addEventListener('submit', async (e) => {
  e.preventDefault();
  try {
    const user = await api('POST', '/api/users', {
      username: $('reg-username').value,
      displayName: $('reg-display').value,
    });
    await loadUsers();
    $('user-select').value = String(user.id);
    $('user-select').dispatchEvent(new Event('change'));
    e.target.reset();
    $('register').open = false;
    log('info', ['user created ', { b: `@${user.username}` }]);
    toast(`Welcome, ${user.displayName}!`, 'success');
  } catch (err) {
    toast(err.message, 'error');
  }
});

// ---------- rooms ----------
async function loadRooms() {
  state.rooms = await api('GET', '/api/rooms');
  const list = $('room-list');
  list.replaceChildren();
  $('room-count').textContent = state.rooms.length || '';
  if (!state.rooms.length) list.appendChild(el('li', 'none', 'No rooms yet'));
  for (const room of state.rooms) {
    const li = el('li');
    li.dataset.id = room.id;
    if (state.room && state.room.id === room.id) li.classList.add('active');
    const name = el('span', 'room-name');
    name.append(el('span', 'hash', '#'), document.createTextNode(room.name));
    const count = el('span', 'count', String(room.memberCount));
    count.title = `${room.memberCount} member${room.memberCount === 1 ? '' : 's'}`;
    li.append(name, count);
    li.addEventListener('click', () => openRoom(room.id));
    list.appendChild(li);
  }
}

$('refresh-rooms').addEventListener('click', () => loadRooms().catch((err) => toast(err.message, 'error')));
$('refresh-stream').addEventListener('click', refreshStreamInfo);

$('room-form').addEventListener('submit', async (e) => {
  e.preventDefault();
  if (!state.userId) return toast('Select a user first', 'error');
  try {
    const room = await api('POST', '/api/rooms', {
      name: $('room-name').value,
      description: $('room-desc').value,
      createdBy: state.userId,
    });
    e.target.reset();
    await loadRooms();
    await openRoom(room.id);
    log('info', ['room created ', { b: `#${room.name}` }]);
    toast(`Room #${room.name} created`, 'success');
  } catch (err) {
    toast(err.message, 'error');
  }
});

// Opening a room loads its details and history and subscribes to its live events.
// If the user clicks another room while the answers are still on their way, only
// the latest click is applied, so rooms never mix. The current room (and its live
// connection) is replaced only when the new room has loaded; if loading fails,
// the current room stays as it is and keeps receiving live updates.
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
  document.querySelectorAll('#room-list li').forEach((li) => li.classList.toggle('active', Number(li.dataset.id) === roomId));
  renderRoomHeader();
  renderMessages(messages);
  subscribe(roomId, token); // closes the previous room's connection
}

function renderRoomHeader() {
  const room = state.room;
  const title = $('room-title');
  title.replaceChildren();
  if (room) title.append(el('span', 'hash', '#'), document.createTextNode(room.name));
  else title.textContent = 'Select a room';
  $('room-desc-text').textContent = room ? room.description || 'No description' : 'Choose a user and a room on the left.';
  $('members').textContent = room
    ? `${room.members.length} member${room.members.length === 1 ? '' : 's'} · ${room.members.map((m) => m.displayName).join(', ')}`
    : '';
  const member = isMember();
  $('join-btn').hidden = !room || !state.userId || member;
  $('leave-btn').hidden = !room || !member;
  $('message-input').disabled = !member;
  $('send-btn').disabled = !member;
  $('message-input').placeholder = member
    ? `Message #${room.name}`
    : state.userId ? 'Join the room to write messages' : 'Select a user first';
}

$('join-btn').addEventListener('click', async () => {
  try {
    const roomId = state.room.id;
    const token = state.roomToken;
    await api('POST', `/api/rooms/${roomId}/members`, { userId: state.userId });
    const room = await api('GET', `/api/rooms/${roomId}`);
    loadRooms();
    if (token !== state.roomToken) return; // the user opened another room meanwhile
    state.room = room;
    renderRoomHeader();
    log('info', ['joined ', { b: `#${room.name}` }]);
    toast(`You joined #${state.room.name}`, 'success');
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
    loadRooms();
    if (token !== state.roomToken) return; // the user opened another room meanwhile
    state.room = room;
    renderRoomHeader();
    log('info', ['left ', { b: `#${room.name}` }]);
    toast('You left the room');
  } catch (err) {
    toast(err.message, 'error');
  }
});

// ---------- messages ----------
// The trace line under a message.
//   queued : XADD done, waiting for the consumer group
//   stored : all steps done (full trace for this tab's own messages, short form for history)
//   failed : the entry ended in the dead-letter stream
function traceElement(msg, { queued, failed, full, ms }) {
  const trace = el('div', 'trace');
  trace.setAttribute('aria-label', failed ? 'not stored' : queued ? 'queued in Redis Stream' : 'stored');

  if (!queued && !failed && !full) {
    trace.classList.add('compact');
    trace.append(el('span', 'step done', 'stored'), el('span', 'sid', msg.streamId));
    return trace;
  }

  const consumer = failed ? 'fail' : queued ? 'active' : 'done';
  const pg = failed ? 'fail' : queued ? '' : 'done';
  trace.append(
    el('span', 'step done', 'XADD'),
    el('span', 'wire done'),
    el('span', `step ${consumer}`, failed ? 'consumer ✕' : 'consumer group'),
    el('span', `wire ${pg === 'done' ? 'done' : ''}`),
    el('span', `step ${pg}`, failed ? 'dead-letter' : 'PostgreSQL'),
    el('span', 'sid', msg.streamId)
  );
  if (ms !== undefined) trace.append(el('span', 'ms', `${ms} ms`));
  if (failed) trace.append(el('span', 'reason', failed));
  return trace;
}

function messageElement(msg, { queued = false, failed = null, full = false, ms } = {}) {
  const li = el('li', 'msg');
  li.dataset.streamId = msg.streamId;
  li.dataset.userId = msg.userId;
  if (msg.userId === state.userId) li.classList.add('mine');
  if (queued) li.classList.add('queued');
  if (failed) li.classList.add('failed');

  const author = msg.author || userById(msg.userId);
  const time = el('time', '', formatTime(msg.sentAt || msg.createdAt));
  time.dateTime = msg.sentAt || msg.createdAt;

  const head = el('div', 'msg-head');
  head.append(el('span', 'author', author ? author.displayName : 'You'));
  if (author && author.username) head.append(el('span', 'handle', `@${author.username}`));

  li.append(time, head, el('div', 'body', msg.content), traceElement(msg, { queued, failed, full, ms }));
  return li;
}

function renderMessagesOwnership() {
  document.querySelectorAll('.msg').forEach((li) => li.classList.toggle('mine', Number(li.dataset.userId) === state.userId));
}

function scrollToBottom() {
  const list = $('messages');
  list.scrollTop = list.scrollHeight;
}

function removeEmpty() {
  const empty = document.querySelector('#messages .empty');
  if (empty) empty.remove();
}

function renderMessages(messages) {
  const list = $('messages');
  list.replaceChildren();
  state.shownStreamIds.clear();
  if (!messages.length) {
    const empty = el('li', 'empty');
    empty.append('No messages yet. The first one goes through ', el('code', '', 'XADD'), ' like every other.');
    list.appendChild(empty);
  }
  for (const msg of messages) {
    list.appendChild(messageElement(msg));
    state.shownStreamIds.add(msg.streamId);
  }
  scrollToBottom();
}

// Adds a stored message, or turns the matching "queued" message into "stored".
// source: 'sse' (pushed by the server), 'poll' (status check / gap fill) or 'sync'.
function showStoredMessage(msg, source = 'sync') {
  if (!state.room || msg.roomId !== state.room.id) return;
  const existing = document.querySelector(`.msg[data-stream-id="${msg.streamId}"]`);
  const flight = state.inflight.get(msg.streamId);
  let added = false;

  if (existing) {
    if (existing.classList.contains('queued')) {
      const ms = flight ? Math.round(performance.now() - flight.startedAt) : undefined;
      const node = messageElement(msg, { full: true, ms });
      node.classList.add('arrived');
      existing.replaceWith(node);
      added = true;
    }
  } else if (!state.shownStreamIds.has(msg.streamId)) {
    removeEmpty();
    const node = messageElement(msg);
    if (source !== 'sync') node.classList.add('arrived');
    $('messages').appendChild(node);
    added = true;
  }
  state.inflight.delete(msg.streamId);
  state.shownStreamIds.add(msg.streamId);

  if (added && source !== 'sync') {
    const who = msg.author ? `@${msg.author.username}` : `user ${msg.userId}`;
    log(source, ['stored ', { b: msg.streamId }, ` · ${who}`]);
  }
  if (added) scrollToBottom();
}

// Marks a queued message as failed (the entry ended in the dead-letter stream).
function showFailedMessage(streamId, reason) {
  const existing = document.querySelector(`.msg[data-stream-id="${streamId}"]`);
  if (!existing || !existing.classList.contains('queued')) return;
  const flight = state.inflight.get(streamId);
  const msg = flight ? flight.msg : {
    streamId,
    userId: Number(existing.dataset.userId),
    content: existing.querySelector('.body').textContent,
    sentAt: new Date().toISOString(),
  };
  existing.replaceWith(messageElement(msg, { failed: reason || 'processing failed' }));
  state.inflight.delete(streamId);
  log('fail', ['dead-letter ', { b: streamId }, ` · ${reason || 'processing failed'}`]);
  refreshStreamInfo();
}

// Reads the latest stored messages and adds the ones that are not shown yet
// (used after (re)connecting and while polling, so no stored message is skipped).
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

// Server-Sent Events: the server pushes every message as soon as the Redis Stream
// consumer has stored it. "ready" arrives on every (re)connection; then the latest
// history is read again to fill any gap. If SSE fails we fall back to polling.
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
    log('sse', ['connected · ', { b: `#${roomName}` }]);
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
// until the message is stored or has failed, so a message never stays "queued".
async function checkQueuedMessages() {
  const queued = document.querySelectorAll('.msg.queued');
  for (const li of queued) {
    try {
      const res = await fetch(`/api/messages/${li.dataset.streamId}`);
      const json = await res.json().catch(() => ({}));
      if (res.status === 200 && json.data.status === 'stored') showStoredMessage(json.data.message, 'poll');
      else if (res.status === 200 && json.data.status === 'failed') showFailedMessage(li.dataset.streamId, json.data.error);
      else if (res.status === 404) showFailedMessage(li.dataset.streamId, 'message not found');
    } catch { /* network problem: try again on the next tick */ }
  }
}

$('message-input').addEventListener('input', (e) => {
  $('char-count').textContent = `${e.target.value.length} / 1000`;
});

$('message-input').addEventListener('keydown', (e) => {
  if (e.key === 'Enter' && !e.shiftKey) {
    e.preventDefault();
    $('message-form').requestSubmit();
  }
});

$('message-form').addEventListener('submit', async (e) => {
  e.preventDefault();
  const content = $('message-input').value;
  if (!content.trim()) return toast('Message cannot be empty', 'error');
  if (state.sending) return; // Enter pressed twice: send the message only once
  state.sending = true;
  const roomId = state.room.id;
  const startedAt = performance.now();
  try {
    const queued = await api('POST', `/api/rooms/${roomId}/messages`, { userId: state.userId, content });
    log('xadd', ['202 Accepted · ', { b: queued.streamId }]);
    // Show the message right away as "queued"; SSE replaces it once it is stored.
    // If the user switched rooms meanwhile, the message belongs to the other room.
    if (state.room && state.room.id === roomId && !state.shownStreamIds.has(queued.streamId)) {
      state.inflight.set(queued.streamId, { msg: queued, startedAt });
      removeEmpty();
      $('messages').appendChild(messageElement(queued, { queued: true }));
      scrollToBottom();
    }
    // Clear the input only if it still holds the text that was sent in the same room;
    // a new text typed while the request was on its way is kept.
    if (state.room && state.room.id === roomId && $('message-input').value === content) {
      $('message-input').value = '';
      $('char-count').textContent = '0 / 1000';
    }
    setTimeout(refreshStreamInfo, 800);
  } catch (err) {
    toast(err.message, 'error');
  } finally {
    state.sending = false;
  }
});

// ---------- start ----------
(async function init() {
  resetLog();
  refreshHealth();
  setInterval(refreshHealth, 15000);
  setInterval(refreshStreamInfo, 5000); // the stream monitor refreshes every 5 seconds
  state.statusTimer = setInterval(checkQueuedMessages, 3000);
  try {
    await loadUsers();
    await loadRooms();
    await refreshStreamInfo();
    if (state.rooms.length) await openRoom(state.rooms[0].id);
  } catch (err) {
    toast(`Could not load data: ${err.message}`, 'error');
  }
})();
