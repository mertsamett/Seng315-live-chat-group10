'use strict';

// User interface - plain JavaScript. It uses the REST API for every action and
// Server-Sent Events (GET /api/rooms/:id/events) for live updates of the open room.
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
};

const $ = (id) => document.getElementById(id);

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
  const el = document.createElement('div');
  el.className = `toast ${type}`;
  el.textContent = text;
  $('toasts').appendChild(el);
  setTimeout(() => el.remove(), 5000);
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

function isMember() {
  return Boolean(state.room && state.userId && state.room.members.some((m) => m.id === state.userId));
}

// ---------- health and stream monitor ----------
async function refreshHealth() {
  let services = { api: 'down', database: 'down', redis: 'down' };
  try {
    const res = await fetch('/api/health');
    services = (await res.json()).services;
  } catch { /* API unreachable */ }
  document.querySelectorAll('#health .dot').forEach((dot) => {
    dot.className = `dot ${services[dot.dataset.service] === 'up' ? 'up' : 'down'}`;
  });
}

async function refreshStreamInfo() {
  try {
    const info = await api('GET', '/api/stream/info');
    const set = (k, v) => { document.querySelector(`#stream-info [data-k="${k}"]`).textContent = v; };
    set('length', info.length);
    set('pending', info.consumerGroup ? info.consumerGroup.pending : '–');
    set('last', info.consumerGroup ? info.consumerGroup.lastDeliveredId : '–');
    set('dead', info.deadLetter.length);
  } catch (err) {
    document.querySelectorAll('#stream-info dd').forEach((dd) => { dd.textContent = '–'; });
  }
}

// ---------- users ----------
async function loadUsers() {
  state.users = await api('GET', '/api/users');
  const select = $('user-select');
  select.length = 1;
  for (const u of state.users) {
    const opt = document.createElement('option');
    opt.value = u.id;
    opt.textContent = `${u.displayName} (@${u.username})`;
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
  if (!state.rooms.length) {
    const li = document.createElement('li');
    li.textContent = 'No rooms yet';
    list.appendChild(li);
  }
  for (const room of state.rooms) {
    const li = document.createElement('li');
    li.dataset.id = room.id;
    if (state.room && state.room.id === room.id) li.classList.add('active');
    const name = document.createElement('span');
    name.textContent = `# ${room.name}`;
    const count = document.createElement('span');
    count.className = 'count';
    count.textContent = `${room.memberCount} member${room.memberCount === 1 ? '' : 's'}`;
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
  $('room-title').textContent = room ? `# ${room.name}` : 'Select a room';
  $('room-desc-text').textContent = room ? room.description || 'No description' : 'Choose a user and a room on the left.';
  $('members').textContent = room ? `Members: ${room.members.map((m) => m.displayName).join(', ')}` : '';
  const member = isMember();
  $('join-btn').hidden = !room || !state.userId || member;
  $('leave-btn').hidden = !room || !member;
  $('message-input').disabled = !member;
  $('send-btn').disabled = !member;
  $('message-input').placeholder = member
    ? 'Write a message… (Enter to send, Shift+Enter for a new line)'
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
    toast('You left the room');
  } catch (err) {
    toast(err.message, 'error');
  }
});

// ---------- messages ----------
function messageElement(msg, { queued = false, failed = null } = {}) {
  const li = document.createElement('li');
  li.className = 'msg';
  li.dataset.streamId = msg.streamId;
  li.dataset.userId = msg.userId;
  if (msg.userId === state.userId) li.classList.add('mine');
  if (queued) li.classList.add('queued');
  if (failed) li.classList.add('failed');

  const meta = document.createElement('div');
  meta.className = 'meta';
  const author = document.createElement('span');
  author.className = 'author';
  author.textContent = msg.author ? msg.author.displayName : 'You';
  const time = document.createElement('span');
  time.textContent = formatTime(msg.sentAt || msg.createdAt);
  const stateEl = document.createElement('span');
  stateEl.className = 'state';
  stateEl.textContent = failed ? `✕ not stored: ${failed}` : queued ? '⏳ queued in Redis Stream' : '✓ stored';
  meta.append(author, time, stateEl);

  const body = document.createElement('div');
  body.className = 'body';
  body.textContent = msg.content;

  li.append(meta, body);
  return li;
}

function renderMessagesOwnership() {
  document.querySelectorAll('.msg').forEach((li) => li.classList.toggle('mine', Number(li.dataset.userId) === state.userId));
}

function scrollToBottom() {
  const list = $('messages');
  list.scrollTop = list.scrollHeight;
}

function renderMessages(messages) {
  const list = $('messages');
  list.replaceChildren();
  state.shownStreamIds.clear();
  if (!messages.length) {
    const empty = document.createElement('li');
    empty.className = 'empty';
    empty.textContent = 'No messages yet. Say hello!';
    list.appendChild(empty);
  }
  for (const msg of messages) {
    list.appendChild(messageElement(msg));
    state.shownStreamIds.add(msg.streamId);
  }
  scrollToBottom();
}

// Adds a stored message, or turns the matching "queued" bubble into "stored".
function showStoredMessage(msg) {
  if (!state.room || msg.roomId !== state.room.id) return;
  const existing = document.querySelector(`.msg[data-stream-id="${msg.streamId}"]`);
  if (existing) {
    existing.replaceWith(messageElement(msg));
  } else if (!state.shownStreamIds.has(msg.streamId)) {
    const empty = document.querySelector('#messages .empty');
    if (empty) empty.remove();
    $('messages').appendChild(messageElement(msg));
  }
  state.shownStreamIds.add(msg.streamId);
  scrollToBottom();
}

// Marks a queued bubble as failed (the entry ended in the dead-letter stream).
function showFailedMessage(streamId, reason) {
  const existing = document.querySelector(`.msg[data-stream-id="${streamId}"]`);
  if (!existing || !existing.classList.contains('queued')) return;
  const msg = { streamId, userId: Number(existing.dataset.userId), content: existing.querySelector('.body').textContent, sentAt: new Date().toISOString() };
  existing.replaceWith(messageElement(msg, { failed: reason || 'processing failed' }));
}

// Reads the latest stored messages and adds the ones that are not shown yet
// (used after (re)connecting and while polling, so no stored message is skipped).
async function syncLatest(roomId, token) {
  const latest = await api('GET', `/api/rooms/${roomId}/messages?limit=100`).catch(() => []);
  if (token !== state.roomToken) return;
  latest.forEach(showStoredMessage);
}

function closeSubscription() {
  if (state.events) state.events.close();
  state.events = null;
  clearInterval(state.pollTimer);
  state.pollTimer = null;
}

// Server-Sent Events: the server pushes every message as soon as the Redis Stream
// consumer has stored it. "ready" arrives on every (re)connection; then the latest
// history is read again to fill any gap. If SSE fails we fall back to polling.
function subscribe(roomId, token) {
  closeSubscription();
  const events = new EventSource(`/api/rooms/${roomId}/events`);
  state.events = events;
  events.addEventListener('message', (e) => showStoredMessage(JSON.parse(e.data)));
  events.addEventListener('failed', (e) => {
    const data = JSON.parse(e.data);
    showFailedMessage(data.streamId, data.error);
  });
  events.addEventListener('ready', () => {
    clearInterval(state.pollTimer);
    state.pollTimer = null;
    syncLatest(roomId, token);
  });
  events.onerror = () => {
    if (token !== state.roomToken || state.pollTimer) return;
    state.pollTimer = setInterval(() => syncLatest(roomId, token), 4000);
  };
}

// Safety net for this tab's own queued messages: asks GET /api/messages/:streamId
// until the message is stored or has failed, so a bubble never stays "queued".
async function checkQueuedMessages() {
  const queued = document.querySelectorAll('.msg.queued');
  for (const li of queued) {
    try {
      const res = await fetch(`/api/messages/${li.dataset.streamId}`);
      const json = await res.json().catch(() => ({}));
      if (res.status === 200 && json.data.status === 'stored') showStoredMessage(json.data.message);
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
  try {
    const queued = await api('POST', `/api/rooms/${roomId}/messages`, { userId: state.userId, content });
    // Show the message right away as "queued"; SSE replaces it once it is stored.
    // If the user switched rooms meanwhile, the bubble belongs to the other room.
    if (state.room && state.room.id === roomId && !state.shownStreamIds.has(queued.streamId)) {
      const empty = document.querySelector('#messages .empty');
      if (empty) empty.remove();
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
