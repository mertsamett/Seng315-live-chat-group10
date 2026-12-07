# Live Chat Application (Chat API) – Group 10

SENG315 & SENG451 · Fall 2026 · Homework II · Section 1

A live chat system with users, chat rooms and conversations. The system is built from three layers:

| Layer | Technology | Responsibility | Owner |
|---|---|---|---|
| **API** | Node.js, Express (REST, JSON) | REST endpoints, validation, error handling, Server-Sent Events, UI | Metin Mert Öztoprak |
| **Messaging** | Redis Streams | Asynchronous message processing: producer (`XADD`), consumer group (`XREADGROUP`, `XACK`), retry (`XCLAIM`), dead-letter stream | Mert Samet Kurtuluş |
| **Data** | Sequelize ORM, PostgreSQL | Models, relationships, migrations, repositories, persistence | Kağan Karkı |

- **Live application:** https://live-chat-group10.onrender.com
- **Repository:** https://github.com/mertsamett/Seng315-live-chat-group10

## How a message travels through the system

```
Browser UI ──POST /api/rooms/:id/messages──▶ API (validate, check membership)
                                              │ XADD chat:messages
                                              ▼
                                   Redis Stream "chat:messages"   ◀── 202 Accepted returned to the client
                                              │ XREADGROUP (group "message-persisters")
                                              ▼
                                   Consumer ──▶ Sequelize ──▶ PostgreSQL (messages table)
                                              │ XACK
                                              ▼
                       "message.persisted" event ──▶ SSE /api/rooms/:id/events ──▶ Browser UI
```

The component and deployment diagram is in [`docs/architecture.png`](docs/architecture.png)
(editable source: [`docs/Architecture.drawio`](docs/Architecture.drawio)).

Users, rooms and memberships are handled synchronously (API → Sequelize → PostgreSQL).
Sending a message is asynchronous: the API only writes the message to the Redis Stream and answers
**202 Accepted**; a consumer group stores it and then acknowledges it (`XACK`). Entries that fail temporarily
stay pending and are delivered again with `XCLAIM`; after 3 deliveries in total, or at once on a permanent
error such as an unknown room, they are copied to the dead-letter stream `chat:messages:dead` and acknowledged.
`GET /api/messages/:streamId` tells whether a message is `stored`, still `queued`, or `failed`.

## Running locally

Requirements: Node.js 20+, PostgreSQL 14+ and Redis 6.2+ (or Docker).

```bash
docker compose up -d          # PostgreSQL (livechat + livechat_test) and Redis
cp .env.example .env
npm install
npm start                     # runs migrations, inserts demo data, starts consumer and API
```

Open http://localhost:3000. Demo users `metin`, `mert`, `kagan` and the room `general` are created on the first start.

### Scripts

| Command | Description |
|---|---|
| `npm start` | Start the application (migrations run automatically) |
| `npm run dev` | Start with automatic restart on file changes |
| `npm run migrate` / `npm run migrate:down` | Apply / revert database migrations |
| `npm test` | Run all automated tests (needs local PostgreSQL and Redis) |
| `npm run test:api` / `test:messaging` / `test:data` | Tests of one layer |
| `npm run demo:dead-letter` | Write an invalid entry to the stream to show the dead-letter flow |

## REST API

Base path `/api`. Successful responses are `{ "data": ... }` (exceptions: `/health` returns
`{ status, services, ... }`, 204 responses have no body, `/rooms/:id/events` is a `text/event-stream`).
Errors are `{ "error": { "code": "...", "message": "..." } }`; validation errors also contain `details`.

| Method | Path | Description | Success |
|---|---|---|---|
| POST | `/users` | Register a user `{username, displayName}` | 201 |
| GET | `/users` | List users | 200 |
| GET | `/users/:id` | Get one user | 200 |
| POST | `/rooms` | Create a room `{name, description?, createdBy}`; creator becomes a member | 201 |
| GET | `/rooms` | List rooms with member counts | 200 |
| GET | `/rooms/:id` | Room with its members | 200 |
| DELETE | `/rooms/:id?userId=` | Delete a room (creator only) | 204 |
| POST | `/rooms/:id/members` | Join a room `{userId}` | 201 / 200 |
| DELETE | `/rooms/:id/members/:userId` | Leave a room | 204 |
| POST | `/rooms/:id/messages` | Send a message `{userId, content, replyToId?}` → Redis Stream. `replyToId` (optional) answers a stored message of the same room | **202** |
| GET | `/rooms/:id/messages?limit=&before=` | Stored messages, oldest first, with paging | 200 |
| GET | `/rooms/:id/events` | Server-Sent Events: messages as soon as they are stored | 200 (stream) |
| GET | `/messages/:streamId` | Status of a sent message: `stored` (200), `queued` (202), `failed` (200, moved to the dead-letter stream) or unknown (404) | 200 / 202 / 404 |
| GET | `/health` | Status of API, PostgreSQL and Redis | 200 / 503 |
| GET | `/stream/info` | Stream length, consumer group, pending entries, dead letters (ids and metadata, no message texts) | 200 |

Error codes: `400 VALIDATION_ERROR / INVALID_JSON`, `403 FORBIDDEN`, `404 NOT_FOUND`, `409 CONFLICT`,
`413 PAYLOAD_TOO_LARGE`, `503 SERVICE_UNAVAILABLE`, `500 INTERNAL_ERROR`.

Example:

```http
POST /api/rooms/1/messages
Content-Type: application/json

{ "userId": 2, "content": "Hello everyone!" }
```
```json
HTTP/1.1 202 Accepted
{ "data": { "streamId": "1796298905650-0", "status": "queued", "roomId": 1, "userId": 2,
            "content": "Hello everyone!", "replyToId": null, "sentAt": "2026-12-03T11:55:05.650Z" } }
```

A Postman collection with the full scenario and the error cases is in [`postman/`](postman/).

## Data model

| Table | Columns | Relationships |
|---|---|---|
| `users` | id, username (unique), display_name, timestamps | 1–N `chat_rooms` (creator), N–M `chat_rooms` via `room_members`, 1–N `messages` |
| `chat_rooms` | id, name (unique, case-insensitive through an index on `lower(name)`), description, created_by → users | N–M `users`, 1–N `messages` |
| `room_members` | user_id → users, room_id → chat_rooms (composite PK), joined_at | join table |
| `messages` | id, room_id → chat_rooms, user_id → users, content, stream_id (unique), reply_to_id → messages (nullable), sent_at, timestamps | N–1 room, N–1 user, N–1 answered message (reply) |

`messages.stream_id` stores the id of the Redis Stream entry. Its unique constraint makes the consumer
idempotent: the same entry can never be stored twice. Deleting a room cascades to its members and messages. `reply_to_id` uses `ON DELETE SET NULL`, so a reply
is kept when the answered message is deleted.

## Tests

`npm test` runs 43 automated tests (Jest + Supertest) against real PostgreSQL and Redis instances.
The tests use their own database (`livechat_test`) and Redis database 1 and empty them first, so never point
`TEST_DATABASE_URL` / `TEST_REDIS_URL` at real data.

- `tests/api.test.js` – 22 tests: endpoints, validation, status codes, end-to-end message flow, replies, message status
  (stored / failed / 404), two simultaneous requests for the same room name
- `tests/messaging.test.js` – 9 tests: XADD, consumer group + XACK, retry with XCLAIM, dead-letter, delivery
  state, Redis client unavailable
- `tests/data.test.js` – 12 tests: migrations, constraints, relationships, idempotency, replies, cascade delete,
  persistence, case-insensitive room names

The Postman collection (21 requests, 27 assertions) can be run with
`npx newman run postman/LiveChat.postman_collection.json -e postman/LiveChat-Local.postman_environment.json`
while the application is running. Request 1 creates new names, so the collection can be run again and again.

## Deployment (Render)

`render.yaml` is a Render Blueprint that creates the web service, a Key Value (Redis-compatible)
instance and a PostgreSQL database. In Render: **New → Blueprint → select this repository → Apply**.
Migrations and demo data run automatically on start. The database is pinned to PostgreSQL 16.
The free web service sleeps after 15 minutes without traffic; the first request then takes about a minute.
The free Key Value instance keeps its data in memory only, and a free database expires 30 days after it
was created.

## Limitations

- There is no login: the user is chosen from a list (demo users). The API checks membership for sending
  messages and the creator for deleting a room, based on the user id in the request.
- Rooms are public: everyone can read the history and the live events of a room; only members can write.
- `MAXLEN ~ 10000` trims old stream entries, and the free Redis instance does not keep data after a restart.
  Messages that are already stored in PostgreSQL are not affected.
- The UI loads the last 100 messages when a room is opened (new messages are added live); older messages are
  available through `?before=` in the API.
  Deleting a room is available in the API (and Postman), not in the UI.

## Project structure

```
src/
  config/env.js          configuration from environment variables
  api/                   API layer: Express app, routes, validation, errors, SSE
  messaging/             Messaging layer: Redis connections, producer, consumer group, stream info
  data/                  Data layer: Sequelize instance, models, migrations, repositories, seed
  server.js              starts Data → Messaging → API
public/                  user interface (HTML, CSS, JavaScript)
tests/                   automated tests of all three layers
postman/                 Postman collection and environments
scripts/                 demo and helper scripts
docs/                    architecture diagram (PNG + draw.io source)
render.yaml              Render Blueprint (deployment)
docker-compose.yml       local PostgreSQL and Redis
```

## References

Express (expressjs.com) · Redis Streams (redis.io/docs/latest/develop/data-types/streams) ·
node-redis (github.com/redis/node-redis) · Sequelize (sequelize.org) · Umzug (github.com/sequelize/umzug) ·
PostgreSQL (postgresql.org/docs) · Joi (joi.dev) · Jest (jestjs.io) · Supertest (github.com/ladjs/supertest) ·
Render (render.com/docs)
