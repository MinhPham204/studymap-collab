# hocuspocus-server

WebSocket server providing real-time collaborative editing of roadmap documents for MeMap.

## Overview

A Node.js/TypeScript server built on `@hocuspocus/server` that enables multiple users to collaboratively edit a roadmap simultaneously using Yjs CRDT. On document authentication it loads the authorized Draft through roadmap-service REST. Coalesced snapshots are published to the Redis Stream (`roadmap-document-updates`); roadmap-service writes them to the separate Draft collection and sends an application acknowledgement only after MongoDB confirms the write. This server also acts as a WebRTC signalling relay.

## Tech Stack

| Technology | Version | Purpose |
|---|---|---|
| Node.js | 18+ | Runtime |
| TypeScript | 5.x | Language |
| @hocuspocus/server | 3.x | WebSocket server with Y.Doc lifecycle hooks |
| Yjs | 13.x | CRDT document model (shared maps for nodes, edges, meta) |
| Roadmap REST API | - | Authenticate/load the authorized Draft using the caller's bearer token |
| Redis (ioredis) | - | Publish `DRAFT_CHECKPOINT` events and receive durable checkpoint acknowledgements/Publish requests |

## Port & Routes

- WebSocket: `:1234` (single endpoint — document name = roadmap ID)

Clients connect with `new HocuspocusProvider({ url: 'ws://localhost:1234', name: '<roadmapId>' })`.

## Key Features

- **Document load**: authentication calls `GET /api/roadmap/{roadmapId}/draft` through roadmap-service; `onLoadDocument` hydrates Y.Maps from that Draft.
- **Document persistence**: Hocuspocus coalesces changes (defaults: 2 seconds debounce, 10 seconds max debounce) and publishes a full `DRAFT_CHECKPOINT` with monotonically increasing sequence. `checkpoint_saved` is broadcast only after roadmap-service has written the Draft to MongoDB.
- **Publish checkpoint**: roadmap-service requests an immediate snapshot with a `publishRequestId`; Hocuspocus captures it while editing can continue. Publish uses the immutable staged payload for that checkpoint.
- **String vs ObjectId ID handling**: Automatically detects whether the roadmap `_id` is stored as a plain string or BSON `ObjectId` and queries accordingly.
- **Room management**: Tracks connected clients per document in an in-memory `rooms` Map.
- **WebRTC signalling**: `onStateless` handles `join`, `offer`, `answer`, `candidate`, and `user_exit` messages, relaying SDP and ICE candidates between peers for video/audio presence features.
- **Presence broadcast**: On join, all current room members receive a `room_users` list; on disconnect, remaining members receive a `user_exit` notification.
- **Redis retry**: ioredis configured with exponential back-off reconnect strategy (max 5 s delay).

## Running Locally

```bash
cd hocuspocus-server
yarn dev      # nodemon + ts-node (watch mode)
yarn build    # compile TypeScript to dist/
yarn start    # node dist/server.js
```

Requires the roadmap-service REST API and Redis. MongoDB access belongs to roadmap-service; Hocuspocus does not connect to MongoDB.

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `HOCUSPOCUS_PORT` | `1234` | WebSocket server port |
| `REDIS_HOST` | `localhost` | Redis host |
| `REDIS_PORT` | `6382` | Redis port |
| `REDIS_STREAM_KEY` | `roadmap-document-updates` | Redis Stream key for publishing document snapshots |
| `ROADMAP_SERVICE_URL` | `http://localhost:8083/road-map` | Roadmap-service base URL used to load Draft via authenticated REST |
| `PROFILE_SERVICE_URL` | `http://localhost:8082/profile` | Profile base URL used for authoritative account-status checks |
| `INTERNAL_API_KEY` | empty (status checks fail closed) | Shared service-to-service key for Profile status lookup; never expose to a client |
| `HOCUSPOCUS_DEBOUNCE_MS` | `2000` | Coalesce delay before a Draft checkpoint is emitted |
| `HOCUSPOCUS_MAX_DEBOUNCE_MS` | `10000` | Maximum coalesce delay during continuous editing |

Before establishing a collaboration session, Hocuspocus checks the authenticated JWT subject's Profile status. When it receives `user-account-disabled` through Redis Pub/Sub, it closes that user's connected sockets and rejects any subsequent document update or reconnect. Configure the same high-entropy key as Profile's `SECURITY_INTERNAL_API_KEY` and Gateway's `INTERNAL_API_KEY`.

### Draft save and Publish contract

1. The editor connects with its Keycloak bearer token. Hocuspocus uses it to read the Draft; it does not issue a REST whole-Draft write.
2. Autosave emits a `DRAFT_CHECKPOINT` stream item. `roadmap-service` updates one mutable Draft and XACKs only after the Mongo write succeeds. Failed/pending items are reclaimed after `ROADMAP_STREAM_PENDING_MIN_IDLE_MS` (default 30000). An acknowledged item is deleted only when no other consumer group exists; with other groups, retain the stream item for them. Apply external Redis retention only after accounting for every consumer group's pending state. A checkpoint acknowledgement is then broadcast to the editor.
3. The teacher explicitly confirms Publish. The editor calls `POST /api/roadmap/{roadmapId}/publish` with a unique `publishRequestId`. The service requests an immediate Hocuspocus checkpoint and creates an immutable version only from its durable staged snapshot.
4. The response provides `roadmapVersionId` and `versionNumber`. Consumers should pin this identity on allocations; allocations already in progress retain their existing version. B/C consumer changes are outside this A-owned change.

If the checkpoint is not confirmed before the configured timeout, Publish fails and can be retried. Do not treat Redis enqueue or XACK alone as proof that Draft is durable.
