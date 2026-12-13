# studymap-collab

Real-time collaboration server of [StudyMap](https://github.com/MinhPham204/studymap-platform), a learning platform built around visual roadmaps. It lets several teachers edit the same roadmap draft at once and makes sure their changes are saved.

**Stack:** Node.js 20 · TypeScript 5 · Hocuspocus 3 · Y.js · Redis (ioredis)

## Features

- **Conflict-free editing.** The roadmap is a Y.js document with shared maps for nodes, edges and metadata, so simultaneous edits merge automatically.
- **Access checked on connect.** The server loads the draft from the [roadmap service](https://github.com/MinhPham204/studymap-roadmap) with the user's own token. If the user may not edit it, the connection is refused.
- **Honest save status.** Editors see "saved" only after the roadmap service confirms that the draft is stored in MongoDB.
- **Publish while editing.** Publishing requests an immediate snapshot, and others can keep working.
- **Disabled accounts are cut off.** Their open connections close, and reconnecting is refused.
- **Presence and WebRTC signalling** for calls between people in the same roadmap.

## How a change is saved

```mermaid
sequenceDiagram
    participant E as Editors
    participant C as studymap-collab
    participant Q as Redis Stream
    participant R as studymap-roadmap
    E->>C: Y.js updates
    C->>C: wait 2 s for a pause, 10 s at most
    C->>Q: DRAFT_CHECKPOINT
    Q->>R: consume
    R->>R: write the draft to MongoDB
    R-->>C: confirmed (Redis Pub/Sub)
    C-->>E: checkpoint_saved
```

Each checkpoint has an increasing sequence number, so an older snapshot cannot replace a newer one. This server has no database of its own.

## Connect

There is one WebSocket endpoint, and the document name is the roadmap ID:

```typescript
new HocuspocusProvider({
  url: "ws://localhost:1234",
  name: roadmapId,
  token: accessToken,
  document: new Y.Doc(),
});
```

## Configuration

Copy `.env.example` to `.env`.

| Variable | Default | Purpose |
| --- | --- | --- |
| `HOCUSPOCUS_PORT` | `1234` | WebSocket port |
| `ROADMAP_SERVICE_URL` | `http://localhost:8083/road-map` | Loads drafts |
| `PROFILE_SERVICE_URL` | `http://localhost:8082/profile` | Checks that the account is active |
| `INTERNAL_API_KEY` | empty | Key for that check. Must match the profile service; connections are refused without it |
| `REDIS_HOST`, `REDIS_PORT` | `localhost`, `6382` | Redis |
| `REDIS_STREAM_KEY` | `roadmap-document-updates` | Stream read by the roadmap service |
| `HOCUSPOCUS_DEBOUNCE_MS` | `2000` | Wait after the last edit before saving |
| `HOCUSPOCUS_MAX_DEBOUNCE_MS` | `10000` | Longest wait during continuous editing |

## Run

With the whole stack, follow the [platform setup guide](https://github.com/MinhPham204/studymap-platform#getting-started). To run only this server you need Node.js 20, Yarn 1, Redis, and the roadmap and profile services:

```bash
yarn install
yarn dev      # watch mode
```

```bash
yarn build    # compile to dist/
yarn start    # run the compiled server
yarn test     # build first: the tests use dist/
```

## Project structure

```text
src/
├── server.ts          # Hocuspocus hooks, checkpoints, signalling
└── accountAccess.ts   # Account status checks and disconnection
test/                  # Account access and save coalescing
```
