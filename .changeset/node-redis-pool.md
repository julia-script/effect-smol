---
"@effect/platform-node": minor
---

NodeRedis now maintains a pool of ioredis clients (configurable via `maxPoolSize`, default 5). The `NodeRedis` service exposes `takeClient` for scoped access to a pooled client, replacing the previous `client` property.
