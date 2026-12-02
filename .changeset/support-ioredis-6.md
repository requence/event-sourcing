---
'@requence/event-sourcing': minor
---

ioredis 6 is now supported: the `ioredis` peer dependency range is `^5.9.3 || ^6.0.0`. `redisLock` and `redisKeyInvalidation` work unchanged with both major versions.

ioredis 6 requires Node.js 20 or newer and uses RESP3 by default. Pass `protocol: 2` to the ioredis client to keep the wire protocol of ioredis 5.
