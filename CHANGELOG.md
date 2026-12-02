# @requence/event-sourcing

## 1.7.0

### Minor Changes

- [`dfd8c11`](https://github.com/requence/event-sourcing/commit/dfd8c118baaeba41c4447a87312856d56e5c9da1) Thanks [@Torsten85](https://github.com/Torsten85)! - ioredis 6 is now supported: the `ioredis` peer dependency range is `^5.9.3 || ^6.0.0`. `redisLock` and `redisKeyInvalidation` work unchanged with both major versions.

  ioredis 6 requires Node.js 20 or newer and uses RESP3 by default. Pass `protocol: 2` to the ioredis client to keep the wire protocol of ioredis 5.

## 1.6.1

### Patch Changes

- [`2f6333c`](https://github.com/requence/event-sourcing/commit/2f6333c1df14eec9ccee1d96575c1a81c8e29bd3) Thanks [@Torsten85](https://github.com/Torsten85)! - `drizzle-kit push` no longer asks to re-add the unique constraint on the `events` table on every run. drizzle-kit reads the columns of a unique constraint back in table order, not in constraint order, so it saw the constraint on `(stream_id, stream_version, stream_type)` as changed each time and offered to truncate the table. The constraint now lists its columns in table order: `(stream_id, stream_type, stream_version)`.

  The constraint is renamed to `events_streamId_streamType_streamVersion_unique`. The next `drizzle-kit push` or generated migration drops the old constraint and adds the new one once; the columns it covers are the same, so no data changes.

## 1.6.0

### Minor Changes

- [#28](https://github.com/requence/event-sourcing/pull/28) [`35b1371`](https://github.com/requence/event-sourcing/commit/35b1371ca6151d883207ae4393537498bdc141b6) Thanks [@Torsten85](https://github.com/Torsten85)! - Add encrypted event fields with crypto-shredding

  Event fields can now be stored encrypted, and destroying their key makes them permanently unreadable while the events themselves stay immutable. Mark a field with `encrypted(schema, { keyId })` in `.withEvents(({ z, encrypted }) => ...)` and pass `encryption` to the event store. Every key ID (for example `user:<id>` or `tenant:<id>`) has its own data key; `store.destroyKey(keyId)` destroys it. Projections, process managers and listeners then receive `null` for the affected fields, and the snapshots of affected projections are dropped so they rebuild without the destroyed values. Aggregate state and aggregate snapshots keep encrypted values sealed, so a snapshot never holds plaintext.

  Values are encrypted with AES-256-GCM, and data keys are stored only wrapped with a master key that never touches the database. `encryption.masterKeys` takes several keys for rotation: append a new key, and existing data keys are rewrapped onto it after `masterKeyGracePeriod`. Key stores are available for every driver: `memoryKeyStore()`, `drizzleKeyStore()` (with the new `encryptionKeys` and `encryptionMasterKeys` tables) and `surrealKeyStore()`. For several instances, `redisKeyInvalidation()` from `@requence/event-sourcing/redis` tells the other instances about a destroyed key, and `keyCacheTtl` bounds how long a destroyed key stays usable on an instance that missed the message. A value that cannot be decrypted for another reason throws the new `DecryptionError`.

  The feature is opt-in: stores without `encryption` behave as before, and there is no new required dependency.

### Patch Changes

- [#28](https://github.com/requence/event-sourcing/pull/28) [`d95ccef`](https://github.com/requence/event-sourcing/commit/d95ccef6b5c055da6733e3d3c2e6914b6f5b97cc) Thanks [@Torsten85](https://github.com/Torsten85)! - Loading an aggregate root from a snapshot no longer applies the snapshot's last event a second time, and snapshots store the stream version after their batch instead of before it. Before, handlers that are not idempotent (such as counters) loaded wrong state, and the next command on a stream loaded from a multi-event snapshot failed with a `ConcurrencyError`. A batch that reaches an `every(n)` boundary now produces one snapshot of the state after its last event, so a snapshot never contains events that come after its `lastEventPosition`.

  New snapshots carry `metadata.format`. Snapshots without it were written by earlier versions and may hold wrong state, so they are ignored on load: the stream is replayed from its first event and the next snapshot replaces the old one. No migration is needed.

- [#28](https://github.com/requence/event-sourcing/pull/28) [`9c87c41`](https://github.com/requence/event-sourcing/commit/9c87c41f655bd594dc5e8fb4d3c74bad2deecfed) Thanks [@Torsten85](https://github.com/Torsten85)! - A projection or process manager created after the event store started initializing, for example after the first command, now catches up on existing events on every driver. It started its catch-up before `.withEventHandlers(...)` was chained, so it asked the driver for an empty selection of streams. SurrealDB and Drizzle loaded nothing, while the memory driver loaded everything and hid the bug. The catch-up now waits until the builder chain has run. Drivers also agree that an empty `loadEvents([])` selection loads no events, while `null` still loads all of them. The storage driver contract covers this case.

## 1.5.1

### Patch Changes

- [`797c4bf`](https://github.com/requence/event-sourcing/commit/797c4bf40c2f6a1426a92683205c093c1ef7cea9) Thanks [@Torsten85](https://github.com/Torsten85)! - Loading a stream no longer loses its lock when the replay outlasts the lock's TTL. The lock was taken before the existing events were folded into the state and extended only by commands, so a long stream — or a slow database under load — let it expire mid-replay; a second writer then took it, and one of the two failed with a `ConcurrencyError` although neither command was slow. The lock is now kept alive on a timer while the replay runs, at a quarter of its TTL, and never beyond it, so a lock nobody releases still expires. Lock handles report their TTL through a new optional `ttl` field; a custom `LockCreator` without it is assumed to use the default 5 s.

## 1.5.0

### Minor Changes

- [`9f155e3`](https://github.com/requence/event-sourcing/commit/9f155e3ff463a391abf30b52a5eb439862f50bb9) Thanks [@Torsten85](https://github.com/Torsten85)! - Add SurrealDB storage adapter

  A new storage adapter backed by SurrealDB (server 3.x, `surrealdb` SDK v2) is available as `@requence/event-sourcing/surreal`. It implements the full storage contract — append-only event log with gapless, commit-ordered global positions via a counter record, per-stream optimistic concurrency with `ConcurrencyError`, checkpoint compare-and-swap, and aggregate-root/projection snapshots. The adapter creates its `SCHEMAFULL` tables automatically with idempotent DDL (opt out via `initSchema: false`; the statements are also exported). `surrealdb` is an optional peer dependency.

  The memory adapter's storage implementation is now also exported as `createMemoryStorage`, and both adapters are covered by a shared storage-driver contract test suite.

### Patch Changes

- [`2a48ef6`](https://github.com/requence/event-sourcing/commit/2a48ef60a9aee5ab3e199f347fe6c1710891cb4e) Thanks [@Torsten85](https://github.com/Torsten85)! - Projections no longer apply the same event twice when several instances share one backing store. Each instance decided what it had already applied from a cursor only it could see, so two instances catching up over the same backlog — or one catching up while the other applied an event it had just appended — both ran the same handler, which showed up in consumers as a duplicate-key error or, where a handler applies a delta, as a silently wrong number. An event is now claimed through the checkpoint's compare-and-swap before its handler runs, so only one instance applies it. The claim is released again if that handler fails, so a failing handler still leaves its event to be retried rather than silently skipped.

## 1.4.1

### Patch Changes

- [#11](https://github.com/requence/event-sourcing/pull/11) [`a6ba842`](https://github.com/requence/event-sourcing/commit/a6ba8420de13278af47f8d093514c663f67cab39) Thanks [@Torsten85](https://github.com/Torsten85)! - Fix a typo in the drizzle adapter's `projectionSnapshot.get` that called `super.parse` instead of `superjson.parse` when deserializing snapshot metadata. Reading back a projection snapshot previously threw a `TypeError` at runtime.

## 1.4.0

### Minor Changes

- [`afbcbe4`](https://github.com/requence/event-sourcing/commit/afbcbe4b5a853335a9e9606cb4325b2b53a7c463) Thanks [@Torsten85](https://github.com/Torsten85)! - Add settled defaults for process managers and transactions. Streams dispatched
  inside a process manager or a transaction cannot call `settled()` themselves —
  the surrounding scope auto-settles them, previously always with default
  options. Both scopes now accept defaults for those auto-settles:
  `createProcessManager(name, { settled: { maxRetries } })` and
  `transaction(handler, { settled: { maxRetries } })`. This makes the
  concurrency retry available to unattended writes (cascades, cross-aggregate
  invariants) where no caller is present to observe or retry a
  `ConcurrencyError`.

  A settle retry now also re-applies the commands within the async context
  captured at the dispatch site (`AsyncLocalStorage.snapshot()`), so
  `AsyncLocalStorage`-based state observed by command handlers and
  `postProcessEvent` — request metadata, tenant or branch scopes — matches the
  first attempt even when the retry runs later from a different context, such as
  an auto-settle. The retry explicitly exits the transaction scope (the first
  attempt already passed the commit gate) and the upstream collection scope (the
  retry is awaited directly).

  The `settled()` guard errors inside process managers and transactions now
  point to the scope-level options.

## 1.3.0

### Minor Changes

- [`c32fb4d`](https://github.com/requence/event-sourcing/commit/c32fb4dfaa5285d63df1c2389263c77eed949427) Thanks [@Torsten85](https://github.com/Torsten85)! - Add optimistic-concurrency retry to `stream.settled()`. Passing
  `settled({ maxRetries })` reloads the aggregate stream and re-applies the
  dispatched commands when the append loses the version race
  (`ConcurrencyError`), instead of surfacing the error. This complements the
  distributed `lock`: the lock serializes writers to avoid the race, while
  `maxRetries` recovers from the residual cases it cannot cover (e.g. a lock TTL
  lapsing, or single-instance writes that still race the storage constraint).

  Defaults to `0` (no retry — the previous behaviour is unchanged). Only the
  append is retried, so command handlers must be pure functions of loaded state
  and their arguments for retries to be safe. A losing attempt's lock is released
  before the retry re-acquires, so retries do not wait out the lock's TTL.

## 1.2.0

### Minor Changes

- [`7ed5770`](https://github.com/requence/event-sourcing/commit/7ed5770c29e16c346ff0890d8bda4c3681719b42) Thanks [@Torsten85](https://github.com/Torsten85)! - Expose the global log `position` on events passed to aggregate root event
  handlers. The runtime always delivered it when folding persisted events during
  stream loading and replay, but the handler type omitted it. It is typed as
  optional because events yielded by a command fold before they are appended and
  therefore have no position yet. This lets aggregates capture log positions in
  their state (e.g. the position of a delete event, to later reconstruct the
  dependency picture as it was just before the deletion).

## 1.1.1

### Patch Changes

- [`33fba96`](https://github.com/requence/event-sourcing/commit/33fba96b4f2b639f582d182e626b022b8e2aa7b1) Thanks [@Torsten85](https://github.com/Torsten85)! - Forward the `lock` option through the drizzle and memory adapter wrappers to
  the core event store. The option was documented (e.g. `redisLock` for
  multi-instance deployments) but both adapters silently dropped it, so custom
  locking strategies never took effect and the default in-memory lock was always
  used.

## 1.1.0

### Minor Changes

- [`2fe58f5`](https://github.com/requence/event-sourcing/commit/2fe58f5bef978f992f040ae1e7602aa07031dfae) Thanks [@Torsten85](https://github.com/Torsten85)! - Add optimistic concurrency control to checkpoints so stateful process managers
  can run across multiple instances without losing updates: when two instances
  fold events into the same process manager concurrently, the losing write is
  rejected, the latest state is reloaded, and the event is re-folded on top of it.
  Projections and stateless/after-effect writes advance the checkpoint
  monotonically. The `CheckpointMethods.upsert` signature changed to
  `upsert(checkpoint, expectedVersion) => boolean` and `Checkpoint` gained a
  `version` field (breaking only for custom storage adapters); the Drizzle
  `checkpoints` table gained a `version` column requiring a regenerated migration.
  Docs now include a multi-instance topology guide clarifying how the write path,
  projections, listeners, and process managers behave when scaling.

## 1.0.4

### Patch Changes

- [`72a4bfe`](https://github.com/requence/event-sourcing/commit/72a4bfea751080deae97842831b399e4b5de7958) Thanks [@Torsten85](https://github.com/Torsten85)! - Prevent a single failed append or event emission from permanently poisoning
  all subsequent operations. The shared serialization chains for `appendEvents`
  and `emitEvents` previously re-propagated a rejection to every following
  operation, so one error (e.g. a `ConcurrencyError`) could surface on unrelated
  streams and take down the whole process. Each operation's outcome is now
  isolated to its own caller while preserving ordering.

## 1.0.3

### Patch Changes

- [`7cbe65b`](https://github.com/requence/event-sourcing/commit/7cbe65b7c0c3aca052173ee4271fe6cc368f8593) Thanks [@Torsten85](https://github.com/Torsten85)! - widen database typing in drizzle adapter

## 1.0.2

### Patch Changes

- [`aeb1ddf`](https://github.com/requence/event-sourcing/commit/aeb1ddfdb8e78f09c7ef5fc36ef71e1f29e19194) Thanks [@Torsten85](https://github.com/Torsten85)! - ensure process manager state is not stale in a multi instance environment

- [`8bb7f8f`](https://github.com/requence/event-sourcing/commit/8bb7f8f6867937b930e9796c2735f448f24a5f51) Thanks [@Torsten85](https://github.com/Torsten85)! - fixed typing issue with utility types

## 1.0.1

### Patch Changes

- [`3556c79`](https://github.com/requence/event-sourcing/commit/3556c7941f699ed29459517c69ce94f92f2f1f43) Thanks [@Torsten85](https://github.com/Torsten85)! - added missing redis lock export and docs

- [`137a58e`](https://github.com/requence/event-sourcing/commit/137a58e154407a29891d033009766fcd7a7b8c7b) Thanks [@Torsten85](https://github.com/Torsten85)! - added README.md and link to docs

## 1.0.0

### Major Changes

- [`ce47357`](https://github.com/requence/event-sourcing/commit/ce473578b636daf9b212999918b0cb5922ab11ce) Thanks [@Torsten85](https://github.com/Torsten85)! - Initial release
