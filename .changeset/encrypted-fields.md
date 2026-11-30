---
'@requence/event-sourcing': minor
---

Add encrypted event fields with crypto-shredding

Event fields can now be stored encrypted, and destroying their key makes them permanently unreadable while the events themselves stay immutable. Mark a field with `encrypted(schema, { keyId })` in `.withEvents(({ z, encrypted }) => ...)` and pass `encryption` to the event store. Every key ID (for example `user:<id>` or `tenant:<id>`) has its own data key; `store.destroyKey(keyId)` destroys it. Projections, process managers and listeners then receive `null` for the affected fields, and the snapshots of affected projections are dropped so they rebuild without the destroyed values. Aggregate state and aggregate snapshots keep encrypted values sealed, so a snapshot never holds plaintext.

Values are encrypted with AES-256-GCM, and data keys are stored only wrapped with a master key that never touches the database. `encryption.masterKeys` takes several keys for rotation: append a new key, and existing data keys are rewrapped onto it after `masterKeyGracePeriod`. Key stores are available for every driver: `memoryKeyStore()`, `drizzleKeyStore()` (with the new `encryptionKeys` and `encryptionMasterKeys` tables) and `surrealKeyStore()`. For several instances, `redisKeyInvalidation()` from `@requence/event-sourcing/redis` tells the other instances about a destroyed key, and `keyCacheTtl` bounds how long a destroyed key stays usable on an instance that missed the message. A value that cannot be decrypted for another reason throws the new `DecryptionError`.

The feature is opt-in: stores without `encryption` behave as before, and there is no new required dependency.
