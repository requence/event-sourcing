---
'@requence/event-sourcing': patch
---

Loading an aggregate root from a snapshot no longer applies the snapshot's last event a second time, and snapshots store the stream version after their batch instead of before it. Before, handlers that are not idempotent (such as counters) loaded wrong state, and the next command on a stream loaded from a multi-event snapshot failed with a `ConcurrencyError`. A batch that reaches an `every(n)` boundary now produces one snapshot of the state after its last event, so a snapshot never contains events that come after its `lastEventPosition`.

New snapshots carry `metadata.format`. Snapshots without it were written by earlier versions and may hold wrong state, so they are ignored on load: the stream is replayed from its first event and the next snapshot replaces the old one. No migration is needed.
