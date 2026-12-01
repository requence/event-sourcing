---
'@requence/event-sourcing': patch
---

`drizzle-kit push` no longer asks to re-add the unique constraint on the `events` table on every run. drizzle-kit reads the columns of a unique constraint back in table order, not in constraint order, so it saw the constraint on `(stream_id, stream_version, stream_type)` as changed each time and offered to truncate the table. The constraint now lists its columns in table order: `(stream_id, stream_type, stream_version)`.

The constraint is renamed to `events_streamId_streamType_streamVersion_unique`. The next `drizzle-kit push` or generated migration drops the old constraint and adds the new one once; the columns it covers are the same, so no data changes.
