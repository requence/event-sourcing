---
'@requence/event-sourcing': patch
---

A projection or process manager created after the event store started initializing, for example after the first command, now catches up on existing events on every driver. It started its catch-up before `.withEventHandlers(...)` was chained, so it asked the driver for an empty selection of streams. SurrealDB and Drizzle loaded nothing, while the memory driver loaded everything and hid the bug. The catch-up now waits until the builder chain has run. Drivers also agree that an empty `loadEvents([])` selection loads no events, while `null` still loads all of them. The storage driver contract covers this case.
