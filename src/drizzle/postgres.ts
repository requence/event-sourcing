import { and, asc, eq, inArray, sql } from 'drizzle-orm'
import {
  type PgDatabase,
  bigint,
  index,
  integer,
  jsonb,
  pgPolicy,
  pgSchema,
  text,
  timestamp,
  unique,
  uuid,
} from 'drizzle-orm/pg-core'
import type { SuperJSONResult } from 'superjson'

import type { KeyStore } from '../encryption/keyStore.ts'

export const eventSourcing = pgSchema('event_sourcing')

export const events = eventSourcing.table(
  'events',
  {
    position: bigint({ mode: 'number' })
      .generatedByDefaultAsIdentity()
      .primaryKey(),
    id: uuid().unique().notNull().defaultRandom(),
    streamId: text().notNull(),
    streamType: text().notNull(),
    streamVersion: bigint({ mode: 'number' }).notNull(),
    type: text().notNull(),
    createdAt: timestamp().defaultNow().notNull(),
    payload: text().notNull(),
    metadata: jsonb().$type<SuperJSONResult>().notNull(),
    causationId: uuid(),
    correlationId: uuid(),
    actorId: text(),
    schemaVersion: integer().notNull(),
  },
  (table) => [
    unique().on(table.streamId, table.streamType, table.streamVersion),
    index().on(table.streamId, table.streamVersion.desc()),
    index('metadata').using('gin', sql`${table.metadata} jsonb_path_ops`),
    pgPolicy('insert only', {
      for: 'insert',
      to: 'public',
      withCheck: sql`true`,
    }),
  ],
)

export const aggregateRootSnapshots = eventSourcing.table(
  'aggregate_root_snapshots',
  {
    id: uuid().primaryKey().defaultRandom(),
    streamId: text().notNull(),
    streamType: text().notNull(),
    streamVersion: bigint({ mode: 'number' }).notNull(),
    state: text().notNull(),
    metadata: text().notNull(),
    createdAt: timestamp().defaultNow().notNull(),
    lastEventPosition: bigint({ mode: 'number' }).notNull(),
    schemaVersion: integer().notNull(),
  },
  (table) => [
    unique().on(table.streamType, table.streamId, table.streamVersion),
    index().on(table.streamType, table.streamId, table.streamVersion.desc()),
  ],
)

export const projectionSnapshots = eventSourcing.table(
  'projection_snapshots',
  {
    id: uuid().primaryKey().defaultRandom(),
    projectionId: text().notNull(),
    projectionType: text().notNull(),
    state: text().notNull(),
    metadata: text().notNull(),
    createdAt: timestamp().defaultNow().notNull(),
    lastEventPosition: bigint({ mode: 'number' }).notNull(),
    schemaVersion: integer().notNull(),
  },
  (table) => [
    unique().on(
      table.projectionId,
      table.projectionType,
      table.lastEventPosition,
    ),
    index().on(
      table.projectionId,
      table.projectionType,
      table.lastEventPosition.desc(),
    ),
  ],
)

export const checkpoints = eventSourcing.table(
  'checkpoints',
  {
    id: uuid().defaultRandom().primaryKey(),
    type: text({ enum: ['projection', 'processManager'] }).notNull(),
    name: text().notNull(),
    lastEventPosition: bigint({ mode: 'number' }).notNull(),
    metadata: text().notNull(),
    // Optimistic-concurrency guard: bumped on every write so concurrent
    // instances can detect when they raced on the same checkpoint.
    version: bigint({ mode: 'number' }).notNull().default(0),
  },
  (table) => [
    unique().on(table.type, table.name),
    index().on(table.type, table.name),
  ],
)

export const projectionAppliedEvents = eventSourcing.table(
  'projection_applied_events',
  {
    projectionId: uuid().notNull(),
    projectionType: text().notNull(),
    appliedEvents: integer().notNull(),
  },
  (table) => [
    unique().on(table.projectionId, table.projectionType),
    index().on(table.projectionId, table.projectionType),
  ],
)

export const encryptionKeys = eventSourcing.table(
  'encryption_keys',
  {
    keyId: text().primaryKey(),
    wrappedKey: text().notNull(),
    masterKeyId: text().notNull(),
    createdAt: timestamp().defaultNow().notNull(),
  },
  (table) => [index().on(table.masterKeyId)],
)

export const encryptionMasterKeys = eventSourcing.table(
  'encryption_master_keys',
  {
    id: text().primaryKey(),
    firstSeenAt: timestamp().notNull(),
  },
)

/** A `KeyStore` backed by the `encryption_keys` and `encryption_master_keys` tables. */
export function drizzleKeyStore(
  database: PgDatabase<any, any> | (() => PgDatabase<any, any>),
): KeyStore {
  const db = () => (typeof database === 'function' ? database() : database)

  async function get(keyId: string) {
    const [row] = await db()
      .select({
        wrapped: encryptionKeys.wrappedKey,
        masterKeyId: encryptionKeys.masterKeyId,
      })
      .from(encryptionKeys)
      .where(eq(encryptionKeys.keyId, keyId))
    return row ?? null
  }

  return {
    get,

    async putIfAbsent(keyId, key) {
      // A concurrent destroy can remove the row between insert and select;
      // insert again in that case so the caller always gets a stored row.
      while (true) {
        await db()
          .insert(encryptionKeys)
          .values({
            keyId,
            wrappedKey: key.wrapped,
            masterKeyId: key.masterKeyId,
          })
          .onConflictDoNothing({ target: encryptionKeys.keyId })
        const stored = await get(keyId)
        if (stored) {
          return stored
        }
      }
    },

    async destroy(keyId) {
      await db().delete(encryptionKeys).where(eq(encryptionKeys.keyId, keyId))
    },

    async registerMasterKey(masterKeyId, seenAt) {
      await db()
        .insert(encryptionMasterKeys)
        .values({ id: masterKeyId, firstSeenAt: seenAt })
        .onConflictDoNothing({ target: encryptionMasterKeys.id })
      const [row] = await db()
        .select({ firstSeenAt: encryptionMasterKeys.firstSeenAt })
        .from(encryptionMasterKeys)
        .where(eq(encryptionMasterKeys.id, masterKeyId))
      return row!.firstSeenAt
    },

    async masterKeyIdsInUse() {
      const rows = await db()
        .selectDistinct({ masterKeyId: encryptionKeys.masterKeyId })
        .from(encryptionKeys)
      return rows.map((row) => row.masterKeyId)
    },

    async rewrap(from, limit, rewrap) {
      return db().transaction(async (tx) => {
        // skip locked: instances rewrapping at the same time split the work
        const rows = await tx
          .select({
            keyId: encryptionKeys.keyId,
            wrapped: encryptionKeys.wrappedKey,
            masterKeyId: encryptionKeys.masterKeyId,
          })
          .from(encryptionKeys)
          .where(inArray(encryptionKeys.masterKeyId, from))
          .orderBy(asc(encryptionKeys.keyId))
          .limit(limit)
          .for('update', { skipLocked: true })

        for (const { keyId, ...key } of rows) {
          const next = rewrap(keyId, key)
          await tx
            .update(encryptionKeys)
            .set({ wrappedKey: next.wrapped, masterKeyId: next.masterKeyId })
            .where(
              and(
                eq(encryptionKeys.keyId, keyId),
                eq(encryptionKeys.masterKeyId, key.masterKeyId),
              ),
            )
        }
        return rows.length
      })
    },
  }
}
