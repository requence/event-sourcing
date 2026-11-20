import { randomBytes } from 'node:crypto'

import { PGlite } from '@electric-sql/pglite'
import { afterAll, describe, expect, it } from 'bun:test'
import { drizzle } from 'drizzle-orm/pglite'
import { z } from 'zod/v4'

import { createAggregateRoot } from '../createAggregateRoot.ts'
import { masterKeyId, unwrapKey } from '../encryption/crypto.ts'
import { createKeyManager } from '../encryption/keyManager.ts'
import type { KeyStore } from '../encryption/keyStore.ts'
import { runKeyStoreContract } from '../tests/keyStoreContract.ts'
import { setupEventStore } from '../tests/setup.ts'
import {
  drizzleKeyStore,
  encryptionKeys,
  encryptionMasterKeys,
} from './postgres.ts'

// One in-process Postgres for the whole file; tests run sequentially and
// every test starts from empty tables.
const client = new PGlite()
const db = drizzle({ client })

const schemaReady = client.exec(`
  create schema if not exists event_sourcing;
  create table if not exists event_sourcing.encryption_keys (
    "keyId" text primary key,
    "wrappedKey" text not null,
    "masterKeyId" text not null,
    "createdAt" timestamp not null default now()
  );
  create index if not exists encryption_keys_master_key_id_index
    on event_sourcing.encryption_keys ("masterKeyId");
  create table if not exists event_sourcing.encryption_master_keys (
    "id" text primary key,
    "firstSeenAt" timestamp not null
  );
`)

async function emptyDatabase() {
  await schemaReady
  await db.delete(encryptionKeys)
  await db.delete(encryptionMasterKeys)
  return db
}

afterAll(async () => {
  await client.close()
})

runKeyStoreContract('drizzle', async () =>
  drizzleKeyStore(await emptyDatabase()),
)

describe('drizzleKeyStore', () => {
  it('accepts a database factory', async () => {
    const database = await emptyDatabase()
    const store = drizzleKeyStore(() => database)
    await store.putIfAbsent('user:1', { wrapped: 'a', masterKeyId: 'm1' })

    expect(await store.get('user:1')).toEqual({
      wrapped: 'a',
      masterKeyId: 'm1',
    })
  })

  it('lets concurrent rewraps split the work', async () => {
    const store = drizzleKeyStore(await emptyDatabase())
    for (let i = 0; i < 20; i++) {
      await store.putIfAbsent(`user:${i}`, {
        wrapped: `k${i}`,
        masterKeyId: 'm1',
      })
    }

    const handled: string[] = []
    const rewrapAll = async () => {
      while (
        (await store.rewrap(['m1'], 3, (keyId, key) => {
          handled.push(keyId)
          return { wrapped: `${key.wrapped}'`, masterKeyId: 'm2' }
        })) > 0
      ) {}
    }
    await Promise.all([rewrapAll(), rewrapAll()])

    expect(handled.sort()).toEqual(
      Array.from({ length: 20 }, (_, i) => `user:${i}`).sort(),
    )
    expect(await store.masterKeyIdsInUse()).toEqual(['m2'])
  })
})

function createCustomerAggregate() {
  return createAggregateRoot('customers')
    .withEvents(({ encrypted }) => ({
      CustomerRegistered: z.object({
        email: encrypted(z.email(), {
          keyId: ({ streamId }) => `user:${streamId}`,
        }),
      }),
    }))
    .withCommands((event) => ({
      register(email: string) {
        return event('CustomerRegistered', { email })
      },
    }))
}

async function waitFor(condition: () => Promise<boolean>) {
  const deadline = Date.now() + 2000
  while (!(await condition())) {
    if (Date.now() > deadline) {
      throw new Error('timed out')
    }
    await Bun.sleep(5)
  }
}

describe('master key rotation (drizzle)', () => {
  it('rewraps all keys; the old master key no longer unwraps them and events still decrypt', async () => {
    const oldKey = randomBytes(32)
    const newKey = randomBytes(32)
    const keyStore = drizzleKeyStore(await emptyDatabase())

    // MASTER_KEYS=old
    const writer = createCustomerAggregate()
    const { pseudoEventStore } = setupEventStore(writer, {
      encryption: { masterKeys: oldKey.toString('base64'), keyStore },
    })
    for (const id of ['c1', 'c2', 'c3']) {
      await writer.newStream(id).register(`${id}@example.com`).settled()
    }

    // MASTER_KEYS=old,new; a zero grace period stands in for 24 hours passing
    const rotated = setupEventStore(createCustomerAggregate(), {
      preloadEvents: pseudoEventStore,
      encryption: {
        masterKeys: `${oldKey.toString('base64')},${newKey.toString('base64')}`,
        masterKeyGracePeriod: 0,
        keyStore,
      },
    })
    await rotated.eventStore.init()
    await waitFor(async () => {
      const ids = await keyStore.masterKeyIdsInUse()
      return ids.length === 1 && ids[0] === masterKeyId(newKey)
    })

    const rows = await db.select().from(encryptionKeys)
    expect(rows).toHaveLength(3)
    for (const row of rows) {
      expect(() => unwrapKey(oldKey, row.wrappedKey, row.keyId)).toThrow()
    }

    // MASTER_KEYS=new
    const { eventStore } = setupEventStore(createCustomerAggregate(), {
      preloadEvents: pseudoEventStore,
      encryption: { masterKeys: newKey.toString('base64'), keyStore },
    })
    await eventStore.init()
    const emails = await Promise.all(
      pseudoEventStore.map(async (event) => {
        const decrypted = await eventStore.decryptEvent(event)
        return (decrypted.payload as { email: string }).email
      }),
    )
    expect(emails).toEqual([
      'c1@example.com',
      'c2@example.com',
      'c3@example.com',
    ])
  })

  it('refuses to initialize when the old master key is removed too early', async () => {
    const oldKey = randomBytes(32)
    const keyStore: KeyStore = drizzleKeyStore(await emptyDatabase())
    await createKeyManager({
      masterKeys: [oldKey],
      keyStore,
      rewrapInterval: false,
    }).getOrCreateKey('user:1')

    const { eventStore } = setupEventStore(createCustomerAggregate(), {
      encryption: { masterKeys: randomBytes(32), keyStore },
    })

    await expect(eventStore.init()).rejects.toThrow(
      /not in the configured master keys/,
    )
  })
})
