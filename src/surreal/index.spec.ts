import { randomBytes } from 'node:crypto'

import { afterAll, describe, expect, it } from 'bun:test'
import { createNodeEngines } from '@surrealdb/node'
import { Surreal } from 'surrealdb'
import { z } from 'zod/v4'

import { masterKeyId, unwrapKey } from '../encryption/crypto.ts'
import { createKeyManager } from '../encryption/keyManager.ts'
import { ConcurrencyError } from '../errors.ts'
import { runKeyStoreContract } from '../tests/keyStoreContract.ts'
import { setupEventStore } from '../tests/setup.ts'
import { runStorageDriverContract } from '../tests/storageDriverContract.ts'
import {
  TABLES,
  createAggregateRoot,
  createEventStore,
  createSurrealStorage,
  initSchema,
  surrealKeyStore,
} from './index.ts'

// One shared embedded engine for the whole file; isolation comes from a
// fresh logical database per test (tests run sequentially).
let connection: Surreal | undefined

async function makeDatabase() {
  if (!connection) {
    connection = new Surreal({ engines: { ...createNodeEngines() } })
    await connection.connect('mem://')
  }
  await connection.use({ namespace: 'test', database: crypto.randomUUID() })
  return connection
}

afterAll(async () => {
  await connection?.close()
})

runStorageDriverContract('surreal', async () => {
  const database = await makeDatabase()
  return createSurrealStorage({ database })
})

describe('surreal driver specifics', () => {
  it('initializes the schema idempotently', async () => {
    const database = await makeDatabase()
    await initSchema(database)
    await initSchema(database)

    const storage = createSurrealStorage({ database })
    const persisted = await storage.appendEvents(
      { stream: 'order', id: 'o1' },
      [{ type: 'created', payload: {}, metadata: {}, schemaVersion: 1 }],
      0,
    )
    expect(persisted[0].position).toBe(1)
  })

  it('skips schema creation when initSchema is disabled', async () => {
    const database = await makeDatabase()
    const storage = createSurrealStorage({ database, initSchema: false })

    let error: unknown
    try {
      await storage.appendEvents(
        { stream: 'order', id: 'o1' },
        [{ type: 'created', payload: {}, metadata: {}, schemaVersion: 1 }],
        0,
      )
    } catch (err) {
      error = err
    }
    // Without the SCHEMAFULL tables the counter arithmetic cannot resolve.
    expect(error).toBeTruthy()
  })

  it('assigns gapless, monotonically increasing global positions', async () => {
    const database = await makeDatabase()
    const storage = createSurrealStorage({ database })

    await storage.appendEvents(
      { stream: 'order', id: 'o1' },
      [
        { type: 'created', payload: {}, metadata: {}, schemaVersion: 1 },
        { type: 'updated', payload: {}, metadata: {}, schemaVersion: 1 },
      ],
      0,
    )
    const second = await storage.appendEvents(
      { stream: 'order', id: 'o2' },
      [{ type: 'created', payload: {}, metadata: {}, schemaVersion: 1 }],
      0,
    )

    expect(second[0].position).toBe(3)
  })

  it('serializes concurrent appends to different streams without losing positions', async () => {
    const database = await makeDatabase()
    const storage = createSurrealStorage({ database })

    const results = await Promise.all(
      Array.from({ length: 8 }, (_, index) =>
        storage.appendEvents(
          { stream: 'order', id: `o${index}` },
          [{ type: 'created', payload: {}, metadata: {}, schemaVersion: 1 }],
          0,
        ),
      ),
    )

    const positions = results
      .map(([event]) => event.position)
      .toSorted((a, b) => a - b)
    expect(positions).toEqual([1, 2, 3, 4, 5, 6, 7, 8])
  })

  it('reports the current version in ConcurrencyError', async () => {
    const database = await makeDatabase()
    const storage = createSurrealStorage({ database })

    await storage.appendEvents(
      { stream: 'order', id: 'o1' },
      [
        { type: 'created', payload: {}, metadata: {}, schemaVersion: 1 },
        { type: 'updated', payload: {}, metadata: {}, schemaVersion: 1 },
      ],
      0,
    )

    let error: unknown
    try {
      await storage.appendEvents(
        { stream: 'order', id: 'o1' },
        [{ type: 'updated', payload: {}, metadata: {}, schemaVersion: 1 }],
        1,
      )
    } catch (err) {
      error = err
    }

    expect(error).toBeInstanceOf(ConcurrencyError)
    expect((error as Error).message).toContain('expected v1, actual v2')
  })

  it('notifies onEventsAppended with the persisted events', async () => {
    const database = await makeDatabase()
    let appended: unknown[] = []
    const storage = createSurrealStorage({
      database,
      onEventsAppended: (events) => {
        appended = events
      },
    })

    await storage.appendEvents(
      { stream: 'order', id: 'o1' },
      [{ type: 'created', payload: { n: 1 }, metadata: {}, schemaVersion: 1 }],
      0,
    )

    expect(appended).toHaveLength(1)
    expect((appended[0] as any).position).toBe(1)
  })
})

runKeyStoreContract('surreal', async () =>
  surrealKeyStore(await makeDatabase()),
)

describe('surrealKeyStore', () => {
  it('accepts a database factory', async () => {
    const database = await makeDatabase()
    const store = surrealKeyStore(() => database)
    await store.putIfAbsent('user:1', { wrapped: 'a', masterKeyId: 'm1' })

    expect(await store.get('user:1')).toEqual({
      wrapped: 'a',
      masterKeyId: 'm1',
    })
  })

  it('rewraps every key exactly once when rewraps run concurrently', async () => {
    const store = surrealKeyStore(await makeDatabase())
    for (let i = 0; i < 20; i++) {
      await store.putIfAbsent(`user:${i}`, {
        wrapped: `k${i}`,
        masterKeyId: 'm1',
      })
    }

    // Both instances may read the same keys; only one write per key lands.
    const rewrapAll = async () => {
      while (
        (await store.rewrap(['m1'], 3, (_keyId, key) => ({
          wrapped: `${key.wrapped}'`,
          masterKeyId: 'm2',
        }))) > 0
      ) {}
    }
    await Promise.all([rewrapAll(), rewrapAll()])

    expect(await store.masterKeyIdsInUse()).toEqual(['m2'])
    for (let i = 0; i < 20; i++) {
      expect(await store.get(`user:${i}`)).toEqual({
        wrapped: `k${i}'`,
        masterKeyId: 'm2',
      })
    }
  })

  it('skips schema creation when initSchema is disabled', async () => {
    const store = surrealKeyStore(await makeDatabase(), { initSchema: false })

    await expect(store.get('user:1')).rejects.toThrow(/does not exist/)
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

describe('encryption with the surreal key store', () => {
  it('encrypts, reads, and reads null after destroyKey', async () => {
    const database = await makeDatabase()
    const aggregate = createCustomerAggregate()
    const eventStore = createEventStore({
      database,
      aggregateRoots: [aggregate],
      encryption: {
        masterKeys: randomBytes(32),
        keyStore: surrealKeyStore(database),
      },
    })

    const emails = new Map<string, string | null>()
    eventStore
      .createProjection('emails')
      .withEventHandlers({
        onCustomerRegistered(event) {
          emails.set(event.streamId, event.payload.email)
        },
      })
      .withReplay({
        deleteAll() {
          emails.clear()
        },
      })

    await aggregate.newStream('c1').register('ada@example.com').settled()
    await aggregate.newStream('c2').register('bob@example.com').settled()

    const [stored] = (await database
      .query(`SELECT VALUE payload FROM ${TABLES.events};`)
      .collect()) as [string[]]
    expect(stored.join()).not.toContain('example.com')

    await eventStore.rebuild()
    expect(Object.fromEntries(emails)).toEqual({
      c1: 'ada@example.com',
      c2: 'bob@example.com',
    })

    await eventStore.destroyKey('user:c1')
    const [keyIds] = (await database
      .query(`SELECT VALUE keyId FROM ${TABLES.encryptionKeys};`)
      .collect()) as [string[]]
    expect(keyIds).toEqual(['user:c2'])

    await eventStore.rebuild()
    expect(Object.fromEntries(emails)).toEqual({
      c1: null,
      c2: 'bob@example.com',
    })
  })
})

describe('master key rotation (surreal)', () => {
  it('rewraps all keys; the old master key no longer unwraps them and events still decrypt', async () => {
    const oldKey = randomBytes(32)
    const newKey = randomBytes(32)
    const database = await makeDatabase()
    const keyStore = surrealKeyStore(database)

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

    const [rows] = (await database
      .query(`SELECT keyId, wrappedKey FROM ${TABLES.encryptionKeys};`)
      .collect()) as [{ keyId: string; wrappedKey: string }[]]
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
    const keyStore = surrealKeyStore(await makeDatabase())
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
