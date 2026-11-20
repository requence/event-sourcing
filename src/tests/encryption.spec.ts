import { randomBytes } from 'node:crypto'

import { afterAll, describe, expect, it } from 'bun:test'
import { createNodeEngines } from '@surrealdb/node'
import { Surreal } from 'surrealdb'
import { z } from 'zod/v4'

import { createAggregateRoot } from '../createAggregateRoot.ts'
import type { EncryptionOptions } from '../createEventStore.ts'
import { type EncryptedValue, isEncryptedValue } from '../encryption/crypto.ts'
import type { KeyStore } from '../encryption/keyStore.ts'
import { DecryptionError } from '../errors.ts'
import type { Event } from '../index.ts'
import {
  createEventStore as createMemoryEventStore,
  memoryKeyStore,
} from '../memory/index.ts'
import {
  createEventStore as createSurrealEventStore,
  createSurrealStorage,
} from '../surreal/index.ts'
import { unwrapEvent } from '../wrappedEventBuilder.ts'
import { createUserAggregate, setupEventStore } from './setup.ts'

const userKey = {
  keyId: ({ streamId }: { streamId: string }) => `user:${streamId}`,
}

function createCustomerAggregate() {
  return createAggregateRoot('customers')
    .withEvents(({ encrypted }) => ({
      CustomerRegistered: z.object({
        name: z.string(),
        email: encrypted(z.email(), userKey),
        addresses: z.array(
          z.object({
            street: encrypted(z.string(), userKey),
            city: z.string(),
          }),
        ),
        phone: encrypted(z.string(), userKey).optional(),
      }),
      CustomerRenamed: z.object({ name: z.string() }),
    }))
    .withCommands((event) => ({
      register(name: string, email: string, streets: string[] = []) {
        return event('CustomerRegistered', {
          name,
          email,
          addresses: streets.map((street) => ({ street, city: 'Berlin' })),
        })
      },
      rename(name: string) {
        return event('CustomerRenamed', { name })
      },
    }))
}

type CustomerAggregate = ReturnType<typeof createCustomerAggregate>

function encryptionOptions(keyStore: KeyStore = memoryKeyStore()) {
  return {
    masterKeys: randomBytes(32),
    keyStore,
  } satisfies EncryptionOptions
}

let surreal: Surreal | undefined
async function surrealDatabase() {
  if (!surreal) {
    surreal = new Surreal({ engines: { ...createNodeEngines() } })
    await surreal.connect('mem://')
  }
  await surreal.use({ namespace: 'test', database: crypto.randomUUID() })
  return surreal
}

afterAll(async () => {
  await surreal?.close()
})

type Setup = {
  aggregate: CustomerAggregate
  eventStore: ReturnType<
    typeof setupEventStore<CustomerAggregate>
  >['eventStore']
  /** Events exactly as the driver persisted them. */
  storedEvents: () => Promise<Event[]>
}

const drivers: Record<
  string,
  (encryption?: EncryptionOptions) => Promise<Setup>
> = {
  async setup(encryption) {
    const aggregate = createCustomerAggregate()
    const { eventStore, pseudoEventStore } = setupEventStore(aggregate, {
      encryption,
    })
    return {
      aggregate,
      eventStore,
      storedEvents: async () => pseudoEventStore,
    }
  },
  async memory(encryption) {
    const aggregate = createCustomerAggregate()
    const stored: Event[] = []
    const eventStore = createMemoryEventStore({
      aggregateRoots: [aggregate],
      encryption,
      onEventsAppended: (events) => void stored.push(...events),
    })
    return { aggregate, eventStore, storedEvents: async () => stored }
  },
  async surreal(encryption) {
    const aggregate = createCustomerAggregate()
    const database = await surrealDatabase()
    const eventStore = createSurrealEventStore({
      database,
      aggregateRoots: [aggregate],
      encryption,
    })
    const raw = createSurrealStorage({ database, initSchema: false })
    return {
      aggregate,
      eventStore,
      storedEvents: async () => Array.fromAsync(raw.loadEvents(null)),
    }
  },
}

for (const [driver, setup] of Object.entries(drivers)) {
  describe(`encryption (${driver})`, () => {
    it('stores no plaintext for encrypted fields', async () => {
      const { aggregate, storedEvents } = await setup(encryptionOptions())

      await aggregate
        .newStream('c1')
        .register('Ada', 'ada@example.com', ['Secret Street 1'])
        .settled()

      const [event] = await storedEvents()
      const serialized = JSON.stringify(event!.payload)
      expect(serialized).not.toContain('ada@example.com')
      expect(serialized).not.toContain('Secret Street 1')

      const payload = event!.payload as any
      expect(payload.name).toBe('Ada')
      expect(payload.addresses[0].city).toBe('Berlin')
      expect(isEncryptedValue(payload.email)).toBe(true)
      expect(payload.email.keyId).toBe('user:c1')
      expect(isEncryptedValue(payload.addresses[0].street)).toBe(true)
      // absent optional fields stay absent
      expect('phone' in payload).toBe(false)
    })

    it('delivers plaintext to projections, process managers and listeners', async () => {
      const { aggregate, eventStore } = await setup(encryptionOptions())

      const received: Record<string, unknown> = {}
      eventStore.createProjection('projection').withEventHandlers({
        onCustomerRegistered(event) {
          received.projection = event.payload.email
        },
      })
      eventStore.createProcessManager('processManager').withEventHandlers({
        async onCustomerRegistered(event) {
          received.processManager = event.payload.addresses[0]?.street
        },
      })
      eventStore.createEventListener('listener').withEventHandlers({
        onCustomerRegistered(event) {
          received.listener = event.payload.email
        },
      })

      await aggregate
        .newStream('c1')
        .register('Ada', 'ada@example.com', ['Secret Street 1'])
        .settled()

      expect(received).toEqual({
        projection: 'ada@example.com',
        processManager: 'Secret Street 1',
        listener: 'ada@example.com',
      })
    })

    it('replays null for a destroyed key ID only', async () => {
      const { aggregate, eventStore } = await setup(encryptionOptions())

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

      await aggregate
        .newStream('c1')
        .register('Ada', 'ada@example.com')
        .settled()
      await aggregate
        .newStream('c2')
        .register('Bob', 'bob@example.com')
        .settled()

      await eventStore.destroyKey('user:c1')
      await eventStore.rebuild()

      expect(Object.fromEntries(emails)).toEqual({
        c1: null,
        c2: 'bob@example.com',
      })
    })

    it('throws on init when encrypted fields have no encryption config', async () => {
      const aggregate = createCustomerAggregate()
      const { eventStore } = setupEventStore(aggregate, { autoInit: false })

      await expect(eventStore.init()).rejects.toThrow(
        /no encryption configured/,
      )
    })
  })
}

describe('encryption', () => {
  it('never appends plaintext without an encryption config', async () => {
    const aggregate = createCustomerAggregate()
    const { eventStore, pseudoEventStore } = setupEventStore(aggregate)

    await expect(
      aggregate.newStream('c1').register('Ada', 'ada@example.com').settled(),
    ).rejects.toThrow(/no encryption configured/)
    await expect(eventStore.isReady()).rejects.toThrow(
      /no encryption configured/,
    )
    expect(pseudoEventStore).toHaveLength(0)
  })

  it('runs postProcessEvent before encryption', async () => {
    const aggregate = createCustomerAggregate()
    const stored: Event[] = []
    let seenEmail: unknown
    createMemoryEventStore({
      aggregateRoots: [aggregate],
      encryption: encryptionOptions(),
      onEventsAppended: (events) => void stored.push(...events),
      postProcessEvent(event) {
        seenEmail = (unwrapEvent(event).payload as any).email
        return event
      },
    })

    await aggregate.newStream('c1').register('Ada', 'ada@example.com').settled()

    expect(seenEmail).toBe('ada@example.com')
    expect(isEncryptedValue((stored[0]!.payload as any).email)).toBe(true)
  })

  it('passes values written before encryption through unchanged', async () => {
    const aggregate = createCustomerAggregate()
    const { eventStore } = setupEventStore(aggregate, {
      encryption: encryptionOptions(),
      preloadEvents: [
        {
          type: 'CustomerRegistered',
          payload: { name: 'Ada', email: 'ada@example.com', addresses: [] },
          position: 0,
          schemaVersion: 0,
          streamId: 'c1',
          streamType: 'customers',
          streamVersion: 1,
          createdAt: new Date(),
        },
      ],
    })

    let email: string | null | undefined
    eventStore.createProjection('emails').withEventHandlers({
      onCustomerRegistered(event) {
        email = event.payload.email
      },
    })
    await eventStore.isReady()

    expect(email).toBe('ada@example.com')
  })

  it('decrypts raw events without mutating them', async () => {
    const aggregate = createCustomerAggregate()
    const { eventStore, pseudoEventStore } = setupEventStore(aggregate, {
      encryption: encryptionOptions(),
    })
    await aggregate
      .newStream('c1')
      .register('Ada', 'ada@example.com', ['Secret Street 1'])
      .settled()

    const raw = pseudoEventStore[0]!
    const decrypted = await eventStore.decryptEvent(raw)

    expect(decrypted.payload).toEqual({
      name: 'Ada',
      email: 'ada@example.com',
      addresses: [{ street: 'Secret Street 1', city: 'Berlin' }],
    })
    expect(isEncryptedValue((raw.payload as any).email)).toBe(true)

    await eventStore.destroyKey('user:c1')
    expect((await eventStore.decryptEvent(raw)).payload).toEqual({
      name: 'Ada',
      email: null,
      addresses: [{ street: null, city: 'Berlin' }],
    })
  })

  it('throws DecryptionError for tampered ciphertext instead of returning null', async () => {
    const aggregate = createCustomerAggregate()
    const { eventStore, pseudoEventStore } = setupEventStore(aggregate, {
      encryption: encryptionOptions(),
    })
    await aggregate.newStream('c1').register('Ada', 'ada@example.com').settled()
    await aggregate.newStream('c2').register('Bob', 'bob@example.com').settled()

    // bound to another key ID via AAD: swapping ciphertexts must fail
    const [first, second] = pseudoEventStore as any[]
    first.payload.email = { ...second.payload.email, keyId: 'user:c1' }

    let error: unknown
    try {
      await eventStore.decryptEvent(first)
    } catch (err) {
      error = err
    }
    expect(error).toBeInstanceOf(DecryptionError)
    expect(error).toMatchObject({ keyId: 'user:c1', path: 'email' })
  })

  it('evicts the destroyed key before destroyKey resolves', async () => {
    const aggregate = createCustomerAggregate()
    const { eventStore } = setupEventStore(aggregate, {
      encryption: encryptionOptions(),
    })

    // appending and delivering caches the key in this process
    let live: string | null | undefined
    eventStore.createEventListener('listener').withEventHandlers({
      onCustomerRegistered(event) {
        live = event.payload.email
      },
    })
    await aggregate.newStream('c1').register('Ada', 'ada@example.com').settled()
    expect(live).toBe('ada@example.com')

    // catch-up goes through loadEvents
    let beforeDestroy: string | null | undefined
    eventStore.createProjection('before').withEventHandlers({
      onCustomerRegistered(event) {
        beforeDestroy = event.payload.email
      },
    })
    await eventStore.isReady()
    expect(beforeDestroy).toBe('ada@example.com')

    await eventStore.destroyKey('user:c1')

    let caughtUp: string | null | undefined
    eventStore.createProjection('late').withEventHandlers({
      onCustomerRegistered(event) {
        caughtUp = event.payload.email
      },
    })
    await eventStore.isReady()
    expect(caughtUp).toBeNull()
  })

  it('decrypts replays across chunk boundaries', async () => {
    const aggregate = createCustomerAggregate()
    const { eventStore } = setupEventStore(aggregate, {
      encryption: encryptionOptions(),
    })

    const emails = new Map<string, string | null>()
    eventStore
      .createProjection('emails')
      .withEventHandlers({
        onCustomerRegistered(event) {
          emails.set(event.streamId, event.payload.email)
        },
      })
      .withReplay({ deleteAll: () => emails.clear() })

    for (let i = 0; i < 250; i++) {
      await aggregate
        .newStream(`c${i}`)
        .register('x', `c${i}@example.com`)
        .settled()
    }
    await eventStore.destroyKey('user:c99')
    await eventStore.destroyKey('user:c100')
    await eventStore.rebuild()

    expect(emails.size).toBe(250)
    for (const [id, email] of emails) {
      expect(email).toBe(
        id === 'c99' || id === 'c100' ? null : `${id}@example.com`,
      )
    }
  })

  it('creates no keys for events without encrypted values', async () => {
    const keyStore = memoryKeyStore()
    const aggregate = createCustomerAggregate()
    setupEventStore(aggregate, { encryption: encryptionOptions(keyStore) })

    await aggregate.newStream('c1').rename('Ada').settled()

    expect(await keyStore.get('user:c1')).toBeNull()
  })

  it('leaves stores without encrypted fields unchanged', async () => {
    const users = createUserAggregate()
    const { eventStore, pseudoEventStore } = setupEventStore(users, {
      encryption: encryptionOptions(),
    })

    await users.newStream('u1').create('Ada').settled()

    expect(pseudoEventStore[0]!.payload).toEqual({ name: 'Ada' })
    expect(await eventStore.decryptEvent(pseudoEventStore[0]!)).toBe(
      pseudoEventStore[0]!,
    )
  })

  it('refuses destroyKey without an encryption config', async () => {
    const { eventStore } = setupEventStore(createUserAggregate())
    await expect(eventStore.destroyKey('user:1')).rejects.toThrow(
      /no encryption configured/,
    )
  })
})

describe('encryption and snapshots', () => {
  function createProfileAggregate() {
    return createAggregateRoot('profiles')
      .withInitialState({
        email: null as EncryptedValue | null,
        name: null as string | null,
      })
      .withEvents(({ encrypted }) => ({
        ProfileCreated: z.object({ email: encrypted(z.email(), userKey) }),
        ProfileRenamed: z.object({ name: z.string() }),
      }))
      .withEventHandlers((state) => ({
        onProfileCreated({ payload }) {
          state.email = payload.email
        },
        onProfileRenamed({ payload }) {
          state.name = payload.name
        },
      }))
      .withSnapshots((state, generate, { z }) =>
        generate
          .every(1)
          .schema(z.object({ email: z.unknown(), name: z.string().nullable() }))
          .capture(() => ({ ...state }))
          .apply((snapshot) => {
            Object.assign(state, snapshot.state)
          }),
      )
      .withCommands((state, event) => ({
        create(email: string) {
          return event('ProfileCreated', { email })
        },
        rename(name: string) {
          return event('ProfileRenamed', { name })
        },
      }))
  }

  it('hands aggregate handlers the stored encrypted value, never plaintext', async () => {
    const aggregate = createProfileAggregate()
    const { pseudoEventStore, pseudoAggregateRootSnapshotStore } =
      setupEventStore(aggregate, { encryption: encryptionOptions() })

    const state = await aggregate
      .newStream('p1')
      .create('ada@example.com')
      .rename('Ada')
      .settled()
      .then((stream) => stream.state())

    expect(isEncryptedValue(state.email)).toBe(true)
    // the very ciphertext that was stored, so a replay folds the same state
    expect(state.email).toEqual((pseudoEventStore[0]!.payload as any).email)

    const snapshots = JSON.stringify([
      ...pseudoAggregateRootSnapshotStore.values(),
    ])
    expect(pseudoAggregateRootSnapshotStore.size).toBe(1)
    expect(snapshots).not.toContain('ada@example.com')
  })

  it('folds the same aggregate state before and after destroyKey', async () => {
    const aggregate = createProfileAggregate()
    const { eventStore, pseudoAggregateRootSnapshotStore } = setupEventStore(
      aggregate,
      { encryption: encryptionOptions() },
    )

    const created = await aggregate
      .newStream('p1')
      .create('ada@example.com')
      .rename('Ada')
      .settled()
      .then((stream) => stream.state())

    expect(pseudoAggregateRootSnapshotStore.size).toBe(1)
    const snapshots = new Map(pseudoAggregateRootSnapshotStore)
    const load = () => aggregate.loadStream('p1').state()
    const loadFromEvents = async () => {
      pseudoAggregateRootSnapshotStore.clear()
      return load()
    }
    const loadFromSnapshot = async () => {
      snapshots.forEach((snapshot, key) =>
        pseudoAggregateRootSnapshotStore.set(key, snapshot),
      )
      return load()
    }

    const before = {
      events: await loadFromEvents(),
      snapshot: await loadFromSnapshot(),
    }
    await eventStore.destroyKey('user:p1')
    const after = {
      events: await loadFromEvents(),
      snapshot: await loadFromSnapshot(),
    }

    expect(before).toEqual({ events: created, snapshot: created })
    expect(after).toEqual(before)
  })

  it('drops snapshots of projections handling encrypted fields on destroyKey', async () => {
    const aggregate = createCustomerAggregate()
    const { eventStore, pseudoEventStore, pseudoProjectionSnapshotStore } =
      setupEventStore(aggregate, { encryption: encryptionOptions() })

    const emails = new Map<string, string | null>()
    const names = new Map<string, string>()
    const emailProjection = eventStore
      .createProjection('emails')
      .withEventHandlers({
        onCustomerRegistered(event) {
          emails.set(event.streamId, event.payload.email)
        },
      })
      .withSnapshots((s) =>
        s
          .every(1)
          .schema(z.string().nullable())
          .capture((event) => emails.get(event.streamId) ?? null)
          .apply((snapshot) => {
            emails.set(snapshot.projectionId, snapshot.state)
          }),
      )
      .withReplay({
        deleteAll: () => emails.clear(),
        deleteOne: (id) => void emails.delete(id),
      })
    // handles no encrypted field: its snapshots survive
    eventStore
      .createProjection('names')
      .withEventHandlers({
        onCustomerRenamed(event) {
          names.set(event.streamId, event.payload.name)
        },
      })
      .withSnapshots((s) =>
        s
          .every(1)
          .schema(z.string())
          .capture((event) => names.get(event.streamId)!)
          .apply((snapshot) => {
            names.set(snapshot.projectionId, snapshot.state)
          }),
      )

    await aggregate
      .newStream('c1')
      .register('Ada', 'ada@example.com')
      .rename('Ada L.')
      .settled()
    await aggregate.newStream('c2').register('Bob', 'bob@example.com').settled()

    const snapshotsOf = (projection: string) =>
      Array.from(pseudoProjectionSnapshotStore).filter(
        (snapshot) => snapshot.projectionType === projection,
      )
    expect(JSON.stringify(snapshotsOf('emails'))).toContain('ada@example.com')
    expect(snapshotsOf('names')).toHaveLength(1)

    await eventStore.destroyKey('user:c1')

    expect(snapshotsOf('emails')).toHaveLength(0)
    expect(snapshotsOf('names')).toHaveLength(1)

    // without the snapshot, replaying the stream folds the events again
    emails.delete('c1')
    await emailProjection.replayUntil('c1', pseudoEventStore.at(-1)!.position)
    expect(emails.get('c1')).toBeNull()

    await eventStore.rebuild()
    expect(Object.fromEntries(emails)).toEqual({
      c1: null,
      c2: 'bob@example.com',
    })
  })
})
