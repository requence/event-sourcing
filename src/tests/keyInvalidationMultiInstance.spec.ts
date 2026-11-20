import { randomBytes } from 'node:crypto'
import { EventEmitter } from 'node:events'

import { afterEach, describe, expect, it } from 'bun:test'
import { Redis } from 'ioredis'
import { z } from 'zod/v4'

import type { EncryptionOptions } from '../createEventStore.ts'
import type { KeyStore } from '../encryption/keyStore.ts'
import { createAggregateRoot, createEventStore } from '../index.ts'
import { createMemoryStorage, memoryKeyStore } from '../memory/index.ts'
import { redisKeyInvalidation } from '../redis/index.ts'
import type { BaseOutputEvent } from '../utilityTypes.ts'

/**
 * Two event store instances sharing storage, a key store and Redis: the shape
 * of a horizontally scaled deployment. `destroyKey()` on one instance must
 * reach the key cache and projection snapshots of the other.
 *
 * Runs against a real Redis when REDIS_URL is set, otherwise against an
 * in-process stand-in for the pub/sub subset of ioredis.
 */

/** Pub/sub subset of ioredis, delivering messages asynchronously like Redis. */
function fakeRedis(): Redis {
  type Connection = EventEmitter & { channels: Set<string> }
  const subscribed = new Set<Connection>()
  const connect = (): Connection => {
    const connection: Connection = Object.assign(new EventEmitter(), {
      channels: new Set<string>(),
      async publish(channel: string, message: string) {
        const receivers = [...subscribed].filter((c) => c.channels.has(channel))
        setImmediate(() => {
          for (const receiver of receivers) {
            receiver.emit('message', channel, message)
          }
        })
        return receivers.length
      },
      duplicate: () => connect(),
      async subscribe(channel: string) {
        connection.channels.add(channel)
        subscribed.add(connection)
      },
      async quit() {
        subscribed.delete(connection)
        return 'OK'
      },
      disconnect() {
        subscribed.delete(connection)
      },
    })
    return connection
  }
  return connect() as unknown as Redis
}

const redisUrl = process.env.REDIS_URL
const cleanup: (() => Promise<unknown>)[] = []
afterEach(async () => {
  await Promise.all(cleanup.splice(0).map((close) => close()))
})

/** A Redis client per instance; a fake one shares its pub/sub world. */
function redisCluster() {
  const shared = redisUrl ? undefined : fakeRedis()
  const channel = `test:keys:${crypto.randomUUID()}`
  return () => {
    const client = shared ?? new Redis(redisUrl!)
    const bus = redisKeyInvalidation(client, { channel })
    cleanup.push(async () => {
      await bus.close()
      if (!shared) {
        await client.quit()
      }
    })
    return bus
  }
}

const userKey = {
  keyId: ({ streamId }: { streamId: string }) => `user:${streamId}`,
}

function customerAggregate() {
  return createAggregateRoot('customers')
    .withEvents(({ encrypted }) => ({
      CustomerRegistered: z.object({
        name: z.string(),
        email: encrypted(z.email(), userKey),
      }),
    }))
    .withCommands((event) => ({
      register(name: string, email: string) {
        return event('CustomerRegistered', { name, email })
      },
    }))
}

function createInstance(
  storage: ReturnType<typeof createMemoryStorage>,
  encryption: EncryptionOptions,
) {
  const aggregate = customerAggregate()
  const eventStore = createEventStore({
    aggregateRoots: [aggregate],
    ...storage,
    encryption,
  })
  return { aggregate, eventStore }
}

async function emailsOf(
  storage: ReturnType<typeof createMemoryStorage>,
  { eventStore }: ReturnType<typeof createInstance>,
) {
  const emails: unknown[] = []
  for await (const event of storage.loadEvents(null)) {
    const decrypted: BaseOutputEvent = await eventStore.decryptEvent(event)
    emails.push((decrypted.payload as { email: unknown }).email)
  }
  return emails
}

async function waitFor(condition: () => Promise<boolean>, timeout = 2000) {
  const deadline = Date.now() + timeout
  while (!(await condition())) {
    if (Date.now() > deadline) {
      throw new Error('condition not met in time')
    }
    await Bun.sleep(5)
  }
}

describe(`key invalidation across instances (${redisUrl ? 'redis' : 'fake redis'})`, () => {
  const masterKeys = randomBytes(32)

  it('destroyKey on one instance evicts the key on another', async () => {
    const storage = createMemoryStorage()
    const keyStore: KeyStore = memoryKeyStore()
    const bus = redisCluster()
    // no TTL, so only the bus can evict
    const encryption = (): EncryptionOptions => ({
      masterKeys,
      keyStore,
      invalidation: bus(),
      keyCacheTtl: false,
    })
    const a = createInstance(storage, encryption())
    const b = createInstance(storage, encryption())
    await Promise.all([a.eventStore.init(), b.eventStore.init()])

    await a.aggregate
      .newStream('c1')
      .register('Ada', 'ada@example.com')
      .settled()
    await a.aggregate
      .newStream('c2')
      .register('Bob', 'bob@example.com')
      .settled()
    // b now has both keys cached
    expect(await emailsOf(storage, b)).toEqual([
      'ada@example.com',
      'bob@example.com',
    ])

    await a.eventStore.destroyKey('user:c1')

    await waitFor(async () => (await emailsOf(storage, b))[0] === null)
    expect(await emailsOf(storage, b)).toEqual([null, 'bob@example.com'])
  })

  it('drops snapshots of a projection registered only on another instance', async () => {
    const storage = createMemoryStorage()
    const keyStore: KeyStore = memoryKeyStore()
    const bus = redisCluster()
    const a = createInstance(storage, {
      masterKeys,
      keyStore,
      invalidation: bus(),
    })
    const b = createInstance(storage, {
      masterKeys,
      keyStore,
      invalidation: bus(),
    })

    const emails = new Map<string, string | null>()
    b.eventStore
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
    await Promise.all([a.eventStore.init(), b.eventStore.init()])

    await b.aggregate
      .newStream('c1')
      .register('Ada', 'ada@example.com')
      .settled()
    const snapshot = () =>
      storage.projectionSnapshot.get({ projection: 'emails', id: 'c1' })
    expect((await snapshot())?.state).toBe('ada@example.com')

    await a.eventStore.destroyKey('user:c1')

    await waitFor(async () => (await snapshot()) === undefined)
  })
})

describe('key cache TTL', () => {
  it('drops a destroyed key from another instance after the TTL without a bus', async () => {
    const storage = createMemoryStorage()
    const encryption: EncryptionOptions = {
      masterKeys: randomBytes(32),
      keyStore: memoryKeyStore(),
      keyCacheTtl: 200,
    }
    const a = createInstance(storage, encryption)
    const b = createInstance(storage, encryption)
    await Promise.all([a.eventStore.init(), b.eventStore.init()])

    await a.aggregate
      .newStream('c1')
      .register('Ada', 'ada@example.com')
      .settled()
    expect(await emailsOf(storage, b)).toEqual(['ada@example.com'])

    await a.eventStore.destroyKey('user:c1')
    // still cached on b
    expect(await emailsOf(storage, b)).toEqual(['ada@example.com'])

    await Bun.sleep(250)
    expect(await emailsOf(storage, b)).toEqual([null])
  })
})
