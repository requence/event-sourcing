import { describe, expect, it, spyOn } from 'bun:test'

import { memoryKeyStore } from '../memory/keyStore.ts'
import { generateDataKey, masterKeyId, unwrapKey } from './crypto.ts'
import { createKeyManager, createMapKeyCache } from './keyManager.ts'
import type { KeyInvalidationBus, KeyStore } from './keyStore.ts'

/** In-process bus that delivers every message to every subscriber. */
function memoryBus(): KeyInvalidationBus {
  const handlers: ((keyId: string) => void)[] = []
  return {
    async publish(keyId) {
      for (const handler of handlers) {
        handler(keyId)
      }
    },
    subscribe(handler) {
      handlers.push(handler)
    },
  }
}

const masterKey = generateDataKey()

describe('createKeyManager', () => {
  it('returns null for a key ID without a key', async () => {
    const manager = createKeyManager({
      masterKeys: [masterKey],
      keyStore: memoryKeyStore(),
    })
    expect(await manager.getKey('user:1')).toBeNull()
  })

  it('creates a key once and returns it afterwards', async () => {
    const keyStore = memoryKeyStore()
    const manager = createKeyManager({ masterKeys: [masterKey], keyStore })

    const created = await manager.getOrCreateKey('user:1')
    expect(created).toHaveLength(32)
    expect(await manager.getOrCreateKey('user:1')).toEqual(created)
    expect(await manager.getKey('user:1')).toEqual(created)

    const row = await keyStore.get('user:1')
    expect(row?.masterKeyId).toBe(masterKeyId(masterKey))
    expect(row?.wrapped).not.toContain(created.toString('base64'))
  })

  it('reads a key another instance created', async () => {
    const keyStore = memoryKeyStore()
    const a = createKeyManager({ masterKeys: [masterKey], keyStore })
    const b = createKeyManager({ masterKeys: [masterKey], keyStore })

    const created = await a.getOrCreateKey('user:1')
    expect(await b.getKey('user:1')).toEqual(created)
  })

  it('serves cached keys without hitting the store', async () => {
    const keyStore = memoryKeyStore()
    const manager = createKeyManager({ masterKeys: [masterKey], keyStore })
    await manager.getOrCreateKey('user:1')

    const get = spyOn(keyStore, 'get')
    await manager.getKey('user:1')
    await manager.getOrCreateKey('user:1')
    expect(get).not.toHaveBeenCalled()
  })

  it('ends parallel getOrCreateKey calls with the same key', async () => {
    const keyStore = memoryKeyStore()
    const managers = Array.from({ length: 3 }, () =>
      createKeyManager({ masterKeys: [masterKey], keyStore }),
    )

    const keys = await Promise.all(
      managers.flatMap((manager) => [
        manager.getOrCreateKey('user:1'),
        manager.getOrCreateKey('user:1'),
      ]),
    )

    for (const key of keys) {
      expect(key).toEqual(keys[0]!)
    }
    for (const manager of managers) {
      expect(await manager.getKey('user:1')).toEqual(keys[0]!)
    }
  })

  it('destroy removes the key from the store and the local cache', async () => {
    const keyStore = memoryKeyStore()
    const manager = createKeyManager({ masterKeys: [masterKey], keyStore })
    await manager.getOrCreateKey('user:1')
    await manager.getOrCreateKey('user:2')

    await manager.destroy('user:1')

    expect(await keyStore.get('user:1')).toBeNull()
    expect(await manager.getKey('user:1')).toBeNull()
    expect(await manager.getKey('user:2')).not.toBeNull()
  })

  it('destroy creates a new key on next use', async () => {
    const manager = createKeyManager({
      masterKeys: [masterKey],
      keyStore: memoryKeyStore(),
    })
    const before = await manager.getOrCreateKey('user:1')
    await manager.destroy('user:1')

    expect(await manager.getOrCreateKey('user:1')).not.toEqual(before)
  })

  it('a bus message evicts the cache of another instance', async () => {
    const keyStore = memoryKeyStore()
    const bus = memoryBus()
    const a = createKeyManager({
      masterKeys: [masterKey],
      keyStore,
      invalidation: bus,
    })
    const b = createKeyManager({
      masterKeys: [masterKey],
      keyStore,
      invalidation: bus,
    })

    await a.getOrCreateKey('user:1')
    expect(await b.getKey('user:1')).not.toBeNull()

    await a.destroy('user:1')

    expect(await b.getKey('user:1')).toBeNull()
  })

  it('without a bus, other instances keep their cached key', async () => {
    const keyStore = memoryKeyStore()
    const a = createKeyManager({ masterKeys: [masterKey], keyStore })
    const b = createKeyManager({ masterKeys: [masterKey], keyStore })

    await a.getOrCreateKey('user:1')
    await b.getKey('user:1')
    await a.destroy('user:1')

    expect(await b.getKey('user:1')).not.toBeNull()
  })

  it('does not cache a key whose load raced with an eviction', async () => {
    const inner = memoryKeyStore()
    const bus = memoryBus()
    let releaseGet: () => void = () => {}
    const keyStore: KeyStore = {
      ...inner,
      async get(keyId) {
        const row = await inner.get(keyId)
        await new Promise<void>((resolve) => (releaseGet = resolve))
        return row
      },
    }
    const writer = createKeyManager({
      masterKeys: [masterKey],
      keyStore: inner,
      invalidation: bus,
    })
    const reader = createKeyManager({
      masterKeys: [masterKey],
      keyStore,
      invalidation: bus,
    })
    await writer.getOrCreateKey('user:1')

    // reader reads the row, then the key is destroyed before the read returns
    const pending = reader.getKey('user:1')
    await Bun.sleep(0)
    await writer.destroy('user:1')
    releaseGet()
    expect(await pending).not.toBeNull()

    const get = spyOn(keyStore, 'get')
    const next = reader.getKey('user:1')
    await Bun.sleep(0)
    releaseGet()
    expect(await next).toBeNull()
    expect(get).toHaveBeenCalled()
  })

  it('waits for an async subscription before caching', async () => {
    let subscribed = false
    const bus: KeyInvalidationBus = {
      async publish() {},
      async subscribe() {
        await Bun.sleep(5)
        subscribed = true
      },
    }
    const manager = createKeyManager({
      masterKeys: [masterKey],
      keyStore: memoryKeyStore(),
      invalidation: bus,
    })

    await manager.getOrCreateKey('user:1')
    expect(subscribed).toBe(true)
  })

  it('rejects keys wrapped with a different master key', async () => {
    const keyStore = memoryKeyStore()
    await createKeyManager({
      masterKeys: [masterKey],
      keyStore,
    }).getOrCreateKey('user:1')
    const other = createKeyManager({
      masterKeys: [generateDataKey()],
      keyStore,
    })

    await expect(other.getKey('user:1')).rejects.toThrow()
  })
})

describe('master key rotation', () => {
  const HOUR = 60 * 60 * 1000
  const oldKey = generateDataKey()
  const newKey = generateDataKey()

  function clock(start = new Date('2026-01-01T00:00:00.000Z')) {
    let time = start.getTime()
    return {
      now: () => new Date(time),
      advance: (ms: number) => void (time += ms),
    }
  }

  function manager(
    keyStore: KeyStore,
    masterKeys: Buffer[],
    now: () => Date,
    gracePeriod = 24 * HOUR,
  ) {
    return createKeyManager({
      masterKeys,
      keyStore,
      now,
      gracePeriod,
      rewrapInterval: false,
    })
  }

  it('keeps wrapping with the previous master key during the grace period', async () => {
    const keyStore = memoryKeyStore()
    const time = clock()
    const rotated = manager(keyStore, [oldKey, newKey], time.now)

    await rotated.getOrCreateKey('user:1')
    time.advance(24 * HOUR - 1)
    await rotated.getOrCreateKey('user:2')

    expect((await keyStore.get('user:1'))?.masterKeyId).toBe(
      masterKeyId(oldKey),
    )
    expect((await keyStore.get('user:2'))?.masterKeyId).toBe(
      masterKeyId(oldKey),
    )
    expect(await rotated.rewrap()).toBe(0)
  })

  it('lets instances that only know the old master key run alongside', async () => {
    const keyStore = memoryKeyStore()
    const time = clock()
    const oldInstance = manager(keyStore, [oldKey], time.now)
    const newInstance = manager(keyStore, [oldKey, newKey], time.now)

    const created = await newInstance.getOrCreateKey('user:1')

    expect(await oldInstance.getKey('user:1')).toEqual(created)
  })

  it('switches to the new master key and rewraps after the grace period', async () => {
    const keyStore = memoryKeyStore()
    const time = clock()
    const before = manager(keyStore, [oldKey], time.now)
    const dataKeys = [
      await before.getOrCreateKey('user:1'),
      await before.getOrCreateKey('user:2'),
    ]

    const rotated = manager(keyStore, [oldKey, newKey], time.now)
    await rotated.start()
    time.advance(24 * HOUR)

    await rotated.getOrCreateKey('user:3')
    expect((await keyStore.get('user:3'))?.masterKeyId).toBe(
      masterKeyId(newKey),
    )

    expect(await rotated.rewrap()).toBe(2)
    expect(await keyStore.masterKeyIdsInUse()).toEqual([masterKeyId(newKey)])
    const row = await keyStore.get('user:1')
    expect(() => unwrapKey(oldKey, row!.wrapped, 'user:1')).toThrow()

    // data keys stay the same; the old master key can now be removed
    const after = manager(keyStore, [newKey], time.now)
    expect(await after.getKey('user:1')).toEqual(dataKeys[0]!)
    expect(await after.getKey('user:2')).toEqual(dataKeys[1]!)
  })

  it('measures the grace period from when any instance first saw the key', async () => {
    const keyStore = memoryKeyStore()
    const time = clock()
    await manager(keyStore, [oldKey, newKey], time.now).start()
    time.advance(24 * HOUR)

    // started a day later, but the key was registered a day ago
    const late = manager(keyStore, [oldKey, newKey], time.now)
    await late.getOrCreateKey('user:1')

    expect((await keyStore.get('user:1'))?.masterKeyId).toBe(
      masterKeyId(newKey),
    )
  })

  it('accepts a custom grace period', async () => {
    const keyStore = memoryKeyStore()
    const time = clock()
    const rotated = manager(keyStore, [oldKey, newKey], time.now, 0)

    await rotated.getOrCreateKey('user:1')

    expect((await keyStore.get('user:1'))?.masterKeyId).toBe(
      masterKeyId(newKey),
    )
  })

  it('needs no grace period for the only master key', async () => {
    const keyStore = memoryKeyStore()
    const time = clock()
    await manager(keyStore, [newKey], time.now).getOrCreateKey('user:1')

    expect((await keyStore.get('user:1'))?.masterKeyId).toBe(
      masterKeyId(newKey),
    )
  })

  it('refuses to start while keys use a master key that is not configured', async () => {
    const keyStore = memoryKeyStore()
    const time = clock()
    await manager(keyStore, [oldKey], time.now).getOrCreateKey('user:1')

    const removedTooEarly = manager(keyStore, [newKey], time.now)

    await expect(removedTooEarly.start()).rejects.toThrow(
      new RegExp(`master key\\(s\\) ${masterKeyId(oldKey)}`),
    )
    await expect(removedTooEarly.getKey('user:1')).rejects.toThrow(
      /not in the configured master keys/,
    )
  })

  it('rewraps in the background', async () => {
    const keyStore = memoryKeyStore()
    await createKeyManager({
      masterKeys: [oldKey],
      keyStore,
      rewrapInterval: false,
    }).getOrCreateKey('user:1')

    await createKeyManager({
      masterKeys: [oldKey, newKey],
      keyStore,
      gracePeriod: 0,
      rewrapInterval: 5,
    }).start()
    await Bun.sleep(20)

    expect(await keyStore.masterKeyIdsInUse()).toEqual([masterKeyId(newKey)])
  })
})

describe('createMapKeyCache', () => {
  it('expires entries after the TTL', () => {
    let time = 0
    const cache = createMapKeyCache({ ttl: 100, now: () => time })
    const key = generateDataKey()
    cache.set('user:1', key)

    time = 99
    expect(cache.get('user:1')).toEqual(key)
    time = 100
    expect(cache.get('user:1')).toBeUndefined()
  })

  it('keeps entries until evicted when the TTL is false', () => {
    let time = 0
    const cache = createMapKeyCache({ ttl: false, now: () => time })
    cache.set('user:1', generateDataKey())

    time = Number.MAX_SAFE_INTEGER
    expect(cache.get('user:1')).toBeDefined()
    cache.delete('user:1')
    expect(cache.get('user:1')).toBeUndefined()
  })

  it('rejects a non-positive TTL', () => {
    expect(() => createMapKeyCache({ ttl: 0 })).toThrow()
  })
})

describe('createKeyManager invalidation', () => {
  it('calls onInvalidated for key IDs delivered by the bus', async () => {
    const bus = memoryBus()
    const keyStore = memoryKeyStore()
    const invalidated: string[] = []
    const a = createKeyManager({
      masterKeys: [masterKey],
      keyStore,
      invalidation: bus,
    })
    const b = createKeyManager({
      masterKeys: [masterKey],
      keyStore,
      invalidation: bus,
      onInvalidated: (keyId) => void invalidated.push(keyId),
    })
    await b.start()

    await a.destroy('user:1')
    expect(invalidated).toEqual(['user:1'])
  })

  it('retries a failed subscription on the next start', async () => {
    let attempts = 0
    const bus: KeyInvalidationBus = {
      async publish() {},
      async subscribe() {
        attempts++
        if (attempts === 1) {
          throw new Error('redis unavailable')
        }
      },
    }
    const manager = createKeyManager({
      masterKeys: [masterKey],
      keyStore: memoryKeyStore(),
      invalidation: bus,
    })

    await expect(manager.start()).rejects.toThrow('redis unavailable')
    await manager.start()
    await manager.start()
    expect(attempts).toBe(2)
  })
})
