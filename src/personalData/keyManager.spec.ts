import { describe, expect, it, spyOn } from 'bun:test'

import { memoryKeyStore } from '../memory/keyStore.ts'
import { generateDataKey } from './crypto.ts'
import { createKeyManager } from './keyManager.ts'
import type { KeyInvalidationBus, KeyStore } from './keyStore.ts'

/** In-process bus that delivers every message to every subscriber. */
function memoryBus(): KeyInvalidationBus {
  const handlers: ((subject: string) => void)[] = []
  return {
    async publish(subject) {
      for (const handler of handlers) {
        handler(subject)
      }
    },
    subscribe(handler) {
      handlers.push(handler)
    },
  }
}

const masterKey = generateDataKey()

describe('createKeyManager', () => {
  it('returns null for a subject without a key', async () => {
    const manager = createKeyManager({ masterKey, keyStore: memoryKeyStore() })
    expect(await manager.getKey('user:1')).toBeNull()
  })

  it('creates a key once and returns it afterwards', async () => {
    const keyStore = memoryKeyStore()
    const manager = createKeyManager({ masterKey, keyStore })

    const created = await manager.getOrCreateKey('user:1')
    expect(created).toHaveLength(32)
    expect(await manager.getOrCreateKey('user:1')).toEqual(created)
    expect(await manager.getKey('user:1')).toEqual(created)

    const row = await keyStore.get('user:1')
    expect(row?.masterKeyVersion).toBe(1)
    expect(row?.wrapped).not.toContain(created.toString('base64'))
  })

  it('reads a key another instance created', async () => {
    const keyStore = memoryKeyStore()
    const a = createKeyManager({ masterKey, keyStore })
    const b = createKeyManager({ masterKey, keyStore })

    const created = await a.getOrCreateKey('user:1')
    expect(await b.getKey('user:1')).toEqual(created)
  })

  it('serves cached keys without hitting the store', async () => {
    const keyStore = memoryKeyStore()
    const manager = createKeyManager({ masterKey, keyStore })
    await manager.getOrCreateKey('user:1')

    const get = spyOn(keyStore, 'get')
    await manager.getKey('user:1')
    await manager.getOrCreateKey('user:1')
    expect(get).not.toHaveBeenCalled()
  })

  it('ends parallel getOrCreateKey calls with the same key', async () => {
    const keyStore = memoryKeyStore()
    const managers = Array.from({ length: 3 }, () =>
      createKeyManager({ masterKey, keyStore }),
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
    const manager = createKeyManager({ masterKey, keyStore })
    await manager.getOrCreateKey('user:1')
    await manager.getOrCreateKey('user:2')

    await manager.destroy('user:1')

    expect(await keyStore.get('user:1')).toBeNull()
    expect(await manager.getKey('user:1')).toBeNull()
    expect(await manager.getKey('user:2')).not.toBeNull()
  })

  it('destroy creates a new key on next use', async () => {
    const manager = createKeyManager({ masterKey, keyStore: memoryKeyStore() })
    const before = await manager.getOrCreateKey('user:1')
    await manager.destroy('user:1')

    expect(await manager.getOrCreateKey('user:1')).not.toEqual(before)
  })

  it('a bus message evicts the cache of another instance', async () => {
    const keyStore = memoryKeyStore()
    const bus = memoryBus()
    const a = createKeyManager({ masterKey, keyStore, invalidation: bus })
    const b = createKeyManager({ masterKey, keyStore, invalidation: bus })

    await a.getOrCreateKey('user:1')
    expect(await b.getKey('user:1')).not.toBeNull()

    await a.destroy('user:1')

    expect(await b.getKey('user:1')).toBeNull()
  })

  it('without a bus, other instances keep their cached key', async () => {
    const keyStore = memoryKeyStore()
    const a = createKeyManager({ masterKey, keyStore })
    const b = createKeyManager({ masterKey, keyStore })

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
      async get(subject) {
        const row = await inner.get(subject)
        await new Promise<void>((resolve) => (releaseGet = resolve))
        return row
      },
    }
    const writer = createKeyManager({
      masterKey,
      keyStore: inner,
      invalidation: bus,
    })
    const reader = createKeyManager({ masterKey, keyStore, invalidation: bus })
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
      masterKey,
      keyStore: memoryKeyStore(),
      invalidation: bus,
    })

    await manager.getOrCreateKey('user:1')
    expect(subscribed).toBe(true)
  })

  it('rejects keys wrapped with a different master key', async () => {
    const keyStore = memoryKeyStore()
    await createKeyManager({ masterKey, keyStore }).getOrCreateKey('user:1')
    const other = createKeyManager({ masterKey: generateDataKey(), keyStore })

    await expect(other.getKey('user:1')).rejects.toThrow()
  })
})
