import { generateDataKey, unwrapKey, wrapKey } from './crypto.ts'
import {
  type KeyInvalidationBus,
  type KeyStore,
  noopKeyInvalidation,
} from './keyStore.ts'

/** Master-key rotation arrives with #22; until then every key uses version 1. */
const MASTER_KEY_VERSION = 1

/** Cache of plaintext data keys. An unbounded Map for now; an LRU can replace it. */
export interface KeyCache {
  get(keyId: string): Buffer | undefined
  set(keyId: string, key: Buffer): void
  delete(keyId: string): void
}

export function createMapKeyCache(): KeyCache {
  const keys = new Map<string, Buffer>()
  return {
    get: (keyId) => keys.get(keyId),
    set: (keyId, key) => void keys.set(keyId, key),
    delete: (keyId) => void keys.delete(keyId),
  }
}

export type KeyManager = {
  /** The key ID's data key, or null if it has none (never created or destroyed). */
  getKey(keyId: string): Promise<Buffer | null>
  /** The key ID's data key, created on first use. */
  getOrCreateKey(keyId: string): Promise<Buffer>
  /** Destroys the key in the store and evicts it here and on other instances. */
  destroy(keyId: string): Promise<void>
}

export function createKeyManager({
  masterKey,
  keyStore,
  invalidation = noopKeyInvalidation(),
  cache = createMapKeyCache(),
}: {
  masterKey: Buffer
  keyStore: KeyStore
  invalidation?: KeyInvalidationBus
  cache?: KeyCache
}): KeyManager {
  // Bumped on every eviction. A load that started before an eviction must not
  // put its (possibly destroyed) key back into the cache.
  const generations = new Map<string, number>()
  const generationOf = (keyId: string) => generations.get(keyId) ?? 0

  function evict(keyId: string) {
    generations.set(keyId, generationOf(keyId) + 1)
    cache.delete(keyId)
  }

  // Nothing is cached before the subscription is active, so no eviction is missed.
  const subscribed = Promise.resolve(invalidation.subscribe(evict))

  function remember(keyId: string, generation: number, key: Buffer) {
    if (generationOf(keyId) === generation) {
      cache.set(keyId, key)
    }
  }

  async function getKey(keyId: string): Promise<Buffer | null> {
    await subscribed
    const cached = cache.get(keyId)
    if (cached) {
      return cached
    }
    const generation = generationOf(keyId)
    const row = await keyStore.get(keyId)
    if (!row) {
      return null
    }
    const key = unwrapKey(masterKey, row.wrapped, keyId)
    remember(keyId, generation, key)
    return key
  }

  return {
    getKey,

    async getOrCreateKey(keyId) {
      const existing = await getKey(keyId)
      if (existing) {
        return existing
      }
      const generation = generationOf(keyId)
      const wrapped = wrapKey(masterKey, generateDataKey(), keyId)
      // Another writer may have won the race: use the stored row, not ours.
      const row = await keyStore.putIfAbsent(keyId, {
        wrapped,
        masterKeyVersion: MASTER_KEY_VERSION,
      })
      const key = unwrapKey(masterKey, row.wrapped, keyId)
      remember(keyId, generation, key)
      return key
    },

    async destroy(keyId) {
      await keyStore.destroy(keyId)
      evict(keyId)
      await invalidation.publish(keyId)
    },
  }
}
