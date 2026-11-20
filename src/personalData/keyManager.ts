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
  get(subject: string): Buffer | undefined
  set(subject: string, key: Buffer): void
  delete(subject: string): void
}

export function createMapKeyCache(): KeyCache {
  const keys = new Map<string, Buffer>()
  return {
    get: (subject) => keys.get(subject),
    set: (subject, key) => void keys.set(subject, key),
    delete: (subject) => void keys.delete(subject),
  }
}

export type KeyManager = {
  /** The subject's data key, or null if it has none (never created or destroyed). */
  getKey(subject: string): Promise<Buffer | null>
  /** The subject's data key, created on first use. */
  getOrCreateKey(subject: string): Promise<Buffer>
  /** Destroys the key in the store and evicts it here and on other instances. */
  destroy(subject: string): Promise<void>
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
  const generationOf = (subject: string) => generations.get(subject) ?? 0

  function evict(subject: string) {
    generations.set(subject, generationOf(subject) + 1)
    cache.delete(subject)
  }

  // Nothing is cached before the subscription is active, so no eviction is missed.
  const subscribed = Promise.resolve(invalidation.subscribe(evict))

  function remember(subject: string, generation: number, key: Buffer) {
    if (generationOf(subject) === generation) {
      cache.set(subject, key)
    }
  }

  async function getKey(subject: string): Promise<Buffer | null> {
    await subscribed
    const cached = cache.get(subject)
    if (cached) {
      return cached
    }
    const generation = generationOf(subject)
    const row = await keyStore.get(subject)
    if (!row) {
      return null
    }
    const key = unwrapKey(masterKey, row.wrapped, subject)
    remember(subject, generation, key)
    return key
  }

  return {
    getKey,

    async getOrCreateKey(subject) {
      const existing = await getKey(subject)
      if (existing) {
        return existing
      }
      const generation = generationOf(subject)
      const wrapped = wrapKey(masterKey, generateDataKey(), subject)
      // Another writer may have won the race: use the stored row, not ours.
      const row = await keyStore.putIfAbsent(subject, {
        wrapped,
        masterKeyVersion: MASTER_KEY_VERSION,
      })
      const key = unwrapKey(masterKey, row.wrapped, subject)
      remember(subject, generation, key)
      return key
    },

    async destroy(subject) {
      await keyStore.destroy(subject)
      evict(subject)
      await invalidation.publish(subject)
    },
  }
}
