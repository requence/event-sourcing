import { generateDataKey, masterKeyId, unwrapKey, wrapKey } from './crypto.ts'
import {
  type KeyInvalidationBus,
  type KeyStore,
  noopKeyInvalidation,
} from './keyStore.ts'

const HOUR = 60 * 60 * 1000
const DEFAULT_GRACE_PERIOD = 24 * HOUR
const DEFAULT_REWRAP_INTERVAL = 5 * 60 * 1000
const REWRAP_BATCH_SIZE = 100
export const DEFAULT_KEY_CACHE_TTL = 5 * 60 * 1000

/** Cache of plaintext data keys. An unbounded Map for now; an LRU can replace it. */
export interface KeyCache {
  /** The cached key, or undefined if it is missing or has expired. */
  get(keyId: string): Buffer | undefined
  set(keyId: string, key: Buffer): void
  delete(keyId: string): void
}

/**
 * A Map-backed key cache whose entries expire `ttl` milliseconds after they
 * were stored. The TTL is the safety net for missed invalidation messages: a
 * destroyed key is served from another instance's cache for at most `ttl`.
 */
export function createMapKeyCache({
  ttl = DEFAULT_KEY_CACHE_TTL,
  now = Date.now,
}: {
  /** Milliseconds an entry stays valid; false keeps entries until evicted. */
  ttl?: number | false
  now?: () => number
} = {}): KeyCache {
  if (ttl !== false && (!Number.isFinite(ttl) || ttl <= 0)) {
    throw new Error('the key cache TTL must be a positive number or false')
  }
  const keys = new Map<string, { key: Buffer; expiresAt: number }>()
  return {
    get(keyId) {
      const entry = keys.get(keyId)
      if (!entry) {
        return undefined
      }
      if (entry.expiresAt <= now()) {
        keys.delete(keyId)
        return undefined
      }
      return entry.key
    },
    set(keyId, key) {
      const expiresAt = ttl === false ? Infinity : now() + ttl
      keys.set(keyId, { key, expiresAt })
    },
    delete: (keyId) => void keys.delete(keyId),
  }
}

export type KeyManager = {
  /**
   * Registers the master keys, refuses to run if stored keys use a master key
   * that is not configured, and starts the background rewrap. Runs once; every
   * other method waits for it.
   */
  start(): Promise<void>
  /** The key ID's data key, or null if it has none (never created or destroyed). */
  getKey(keyId: string): Promise<Buffer | null>
  /** The key ID's data key, created on first use. */
  getOrCreateKey(keyId: string): Promise<Buffer>
  /** Destroys the key in the store and evicts it here and on other instances. */
  destroy(keyId: string): Promise<void>
  /** Rewraps all keys onto the current write master key. Returns how many. */
  rewrap(): Promise<number>
}

type MasterKey = { id: string; key: Buffer; firstSeenAt: Date | null }

/**
 * Manages data keys wrapped with a list of master keys (oldest first).
 *
 * Any listed master key can unwrap. New keys are wrapped with the newest
 * master key whose grace period has passed since any instance first saw it;
 * the first listed key needs no grace period. The grace period gives a
 * rolling deploy time to finish, so no instance meets a key wrapped with a
 * master key it does not know. A background job rewraps keys onto that
 * master key, so older ones can be removed later.
 */
export function createKeyManager({
  masterKeys,
  keyStore,
  invalidation = noopKeyInvalidation(),
  onInvalidated,
  cache = createMapKeyCache(),
  gracePeriod = DEFAULT_GRACE_PERIOD,
  rewrapInterval = DEFAULT_REWRAP_INTERVAL,
  now = () => new Date(),
}: {
  /** Oldest first. */
  masterKeys: Buffer[]
  keyStore: KeyStore
  invalidation?: KeyInvalidationBus
  /**
   * Called after a key ID delivered by the bus was evicted, e.g. to drop
   * derived state. Errors are logged, not thrown.
   */
  onInvalidated?: (keyId: string) => void | Promise<void>
  /** Defaults to a Map cache with a 5 minute TTL. */
  cache?: KeyCache
  /** Milliseconds before a newly added master key wraps new keys. */
  gracePeriod?: number
  /** Milliseconds between background rewraps; false disables them. */
  rewrapInterval?: number | false
  now?: () => Date
}): KeyManager {
  if (masterKeys.length === 0) {
    throw new Error('at least one master key is required')
  }
  if (!Number.isFinite(gracePeriod) || gracePeriod < 0) {
    throw new Error('the master key grace period must be a non-negative number')
  }

  const keyring: MasterKey[] = masterKeys.map((key) => ({
    id: masterKeyId(key),
    key,
    firstSeenAt: null,
  }))
  const byId = new Map(keyring.map((masterKey) => [masterKey.id, masterKey]))

  // Bumped on every eviction. A load that started before an eviction must not
  // put its (possibly destroyed) key back into the cache.
  const generations = new Map<string, number>()
  const generationOf = (keyId: string) => generations.get(keyId) ?? 0

  function evict(keyId: string) {
    generations.set(keyId, generationOf(keyId) + 1)
    cache.delete(keyId)
  }

  function invalidated(keyId: string) {
    evict(keyId)
    if (onInvalidated) {
      void (async () => onInvalidated(keyId))().catch((error) =>
        console.warn(`handling the destroyed key "${keyId}" failed`, error),
      )
    }
  }

  let subscribed: Promise<void> | undefined
  let started: Promise<void> | undefined
  let rewrapping: Promise<number> | undefined

  async function doStart() {
    // Every cache access waits for start(), so nothing is cached before the
    // subscription is active and no eviction is missed. A failed subscription
    // is retried with the next start.
    subscribed ??= Promise.resolve(invalidation.subscribe(invalidated)).catch(
      (error) => {
        subscribed = undefined
        throw error
      },
    )
    await subscribed
    const registeredAt = now()
    for (const masterKey of keyring) {
      masterKey.firstSeenAt = await keyStore.registerMasterKey(
        masterKey.id,
        registeredAt,
      )
    }

    const unknown = (await keyStore.masterKeyIdsInUse()).filter(
      (id) => !byId.has(id),
    )
    if (unknown.length > 0) {
      throw new Error(
        `Stored encryption keys are wrapped with master key(s) ${unknown.join(', ')}, which are not in the configured master keys (${keyring.map(({ id }) => id).join(', ')}). Keep an old master key configured until every key has been rewrapped.`,
      )
    }

    if (rewrapInterval !== false) {
      const runInBackground = () =>
        void rewrap().catch((error) =>
          console.warn('rewrapping encryption keys failed', error),
        )
      runInBackground()
      setInterval(runInBackground, rewrapInterval).unref?.()
    }
  }

  function start() {
    // a failed start (e.g. database unavailable) is retried on next use
    started ??= doStart().catch((error) => {
      started = undefined
      throw error
    })
    return started
  }

  /** The newest master key past its grace period; the first one always is. */
  function writeKey(): MasterKey {
    const time = now().getTime()
    for (let i = keyring.length - 1; i > 0; i--) {
      const masterKey = keyring[i]!
      if (
        masterKey.firstSeenAt &&
        masterKey.firstSeenAt.getTime() + gracePeriod <= time
      ) {
        return masterKey
      }
    }
    return keyring[0]!
  }

  function unwrap(keyId: string, wrapped: string, id: string) {
    const masterKey = byId.get(id)
    if (!masterKey) {
      throw new Error(
        `Key "${keyId}" is wrapped with master key ${id}, which is not in the configured master keys.`,
      )
    }
    return unwrapKey(masterKey.key, wrapped, keyId)
  }

  function remember(keyId: string, generation: number, key: Buffer) {
    if (generationOf(keyId) === generation) {
      cache.set(keyId, key)
    }
  }

  async function getKey(keyId: string): Promise<Buffer | null> {
    await start()
    const cached = cache.get(keyId)
    if (cached) {
      return cached
    }
    const generation = generationOf(keyId)
    const row = await keyStore.get(keyId)
    if (!row) {
      return null
    }
    const key = unwrap(keyId, row.wrapped, row.masterKeyId)
    remember(keyId, generation, key)
    return key
  }

  async function runRewrap() {
    const target = writeKey()
    const from = keyring
      .filter(({ id }) => id !== target.id)
      .map(({ id }) => id)
    if (from.length === 0) {
      return 0
    }
    let total = 0
    while (true) {
      const count = await keyStore.rewrap(
        from,
        REWRAP_BATCH_SIZE,
        (keyId, row) => ({
          // the data key stays the same, so cached keys remain valid
          wrapped: wrapKey(
            target.key,
            unwrap(keyId, row.wrapped, row.masterKeyId),
            keyId,
          ),
          masterKeyId: target.id,
        }),
      )
      if (count === 0) {
        return total
      }
      total += count
    }
  }

  async function rewrap() {
    await start()
    // never two passes at once on this instance
    rewrapping ??= runRewrap().finally(() => {
      rewrapping = undefined
    })
    return rewrapping
  }

  return {
    start,
    getKey,
    rewrap,

    async getOrCreateKey(keyId) {
      const existing = await getKey(keyId)
      if (existing) {
        return existing
      }
      const generation = generationOf(keyId)
      const masterKey = writeKey()
      // Another writer may have won the race: use the stored row, not ours.
      const row = await keyStore.putIfAbsent(keyId, {
        wrapped: wrapKey(masterKey.key, generateDataKey(), keyId),
        masterKeyId: masterKey.id,
      })
      const key = unwrap(keyId, row.wrapped, row.masterKeyId)
      remember(keyId, generation, key)
      return key
    },

    async destroy(keyId) {
      await start()
      await keyStore.destroy(keyId)
      evict(keyId)
      await invalidation.publish(keyId)
    },
  }
}
