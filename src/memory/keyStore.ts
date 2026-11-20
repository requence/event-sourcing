import type { KeyStore, WrappedKey } from '../encryption/keyStore.ts'

export function memoryKeyStore(): KeyStore {
  const keys = new Map<string, WrappedKey>()
  const masterKeys = new Map<string, Date>()

  return {
    async get(keyId) {
      const key = keys.get(keyId)
      return key ? { ...key } : null
    },
    async putIfAbsent(keyId, key) {
      if (!keys.has(keyId)) {
        keys.set(keyId, { ...key })
      }
      return { ...keys.get(keyId)! }
    },
    async destroy(keyId) {
      keys.delete(keyId)
    },
    async registerMasterKey(masterKeyId, seenAt) {
      if (!masterKeys.has(masterKeyId)) {
        masterKeys.set(masterKeyId, new Date(seenAt))
      }
      return new Date(masterKeys.get(masterKeyId)!)
    },
    async masterKeyIdsInUse() {
      return [...new Set(keys.values().map((key) => key.masterKeyId))]
    },
    async rewrap(from, limit, rewrap) {
      const batch = keys
        .entries()
        .filter(([, key]) => from.includes(key.masterKeyId))
        .take(limit)
        .toArray()
      for (const [keyId, key] of batch) {
        keys.set(keyId, rewrap(keyId, { ...key }))
      }
      return batch.length
    },
  }
}
