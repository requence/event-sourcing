import type { KeyStore, WrappedKey } from '../encryption/keyStore.ts'

export function memoryKeyStore(): KeyStore {
  const keys = new Map<string, WrappedKey>()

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
  }
}
