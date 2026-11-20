import type { KeyStore, WrappedKey } from '../personalData/keyStore.ts'

export function memoryKeyStore(): KeyStore {
  const keys = new Map<string, WrappedKey>()

  return {
    async get(subject) {
      const key = keys.get(subject)
      return key ? { ...key } : null
    },
    async putIfAbsent(subject, key) {
      if (!keys.has(subject)) {
        keys.set(subject, { ...key })
      }
      return { ...keys.get(subject)! }
    },
    async destroy(subject) {
      keys.delete(subject)
    },
  }
}
