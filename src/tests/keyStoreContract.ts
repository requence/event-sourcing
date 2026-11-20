import { describe, expect, it } from 'bun:test'

import type { KeyStore, WrappedKey } from '../personalData/keyStore.ts'
import type { MaybePromise } from '../utilityTypes.ts'

function wrappedKey(wrapped: string, masterKeyVersion = 1): WrappedKey {
  return { wrapped, masterKeyVersion }
}

/**
 * Reusable contract suite every driver's `KeyStore` must pass. Call it once
 * per driver with a factory producing a fresh, empty key store.
 */
export function runKeyStoreContract(
  name: string,
  makeKeyStore: () => MaybePromise<KeyStore>,
) {
  describe(`key store contract: ${name}`, () => {
    it('returns null for an unknown subject', async () => {
      const store = await makeKeyStore()
      expect(await store.get('user:unknown')).toBeNull()
    })

    it('stores a key and returns it', async () => {
      const store = await makeKeyStore()
      const stored = await store.putIfAbsent('user:1', wrappedKey('a', 3))

      expect(stored).toEqual(wrappedKey('a', 3))
      expect(await store.get('user:1')).toEqual(wrappedKey('a', 3))
    })

    it('keeps subjects apart', async () => {
      const store = await makeKeyStore()
      await store.putIfAbsent('user:1', wrappedKey('a'))
      await store.putIfAbsent('user:2', wrappedKey('b'))

      expect(await store.get('user:1')).toEqual(wrappedKey('a'))
      expect(await store.get('user:2')).toEqual(wrappedKey('b'))
    })

    it('lets the first writer win and returns the stored row', async () => {
      const store = await makeKeyStore()
      await store.putIfAbsent('user:1', wrappedKey('first'))
      const second = await store.putIfAbsent('user:1', wrappedKey('second'))

      expect(second).toEqual(wrappedKey('first'))
      expect(await store.get('user:1')).toEqual(wrappedKey('first'))
    })

    it('agrees on one row when writers race', async () => {
      const store = await makeKeyStore()
      const results = await Promise.all(
        Array.from({ length: 5 }, (_, i) =>
          store.putIfAbsent('user:1', wrappedKey(`k${i}`)),
        ),
      )
      const stored = await store.get('user:1')

      expect(stored).not.toBeNull()
      for (const result of results) {
        expect(result).toEqual(stored!)
      }
    })

    it('destroys a key', async () => {
      const store = await makeKeyStore()
      await store.putIfAbsent('user:1', wrappedKey('a'))
      await store.putIfAbsent('user:2', wrappedKey('b'))
      await store.destroy('user:1')

      expect(await store.get('user:1')).toBeNull()
      expect(await store.get('user:2')).toEqual(wrappedKey('b'))
    })

    it('destroys idempotently', async () => {
      const store = await makeKeyStore()
      await store.putIfAbsent('user:1', wrappedKey('a'))
      await store.destroy('user:1')
      await store.destroy('user:1')
      await store.destroy('user:never')

      expect(await store.get('user:1')).toBeNull()
    })
  })
}
