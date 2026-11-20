import { describe, expect, it } from 'bun:test'

import type { KeyStore, WrappedKey } from '../encryption/keyStore.ts'
import type { MaybePromise } from '../utilityTypes.ts'

function wrappedKey(wrapped: string, masterKeyId = 'm1'): WrappedKey {
  return { wrapped, masterKeyId }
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
    it('returns null for an unknown key ID', async () => {
      const store = await makeKeyStore()
      expect(await store.get('user:unknown')).toBeNull()
    })

    it('stores a key and returns it', async () => {
      const store = await makeKeyStore()
      const stored = await store.putIfAbsent('user:1', wrappedKey('a', 'm3'))

      expect(stored).toEqual(wrappedKey('a', 'm3'))
      expect(await store.get('user:1')).toEqual(wrappedKey('a', 'm3'))
    })

    it('keeps key IDs apart', async () => {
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
    it('lets the first master key registration win', async () => {
      const store = await makeKeyStore()
      const first = new Date('2026-01-01T00:00:00.000Z')
      const later = new Date('2026-01-02T00:00:00.000Z')

      expect(await store.registerMasterKey('m1', first)).toEqual(first)
      expect(await store.registerMasterKey('m1', later)).toEqual(first)
      expect(await store.registerMasterKey('m2', later)).toEqual(later)
    })

    it('lists the master key IDs in use', async () => {
      const store = await makeKeyStore()
      expect(await store.masterKeyIdsInUse()).toEqual([])

      await store.putIfAbsent('user:1', wrappedKey('a', 'm1'))
      await store.putIfAbsent('user:2', wrappedKey('b', 'm1'))
      await store.putIfAbsent('user:3', wrappedKey('c', 'm2'))

      expect((await store.masterKeyIdsInUse()).sort()).toEqual(['m1', 'm2'])
    })

    it('rewraps keys of the given master keys in batches', async () => {
      const store = await makeKeyStore()
      for (let i = 0; i < 5; i++) {
        await store.putIfAbsent(`user:${i}`, wrappedKey(`k${i}`, 'm1'))
      }
      await store.putIfAbsent('user:other', wrappedKey('o', 'm9'))
      await store.putIfAbsent('user:done', wrappedKey('d', 'm2'))

      const seen: [string, WrappedKey][] = []
      const rewrap = (keyId: string, key: WrappedKey) => {
        seen.push([keyId, key])
        return wrappedKey(`${key.wrapped}'`, 'm2')
      }
      const counts = []
      while (true) {
        const count = await store.rewrap(['m1'], 2, rewrap)
        counts.push(count)
        if (count === 0) {
          break
        }
      }

      expect(counts).toEqual([2, 2, 1, 0])
      expect(seen.map(([keyId]) => keyId).sort()).toEqual(
        Array.from({ length: 5 }, (_, i) => `user:${i}`),
      )
      expect(seen[0]![1].masterKeyId).toBe('m1')
      for (let i = 0; i < 5; i++) {
        expect(await store.get(`user:${i}`)).toEqual(wrappedKey(`k${i}'`, 'm2'))
      }
      expect(await store.get('user:other')).toEqual(wrappedKey('o', 'm9'))
      expect(await store.get('user:done')).toEqual(wrappedKey('d', 'm2'))
    })

    it('leaves the store unchanged when a rewrap throws', async () => {
      const store = await makeKeyStore()
      await store.putIfAbsent('user:1', wrappedKey('a', 'm1'))

      await expect(
        store.rewrap(['m1'], 10, () => {
          throw new Error('cannot unwrap')
        }),
      ).rejects.toThrow('cannot unwrap')

      expect(await store.get('user:1')).toEqual(wrappedKey('a', 'm1'))
    })
  })
}
