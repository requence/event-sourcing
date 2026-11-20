import type { Redis } from 'ioredis'

import type { KeyInvalidationBus } from '../encryption/keyStore.ts'

export const DEFAULT_KEY_INVALIDATION_CHANNEL = 'event-sourcing:keys:destroyed'

export type RedisKeyInvalidationBus = KeyInvalidationBus & {
  /** Closes the subscriber connection. The passed client stays open. */
  close(): Promise<void>
}

/**
 * Tells every instance about destroyed keys over Redis pub/sub. The message
 * is the key ID. Subscribing uses a duplicate of `client`, because a
 * subscribed connection cannot run other commands.
 *
 * Pub/sub is fire-and-forget: an instance that is disconnected while a key is
 * destroyed misses the message. Its cached key still expires after the key
 * cache TTL (`encryption.keyCacheTtl`).
 */
export function redisKeyInvalidation(
  client: Redis,
  { channel = DEFAULT_KEY_INVALIDATION_CHANNEL }: { channel?: string } = {},
): RedisKeyInvalidationBus {
  const handlers = new Set<(keyId: string) => void>()
  let subscriber: Redis | undefined
  let subscribing: Promise<void> | undefined

  function onMessage(messageChannel: string, keyId: string) {
    if (messageChannel !== channel) {
      return
    }
    for (const handler of handlers) {
      handler(keyId)
    }
  }

  async function connect() {
    const connection = client.duplicate()
    subscriber = connection
    connection.on('message', onMessage)
    try {
      await connection.subscribe(channel)
    } catch (error) {
      subscriber = undefined
      connection.disconnect()
      throw error
    }
  }

  return {
    async publish(keyId) {
      await client.publish(channel, keyId)
    },
    subscribe(handler) {
      handlers.add(handler)
      // one connection for all handlers; a failed subscribe is retried
      subscribing ??= connect().catch((error) => {
        subscribing = undefined
        throw error
      })
      return subscribing
    },
    async close() {
      handlers.clear()
      subscribing = undefined
      const connection = subscriber
      subscriber = undefined
      if (connection) {
        await connection.quit().catch(() => connection.disconnect())
      }
    },
  }
}
