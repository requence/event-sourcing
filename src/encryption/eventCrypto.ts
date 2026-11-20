import { DecryptionError } from '../errors.ts'
import type { BaseInputEvent, BaseOutputEvent } from '../utilityTypes.ts'
import { decryptValue, encryptValue, isEncryptedValue } from './crypto.ts'
import type { KeyManager } from './keyManager.ts'
import {
  ARRAY_ITEMS,
  type EncryptedField,
  type EncryptedFieldPath,
  formatPath,
} from './schema.ts'

/** Number of events whose keys are loaded together while streaming. */
const DECRYPT_CHUNK_SIZE = 100

export type GetEncryptedFields = (
  streamType: string,
  eventType: string,
  schemaVersion: number,
) => readonly EncryptedField[]

/**
 * Calls `visit` for every present (non-null) value at `path`. Missing
 * branches and values of an unexpected shape are skipped.
 */
function visitPath(
  value: unknown,
  path: EncryptedFieldPath,
  visit: (value: unknown) => void,
  index = 0,
) {
  if (value === undefined || value === null) {
    return
  }
  if (index === path.length) {
    visit(value)
    return
  }
  if (typeof value !== 'object') {
    return
  }
  const segment = path[index]!
  if (segment === ARRAY_ITEMS) {
    if (Array.isArray(value)) {
      for (const item of value) {
        visitPath(item, path, visit, index + 1)
      }
    }
    return
  }
  if (Object.hasOwn(value, segment)) {
    visitPath((value as any)[segment], path, visit, index + 1)
  }
}

/**
 * Returns `value` with every present (non-null) value at `path` replaced by
 * `map(value)`. Containers along the path are copied; `value` itself is never
 * mutated, so events owned by a driver stay untouched.
 */
function mapPath(
  value: unknown,
  path: EncryptedFieldPath,
  map: (value: unknown) => unknown,
  index = 0,
): unknown {
  if (value === undefined || value === null) {
    return value
  }
  if (index === path.length) {
    return map(value)
  }
  if (typeof value !== 'object') {
    return value
  }
  const segment = path[index]!
  if (segment === ARRAY_ITEMS) {
    return Array.isArray(value)
      ? value.map((item) => mapPath(item, path, map, index + 1))
      : value
  }
  if (!Object.hasOwn(value, segment)) {
    return value
  }
  return {
    ...value,
    [segment]: mapPath((value as any)[segment], path, map, index + 1),
  }
}

function hasValueAt(payload: unknown, path: EncryptedFieldPath) {
  let found = false
  visitPath(payload, path, () => {
    found = true
  })
  return found
}

/**
 * Replaces every encrypted field of `event` with an `EncryptedValue`. Key IDs
 * are resolved against the plaintext payload; a key is only created for a
 * field that actually holds a value.
 */
export async function encryptEventPayload(
  keyManager: KeyManager,
  fields: readonly EncryptedField[],
  stream: { streamId: string; streamType: string },
  event: BaseInputEvent,
): Promise<unknown> {
  const plainPayload = event.payload as Record<string, any>
  let payload: unknown = plainPayload
  for (const field of fields) {
    if (!hasValueAt(plainPayload, field.path)) {
      continue
    }
    const keyId = field.keyId({ ...stream, payload: plainPayload })
    if (typeof keyId !== 'string' || keyId === '') {
      throw new Error(
        `keyId resolver of encrypted field "${formatPath(field.path)}" in event ${event.type} must return a non-empty string, got ${JSON.stringify(keyId)}`,
      )
    }
    const key = await keyManager.getOrCreateKey(keyId)
    payload = mapPath(payload, field.path, (value) =>
      encryptValue(key, keyId, value),
    )
  }
  return payload
}

export type EventDecryptor = {
  /** Decrypts a batch of events, loading all their keys together. */
  decryptEvents(events: BaseOutputEvent[]): Promise<BaseOutputEvent[]>
  /** Decrypts a stream of events chunk by chunk, preserving order. */
  decryptStream(
    events: AsyncIterable<BaseOutputEvent>,
  ): AsyncGenerator<BaseOutputEvent>
}

export function createEventDecryptor(
  keyManager: KeyManager,
  getEncryptedFields: GetEncryptedFields,
): EventDecryptor {
  const fieldsOf = (event: BaseOutputEvent) =>
    getEncryptedFields(event.streamType, event.type, event.schemaVersion)

  async function decryptEvents(events: BaseOutputEvent[]) {
    const keyIds = new Set<string>()
    for (const event of events) {
      for (const field of fieldsOf(event)) {
        visitPath(event.payload, field.path, (value) => {
          if (isEncryptedValue(value)) {
            keyIds.add(value.keyId)
          }
        })
      }
    }

    if (keyIds.size === 0) {
      return events
    }

    const keys = new Map(
      await Promise.all(
        Array.from(
          keyIds,
          async (keyId) => [keyId, await keyManager.getKey(keyId)] as const,
        ),
      ),
    )

    return events.map((event) => {
      const fields = fieldsOf(event)
      if (fields.length === 0) {
        return event
      }
      let payload = event.payload
      for (const field of fields) {
        payload = mapPath(payload, field.path, (value) => {
          // values written before the field was encrypted pass through
          if (!isEncryptedValue(value)) {
            return value
          }
          const key = keys.get(value.keyId)
          if (!key) {
            // the key was destroyed: the value is gone for good
            return null
          }
          try {
            return decryptValue(key, value)
          } catch (error) {
            throw new DecryptionError(
              value.keyId,
              formatPath(field.path),
              event,
              { cause: error },
            )
          }
        })
      }
      return payload === event.payload ? event : { ...event, payload }
    })
  }

  return {
    decryptEvents,
    async *decryptStream(events) {
      let chunk: BaseOutputEvent[] = []
      for await (const event of events) {
        chunk.push(event)
        if (chunk.length >= DECRYPT_CHUNK_SIZE) {
          yield* await decryptEvents(chunk)
          chunk = []
        }
      }
      if (chunk.length > 0) {
        yield* await decryptEvents(chunk)
      }
    },
  }
}
