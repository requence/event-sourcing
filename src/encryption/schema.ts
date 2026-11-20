import { z } from 'zod/v4'

import type { EncryptedValue } from './crypto.ts'

/**
 * Context handed to an encrypted field's `keyId` resolver. `payload` is the
 * validated plaintext payload of the event the field belongs to.
 */
export type KeyIdContext<Payload = Record<string, any>> = {
  streamId: string
  streamType: string
  payload: Payload
}

export type EncryptedFieldOptions = {
  /** Resolves the key ID whose data key encrypts this field. */
  keyId(context: KeyIdContext): string
}

declare const encryptedMarker: unique symbol

/**
 * Type-level marker for the output of an encrypted schema. It never exists at
 * runtime: consumers see {@link Decrypted} (`T | null`), commands see
 * {@link Plain} (`T`) and aggregate event handlers see {@link Sealed}
 * (`EncryptedValue`).
 */
export type Encrypted<T> = { readonly [encryptedMarker]: T }

/**
 * The schema returned by {@link encrypted}: the same schema, with its output
 * type tagged so the event types can map the field to `T | null`. The input
 * type is unchanged.
 */
export type EncryptedSchema<S extends z.ZodType> = S & {
  _zod: { output: Encrypted<z.output<S>> }
}

const encryptionRegistry = z.registry<EncryptedFieldOptions>()

/**
 * Marks a field schema as encrypted. The returned schema validates exactly
 * like `schema`; only zod metadata is attached. `schema` itself is not
 * modified, so a shared schema instance stays unencrypted elsewhere.
 *
 * Supported inside objects, arrays, optional, nullable and similar
 * wrappers. Unsupported positions (unions, records, …) are rejected when the
 * events are registered.
 */
export function encrypted<S extends z.ZodType>(
  schema: S,
  options: EncryptedFieldOptions,
): EncryptedSchema<S> {
  if (typeof options?.keyId !== 'function') {
    throw new TypeError('encrypted() requires a keyId resolver function')
  }
  const marked = schema.clone()
  encryptionRegistry.add(marked, options)
  return marked as EncryptedSchema<S>
}

function getEncryptedOptions(schema: z.ZodType) {
  // registry.get also resolves metadata inherited by clones such as
  // `.min()`, `.refine()` or `.describe()`
  return encryptionRegistry.get(schema)
}

/** Marks "every element of an array" in an {@link EncryptedFieldPath}. */
export const ARRAY_ITEMS: unique symbol = Symbol('array-items')

export type EncryptedFieldPath = (string | typeof ARRAY_ITEMS)[]

export type EncryptedField = {
  path: EncryptedFieldPath
  keyId: EncryptedFieldOptions['keyId']
}

/** Formats a path as e.g. `items[].email`. */
export function formatPath(path: EncryptedFieldPath) {
  let result = ''
  for (const segment of path) {
    if (segment === ARRAY_ITEMS) {
      result += '[]'
    } else {
      result += result ? `.${segment}` : segment
    }
  }
  return result || '<root>'
}

// wrappers whose value sits at the same path as their inner schema
const passThroughTypes = new Set([
  'optional',
  'nullable',
  'nonoptional',
  'readonly',
  'default',
  'prefault',
  'catch',
  'success',
])

type Def = Record<string, any> & { type: string }

function defOf(schema: z.ZodType): Def {
  return schema._zod.def as Def
}

/** Child schemas of any zod type, used to search unsupported positions. */
function childSchemas(schema: z.ZodType): z.ZodType[] {
  const def = defOf(schema)
  const candidates: unknown[] = []
  switch (def.type) {
    case 'object':
      candidates.push(...Object.values(def.shape), def.catchall)
      break
    case 'lazy':
      candidates.push(def.getter())
      break
    case 'union':
      candidates.push(...def.options)
      break
    case 'intersection':
      candidates.push(def.left, def.right)
      break
    case 'tuple':
      candidates.push(...def.items, def.rest)
      break
    case 'record':
    case 'map':
      candidates.push(def.keyType, def.valueType)
      break
    case 'pipe':
      candidates.push(def.in, def.out)
      break
    case 'array':
      candidates.push(def.element)
      break
    case 'set':
      candidates.push(def.valueType)
      break
    case 'promise':
      candidates.push(def.innerType)
      break
    default:
      if (def.innerType) {
        candidates.push(def.innerType)
      }
  }
  return candidates.filter(
    (candidate): candidate is z.ZodType =>
      typeof candidate === 'object' &&
      candidate !== null &&
      '_zod' in candidate,
  )
}

function containsEncrypted(
  schema: z.ZodType,
  visited = new Set<z.ZodType>(),
): boolean {
  if (visited.has(schema)) {
    return false
  }
  visited.add(schema)
  if (getEncryptedOptions(schema)) {
    return true
  }
  return childSchemas(schema).some((child) => containsEncrypted(child, visited))
}

export class UnsupportedEncryptedFieldError extends Error {}

/**
 * Returns the paths of all encrypted fields in `schema`. Throws
 * {@link UnsupportedEncryptedFieldError} if an encrypted field sits in a
 * position the encryption cannot address reliably, instead of silently
 * leaving it unencrypted.
 */
export function findEncryptedFields(
  schema: z.ZodType,
  label = 'schema',
): EncryptedField[] {
  const fields: EncryptedField[] = []

  const unsupported = (path: EncryptedFieldPath, reason: string) =>
    new UnsupportedEncryptedFieldError(
      `${label}: encrypted field at "${formatPath(path)}" ${reason}. encrypted() is only supported inside objects, arrays, optional, nullable, default and readonly wrappers.`,
    )

  const walk = (current: z.ZodType, path: EncryptedFieldPath) => {
    const options = getEncryptedOptions(current)
    if (options) {
      if (childSchemas(current).some((child) => containsEncrypted(child))) {
        throw unsupported(path, 'contains another encrypted field')
      }
      fields.push({ path, keyId: options.keyId })
      return
    }

    const def = defOf(current)
    if (passThroughTypes.has(def.type)) {
      walk(def.innerType, path)
      return
    }

    switch (def.type) {
      case 'object':
        for (const [key, child] of Object.entries(
          def.shape as Record<string, z.ZodType>,
        )) {
          walk(child, [...path, key])
        }
        if (def.catchall && containsEncrypted(def.catchall)) {
          throw unsupported(path, 'is inside an object catchall')
        }
        return
      case 'array':
        walk(def.element, [...path, ARRAY_ITEMS])
        return
      case 'pipe':
        // the stored payload is the pipe's output; an encrypted field on the
        // input side would be lost in a transform
        if (containsEncrypted(def.in)) {
          throw unsupported(path, 'is inside a pipe/transform input')
        }
        walk(def.out, path)
        return
      default:
        if (childSchemas(current).some((child) => containsEncrypted(child))) {
          throw unsupported(path, `is inside a ${def.type}`)
        }
    }
  }

  walk(schema, [])
  return fields
}

type IsAny<T> = 0 extends 1 & T ? true : false

type Builtin =
  | string
  | number
  | boolean
  | bigint
  | symbol
  | null
  | undefined
  | Date
  | RegExp
  | Error
  | Function
  | Promise<any>
  | Map<any, any>
  | Set<any>
  | WeakMap<any, any>
  | WeakSet<any>
  | ArrayBuffer
  | ArrayBufferView

type MapEncrypted<T, Null> =
  IsAny<T> extends true
    ? T
    : T extends Encrypted<infer U>
      ? MapEncrypted<U, Null> | Null
      : T extends Builtin
        ? T
        : T extends object
          ? { [K in keyof T]: MapEncrypted<T[K], Null> }
          : T

/**
 * Payload type as seen by consumers of loaded events (projections, process
 * managers, listeners): encrypted fields become `T | null`, `null` once their
 * key was destroyed.
 */
export type Decrypted<T> = MapEncrypted<T, null>

/** Payload type with encrypted fields as their plain type `T`. */
export type Plain<T> = MapEncrypted<T, never>

// null and undefined are never encrypted, they stay as they are
type SealedValue<U> =
  | EncryptedValue
  | (null extends U ? null : never)
  | (undefined extends U ? undefined : never)

type MapSealed<T> =
  IsAny<T> extends true
    ? T
    : T extends Encrypted<infer U>
      ? SealedValue<U>
      : T extends Builtin
        ? T
        : T extends object
          ? { [K in keyof T]: MapSealed<T[K]> }
          : T

/**
 * Payload type as seen by aggregate event handlers: encrypted fields stay an
 * opaque {@link EncryptedValue}, so aggregate state never holds plaintext and
 * cannot base decisions on it.
 */
export type Sealed<T> = MapSealed<T>
