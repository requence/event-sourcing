import {
  createCipheriv,
  createDecipheriv,
  createHash,
  randomBytes,
} from 'node:crypto'
import { superjson } from '../superjson.ts'

const ALGORITHM = 'aes-256-gcm'
const KEY_LENGTH = 32
const IV_LENGTH = 12
const TAG_LENGTH = 16

export type EncryptedValue = {
  $enc: 1
  keyId: string
  iv: string
  data: string
}

function assertKey(key: Buffer, name: string) {
  if (key.length !== KEY_LENGTH) {
    throw new Error(
      `${name} must be exactly ${KEY_LENGTH} bytes, got ${key.length}`,
    )
  }
}

/**
 * Encrypts `plaintext` with AES-256-GCM under a fresh random IV.
 * `data` is the base64 ciphertext with the 16-byte auth tag appended.
 */
export function seal(
  key: Buffer,
  plaintext: Buffer,
  aad: string,
): { iv: string; data: string } {
  assertKey(key, 'key')
  const iv = randomBytes(IV_LENGTH)
  const cipher = createCipheriv(ALGORITHM, key, iv, {
    authTagLength: TAG_LENGTH,
  })
  cipher.setAAD(Buffer.from(aad, 'utf8'))
  const ciphertext = Buffer.concat([cipher.update(plaintext), cipher.final()])
  const tag = cipher.getAuthTag()
  return {
    iv: iv.toString('base64'),
    data: Buffer.concat([ciphertext, tag]).toString('base64'),
  }
}

/**
 * Decrypts a value produced by `seal`. Throws if the key, IV, AAD or data
 * do not match (wrong key, wrong key ID, tampered ciphertext).
 */
export function open(
  key: Buffer,
  iv: string,
  data: string,
  aad: string,
): Buffer {
  assertKey(key, 'key')
  const ivBuffer = Buffer.from(iv, 'base64')
  const dataBuffer = Buffer.from(data, 'base64')
  if (ivBuffer.length !== IV_LENGTH) {
    throw new Error(
      `invalid iv: expected ${IV_LENGTH} bytes, got ${ivBuffer.length}`,
    )
  }
  if (dataBuffer.length < TAG_LENGTH) {
    throw new Error('invalid data: too short to contain an auth tag')
  }
  const ciphertext = dataBuffer.subarray(0, dataBuffer.length - TAG_LENGTH)
  const tag = dataBuffer.subarray(dataBuffer.length - TAG_LENGTH)
  const decipher = createDecipheriv(ALGORITHM, key, ivBuffer, {
    authTagLength: TAG_LENGTH,
  })
  decipher.setAAD(Buffer.from(aad, 'utf8'))
  decipher.setAuthTag(tag)
  return Buffer.concat([decipher.update(ciphertext), decipher.final()])
}

const ENCRYPTED_VALUE_KEYS = ['$enc', 'data', 'iv', 'keyId']

export function isEncryptedValue(value: unknown): value is EncryptedValue {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return false
  }
  const keys = Object.keys(value).sort()
  if (
    keys.length !== ENCRYPTED_VALUE_KEYS.length ||
    keys.some((k, i) => k !== ENCRYPTED_VALUE_KEYS[i])
  ) {
    return false
  }
  const candidate = value as Record<string, unknown>
  return (
    candidate.$enc === 1 &&
    typeof candidate.keyId === 'string' &&
    typeof candidate.iv === 'string' &&
    typeof candidate.data === 'string'
  )
}

/**
 * Serializes `value` with the shared superjson instance (so types registered
 * via `extendTypes` round-trip) and encrypts it with the key ID as AAD.
 */
export function encryptValue(
  key: Buffer,
  keyId: string,
  value: unknown,
): EncryptedValue {
  const plaintext = Buffer.from(superjson.stringify(value), 'utf8')
  return { $enc: 1, keyId, ...seal(key, plaintext, keyId) }
}

/** Reverses `encryptValue`. */
export function decryptValue(key: Buffer, encrypted: EncryptedValue): unknown {
  const plaintext = open(key, encrypted.iv, encrypted.data, encrypted.keyId)
  return superjson.parse(plaintext.toString('utf8'))
}

export function generateDataKey(): Buffer {
  return randomBytes(KEY_LENGTH)
}

function keyAad(keyId: string) {
  return `key:${keyId}`
}

/** Wraps a data key with the master key. Returns `"<iv>.<data>"`. */
export function wrapKey(
  masterKey: Buffer,
  dataKey: Buffer,
  keyId: string,
): string {
  assertKey(dataKey, 'data key')
  const { iv, data } = seal(masterKey, dataKey, keyAad(keyId))
  return `${iv}.${data}`
}

export function unwrapKey(
  masterKey: Buffer,
  wrapped: string,
  keyId: string,
): Buffer {
  const parts = wrapped.split('.')
  if (parts.length !== 2) {
    throw new Error('invalid wrapped key format')
  }
  const dataKey = open(masterKey, parts[0]!, parts[1]!, keyAad(keyId))
  assertKey(dataKey, 'data key')
  return dataKey
}

const INSECURE_DEV_KEY = createHash('sha256')
  .update('@requence/event-sourcing insecure development master key')
  .digest()

let warnedAboutInsecureKey = false

/**
 * Loads the master key. A string is treated as base64.
 *
 * - throws if the key is not exactly 32 bytes;
 * - throws if missing and `NODE_ENV === 'production'`;
 * - otherwise falls back to a deterministic, insecure key and warns once.
 */
export function loadMasterKey(secret: string | Buffer | undefined): Buffer {
  if (secret === undefined || secret === '') {
    if (process.env.NODE_ENV === 'production') {
      throw new Error(
        'encryption master key is missing; it is required when NODE_ENV is "production"',
      )
    }
    if (!warnedAboutInsecureKey) {
      warnedAboutInsecureKey = true
      console.warn(
        'encryption master key is missing; using an insecure development key. Never use this in production.',
      )
    }
    return Buffer.from(INSECURE_DEV_KEY)
  }
  const key =
    typeof secret === 'string'
      ? Buffer.from(secret, 'base64')
      : Buffer.from(secret)
  assertKey(key, 'master key')
  return key
}

/**
 * Loads a list of master keys, oldest first. A string is a comma-separated
 * list of base64 keys (base64 contains no commas). Missing keys behave like
 * `loadMasterKey(undefined)`.
 */
export function loadMasterKeys(
  secret: string | Buffer | (string | Buffer)[] | undefined,
): Buffer[] {
  const secrets =
    typeof secret === 'string'
      ? secret
          .split(',')
          .map((part) => part.trim())
          .filter(Boolean)
      : secret === undefined
        ? []
        : Array.isArray(secret)
          ? secret
          : [secret]
  if (secrets.length === 0) {
    return [loadMasterKey(undefined)]
  }
  const keys = secrets.map((s) => loadMasterKey(s))
  const ids = new Set(keys.map(masterKeyId))
  if (ids.size !== keys.length) {
    throw new Error('master keys must not contain the same key twice')
  }
  return keys
}

/**
 * Identifies a master key without revealing it: a truncated SHA-256 of the
 * key. Stored with every key it wraps, so the order of the master key list
 * does not matter.
 */
export function masterKeyId(masterKey: Buffer): string {
  return createHash('sha256')
    .update('@requence/event-sourcing master key id:')
    .update(masterKey)
    .digest('hex')
    .slice(0, 16)
}
