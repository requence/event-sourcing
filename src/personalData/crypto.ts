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
  subject: string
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
 * do not match (wrong key, wrong subject, tampered ciphertext).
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

const ENCRYPTED_VALUE_KEYS = ['$enc', 'data', 'iv', 'subject']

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
    typeof candidate.subject === 'string' &&
    typeof candidate.iv === 'string' &&
    typeof candidate.data === 'string'
  )
}

/**
 * Serializes `value` with the shared superjson instance (so types registered
 * via `extendTypes` round-trip) and encrypts it with the subject as AAD.
 */
export function encryptValue(
  key: Buffer,
  subject: string,
  value: unknown,
): EncryptedValue {
  const plaintext = Buffer.from(superjson.stringify(value), 'utf8')
  return { $enc: 1, subject, ...seal(key, plaintext, subject) }
}

/** Reverses `encryptValue`. */
export function decryptValue(key: Buffer, encrypted: EncryptedValue): unknown {
  const plaintext = open(key, encrypted.iv, encrypted.data, encrypted.subject)
  return superjson.parse(plaintext.toString('utf8'))
}

export function generateDataKey(): Buffer {
  return randomBytes(KEY_LENGTH)
}

function keyAad(subject: string) {
  return `key:${subject}`
}

/** Wraps a data key with the master key. Returns `"<iv>.<data>"`. */
export function wrapKey(
  masterKey: Buffer,
  dataKey: Buffer,
  subject: string,
): string {
  assertKey(dataKey, 'data key')
  const { iv, data } = seal(masterKey, dataKey, keyAad(subject))
  return `${iv}.${data}`
}

export function unwrapKey(
  masterKey: Buffer,
  wrapped: string,
  subject: string,
): Buffer {
  const parts = wrapped.split('.')
  if (parts.length !== 2) {
    throw new Error('invalid wrapped key format')
  }
  const dataKey = open(masterKey, parts[0]!, parts[1]!, keyAad(subject))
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
        'personal data master key is missing; it is required when NODE_ENV is "production"',
      )
    }
    if (!warnedAboutInsecureKey) {
      warnedAboutInsecureKey = true
      console.warn(
        'personal data master key is missing; using an insecure development key. Never use this in production.',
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
