import { afterEach, describe, expect, it, spyOn } from 'bun:test'

import {
  decryptValue,
  encryptValue,
  generateDataKey,
  isEncryptedValue,
  loadMasterKey,
  loadMasterKeys,
  masterKeyId,
  open,
  seal,
  unwrapKey,
  wrapKey,
} from './crypto.ts'
import { extendTypes } from '../superjson.ts'

function flipFirstByte(base64: string) {
  const buffer = Buffer.from(base64, 'base64')
  buffer[0] = buffer[0]! ^ 0xff
  return buffer.toString('base64')
}

describe('seal / open', () => {
  const key = generateDataKey()
  const plaintext = Buffer.from('Jane Doe', 'utf8')

  it('round trips', () => {
    const { iv, data } = seal(key, plaintext, 'user:1')
    expect(open(key, iv, data, 'user:1').toString('utf8')).toBe('Jane Doe')
  })

  it('appends a 16-byte auth tag and uses a 12-byte iv', () => {
    const { iv, data } = seal(key, plaintext, 'user:1')
    expect(Buffer.from(iv, 'base64').length).toBe(12)
    expect(Buffer.from(data, 'base64').length).toBe(plaintext.length + 16)
  })

  it('fails with the wrong key', () => {
    const { iv, data } = seal(key, plaintext, 'user:1')
    expect(() => open(generateDataKey(), iv, data, 'user:1')).toThrow()
  })

  it('fails with the wrong aad', () => {
    const { iv, data } = seal(key, plaintext, 'user:1')
    expect(() => open(key, iv, data, 'user:2')).toThrow()
  })

  it('fails when data is tampered with', () => {
    const { iv, data } = seal(key, plaintext, 'user:1')
    expect(() => open(key, iv, flipFirstByte(data), 'user:1')).toThrow()
  })

  it('fails when the iv is tampered with', () => {
    const { iv, data } = seal(key, plaintext, 'user:1')
    expect(() => open(key, flipFirstByte(iv), data, 'user:1')).toThrow()
  })

  it('fails when data is truncated', () => {
    const { iv } = seal(key, plaintext, 'user:1')
    expect(() =>
      open(key, iv, Buffer.alloc(4).toString('base64'), 'user:1'),
    ).toThrow()
  })

  it('produces a different iv and data for the same plaintext', () => {
    const a = seal(key, plaintext, 'user:1')
    const b = seal(key, plaintext, 'user:1')
    expect(a.iv).not.toBe(b.iv)
    expect(a.data).not.toBe(b.data)
  })

  it('rejects keys that are not 32 bytes', () => {
    expect(() => seal(Buffer.alloc(16), plaintext, 'user:1')).toThrow()
  })
})

describe('encryptValue / decryptValue', () => {
  const key = generateDataKey()

  it.each([
    ['string', 'Jane Doe'],
    ['number', 42],
    ['boolean', false],
    ['null', null],
    ['date', new Date('2024-01-02T03:04:05.000Z')],
    ['object', { street: 'Main St', zip: 12345, since: new Date(0) }],
    ['array', ['a', 1, new Date(1)]],
  ])('round trips a %s', (_, value) => {
    const encrypted = encryptValue(key, 'user:1', value)
    expect(isEncryptedValue(encrypted)).toBe(true)
    expect(encrypted.keyId).toBe('user:1')
    expect(decryptValue(key, encrypted)).toEqual(value)
  })

  it('keeps types registered via extendTypes', () => {
    class Money {
      constructor(
        public amount: number,
        public currency: string,
      ) {}
    }
    extendTypes((superjson) => {
      superjson.registerClass(Money, { identifier: 'crypto.spec.Money' })
    })
    const decrypted = decryptValue(
      key,
      encryptValue(key, 'user:1', new Money(5, 'EUR')),
    )
    expect(decrypted).toBeInstanceOf(Money)
    expect(decrypted).toEqual(new Money(5, 'EUR'))
  })

  it('fails when the ciphertext is copied to another key ID', () => {
    const encrypted = encryptValue(key, 'user:1', 'Jane Doe')
    expect(() => decryptValue(key, { ...encrypted, keyId: 'user:2' })).toThrow()
  })
})

describe('isEncryptedValue', () => {
  const valid = { $enc: 1, keyId: 'user:1', iv: 'aXY=', data: 'ZGF0YQ==' }

  it('matches a well-formed value', () => {
    expect(isEncryptedValue(valid)).toBe(true)
  })

  it.each([
    ['null', null],
    ['undefined', undefined],
    ['a string', 'Jane Doe'],
    ['an array', [valid]],
    ['an empty object', {}],
    ['$enc other than 1', { ...valid, $enc: 2 }],
    ['$enc as string', { ...valid, $enc: '1' }],
    ['$enc missing', { keyId: 'user:1', iv: 'aXY=', data: 'ZGF0YQ==' }],
    ['keyId missing', { $enc: 1, iv: 'aXY=', data: 'ZGF0YQ==' }],
    ['iv missing', { $enc: 1, keyId: 'user:1', data: 'ZGF0YQ==' }],
    ['data missing', { $enc: 1, keyId: 'user:1', iv: 'aXY=' }],
    ['a non-string field', { ...valid, data: 123 }],
    ['an extra field', { ...valid, name: 'Jane' }],
  ])('rejects %s', (_, value) => {
    expect(isEncryptedValue(value)).toBe(false)
  })
})

describe('wrapKey / unwrapKey', () => {
  const masterKey = generateDataKey()
  const dataKey = generateDataKey()

  it('generates 32-byte random data keys', () => {
    expect(dataKey.length).toBe(32)
    expect(generateDataKey().equals(dataKey)).toBe(false)
  })

  it('round trips in "iv.data" format', () => {
    const wrapped = wrapKey(masterKey, dataKey, 'user:1')
    expect(wrapped.split('.')).toHaveLength(2)
    expect(unwrapKey(masterKey, wrapped, 'user:1').equals(dataKey)).toBe(true)
  })

  it('fails with the wrong master key', () => {
    const wrapped = wrapKey(masterKey, dataKey, 'user:1')
    expect(() => unwrapKey(generateDataKey(), wrapped, 'user:1')).toThrow()
  })

  it('fails for another key ID', () => {
    const wrapped = wrapKey(masterKey, dataKey, 'user:1')
    expect(() => unwrapKey(masterKey, wrapped, 'user:2')).toThrow()
  })

  it('uses a different aad than values of the same key ID', () => {
    const wrapped = wrapKey(masterKey, dataKey, 'user:1')
    const [iv, data] = wrapped.split('.')
    expect(() => open(masterKey, iv!, data!, 'user:1')).toThrow()
    expect(open(masterKey, iv!, data!, 'key:user:1').equals(dataKey)).toBe(true)
  })

  it('fails when the wrapped key is tampered with', () => {
    const [iv, data] = wrapKey(masterKey, dataKey, 'user:1').split('.')
    expect(() =>
      unwrapKey(masterKey, `${iv}.${flipFirstByte(data!)}`, 'user:1'),
    ).toThrow()
  })

  it('rejects malformed wrapped keys', () => {
    expect(() => unwrapKey(masterKey, 'not-a-wrapped-key', 'user:1')).toThrow()
  })
})

describe('loadMasterKey', () => {
  const originalNodeEnv = process.env.NODE_ENV

  afterEach(() => {
    process.env.NODE_ENV = originalNodeEnv
  })

  it('accepts a 32-byte buffer', () => {
    const key = generateDataKey()
    expect(loadMasterKey(key).equals(key)).toBe(true)
  })

  it('accepts a base64 string encoding 32 bytes', () => {
    const key = generateDataKey()
    expect(loadMasterKey(key.toString('base64')).equals(key)).toBe(true)
  })

  it.each([
    ['a short buffer', Buffer.alloc(16)],
    ['a long buffer', Buffer.alloc(33)],
    ['a short base64 string', Buffer.alloc(31).toString('base64')],
    ['a non-base64 string', 'definitely not a key'],
  ])('throws for %s', (_, secret) => {
    expect(() => loadMasterKey(secret)).toThrow(/32 bytes/)
  })

  it('throws when missing in production', () => {
    process.env.NODE_ENV = 'production'
    expect(() => loadMasterKey(undefined)).toThrow(/production/)
    expect(() => loadMasterKey('')).toThrow(/production/)
  })

  it('falls back to a deterministic key outside production and warns once', () => {
    process.env.NODE_ENV = 'test'
    const warn = spyOn(console, 'warn').mockImplementation(() => {})
    try {
      const a = loadMasterKey(undefined)
      const b = loadMasterKey(undefined)
      expect(a.length).toBe(32)
      expect(a.equals(b)).toBe(true)
      expect(warn).toHaveBeenCalledTimes(1)
    } finally {
      warn.mockRestore()
    }
  })
})

describe('loadMasterKeys', () => {
  it('parses a comma-separated list, oldest first', () => {
    const a = generateDataKey()
    const b = generateDataKey()
    const keys = loadMasterKeys(
      ` ${a.toString('base64')} ,${b.toString('base64')}, `,
    )

    expect(keys.map((key) => key.toString('hex'))).toEqual([
      a.toString('hex'),
      b.toString('hex'),
    ])
  })

  it('accepts a single key and arrays', () => {
    const a = generateDataKey()
    const b = generateDataKey()

    expect(loadMasterKeys(a)).toEqual([a])
    expect(loadMasterKeys([a, b.toString('base64')])).toEqual([a, b])
  })

  it('rejects the same key twice', () => {
    const a = generateDataKey().toString('base64')
    expect(() => loadMasterKeys(`${a},${a}`)).toThrow(/same key twice/)
  })

  it('rejects an invalid key in the list', () => {
    const a = generateDataKey().toString('base64')
    expect(() => loadMasterKeys(`${a},nope`)).toThrow(/32 bytes/)
  })
})

describe('masterKeyId', () => {
  it('is stable, distinct per key and does not contain the key', () => {
    const a = generateDataKey()
    const b = generateDataKey()

    expect(masterKeyId(a)).toBe(masterKeyId(Buffer.from(a)))
    expect(masterKeyId(a)).not.toBe(masterKeyId(b))
    expect(masterKeyId(a)).toMatch(/^[0-9a-f]{16}$/)
    expect(a.toString('hex')).not.toContain(masterKeyId(a))
  })
})
