import { describe, expect, expectTypeOf, it } from 'bun:test'
import { z } from 'zod/v4'

import { createAggregateRoot } from '../createAggregateRoot.ts'
import type { EncryptedValue } from './crypto.ts'
import type { InternalAggregateRootApi } from '../createAggregateRoot.ts'
import { encrypted as rootEncrypted } from '../index.ts'
import { setupEventStore } from '../tests/setup.ts'
import {
  ARRAY_ITEMS,
  UnsupportedEncryptedFieldError,
  encrypted,
  findEncryptedFields,
  formatPath,
} from './schema.ts'

const userKey = {
  keyId: ({ streamId }: { streamId: string }) => `user:${streamId}`,
}

function paths(schema: z.ZodType) {
  return findEncryptedFields(schema).map((field) => formatPath(field.path))
}

describe('encrypted()', () => {
  it('is exported from the package root', () => {
    expect(rootEncrypted).toBe(encrypted)
  })

  it('validates exactly like the wrapped schema', () => {
    const schema = encrypted(z.email(), userKey)
    expect(schema.parse('a@b.de') as string).toBe('a@b.de')
    expect(schema.safeParse('nope').success).toBe(false)
  })

  it('does not mark the original schema instance', () => {
    const name = z.string()
    const schema = z.object({ a: encrypted(name, userKey), b: name })
    expect(paths(schema)).toEqual(['a'])
  })

  it('keeps the marker through refinements and descriptions', () => {
    const schema = z.object({
      a: encrypted(z.string(), userKey).min(1).describe('name'),
    })
    expect(paths(schema)).toEqual(['a'])
  })

  it('requires a keyId resolver', () => {
    expect(() => encrypted(z.string(), {} as any)).toThrow(TypeError)
  })
})

describe('findEncryptedFields', () => {
  it('returns nothing for schemas without encrypted fields', () => {
    expect(paths(z.object({ a: z.string() }))).toEqual([])
    expect(paths(z.null())).toEqual([])
    expect(paths(z.union([z.string(), z.number()]))).toEqual([])
  })

  it('finds flat fields and passes the keyId resolver through', () => {
    const keyId = () => 'k'
    const fields = findEncryptedFields(
      z.object({
        name: encrypted(z.string(), { keyId }),
        age: z.int(),
      }),
    )
    expect(fields).toEqual([{ path: ['name'], keyId }])
  })

  it('finds nested fields', () => {
    const schema = z.object({
      profile: z.object({
        address: z.object({ street: encrypted(z.string(), userKey) }),
        nickname: encrypted(z.string(), userKey),
      }),
    })
    expect(paths(schema)).toEqual([
      'profile.address.street',
      'profile.nickname',
    ])
  })

  it('finds fields inside arrays', () => {
    const schema = z.object({
      items: z.array(z.object({ email: encrypted(z.email(), userKey) })),
      tags: z.array(encrypted(z.string(), userKey)),
    })
    const fields = findEncryptedFields(schema)
    expect(fields.map((field) => field.path)).toEqual([
      ['items', ARRAY_ITEMS, 'email'],
      ['tags', ARRAY_ITEMS],
    ])
    expect(fields.map((field) => formatPath(field.path))).toEqual([
      'items[].email',
      'tags[]',
    ])
  })

  it('looks through optional, nullable, default and readonly wrappers', () => {
    const schema = z.object({
      a: encrypted(z.string(), userKey).optional(),
      b: encrypted(z.string(), userKey).nullable(),
      c: encrypted(z.string().nullable(), userKey),
      d: z.object({ e: encrypted(z.string(), userKey) }).optional(),
      f: z.array(z.object({ g: encrypted(z.string(), userKey) })).nullish(),
      h: encrypted(z.string(), userKey).prefault('x'),
      i: z.object({ j: encrypted(z.string(), userKey) }).readonly(),
    })
    expect(paths(schema)).toEqual(['a', 'b', 'c', 'd.e', 'f[].g', 'h', 'i.j'])
  })

  it('allows encrypting a whole object', () => {
    const schema = z.object({
      address: encrypted(z.object({ street: z.string() }), userKey),
    })
    expect(paths(schema)).toEqual(['address'])
  })

  it('follows the output side of a pipe', () => {
    const schema = z.preprocess(
      (value) => value,
      z.object({ a: encrypted(z.string(), userKey) }),
    )
    expect(paths(schema)).toEqual(['a'])
  })

  it.each([
    [
      'union',
      z.object({
        a: z.union([encrypted(z.string(), userKey), z.number()]),
      }),
      /"a" is inside a union/,
    ],
    [
      'discriminated union',
      z.object({
        a: z.discriminatedUnion('kind', [
          z.object({ kind: z.literal('x'), v: encrypted(z.string(), userKey) }),
          z.object({ kind: z.literal('y') }),
        ]),
      }),
      /"a" is inside a union/,
    ],
    [
      'record',
      z.object({ a: z.record(z.string(), encrypted(z.string(), userKey)) }),
      /"a" is inside a record/,
    ],
    [
      'intersection',
      z.intersection(
        z.object({ a: encrypted(z.string(), userKey) }),
        z.object({ b: z.string() }),
      ),
      /"<root>" is inside a intersection/,
    ],
    [
      'tuple',
      z.object({ a: z.tuple([encrypted(z.string(), userKey)]) }),
      /"a" is inside a tuple/,
    ],
    [
      'transform input',
      z
        .object({ a: encrypted(z.string(), userKey) })
        .transform((value) => value),
      /pipe\/transform input/,
    ],
    [
      'catchall',
      z.object({}).catchall(encrypted(z.string(), userKey)),
      /object catchall/,
    ],
    [
      'nested encrypted field',
      z.object({
        a: encrypted(z.object({ b: encrypted(z.string(), userKey) }), userKey),
      }),
      /"a" contains another encrypted field/,
    ],
  ])('rejects an encrypted field inside a %s', (_, schema, message) => {
    expect(() => findEncryptedFields(schema)).toThrow(
      UnsupportedEncryptedFieldError,
    )
    expect(() => findEncryptedFields(schema)).toThrow(message)
  })

  it('terminates on recursive lazy schemas', () => {
    type Node = { children: Node[] }
    const node: z.ZodType<Node> = z.lazy(() =>
      z.object({ children: z.array(node) }),
    )
    expect(paths(z.object({ tree: node }))).toEqual([])
  })
})

describe('withEvents', () => {
  it('passes encrypted to the callback and caches the paths per version', () => {
    const root = createAggregateRoot('user').withEvents(
      ({ z, encrypted, version }) => ({
        UserRegistered: [
          version(
            1,
            z.object({
              name: encrypted(z.string(), userKey),
            }),
          ),
          version(
            2,
            z.object({
              name: encrypted(z.string(), userKey),
              email: encrypted(z.email().nullable(), userKey),
            }),
          ),
        ],
        UserRenamed: z.object({ name: z.string() }),
      }),
    ) as unknown as InternalAggregateRootApi

    const pathsOf = (type: string, version: number) =>
      root
        .getEncryptedFields(type, version)
        .map((field) => formatPath(field.path))

    expect(pathsOf('UserRegistered', 1)).toEqual(['name'])
    expect(pathsOf('UserRegistered', 2)).toEqual(['name', 'email'])
    expect(pathsOf('UserRenamed', 0)).toEqual([])
    expect(pathsOf('Unknown', 0)).toEqual([])
    expect(root.getEncryptedFields('UserRegistered', 2)).toBe(
      root.getEncryptedFields('UserRegistered', 2),
    )
  })

  it('hands the keyId resolver the stream and the payload', () => {
    const root = createAggregateRoot('invoice').withEvents(
      ({ z, encrypted }) => ({
        InvoiceIssued: z.object({
          companyId: z.string(),
          fiscalYear: z.int(),
          customerName: encrypted(z.string(), {
            keyId: ({ payload }) =>
              `retention:${payload.companyId}:${payload.fiscalYear}`,
          }),
        }),
      }),
    ) as unknown as InternalAggregateRootApi

    const [field] = root.getEncryptedFields('InvoiceIssued', 0)
    expect(
      field!.keyId({
        streamId: 'i1',
        streamType: 'invoice',
        payload: { companyId: 'c1', fiscalYear: 2026, customerName: 'ACME' },
      }),
    ).toBe('retention:c1:2026')
  })

  it('fails fast on unsupported positions', () => {
    expect(() =>
      createAggregateRoot('user').withEvents(({ z, encrypted }) => ({
        UserRegistered: z.object({
          contact: z.union([encrypted(z.email(), userKey), z.null()]),
        }),
      })),
    ).toThrow(
      /event UserRegistered \(version 0\): encrypted field at "contact" is inside a union/,
    )
  })
})

describe('types', () => {
  const createRoot = () =>
    createAggregateRoot('user')
      .withEvents(({ z, encrypted, version }) => ({
        UserRegistered: z.object({
          name: encrypted(z.string(), userKey),
          email: encrypted(z.email().nullable(), userKey),
          nickname: encrypted(z.string(), userKey).optional(),
          items: z.array(z.object({ email: encrypted(z.email(), userKey) })),
          age: z.int(),
        }),
        UserRenamed: [
          version(1, z.object({ name: z.string() })),
          version(2, z.object({ name: encrypted(z.string(), userKey) })),
        ],
      }))
      .withCommands((event) => ({
        register(name: string) {
          expectTypeOf<Parameters<typeof event<'UserRegistered'>>[1]>()
            .toHaveProperty('name')
            .toEqualTypeOf<string>()
          return event('UserRegistered', {
            name,
            email: null,
            items: [{ email: 'a@b.de' }],
            age: 1,
          })
        },
        rename(name: string) {
          // @ts-expect-error commands must provide the plaintext value
          event('UserRenamed', { name: null })
          return event('UserRenamed', { name })
        },
      }))

  it('maps encrypted fields to T | null for consumers and T for commands', () => {
    const root = createRoot()
    const { eventStore } = setupEventStore(root, { autoInit: false })

    eventStore.createProjection('users').withEventHandlers({
      onUserRegistered({ payload }) {
        expectTypeOf(payload.name).toEqualTypeOf<string | null>()
        expectTypeOf(payload.email).toEqualTypeOf<string | null>()
        expectTypeOf(payload.nickname).toEqualTypeOf<
          string | null | undefined
        >()
        expectTypeOf(payload.items).toEqualTypeOf<{ email: string | null }[]>()
        expectTypeOf(payload.age).toEqualTypeOf<number>()
        // @ts-expect-error the value is null once the key was destroyed
        payload.name.toUpperCase()
      },
      onUserRenamed(event) {
        if (event.schemaVersion === 1) {
          expectTypeOf(event.payload.name).toEqualTypeOf<string>()
        } else {
          expectTypeOf(event.payload.name).toEqualTypeOf<string | null>()
        }
      },
    })

    eventStore.createEventListener('listener').withEventHandlers({
      onUserRegistered({ payload }) {
        expectTypeOf(payload.name).toEqualTypeOf<string | null>()
      },
    })

    eventStore.createProcessManager('pm').withEventHandlers({
      onUserRegistered({ payload }) {
        expectTypeOf(payload.name).toEqualTypeOf<string | null>()
      },
    })

    expectTypeOf<
      (typeof root)['$inferEvent']['UserRegistered']['payload']['name']
    >().toEqualTypeOf<string | null>()
  })
})

describe('Sealed', () => {
  it('maps encrypted fields to EncryptedValue in aggregate event handlers', () => {
    createAggregateRoot('users')
      .withInitialState({ name: null as EncryptedValue | null })
      .withEvents(({ z, encrypted }) => ({
        UserRegistered: z.object({
          name: encrypted(z.string(), userKey),
          email: encrypted(z.email().nullable(), userKey),
          nickname: encrypted(z.string(), userKey).optional(),
          items: z.array(z.object({ email: encrypted(z.email(), userKey) })),
          age: z.int(),
        }),
      }))
      .withEventHandlers((state) => ({
        onUserRegistered({ payload }) {
          expectTypeOf(payload.name).toEqualTypeOf<EncryptedValue>()
          expectTypeOf(payload.email).toEqualTypeOf<EncryptedValue | null>()
          expectTypeOf(payload.nickname).toEqualTypeOf<
            EncryptedValue | undefined
          >()
          expectTypeOf(payload.items).toEqualTypeOf<
            { email: EncryptedValue }[]
          >()
          expectTypeOf(payload.age).toEqualTypeOf<number>()
          // @ts-expect-error aggregates must not base decisions on encrypted fields
          payload.name.toUpperCase()
          state.name = payload.name
        },
      }))
  })
})
