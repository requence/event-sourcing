import { AsyncLocalStorage } from 'node:async_hooks'

import { deepEqual } from 'fast-equals'
import { z } from 'zod/v4'

import type {
  AppendableEvent,
  EmitEvents,
  InternalAppendEvents,
  LoadEvents,
  SealPayload,
} from './createEventStore.ts'
import { getProcessManagerInfo } from './createProcessManager.ts'
import {
  type EncryptedField,
  type Sealed,
  encrypted,
  findEncryptedFields,
} from './encryption/schema.ts'
import { getProjectionInfo } from './createProjection.ts'
import {
  CommandError,
  ConcurrencyError,
  EventValidationError,
  InfiniteLoopError,
  ValidationError,
} from './errors.ts'
import { DEFAULT_LOCK_TTL, type LockCreator } from './lock.ts'
import { isRefreshing } from './refresh.ts'
import createSnapshotGenerator, {
  type CompleteSnapshotGenerator,
  type InternalSnapshotGenerator,
  type SnapshotGenerator,
} from './snapshotGenerator.ts'
import { clone } from './superjson.ts'
import type { Transaction, TransactionDelay } from './transaction.ts'
import type {
  BaseOutputEvent,
  EventTemplate,
  Keys,
  MaybePromise,
  Merge,
  OutputEvents,
  Prettify,
} from './utilityTypes.ts'
import { awaitAll, normalizeArray } from './utils.ts'
import {
  type WrappedEvent,
  type WrappedEventBuilder,
  handleEventError,
  unwrapEvent,
  wrappedEventBuilder,
} from './wrappedEventBuilder.ts'

type UppercaseRecord<T extends Record<string, any>> = {
  [K in keyof T]: K extends Capitalize<K & string>
    ? any
    : `Error: Key '${K & string}' must be Capitalized`
}

type BaseEventMap = Record<
  string,
  z.ZodType | (z.ZodType | { schema: z.ZodType; version: number })[]
>

type DownstreamRootPromise = () => Promise<unknown>
const downstreamRootsPromiseStore = new AsyncLocalStorage<
  DownstreamRootPromise[]
>()

function registerRootPromiseToUpstream(rootPromise: DownstreamRootPromise) {
  downstreamRootsPromiseStore.getStore()?.push(rootPromise)
}

async function collectDownstreamRootPromise(handler: () => Promise<void>) {
  const rootPromises: DownstreamRootPromise[] = []
  await downstreamRootsPromiseStore.run(rootPromises, handler)
  return async () => {
    await Promise.all(rootPromises.map((promise) => promise()))
  }
}

type BaseInternalEvent<
  Type extends string,
  Version extends number,
  Payload = unknown,
> = BaseOutputEvent<Type, Version, Payload>

type InternalEvent<Event extends EventTemplate> = Prettify<
  {
    [K in Event as K['version']]: Omit<
      // aggregates never see plaintext of encrypted fields, only the opaque
      // EncryptedValue that is stored
      BaseInternalEvent<K['type'], K['version'], Sealed<z.output<K['schema']>>>,
      'createdAt' | 'position' | 'streamVersion'
    > & {
      // only set when folding persisted events (stream loading/replay);
      // events yielded by a command fold before they are appended and have
      // no position yet
      position?: number
    }
  }[Event['version']]
>

/** A stored event as an aggregate root folds it: encrypted fields sealed. */
type SealedOutputEvent<Event extends EventTemplate> = Prettify<
  {
    [K in Event as K['version']]: BaseOutputEvent<
      K['type'],
      K['version'],
      Sealed<z.output<K['schema']>>
    >
  }[Event['version']]
>

type SealedOutputEvents<Event extends EventTemplate> = Prettify<
  {
    [E in Event as E['type']]: SealedOutputEvent<E>
  }[Event['type']]
>

type InternalEventHandlers<Events extends EventTemplate> = {
  [K in Events as `on${K['type']}`]?: (
    event: InternalEvent<K>,
  ) => MaybePromise<void>
}

type EventsFromMap<EventMap extends BaseEventMap> = Prettify<
  {
    [K in keyof EventMap]: { type: K & string } & (EventMap[K] extends z.ZodType
      ? { schema: EventMap[K]; version: 0 }
      : EventMap[K] extends { schema: infer S; version: infer V }
        ? S extends z.ZodType
          ? { schema: S; version: V }
          : never
        : EventMap[K] extends Array<infer I>
          ? I extends z.ZodType
            ? { schema: I; version: 0 }
            : I extends { schema: infer S; version: infer V }
              ? { schema: S; version: V }
              : never
          : never)
  }[keyof EventMap]
>

type Constructor<T> = new (...args: any[]) => T

type Command = (
  ...args: any[]
) =>
  | MaybePromise<void | WrappedEvent | WrappedEvent[]>
  | Iterable<WrappedEvent>
  | AsyncIterable<WrappedEvent>

type Utils = {
  reset: () => void
  replayUntil: (streamVersion: number) => Promise<void>
}

type VersionBuilder = <V extends number, S extends z.ZodType>(
  version: V,
  schema: S,
) => { schema: S; version: V }

/**
 * Options for {@link Stream.settled}.
 *
 * `maxRetries` — how many times to reload the stream and re-apply the dispatched
 * commands when the append loses the optimistic-concurrency race
 * ({@link ConcurrencyError}). Defaults to `0` (no retry — surface the error, the
 * historical behaviour). Only the append is retried; command handlers must be
 * pure functions of loaded state and their arguments for retries to be safe.
 */
export type SettledOptions = {
  maxRetries?: number
}

type Stream<Commands extends Record<string, Command>, State> = {
  [A in keyof Commands]: (
    ...args: Parameters<Commands[A]>
  ) => Stream<Commands, State>
} & {
  settled: (options?: SettledOptions) => Promise<Stream<Commands, State>>
  state: () => Promise<State>
  transformError: <T extends Error>(
    error: Constructor<T>,
    errorHandler: (commandError: CommandError<T>) => Error,
  ) => Stream<Commands, State>
  readonly streamId: string
}

export type AnyStream = {
  settled: (options?: SettledOptions) => Promise<AnyStream>
  state: () => Promise<unknown>
  transformError: <T extends Error>(
    error: Constructor<T>,
    errorHandler: (error: CommandError<T>) => Error,
  ) => AnyStream
}

export type AnyAggregateRoot = {
  type: string
  loadStream: (
    id: string,
    filter?: (event: BaseOutputEvent) => MaybePromise<boolean>,
  ) => AnyStream
  newStream: () => AnyStream
  $inferState: any
  $inferEvents: any
  $inferEvent: any
  $inferCommandParameters: any
}

type EventHandlerOptions = {
  streamId: string
  extendLock: (ms?: number) => Promise<boolean>
}

export type AggregateRootApi<
  Name,
  State = never,
  Events extends EventTemplate = never,
  Commands extends Record<string, Command> = Record<string, Command>,
  Flags extends {
    withInitialState: boolean
    withEvents: boolean
    withCommands: boolean
    withEventHandlers: boolean
    withSnapshots: boolean
  } = {
    withInitialState: false
    withEvents: false
    withCommands: true
    withEventHandlers: true
    withSnapshots: false
  },
> = {
  withInitialState: <NextState extends Record<string, unknown>>(
    state: NextState,
  ) => Omit<
    AggregateRootApi<
      Name,
      NextState,
      Events,
      Commands,
      Merge<Flags, { withInitialState: true; withEventHandlers: false }>
    >,
    Keys<Merge<Flags, { withInitialState: true; withEventHandlers: false }>>
  >
  withCommands: <
    NextCommands extends Record<
      Exclude<string, 'state' | 'settled' | 'transformError' | 'streamId'>,
      Command
    >,
  >(
    handlers: [State] extends [never]
      ? (
          event: WrappedEventBuilder<Events>,
          options: EventHandlerOptions,
        ) => NextCommands
      : (
          state: Readonly<State>,
          event: WrappedEventBuilder<Events>,
          options: EventHandlerOptions,
        ) => NextCommands,
  ) => Omit<
    AggregateRootApi<
      Name,
      State,
      Events,
      NextCommands,
      Merge<
        Flags,
        { withInitialState: true; withCommands: true; withEvents: true }
      >
    >,
    Keys<
      Merge<
        Flags,
        { withInitialState: true; withCommands: true; withEvents: true }
      >
    >
  >
  withEvents: {
    <EventMap extends BaseEventMap>(
      handler: EventMap & UppercaseRecord<EventMap>,
    ): Omit<
      AggregateRootApi<
        Name,
        State,
        EventsFromMap<EventMap>,
        Commands,
        Merge<
          Flags,
          {
            withInitialState: true
            withEvents: true
            withCommands: false
          }
        >
      >,
      Keys<
        Merge<
          Flags,
          {
            withInitialState: true
            withEvents: true
            withCommands: false
          }
        >
      >
    >
    <EventMap extends BaseEventMap>(
      handler: (utils: {
        version: VersionBuilder
        z: typeof z
        encrypted: typeof encrypted
      }) => EventMap & UppercaseRecord<EventMap>,
    ): Omit<
      AggregateRootApi<
        Name,
        State,
        EventsFromMap<EventMap>,
        Commands,
        Merge<
          Flags,
          {
            withInitialState: true
            withEvents: true
            withCommands: false
          }
        >
      >,
      Keys<
        Merge<
          Flags,
          {
            withInitialState: true
            withEvents: true
            withCommands: false
          }
        >
      >
    >
  }
  withEventHandlers: (
    handler: (state: State, utils: Utils) => InternalEventHandlers<Events>,
  ) => Omit<
    AggregateRootApi<
      Name,
      State,
      Events,
      Commands,
      Merge<
        Flags,
        { withInitialState: true; withEventHandlers: true; withEvents: true }
      >
    >,
    Keys<
      Merge<
        Flags,
        { withInitialState: true; withEventHandlers: true; withEvents: true }
      >
    >
  >
  withSnapshots: (
    handler: (
      state: State,
      generate: SnapshotGenerator<Omit<Snapshot, 'schemaVersion' | 'state'>>,
      utils: { z: typeof z },
    ) => CompleteSnapshotGenerator,
  ) => Omit<
    AggregateRootApi<
      Name,
      State,
      Events,
      Commands,
      Merge<Flags, { withSnapshots: true }>
    >,
    Keys<Merge<Flags, { withSnapshots: true }>>
  >
  loadStream: (
    id: string,
    filter?: (event: SealedOutputEvents<Events>) => MaybePromise<boolean>,
  ) => Stream<Commands, State>
  newStream: (id?: string) => Stream<Commands, State>

  $inferEvents: OutputEvents<Events>
  $inferEvent: OutputEvents<Events> extends BaseOutputEvent
    ? { [E in OutputEvents<Events> as E['type']]: E }
    : never
  $inferState: State
  $inferCommandParameters: {
    [CommandName in keyof Commands]: Parameters<Commands[CommandName]>
  }
  readonly type: Name
}

export type InternalAggregateRootApi = {
  linkEventStore: (
    loadEvents: LoadEvents,
    sealPayload: SealPayload,
    appendEvents: InternalAppendEvents,
    emitEvents: EmitEvents,
    transaction: Transaction,
    lock: LockCreator,
    snapshots?: AggregateRootSnapshotMethods,
  ) => void
  eventTypes: string[]
  /** Encrypted fields of an event schema version, computed at `withEvents`. */
  getEncryptedFields: (
    eventType: string,
    version: number,
  ) => readonly EncryptedField[]
  /** Whether any version of any event declares an encrypted field. */
  readonly hasEncryptedFields: boolean
  /** Whether any version of `eventType` declares an encrypted field. */
  eventHasEncryptedFields: (eventType: string) => boolean
  readonly type: string
}

const snapshotSchema = z.object({
  streamId: z.string(),
  schemaVersion: z.int(),
  state: z.unknown(),
  createdAt: z.date(),
  streamVersion: z.int(),
  streamType: z.string(),
  lastEventPosition: z.int(),
  metadata: z.record(z.string(), z.unknown()).optional(),
})

export type Snapshot = z.output<typeof snapshotSchema>

/**
 * Stored in `metadata.format` of every aggregate root snapshot. Snapshots
 * without it were written before the fix for double-applied events and wrong
 * stream versions and are not trusted on load.
 */
const SNAPSHOT_FORMAT = 1

export type AggregateRootSnapshotMethods = {
  get: (select: {
    stream: string
    id: string
  }) => MaybePromise<Snapshot | null | undefined>
  put: (snapshot: Snapshot) => MaybePromise<void>
  delete: (
    target: {
      stream: string
      id: string
    },
    fromPosition: number,
  ) => MaybePromise<void>
}

export function createAggregateRoot<Name extends string>(type: Name) {
  let initialState: any = null
  let createEventHandlers: (
    state: any,
  ) => InternalEventHandlers<any> = () => ({})

  let loadEvents!: LoadEvents
  let sealPayload!: SealPayload
  let appendEvents!: InternalAppendEvents
  let emitEvents!: EmitEvents
  let snapshots: AggregateRootSnapshotMethods | undefined
  let createLock!: LockCreator
  let transaction!: Transaction

  let createCommands: (
    state: any,
    eventBuilder: (name: string, payload: unknown) => WrappedEvent,
    options: EventHandlerOptions,
  ) => Record<string, Command> = () => ({})

  const registeredEvents = new Map<string, Map<number, z.ZodType>>()
  const encryptedFields = new Map<string, Map<number, EncryptedField[]>>()
  let createSnapshotApi:
    | ((
        state: any,
        generate: SnapshotGenerator<any>,
        utils: { z: typeof z },
      ) => CompleteSnapshotGenerator & InternalSnapshotGenerator)
    | null = null

  const loadUntil = async (
    state: any,
    snapshotApi:
      | (CompleteSnapshotGenerator & InternalSnapshotGenerator)
      | undefined,
    id: string,
    untilPosition?: number,
    filter?: (event: BaseOutputEvent) => MaybePromise<boolean>,
  ) => {
    let position = 0
    let version = 0
    if (snapshotApi) {
      const snapshot = await snapshots?.get({
        stream: type,
        id,
      })
      if (snapshot) {
        const result = snapshotSchema.safeParse(snapshot)

        if (!result.success) {
          throw new ValidationError(
            'loaded aggregate root snapshot does not comply with schema',
            result.error,
          )
        }

        // Snapshots written before SNAPSHOT_FORMAT existed may hold state with
        // events folded twice and a stale stream version, so they are ignored
        // and the stream is replayed from its first event instead.
        if (result.data.metadata?.format === SNAPSHOT_FORMAT) {
          await snapshotApi.internalApply(result.data)
          // the snapshot already contains its last event, so load after it
          position = result.data.lastEventPosition + 1
          version = result.data.streamVersion
        }
      }
    }

    const events = loadEvents(
      { stream: type, id },
      {
        from: position,
        to: untilPosition,
      },
    )
    const eventHandlers = createEventHandlers(state)
    for await (const event of events) {
      version += 1
      if ((await filter?.(event)) === false) {
        continue
      }
      await (eventHandlers as any)[`on${event.type}`]?.(event)
    }

    return version
  }

  // A command as dispatched by the caller, recorded so it can be re-applied
  // against a freshly-loaded stream when a settle() retries a ConcurrencyError.
  type RecordedCommand = { name: string; args: any[] }

  type CreateStreamConfig = {
    // Whether to load the existing stream before commands run. `false` for
    // newStream (expects version 0); `true` for loadStream and every retry.
    load?: boolean
    filter?: (event: BaseOutputEvent) => MaybePromise<boolean>
    // Seeded on a retry so replayed commands re-apply automatically, and
    // transformError handlers registered before settle() carry over.
    replayCommands?: RecordedCommand[]
    errorHandlerEntries?: [
      Constructor<Error>,
      (error: CommandError<Error>) => Error,
    ][]
  }

  const createStream = (
    state: any,
    streamId: string,
    config: CreateStreamConfig = {},
  ) => {
    // Captured at the dispatch site so a settle() retry can re-apply the
    // commands within the same AsyncLocalStorage state (user metadata scopes,
    // process-manager info, …) that the original attempt observed.
    const dispatchContext = AsyncLocalStorage.snapshot()
    let version = 0
    const snapshotApi = createSnapshotApi?.(
      state,
      createSnapshotGenerator() as any,
      { z },
    )
    const errorHandlers = new Map<
      Constructor<Error>,
      (error: CommandError<Error>) => Error
    >(config.errorHandlerEntries)
    const dispatchedCommands: RecordedCommand[] = []
    let downstreamSettledPromise = () => Promise.resolve()
    let releaseLock!: () => Promise<void>
    let extendLock!: EventHandlerOptions['extendLock']
    let lockTtl: number | undefined

    const warnReleaseLock = () => {
      if (releasedAfterChain) {
        console.warn(`aggregate root for ${type}:${streamId} was open too long`)
      }
      releaseLock()
    }

    const processEvents = async (events: AppendableEvent[]) => {
      if (!appendEvents) {
        throw new Error(
          `aggregate root ${type} is not linked to an event store`,
        )
      }

      const persistedEvents = await appendEvents(
        { stream: type, id: streamId },
        events,
        version,
      )

      warnReleaseLock()

      // The whole batch is already folded into the state, so a snapshot can
      // only describe the state after its last event. One snapshot is taken
      // when the batch reaches an `every(n)` boundary anywhere inside it.
      const lastEvent = persistedEvents.at(-1)
      if (lastEvent) {
        const snapshot = await snapshotApi?.internalCapture(
          lastEvent,
          lastEvent.streamVersion,
          version,
        )

        if (snapshot) {
          await snapshots?.put({
            state: snapshot.state,
            lastEventPosition: lastEvent.position,
            streamId,
            streamVersion: lastEvent.streamVersion,
            streamType: type,
            schemaVersion: snapshot.version,
            createdAt: new Date(),
            metadata: { format: SNAPSHOT_FORMAT },
          })
        }
      }

      version += events.length

      downstreamSettledPromise = await collectDownstreamRootPromise(() =>
        emitEvents(persistedEvents),
      )
    }

    let commandChain = createLock([type, streamId]).then((lock) => {
      releaseLock = lock.release
      extendLock = lock.extend
      lockTtl = lock.ttl
      return [] as Error | AppendableEvent[]
    })

    // A replay is the library's own work and takes as long as the stream is
    // long, so unlike a slow command it must not cost the caller the lock.
    // Extended on a timer while it runs, and never past it: a lock nobody
    // releases still expires.
    const keepLockAlive = async <T>(work: () => Promise<T>) => {
      const timer = setInterval(
        () => void extendLock().catch(() => false),
        (lockTtl ?? DEFAULT_LOCK_TTL) / 4,
      )
      try {
        return await work()
      } finally {
        clearInterval(timer)
      }
    }
    let commandChainTouched = false
    let releasedAfterChain = false
    let transactionDelay: TransactionDelay | undefined

    const stateReady = Promise.withResolvers<Error | undefined>()

    const rawCommands = createCommands(state, wrappedEventBuilder, {
      streamId,
      extendLock,
    })

    const commands = Object.fromEntries(
      Object.entries(rawCommands).map(([commandName, commandFn]) => [
        commandName,
        (...args: any[]) => {
          // don't create new events when refreshing the process manager
          if (isRefreshing()) {
            return api.commands
          }

          // Record for a potential settle() retry (reload + re-apply).
          dispatchedCommands.push({ name: commandName, args })

          const commandId = crypto.randomUUID()
          transactionDelay ??= transaction.delay()
          commandChainTouched = true
          commandChain = commandChain
            .then(async (previousEvents) => {
              if (previousEvents instanceof Error) {
                return previousEvents
              }
              const events = (
                await normalizeArray(commandFn.apply(rawCommands, args), () =>
                  extendLock(),
                )
              ).filter((event) => Boolean(event))

              const baseInputEvents = await Promise.all(
                events.map(async (event) => {
                  event.withAdditionalMetadata({ commandName })
                  event.withDefaultCausationId(commandId)

                  const unwrappedEvent = unwrapEvent(event)

                  const eventVersions = registeredEvents.get(
                    unwrappedEvent.type,
                  )
                  if (!eventVersions) {
                    throw new Error(
                      `cannot append unknown event ${unwrappedEvent.type}`,
                    )
                  }
                  const latestVersion = Math.max(
                    ...Array.from(eventVersions.keys()),
                  )
                  const schema = eventVersions.get(latestVersion)!

                  const result = schema.safeParse(unwrappedEvent.payload)
                  if (!result.success) {
                    const error = new EventValidationError(
                      `payload does not comply with schema for event ${unwrappedEvent.type}@${latestVersion} at stream ${streamId}`,
                      result.error,
                    )

                    await handleEventError(event, error)
                    throw error
                  }

                  unwrappedEvent.payload = result.data

                  const validatedEvent: AppendableEvent = {
                    ...unwrappedEvent,
                    schemaVersion: latestVersion,
                  }
                  // encrypted before the aggregate's handlers run, so they
                  // fold the same ciphertext that is stored
                  const sealedPayload = await sealPayload(
                    { stream: type, id: streamId },
                    validatedEvent,
                  )
                  if (sealedPayload !== validatedEvent.payload) {
                    validatedEvent.sealedPayload = sealedPayload
                  }
                  return validatedEvent
                }),
              )

              const eventHandlers = createEventHandlers(state)
              for (const event of baseInputEvents) {
                const processManagerInfo = getProcessManagerInfo()
                if (processManagerInfo) {
                  if (
                    processManagerInfo.event.streamId === streamId &&
                    processManagerInfo.event.streamType === type &&
                    processManagerInfo.event.type === event.type &&
                    deepEqual(processManagerInfo.event.payload, event.payload)
                  ) {
                    return new InfiniteLoopError(
                      `Infinite loop detected. Process Manager "${processManagerInfo.name}" listens and emits same event "${event.type}" for stream ${type}:${streamId}, causing a recurring event cycle`,
                    )
                  }
                }

                const { sealedPayload, ...plainEvent } = event
                await eventHandlers[`on${event.type}`]?.({
                  ...plainEvent,
                  payload:
                    sealedPayload !== undefined
                      ? sealedPayload
                      : plainEvent.payload,
                  streamId,
                  streamType: type,
                })
              }

              return [...previousEvents, ...baseInputEvents]
            })
            .catch((error) => {
              if (!(error instanceof Error)) {
                throw error
              }

              const commandError = new CommandError(
                type,
                commandName,
                streamId,
                error,
              )
              for (const [ErrorType, handler] of errorHandlers) {
                if (error instanceof ErrorType) {
                  return new CommandError(
                    type,
                    commandName,
                    streamId,
                    handler(commandError),
                  )
                }
              }

              return commandError
            })

          const currentCommandChain = commandChain
          currentCommandChain.then(async (allEvents) => {
            if (
              // we are the last command
              currentCommandChain === commandChain
            ) {
              stateReady.resolve(
                allEvents instanceof Error ? allEvents : undefined,
              )

              commandChain = commandChain.then(async () => {
                // no Error in chain
                if (Array.isArray(allEvents)) {
                  transactionDelay?.resolve()
                  try {
                    await transactionDelay?.commit()
                  } catch (error) {
                    if (error instanceof Error) {
                      warnReleaseLock()
                      return error
                    }
                  }

                  await processEvents(allEvents)
                  return []
                }

                warnReleaseLock()
                transactionDelay?.reject(allEvents)
                if (transaction.active) {
                  return []
                }

                throw allEvents
              })
            }
          })

          return api.commands
        },
      ]),
    )

    setImmediate(() => {
      if (!commandChainTouched) {
        releasedAfterChain = true
        commandChain = commandChain.then((v) => {
          releaseLock()
          return v
        })
      }
    })

    const api = {
      load(filter?: (event: BaseOutputEvent) => MaybePromise<boolean>) {
        // ensure commands are executed after load is finished
        commandChain = commandChain
          .then(() =>
            keepLockAlive(() =>
              loadUntil(state, snapshotApi, streamId, undefined, filter),
            ),
          )
          .then((loadedVersion) => {
            version = loadedVersion
            return []
          })
      },
      commands: {
        ...commands,
        async state() {
          const maybeError = await Promise.race([
            stateReady.promise,
            awaitAll(() => commandChain),
          ])

          if (maybeError) {
            throw maybeError
          }

          return state
        },
        async settled(options?: SettledOptions): Promise<any> {
          const parentProcessManager = getProcessManagerInfo()
          if (parentProcessManager) {
            const error = new Error(
              `aggregateRoot.settled() cannot be called inside a process manager. Attempted on aggregate stream "${type}" within Process Manager ${parentProcessManager.name}. To configure how dispatched streams settle, pass options to createProcessManager(name, { settled }).`,
            )
            commandChain = commandChain.then(() => error)
            throw error
          }

          if (transaction.active) {
            const error = new Error(
              `aggregateRoot.settled() cannot be called inside a transaction. Attempted on aggregate stream "${type}". To configure how dispatched streams settle, pass options to transaction(handler, { settled }).`,
            )
            commandChain = commandChain.then(() => error)
            throw error
          }

          const maxRetries = options?.maxRetries ?? 0

          try {
            await awaitAll(() => commandChain)
          } catch (error) {
            // Optimistic-concurrency recovery: another writer advanced the
            // stream between load and append. Reload and re-apply the same
            // commands against the fresh version. A failed append leaves this
            // attempt's lock held (it never reached releaseLock), so release it
            // before the retry re-acquires — otherwise the retry blocks until
            // the lock's TTL lapses.
            if (maxRetries > 0 && error instanceof ConcurrencyError) {
              await releaseLock?.()

              // Re-create the stream within the async context captured at the
              // dispatch site, so the replayed commands and event
              // post-processing observe the same AsyncLocalStorage state as
              // the original attempt. Two scopes are explicitly exited: the
              // transaction (the first attempt already passed its commit gate;
              // re-entering the committed store would swallow errors and
              // register dead delays) and the upstream collection (this retry
              // is settled right here, not through another auto-settle
              // registration).
              const retryStream = dispatchContext(() =>
                transaction.exit(() =>
                  downstreamRootsPromiseStore.exit(() =>
                    createStream(clone(initialState), streamId, {
                      load: true,
                      filter: config.filter,
                      replayCommands: dispatchedCommands,
                      errorHandlerEntries: Array.from(errorHandlers),
                    }),
                  ),
                ),
              )

              return retryStream.commands.settled({
                ...options,
                maxRetries: maxRetries - 1,
              })
            }

            throw error
          }

          await downstreamSettledPromise()
          return api.commands
        },
        transformError(
          error: Constructor<Error>,
          handler: (error: Error) => never,
        ) {
          errorHandlers.set(error, handler)
          return api.commands
        },
        streamId,
      },
    }

    // Streams dispatched inside a process manager or a transaction cannot
    // call settled() themselves — the surrounding scope settles them when it
    // completes. Capture the defaults declared on that scope
    // (createProcessManager / transaction options) so the auto-settle
    // inherits them.
    const autoSettleOptions =
      getProcessManagerInfo()?.settledDefaults ?? transaction.settledDefaults

    registerRootPromiseToUpstream(() => api.commands.settled(autoSettleOptions))
    transaction.after(() => api.commands.settled(autoSettleOptions))

    // Fold existing events before commands run (loadStream, and every retry).
    if (config.load) {
      api.load(config.filter)
    }

    // Re-apply the caller's commands on a retry so the fresh, reloaded stream
    // reproduces the original intent against the current version.
    for (const { name, args } of config.replayCommands ?? []) {
      ;(api.commands as any)[name](...args)
    }

    return api
  }

  const api: AggregateRootApi<Name> & InternalAggregateRootApi = {
    type,
    withInitialState: (state) => {
      initialState = clone(state)
      return api as any
    },

    withCommands(handlers) {
      createCommands = (state, eventBuilder, options) => {
        if (state === null) {
          return (handlers as any)(eventBuilder, options)
        }

        return (handlers as any)(state, eventBuilder, options)
      }

      return api as any
    },

    withEvents(handler) {
      const eventMap: BaseEventMap =
        typeof handler === 'function'
          ? handler({
              version: (version, schema) => ({ version, schema }),
              z,
              encrypted,
            })
          : handler

      for (const [type, config] of Object.entries(eventMap)) {
        const versions = Array.isArray(config) ? config : [config]
        for (const v of versions) {
          let schema: z.ZodType
          let version: number
          if (typeof v === 'object' && 'version' in v) {
            schema = v.schema
            version = v.version
          } else {
            schema = v
            version = 0
          }

          if (registeredEvents.get(type)?.has(version)) {
            throw new Error(
              `event ${type} is already registered in version ${version}`,
            )
          }

          // fails fast on encrypted fields in unsupported positions
          const fields = findEncryptedFields(
            schema,
            `event ${type} (version ${version})`,
          )

          if (!registeredEvents.has(type)) {
            registeredEvents.set(type, new Map())
            encryptedFields.set(type, new Map())
          }
          registeredEvents.get(type)!.set(version, schema)
          encryptedFields.get(type)!.set(version, fields)
        }
      }
      return api as any
    },

    withEventHandlers(handler) {
      createEventHandlers = handler as any
      return api as any
    },

    withSnapshots: (handler) => {
      createSnapshotApi = handler as any
      return api as any
    },

    newStream(id) {
      if (!loadEvents) {
        throw new Error(
          `aggregate root ${type} is not linked to an event store`,
        )
      }

      const parentProjectionName = getProjectionInfo()?.name
      if (parentProjectionName) {
        throw new Error(
          `aggregateRoot.newStream() cannot be called inside a projection. Attempted on aggregate stream ${type} within Projection ${parentProjectionName}.`,
        )
      }
      return createStream(clone(initialState), id ?? crypto.randomUUID(), {
        load: false,
      }).commands as any
    },

    loadStream(id, filter) {
      if (!loadEvents) {
        throw new Error(
          `aggregate root ${type} is not linked to an event store`,
        )
      }

      const parentProjectionName = getProjectionInfo()?.name
      if (parentProjectionName) {
        throw new Error(
          `aggregateRoot.loadStream("${id}") cannot be called inside a projection. Attempted on aggregate stream ${type} within Projection ${parentProjectionName}.`,
        )
      }
      return createStream(clone(initialState), id, {
        load: true,
        filter: filter as any,
      }).commands as any
    },

    linkEventStore(load, seal, append, emit, trans, lock, snap) {
      loadEvents = load
      sealPayload = seal
      appendEvents = append
      emitEvents = emit
      transaction = trans
      createLock = lock
      snapshots = snap
    },
    get eventTypes() {
      return Array.from(registeredEvents.keys())
    },
    getEncryptedFields(eventType, version) {
      return encryptedFields.get(eventType)?.get(version) ?? []
    },
    eventHasEncryptedFields(eventType) {
      return (
        encryptedFields
          .get(eventType)
          ?.values()
          .some((fields) => fields.length > 0) ?? false
      )
    },
    get hasEncryptedFields() {
      return encryptedFields
        .values()
        .some((versions) => versions.values().some((fields) => fields.length))
    },
    $inferEvents: null as never,
    $inferEvent: null as never,
    $inferState: null as never,
    $inferCommandParameters: null as never,
  }

  return api as Omit<
    AggregateRootApi<Name>,
    'withCommands' | 'withEventHandlers'
  >
}
