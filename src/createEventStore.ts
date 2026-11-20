import { deepEqual } from 'fast-equals'

import type {
  AggregateRootApi,
  AggregateRootSnapshotMethods,
  AnyAggregateRoot,
  InternalAggregateRootApi,
} from './createAggregateRoot.ts'
import type { CheckpointMethods } from './createCheckpointApi.ts'
import {
  type EventListenerApi,
  type InternalEventListener,
  createEventListener,
} from './createEventListener.ts'
import {
  type InternalProcessManager,
  type ProcessManagerApi,
  type ProcessManagerOptions,
  buildProcessManagerCreator,
} from './createProcessManager.ts'
import {
  type InternalProjection,
  type ProjectionApi,
  type ProjectionApiWithSnapshots,
  type ProjectionSnapshotMethods,
  buildProjectionCreator,
} from './createProjection.ts'
import { loadMasterKeys } from './encryption/crypto.ts'
import {
  type EventDecryptor,
  createEventDecryptor,
  encryptEventPayload,
} from './encryption/eventCrypto.ts'
import {
  type KeyManager,
  createKeyManager,
  createMapKeyCache,
} from './encryption/keyManager.ts'
import type { KeyInvalidationBus, KeyStore } from './encryption/keyStore.ts'
import lock, { type LockCreator } from './lock.ts'
import { withRefreshing } from './refresh.ts'
import createTransaction, { type TransactionOptions } from './transaction.ts'
import type {
  BaseInputEvent,
  BaseOutputEvent,
  EventHandlers,
  EventTemplate,
  MaybePromise,
  Stream,
  StreamEvents,
  StreamId,
  StreamIdEvents,
} from './utilityTypes.ts'
import {
  type WrappedEvent,
  unwrapEvent,
  wrappedEventBuilder,
} from './wrappedEventBuilder.ts'

export type LoadEvents = (
  select:
    | Stream
    | StreamId
    | Stream[]
    | StreamId[]
    | StreamEvents
    | StreamEvents[]
    | StreamIdEvents
    | StreamIdEvents[]
    | null,
  range?: { from: number; to?: number },
) => AsyncGenerator<BaseOutputEvent>

type AppendEvents = (
  streamId: StreamId,
  events: BaseInputEvent[],
  expectedVersion: number,
) => MaybePromise<BaseOutputEvent[]>

/**
 * An event on its way from an aggregate root to the driver. `payload` is the
 * validated plaintext; `sealedPayload`, if set, is the same payload with its
 * encrypted fields already encrypted, exactly as the aggregate's own event
 * handlers saw it.
 */
export type AppendableEvent = BaseInputEvent & { sealedPayload?: unknown }

export type InternalAppendEvents = (
  streamId: StreamId,
  events: AppendableEvent[],
  expectedVersion: number,
) => MaybePromise<BaseOutputEvent[]>

/**
 * Encrypts the encrypted fields of a validated plaintext event payload.
 * Returns the payload itself if the event has no encrypted fields.
 */
export type SealPayload = (
  streamId: StreamId,
  event: BaseInputEvent,
) => Promise<unknown>

export type EmitEvents = (events: BaseOutputEvent[]) => Promise<void>

export type EventsFromRoot<Root> =
  Root extends Omit<AggregateRootApi<any, any, infer E>, any> ? E : never

export type OnProgress = {
  begin?: (projectionName: string) => void
  progress?: (
    projectionName: string,
    index: number,
    event: BaseOutputEvent,
  ) => void
  end?: (projectionName: string) => void
}

export type EncryptionOptions = {
  /**
   * Master keys, oldest first: a comma-separated string of base64 keys, a
   * 32-byte buffer, or an array of either. To rotate, append a new key; to
   * retire an old one, remove it once every key has been rewrapped.
   */
  masterKeys: string | Buffer | (string | Buffer)[] | undefined
  /**
   * Milliseconds a newly added master key waits before it wraps new keys and
   * existing keys are rewrapped onto it. Must be longer than a rolling deploy.
   * Defaults to 24 hours.
   */
  masterKeyGracePeriod?: number
  keyStore: KeyStore
  /**
   * Tells other instances about destroyed keys, so they evict the key and
   * drop the snapshots of their own affected projections. Defaults to a
   * no-op, which is only correct for a single instance.
   */
  invalidation?: KeyInvalidationBus
  /**
   * Milliseconds a data key stays in an instance's cache. Bounds how long a
   * destroyed key stays usable on another instance if its invalidation
   * message was missed. Defaults to 5 minutes; false never expires keys.
   */
  keyCacheTtl?: number | false
}

interface BaseEventStoreParams<Root extends AnyAggregateRoot> {
  loadEvents: LoadEvents
  appendEvents: AppendEvents
  aggregateRoots: Root[]
  checkpoint: CheckpointMethods
  lock?: LockCreator
  projectionSnapshot?: ProjectionSnapshotMethods
  onProjectionReplay?: OnProgress
  onProcessManagerRefresh?: OnProgress
  autoInit?: boolean
  /** Required as soon as an aggregate root declares an encrypted field. */
  encryption?: EncryptionOptions
}

export interface EventStoreParamsWithAggregateRootSnapshots<
  Root extends AnyAggregateRoot,
> extends BaseEventStoreParams<Root> {
  aggregateRootSnapshot: AggregateRootSnapshotMethods
  postProcessEvent?: (
    event: WrappedEvent<EventsFromRoot<Root>>,
    aggregateRoot: Root,
  ) => WrappedEvent
}

export interface EventStoreParamsWithoutAggregateRootSnapshots<
  Root extends AnyAggregateRoot,
> extends BaseEventStoreParams<Root> {
  aggregateRoots: Root[]
  aggregateRootSnapshot?: never
  postProcessEvent?: (
    event: WrappedEvent<EventsFromRoot<Root>>,
    aggregateRoot: Root,
  ) => WrappedEvent
}

export type EventStore<
  Event extends EventTemplate,
  Root extends AnyAggregateRoot,
  SupportsProjectionSnapshots = boolean,
> = {
  createProjection(
    name: string,
  ): SupportsProjectionSnapshots extends true
    ? ProjectionApiWithSnapshots<Event>
    : ProjectionApi<Event>
  createProcessManager(
    name: string,
    options?: ProcessManagerOptions,
  ): ProcessManagerApi<never, Event>
  createEventListener(name: string): EventListenerApi<Event>
  rebuild: () => Promise<void>
  isReady: () => Promise<void>
  init: () => Promise<EventStore<Event, Root, SupportsProjectionSnapshots>>
  getAggregateRoot<S extends Root['type']>(
    type: S,
  ): Root extends { type: S } ? Root : never
  transaction<T extends () => any>(
    handler: T,
    options?: TransactionOptions,
  ): Promise<Awaited<ReturnType<T>>>
  /**
   * Destroys the data key of `keyId` (crypto-shredding). Once resolved, every
   * field encrypted under it reads as `null` in this process, and snapshots
   * of projections registered here that handle an encrypted field are gone.
   * Other instances learn about it through `encryption.invalidation`.
   */
  destroyKey(keyId: string): Promise<void>
  /** Decrypts a raw event as loaded from storage, e.g. for exports. */
  decryptEvent(event: BaseOutputEvent): Promise<BaseOutputEvent>
}

export function createEventStore<const Root extends AnyAggregateRoot>(
  params: EventStoreParamsWithoutAggregateRootSnapshots<Root>,
): EventStore<EventsFromRoot<Root>, Root, false>
export function createEventStore<const Root extends AnyAggregateRoot>(
  params: EventStoreParamsWithAggregateRootSnapshots<Root>,
): EventStore<EventsFromRoot<Root>, Root, true>
export function createEventStore<const Root extends AnyAggregateRoot>(
  params:
    | EventStoreParamsWithoutAggregateRootSnapshots<Root>
    | EventStoreParamsWithAggregateRootSnapshots<Root>,
) {
  const transaction = createTransaction()
  const { promise: initialized, resolve: resolveInitialized } =
    Promise.withResolvers<void>()
  const projections = new Map<string, InternalProjection>()
  const processManagers = new Map<string, InternalProcessManager>()
  const eventListeners = new Map<string, InternalEventListener>()
  const aggregatRootsByEvents = new Map<
    string,
    { aggregateRoot: InternalAggregateRootApi; eventType: string }
  >()

  let allReplaying = false
  let initializing = false

  const assertInitializing = () => {
    if (!initializing && params.autoInit === false) {
      throw new Error(
        'Cannot emit events because the event store is not initialized. Set autoInit to true, or explicitly call .init() before emitting events.',
      )
    }
  }

  const internalAggregateRoots =
    params.aggregateRoots as unknown as InternalAggregateRootApi[]
  const aggregateRootsByType = new Map(
    internalAggregateRoots.map((aggregateRoot) => [
      aggregateRoot.type,
      aggregateRoot,
    ]),
  )
  const getEncryptedFields = (
    streamType: string,
    eventType: string,
    schemaVersion: number,
  ) =>
    aggregateRootsByType
      .get(streamType)
      ?.getEncryptedFields(eventType, schemaVersion) ?? []
  const eventHasEncryptedFields = (streamType: string, eventType: string) =>
    aggregateRootsByType.get(streamType)?.eventHasEncryptedFields(eventType) ??
    false
  const rootsWithEncryptedFields = internalAggregateRoots
    .filter((aggregateRoot) => aggregateRoot.hasEncryptedFields)
    .map((aggregateRoot) => aggregateRoot.type)

  const keyManager: KeyManager | null = params.encryption
    ? createKeyManager({
        masterKeys: loadMasterKeys(params.encryption.masterKeys),
        gracePeriod: params.encryption.masterKeyGracePeriod,
        keyStore: params.encryption.keyStore,
        invalidation: params.encryption.invalidation,
        cache: createMapKeyCache({ ttl: params.encryption.keyCacheTtl }),
        // another instance destroyed a key
        onInvalidated: () => dropSnapshotsWithEncryptedFields(),
      })
    : null
  // only stores with encrypted fields pay for decryption
  const decryptor: EventDecryptor | null =
    keyManager && rootsWithEncryptedFields.length > 0
      ? createEventDecryptor(keyManager, getEncryptedFields)
      : null

  // Encrypted fields are never stored as plaintext: without an encryption
  // config the store refuses to initialize, append or load.
  const assertEncryptionConfigured = () => {
    if (rootsWithEncryptedFields.length > 0 && !keyManager) {
      throw new Error(
        `Aggregate roots ${rootsWithEncryptedFields.map((type) => `"${type}"`).join(', ')} declare encrypted fields, but the event store has no encryption configured. Pass the encryption option to createEventStore.`,
      )
    }
  }

  let exclusiveEmitEventsChain: Promise<any> = Promise.resolve()
  const emitEvents: EmitEvents = async (rawEvents) => {
    const result = exclusiveEmitEventsChain.then(async () => {
      // decrypted inside the chain so a destroyKey() that resolved before
      // delivery is honoured
      const events = decryptor
        ? await decryptor.decryptEvents(rawEvents)
        : rawEvents
      await Promise.all(processManagers.values().map((pm) => pm.beginSession()))

      try {
        for (const event of events) {
          await Promise.all(
            [
              ...processManagers.values(),
              ...projections.values(),
              ...eventListeners.values(),
            ].map((listener) => listener.apply(event)),
          )
        }

        for (const event of events) {
          await Promise.all(
            [...processManagers.values(), ...eventListeners.values()].map(
              (processManager) => processManager.applyAfter(event),
            ),
          )
        }
      } finally {
        for (const pm of processManagers.values()) {
          pm.endSession()
        }
      }
    })

    // Advance the serialization chain but swallow this operation's outcome so a
    // rejection is delivered only to its own caller. Chaining the next op onto a
    // rejected promise would skip its callback and re-propagate the stale error,
    // permanently poisoning every subsequent emit for the life of the process.
    exclusiveEmitEventsChain = result.then(
      () => undefined,
      () => undefined,
    )

    return result
  }

  const loadEvents: LoadEvents = (select, range) => {
    assertInitializing()
    assertEncryptionConfigured()
    const events = params.loadEvents(select, range)
    return decryptor ? decryptor.decryptStream(events) : events
  }

  // Aggregate roots fold events as stored: encrypted fields stay ciphertext,
  // so aggregate state (and its snapshots) never holds plaintext and replays
  // the same before and after a key is destroyed.
  const loadSealedEvents: LoadEvents = (select, range) => {
    assertInitializing()
    assertEncryptionConfigured()
    return params.loadEvents(select, range)
  }

  const sealPayload: SealPayload = async (streamId, event) => {
    const fields = getEncryptedFields(
      streamId.stream,
      event.type,
      event.schemaVersion,
    )
    if (fields.length === 0) {
      return event.payload
    }
    assertEncryptionConfigured()
    return encryptEventPayload(
      keyManager!,
      fields,
      { streamId: streamId.id, streamType: streamId.stream },
      event,
    )
  }

  let exclusiveAppendEventsChain: Promise<any> = initialized
  const appendEvents: InternalAppendEvents = async (
    streamId,
    events,
    expectedVersion,
  ) => {
    assertInitializing()
    assertEncryptionConfigured()
    const result = exclusiveAppendEventsChain.then(async () => {
      if (events.length === 0) {
        return []
      }
      await new Promise((resolve) => setImmediate(resolve)) // edge case for sync setup, see 'can execute after effect' test

      const processedEvents = events.map(({ sealedPayload, ...rawEvent }) => {
        const event: AppendableEvent = structuredClone(rawEvent)
        if (params.postProcessEvent) {
          const wrappedEvent = wrappedEventBuilder(event) as WrappedEvent<any>
          const { aggregateRoot } = aggregatRootsByEvents.get(event.type)!
          const processedEvent = unwrapEvent(
            params.postProcessEvent(
              wrappedEvent,
              aggregateRoot as unknown as Root,
            ),
          )
          Object.assign(event, processedEvent)
        }

        // Store the ciphertext the aggregate already folded, so its state
        // matches a later replay. Only a payload changed by postProcessEvent
        // is encrypted anew.
        if (
          sealedPayload !== undefined &&
          deepEqual(event.payload, rawEvent.payload)
        ) {
          event.sealedPayload = sealedPayload
        }

        return event
      })

      // after postProcessEvent: the driver only ever receives ciphertext
      await Promise.all(
        processedEvents.map(async (event) => {
          const { sealedPayload, ...plainEvent } = event
          delete event.sealedPayload
          event.payload =
            sealedPayload !== undefined
              ? sealedPayload
              : await sealPayload(streamId, plainEvent)
        }),
      )

      return params.appendEvents(streamId, processedEvents, expectedVersion)
    })

    // Advance the serialization chain but swallow this operation's outcome so a
    // rejection is delivered only to its own caller. Chaining the next append
    // onto a rejected promise would skip its callback and re-propagate the stale
    // error, permanently poisoning every subsequent append for the life of the
    // process (a single ConcurrencyError would take down all writes).
    exclusiveAppendEventsChain = result.then(
      () => undefined,
      () => undefined,
    )

    return result
  }

  for (const aggregateRoot of params.aggregateRoots as unknown as InternalAggregateRootApi[]) {
    aggregateRoot.eventTypes.forEach((eventType) => {
      aggregatRootsByEvents.set(eventType, {
        aggregateRoot,
        eventType,
      })
    })

    aggregateRoot.linkEventStore(
      loadSealedEvents,
      sealPayload,
      appendEvents,
      emitEvents,
      transaction,
      params.lock ?? lock(5000),
      params.aggregateRootSnapshot,
    )
  }

  const baseCreateProjection = buildProjectionCreator({
    loadEvents,
    checkpoint: params.checkpoint,
    snapshot: params.projectionSnapshot,
    onReplay: params.onProjectionReplay,
  })

  const baseCreateProcessManager = buildProcessManagerCreator({
    loadEvents,
    checkpoint: params.checkpoint,
    onRefresh: params.onProcessManagerRefresh,
  })

  const getRelatedStreamEvents = (
    handlers: EventHandlers<any>,
  ): StreamEvents[] => {
    const relatedStreamEvents = new Map<string, Set<string>>()
    for (const handlerName of Object.keys(handlers)) {
      const sanitizedHandlerName = handlerName.replace(/^(on|after)/, '')
      if (!aggregatRootsByEvents.has(sanitizedHandlerName)) {
        throw new Error(
          `event handler ${handlerName} has no corresponding event in any aggregate root`,
        )
      }
      const {
        aggregateRoot: { type: aggregateRootName },
        eventType,
      } = aggregatRootsByEvents.get(sanitizedHandlerName)!
      if (!relatedStreamEvents.has(aggregateRootName)) {
        relatedStreamEvents.set(aggregateRootName, new Set())
      }
      relatedStreamEvents.get(aggregateRootName)!.add(eventType)
    }

    return Array.from(relatedStreamEvents, ([stream, events]) => ({
      stream,
      events: Array.from(events),
    }))
  }

  // `null` stands for a global event handler, which receives every event
  const handlesEncryptedFields = (streamEvents: StreamEvents[] | null) =>
    streamEvents === null
      ? rootsWithEncryptedFields.length > 0
      : streamEvents.some(({ stream, events }) =>
          events.some((eventType) =>
            eventHasEncryptedFields(stream, eventType),
          ),
        )

  /**
   * Projection state may hold plaintext. Drops the snapshots of every
   * projection registered here that handles an encrypted field, so they are
   * rebuilt from events, where destroyed fields read as null. Idempotent.
   */
  const dropSnapshotsWithEncryptedFields = async () => {
    const snapshot = params.projectionSnapshot
    if (!snapshot) {
      return
    }
    await Promise.all(
      projections
        .entries()
        .filter(
          ([, projection]) =>
            projection.hasSnapshots() &&
            handlesEncryptedFields(projection.getRelatedStreamEvents()),
        )
        .map(([name]) => snapshot.delete({ projection: name })),
    )
  }

  const initialize = async () => {
    assertEncryptionConfigured()
    await keyManager?.start()
    initializing = true
    await Promise.all(
      projections.values().map((projection) => projection.init(true)),
    )
    await Promise.all(
      processManagers
        .values()
        .map((processManager) => processManager.init(true)),
    )
    resolveInitialized()
  }
  setImmediate(() => {
    if (allReplaying || params.autoInit === false) {
      return
    }

    // a missing encryption config surfaces on init(), isReady() and every
    // append instead of as an unhandled rejection here
    initialize().catch(() => {})
  })

  // A projection or process manager created after init started gets its
  // handlers from the builder chain that follows `createProjection(...)` /
  // `createProcessManager(...)`. `init` derives the events to catch up on
  // from those handlers, so it waits until the synchronous chain has run.
  // Live events that arrive meanwhile wait in `apply` until it has caught up.
  const catchUpLate = (internalApi: {
    init(catchUp: boolean): Promise<void>
  }) => {
    queueMicrotask(() => {
      internalApi.init(true)
    })
  }

  const api = {
    createProjection(name) {
      if (projections.has(name)) {
        throw new Error(`Projection ${name} is already registered`)
      }
      const api = baseCreateProjection(name)
      const internalApi = api as unknown as InternalProjection
      internalApi.setRelatedStreamEvents((handlers) =>
        getRelatedStreamEvents(handlers),
      )
      projections.set(name, internalApi)
      if (initializing) {
        catchUpLate(internalApi)
      }
      return api
    },
    createProcessManager(name, options) {
      if (processManagers.has(name)) {
        throw new Error(`Process Manager ${name} is already registered`)
      }
      const api = baseCreateProcessManager(name, options)

      const internalApi = api as unknown as InternalProcessManager
      internalApi.setRelatedStreamEvents((handlers) =>
        getRelatedStreamEvents(handlers),
      )
      processManagers.set(name, internalApi)
      if (initializing) {
        catchUpLate(internalApi)
      }
      return api
    },
    createEventListener(name) {
      if (eventListeners.has(name)) {
        throw new Error(`Event Listener ${name} is already registered`)
      }

      const api = createEventListener(name)

      const internalApi = api as unknown as InternalEventListener
      eventListeners.set(name, internalApi)
      return api
    },
    async isReady() {
      assertEncryptionConfigured()
      await initialized
      await Promise.all([
        ...projections.values().map((projection) => projection.isReady()),
        ...processManagers.values().map((projection) => projection.isReady()),
      ])
    },
    async rebuild() {
      assertEncryptionConfigured()
      allReplaying = true
      initializing = true
      const replayProjections = Array.from(projections.values()).filter(
        (projection) => projection.canReplay(),
      )
      const replayProcessManagers = Array.from(processManagers.values()).filter(
        (processManager) => processManager.hasState(),
      )

      await Promise.all([
        ...replayProjections.map((projection) => projection.init(false)),
        ...replayProcessManagers.map((projection) => projection.init(false)),
        ...replayProjections.map((projection) => projection.beginReplay()),
        ...replayProcessManagers.map((processManager) =>
          processManager.beginRefresh(),
        ),
      ])

      await withRefreshing(async () => {
        let index = 0
        for await (const event of loadEvents(null)) {
          index++
          await Promise.all([
            ...replayProjections.map((projection) =>
              projection.progressReplay(index, event),
            ),
            ...replayProcessManagers.map((processManager) =>
              processManager.progressRefresh(index, event, false),
            ),
            ...Array.from(eventListeners.values(), (listener) =>
              listener.apply(event),
            ),
          ])
          await Promise.all([
            ...replayProcessManagers.map((processManager) =>
              processManager.progressRefresh(index, event, true),
            ),
            ...Array.from(eventListeners.values(), (listener) =>
              listener.applyAfter(event),
            ),
          ])
        }
      })

      await Promise.all([
        ...replayProjections.map((projection) => projection.endReplay()),
        ...replayProcessManagers.map((processManager) =>
          processManager.endRefresh(),
        ),
      ])

      await Promise.all(
        projections.values().map(async (projection) => {
          if (!projection.canReplay()) {
            await projection.init(true)
          }
        }),
      )
      resolveInitialized()
    },
    async init() {
      if (initializing) {
        return api
      }
      await initialize()
      return api
    },
    getAggregateRoot(type) {
      return params.aggregateRoots.find(
        (aggregateRoot) => aggregateRoot.type === type,
      ) as any
    },
    async transaction(handler, options) {
      return transaction.run(handler, options)
    },
    async destroyKey(keyId) {
      if (!keyManager) {
        throw new Error(
          'Cannot destroy a key because the event store has no encryption configured.',
        )
      }
      // evicts the local cache and notifies other instances before resolving
      await keyManager.destroy(keyId)
      await dropSnapshotsWithEncryptedFields()
    },
    async decryptEvent(event) {
      assertEncryptionConfigured()
      if (!decryptor) {
        return event
      }
      const [decrypted] = await decryptor.decryptEvents([event])
      return decrypted!
    },
  } as EventStore<any, Root>

  return api
}
