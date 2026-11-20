/** A data key wrapped with the master key; drivers never see plaintext keys. */
export type WrappedKey = { wrapped: string; masterKeyVersion: number }

export interface KeyStore {
  /** The wrapped key, or null. Never creates a key. */
  get(subject: string): Promise<WrappedKey | null>
  /** Inserts if absent. On conflict the first writer wins; returns the stored row. */
  putIfAbsent(subject: string, key: WrappedKey): Promise<WrappedKey>
  /** Deletes the key. Must be idempotent. */
  destroy(subject: string): Promise<void>
}

/** Tells other instances that a subject's key was destroyed. */
export interface KeyInvalidationBus {
  publish(subject: string): Promise<void>
  subscribe(handler: (subject: string) => void): void | Promise<void>
}

/** Default bus for a single instance: nothing to tell. */
export function noopKeyInvalidation(): KeyInvalidationBus {
  return {
    async publish() {},
    subscribe() {},
  }
}
