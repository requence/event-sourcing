/** A data key wrapped with a master key; drivers never see plaintext keys. */
export type WrappedKey = {
  wrapped: string
  /** Fingerprint of the master key that wrapped it, see `masterKeyId`. */
  masterKeyId: string
}

export interface KeyStore {
  /** The wrapped key, or null. Never creates a key. */
  get(keyId: string): Promise<WrappedKey | null>
  /** Inserts if absent. On conflict the first writer wins; returns the stored row. */
  putIfAbsent(keyId: string, key: WrappedKey): Promise<WrappedKey>
  /** Deletes the key. Must be idempotent. */
  destroy(keyId: string): Promise<void>
  /**
   * Records that a master key was seen. The first registration wins;
   * returns the stored time it was first seen.
   */
  registerMasterKey(masterKeyId: string, seenAt: Date): Promise<Date>
  /** The distinct master key IDs the stored keys are wrapped with. */
  masterKeyIdsInUse(): Promise<string[]>
  /**
   * Rewraps up to `limit` keys wrapped with one of the `from` master keys.
   * A key must only be updated while it is still wrapped with the master key
   * it was read with. Returns how many keys it handled; 0 means none are left
   * (or all remaining ones are being handled by another instance).
   */
  rewrap(
    from: string[],
    limit: number,
    rewrap: (keyId: string, key: WrappedKey) => WrappedKey,
  ): Promise<number>
}

/** Tells other instances that a key ID's key was destroyed. */
export interface KeyInvalidationBus {
  publish(keyId: string): Promise<void>
  /**
   * Delivers published key IDs to `handler`, including this instance's own.
   * Called again with the same handler if a previous call failed.
   */
  subscribe(handler: (keyId: string) => void): void | Promise<void>
}

/** Default bus for a single instance: nothing to tell. */
export function noopKeyInvalidation(): KeyInvalidationBus {
  return {
    async publish() {},
    subscribe() {},
  }
}
