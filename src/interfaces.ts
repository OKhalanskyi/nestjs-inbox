import type {
  InjectionToken,
  ModuleMetadata,
  OptionalFactoryDependency,
} from '@nestjs/common';

export type InboxClaimResult =
  | { status: 'claimed'; lockToken: string }
  | { status: 'in_progress' }
  | { status: 'processed' };

export interface InboxStore<TTx = unknown> {
  /**
   * Atomically claims `(consumer, messageId)` for processing if no unexpired
   * record exists (or if a previous `in_progress` lease expired).
   */
  claim(params: {
    consumer: string;
    messageId: string;
    leaseTtlMs: number;
    now?: Date;
  }): Promise<InboxClaimResult>;

  /**
   * Marks a claimed message as `processed` for `retentionTtlMs`, guarded by
   * `lockToken`. Supports passing an active database transaction `tx` so the
   * inbox completion commits atomically alongside domain writes.
   */
  markProcessed(params: {
    consumer: string;
    messageId: string;
    lockToken: string;
    retentionTtlMs: number;
    tx?: TTx;
    now?: Date;
  }): Promise<boolean>;

  /**
   * Releases an in-flight lease guarded by `lockToken` when a handler throws,
   * allowing broker redeliveries to retry immediately without waiting for
   * `leaseTtlMs` to expire.
   */
  release(params: {
    consumer: string;
    messageId: string;
    lockToken: string;
  }): Promise<void>;
}

export interface RunOnceOptions<TTx = unknown> {
  /** Logical consumer / handler group name (e.g. `"billing.invoice-paid"`). */
  consumer: string;
  /** Broker message ID or deterministic event deduplication ID. */
  messageId: string;
  /** Visibility lease duration while the handler runs. Default: `60000` ms. */
  leaseTtlMs?: number;
  /** How long processed message IDs stay recorded. Default: `7 days`. */
  retentionTtlMs?: number;
  /**
   * Optional transaction client forwarded to `store.markProcessed(...)` when
   * the caller manages its own DB transaction outside the handler callback.
   */
  tx?: TTx;
}

export type RunOnceOutcome<TResult> =
  | { executed: true; result: TResult }
  | { executed: false; reason: 'duplicate_processed' };

export interface IdempotentConsumerOptions<TArgs extends any[] = any[]> {
  /**
   * Logical consumer / handler group name. Defaults to `"${ClassName}.${methodName}"`.
   */
  consumer?: string;
  /**
   * Extracts the deterministic message/event ID from the method arguments.
   */
  messageId: (...args: TArgs) => string;
  /** Optional visibility lease TTL override in milliseconds. */
  leaseTtlMs?: number;
  /** Optional processed retention TTL override in milliseconds. */
  retentionTtlMs?: number;
}

export interface InboxModuleOptions {
  /** Backing persistence store (`PostgresInboxStore`, `RedisInboxStore`, or `MemoryInboxStore`). */
  store?: InboxStore<any>;
  /** Default in-flight visibility lease duration in milliseconds. Default: `60000`. */
  leaseTtlMs?: number;
  /** Default retention TTL for processed message IDs in milliseconds. Default: `604800000` (7d). */
  retentionTtlMs?: number;
  /** Register `InboxModule` globally across the NestJS app. Default: `true`. */
  isGlobal?: boolean;
}

export interface InboxModuleAsyncOptions extends Pick<ModuleMetadata, 'imports'> {
  isGlobal?: boolean;
  inject?: Array<InjectionToken | OptionalFactoryDependency>;
  useFactory: (
    ...args: any[]
  ) => Promise<InboxModuleOptions> | InboxModuleOptions;
}
