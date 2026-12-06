import { Inject, Injectable, Optional } from '@nestjs/common';
import {
  DEFAULT_LEASE_TTL_MS,
  DEFAULT_RETENTION_TTL_MS,
  INBOX_OPTIONS,
  INBOX_STORE,
} from './constants.js';
import { InboxMessageInProgressError } from './errors.js';
import type {
  InboxClaimResult,
  InboxModuleOptions,
  InboxStore,
  RunOnceOptions,
  RunOnceOutcome,
} from './interfaces.js';

export interface InboxExecutionContext<TTx = unknown> {
  readonly lockToken: string;
  /**
   * Explicitly records completion inside an open database transaction `tx`
   * started inside the `runOnce` callback so domain writes and inbox state
   * commit atomically.
   */
  commitWithTransaction(tx: TTx): Promise<boolean>;
}

@Injectable()
export class InboxService<TTx = unknown> {
  constructor(
    @Inject(INBOX_STORE)
    private readonly store: InboxStore<TTx>,
    @Optional()
    @Inject(INBOX_OPTIONS)
    private readonly options: InboxModuleOptions = {},
  ) {}

  /**
   * Executes `handler` at most once per `(consumer, messageId)`:
   * - Already `processed`: skips `handler` and returns `{ executed: false, reason: 'duplicate_processed' }` (safe to ACK).
   * - Currently `in_progress` on another live worker: throws `InboxMessageInProgressError` (do NOT ACK yet).
   * - Handler throws: releases the `lockToken`-fenced lease so broker redeliveries can retry cleanly.
   */
  async runOnce<TResult>(
    runOptions: RunOnceOptions<TTx>,
    handler: (ctx: InboxExecutionContext<TTx>) => Promise<TResult> | TResult,
  ): Promise<RunOnceOutcome<TResult>> {
    const leaseTtlMs =
      runOptions.leaseTtlMs ?? this.options.leaseTtlMs ?? DEFAULT_LEASE_TTL_MS;
    const retentionTtlMs =
      runOptions.retentionTtlMs ??
      this.options.retentionTtlMs ??
      DEFAULT_RETENTION_TTL_MS;

    const claim: InboxClaimResult = await this.store.claim({
      consumer: runOptions.consumer,
      messageId: runOptions.messageId,
      leaseTtlMs,
    });

    if (claim.status === 'processed') {
      return { executed: false, reason: 'duplicate_processed' };
    }

    if (claim.status === 'in_progress') {
      throw new InboxMessageInProgressError(
        runOptions.consumer,
        runOptions.messageId,
      );
    }

    const { lockToken } = claim;
    let markedInsideCallback = false;

    const ctx: InboxExecutionContext<TTx> = {
      lockToken,
      commitWithTransaction: async (tx: TTx) => {
        const marked = await this.store.markProcessed({
          consumer: runOptions.consumer,
          messageId: runOptions.messageId,
          lockToken,
          retentionTtlMs,
          tx,
        });
        if (marked) {
          markedInsideCallback = true;
        }
        return marked;
      },
    };

    try {
      const result = await handler(ctx);
      if (!markedInsideCallback) {
        await this.store.markProcessed({
          consumer: runOptions.consumer,
          messageId: runOptions.messageId,
          lockToken,
          retentionTtlMs,
          tx: runOptions.tx,
        });
      }
      return { executed: true, result };
    } catch (error) {
      await this.store
        .release({
          consumer: runOptions.consumer,
          messageId: runOptions.messageId,
          lockToken,
        })
        .catch(() => undefined);
      throw error;
    }
  }
}
