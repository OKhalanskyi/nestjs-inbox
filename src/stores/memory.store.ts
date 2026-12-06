import { randomUUID } from 'node:crypto';
import type { InboxClaimResult, InboxStore } from '../interfaces.js';

interface MemoryInboxEntry {
  status: 'in_progress' | 'processed';
  lockToken: string | null;
  expiresAtMs: number;
}

export class MemoryInboxStore implements InboxStore<void> {
  private readonly entries = new Map<string, MemoryInboxEntry>();

  async claim(params: {
    consumer: string;
    messageId: string;
    leaseTtlMs: number;
    now?: Date;
  }): Promise<InboxClaimResult> {
    const key = this.composeKey(params.consumer, params.messageId);
    const nowMs = (params.now ?? new Date()).getTime();
    const existing = this.entries.get(key);

    if (existing && existing.expiresAtMs > nowMs) {
      return existing.status === 'processed'
        ? { status: 'processed' }
        : { status: 'in_progress' };
    }

    const lockToken = randomUUID();
    this.entries.set(key, {
      status: 'in_progress',
      lockToken,
      expiresAtMs: nowMs + params.leaseTtlMs,
    });
    return { status: 'claimed', lockToken };
  }

  async markProcessed(params: {
    consumer: string;
    messageId: string;
    lockToken: string;
    retentionTtlMs: number;
    now?: Date;
  }): Promise<boolean> {
    const key = this.composeKey(params.consumer, params.messageId);
    const nowMs = (params.now ?? new Date()).getTime();
    const existing = this.entries.get(key);

    if (
      !existing ||
      existing.status !== 'in_progress' ||
      existing.lockToken !== params.lockToken
    ) {
      return false;
    }

    this.entries.set(key, {
      status: 'processed',
      lockToken: null,
      expiresAtMs: nowMs + params.retentionTtlMs,
    });
    return true;
  }

  async release(params: {
    consumer: string;
    messageId: string;
    lockToken: string;
  }): Promise<void> {
    const key = this.composeKey(params.consumer, params.messageId);
    const existing = this.entries.get(key);
    if (
      existing &&
      existing.status === 'in_progress' &&
      existing.lockToken === params.lockToken
    ) {
      this.entries.delete(key);
    }
  }

  private composeKey(consumer: string, messageId: string): string {
    return `${consumer}:${messageId}`;
  }
}
