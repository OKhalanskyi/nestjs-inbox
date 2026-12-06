import { randomUUID } from 'node:crypto';
import type { InboxClaimResult, InboxStore } from '../interfaces.js';

/**
 * Structural interface compatible directly with `ioredis` (`Redis` and `Cluster`).
 */
export interface RedisEvalClient {
  eval(
    script: string,
    numkeys: number,
    ...args: Array<string | number>
  ): Promise<unknown>;
}

export interface RedisInboxStoreOptions {
  /** Optional prefix prepended to all Redis keys. Default: `"inbox:"`. */
  keyPrefix?: string;
}

const CLAIM_LUA = `
local current = redis.call('GET', KEYS[1])
if not current then
  redis.call('SET', KEYS[1], ARGV[1], 'PX', tonumber(ARGV[2]))
  return { 'claimed' }
end
return { 'existing', current }
`;

const COMPLETE_LUA = `
local current = redis.call('GET', KEYS[1])
if not current then
  return 0
end
local data = cjson.decode(current)
if data.status == 'in_progress' and data.lockToken == ARGV[1] then
  redis.call('SET', KEYS[1], ARGV[2], 'PX', tonumber(ARGV[3]))
  return 1
end
return 0
`;

const RELEASE_LUA = `
local current = redis.call('GET', KEYS[1])
if not current then
  return 0
end
local data = cjson.decode(current)
if data.status == 'in_progress' and data.lockToken == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`;

interface StoredRedisInboxState {
  status: 'in_progress' | 'processed';
  lockToken?: string;
}

export class RedisInboxStore implements InboxStore<void> {
  private readonly keyPrefix: string;

  constructor(
    private readonly client: RedisEvalClient,
    options: RedisInboxStoreOptions = {},
  ) {
    this.keyPrefix = options.keyPrefix ?? 'inbox:';
  }

  async claim(params: {
    consumer: string;
    messageId: string;
    leaseTtlMs: number;
  }): Promise<InboxClaimResult> {
    const key = this.composeKey(params.consumer, params.messageId);
    const lockToken = randomUUID();
    const payload: StoredRedisInboxState = { status: 'in_progress', lockToken };

    const raw = (await this.client.eval(
      CLAIM_LUA,
      1,
      key,
      JSON.stringify(payload),
      Math.max(1, Math.ceil(params.leaseTtlMs)),
    )) as [string, string?];

    if (raw[0] === 'claimed') {
      return { status: 'claimed', lockToken };
    }

    const parsed = JSON.parse(raw[1]!) as StoredRedisInboxState;
    return parsed.status === 'processed'
      ? { status: 'processed' }
      : { status: 'in_progress' };
  }

  async markProcessed(params: {
    consumer: string;
    messageId: string;
    lockToken: string;
    retentionTtlMs: number;
  }): Promise<boolean> {
    const key = this.composeKey(params.consumer, params.messageId);
    const completedPayload: StoredRedisInboxState = { status: 'processed' };

    const updated = await this.client.eval(
      COMPLETE_LUA,
      1,
      key,
      params.lockToken,
      JSON.stringify(completedPayload),
      Math.max(1, Math.ceil(params.retentionTtlMs)),
    );
    return Number(updated) === 1;
  }

  async release(params: {
    consumer: string;
    messageId: string;
    lockToken: string;
  }): Promise<void> {
    const key = this.composeKey(params.consumer, params.messageId);
    await this.client.eval(RELEASE_LUA, 1, key, params.lockToken);
  }

  private composeKey(consumer: string, messageId: string): string {
    return `${this.keyPrefix}${consumer}:${messageId}`;
  }
}
