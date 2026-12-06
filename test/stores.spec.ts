import { Pool } from 'pg';
import { describe, expect, it } from 'vitest';
import {
  PostgresInboxStore,
  RedisInboxStore,
  buildInboxTableSql,
  createPrismaQueryable,
  quotePostgresTableName,
  type RedisEvalClient,
  type SqlQueryable,
} from '../src/index.js';

class FakeLuaRedis implements RedisEvalClient {
  private readonly store = new Map<string, { val: string; exp: number }>();

  async eval(
    script: string,
    _numkeys: number,
    ...args: Array<string | number>
  ): Promise<unknown> {
    const key = String(args[0]);
    const now = Date.now();
    const entry = this.store.get(key);
    const activeVal = entry && entry.exp > now ? entry.val : undefined;
    if (entry && entry.exp <= now) this.store.delete(key);

    if (script.includes("return { 'claimed' }")) {
      if (!activeVal) {
        this.store.set(key, {
          val: String(args[1]),
          exp: now + Number(args[2]),
        });
        return ['claimed'];
      }
      return ['existing', activeVal];
    }

    if (!activeVal) return 0;
    const parsed = JSON.parse(activeVal) as { status: string; lockToken?: string };

    if (script.includes('ARGV[3]')) {
      if (parsed.status === 'in_progress' && parsed.lockToken === String(args[1])) {
        this.store.set(key, {
          val: String(args[2]),
          exp: now + Number(args[3]),
        });
        return 1;
      }
      return 0;
    }

    if (parsed.status === 'in_progress' && parsed.lockToken === String(args[1])) {
      this.store.delete(key);
      return 1;
    }
    return 0;
  }
}

describe('RedisInboxStore & PostgresInboxStore unit tests', () => {
  it('validates SQL identifiers and generates composite-PK DDL', () => {
    expect(quotePostgresTableName('inbox_messages')).toBe('"inbox_messages"');
    expect(quotePostgresTableName('events.inbox')).toBe('"events"."inbox"');
    expect(() => quotePostgresTableName('bad; DROP TABLE x')).toThrow(
      /Invalid PostgreSQL table identifier/,
    );

    const ddl = buildInboxTableSql('events.inbox');
    expect(ddl).toContain('PRIMARY KEY (consumer, message_id)');
  });

  it('fences stale lockTokens in RedisInboxStore', async () => {
    const store = new RedisInboxStore(new FakeLuaRedis());

    const c1 = await store.claim({
      consumer: 'orders',
      messageId: 'm1',
      leaseTtlMs: 30_000,
    });
    expect(c1.status).toBe('claimed');
    if (c1.status !== 'claimed') throw new Error('expected claimed');

    const c2 = await store.claim({
      consumer: 'orders',
      messageId: 'm1',
      leaseTtlMs: 30_000,
    });
    expect(c2).toEqual({ status: 'in_progress' });

    // Stale token rejected
    expect(
      await store.markProcessed({
        consumer: 'orders',
        messageId: 'm1',
        lockToken: 'stale-token',
        retentionTtlMs: 60_000,
      }),
    ).toBe(false);

    // Valid token marks processed
    expect(
      await store.markProcessed({
        consumer: 'orders',
        messageId: 'm1',
        lockToken: c1.lockToken,
        retentionTtlMs: 60_000,
      }),
    ).toBe(true);

    expect(
      await store.claim({
        consumer: 'orders',
        messageId: 'm1',
        leaseTtlMs: 30_000,
      }),
    ).toEqual({ status: 'processed' });
  });

  it('routes markProcessed through transactional Prisma adapter when tx is supplied', async () => {
    const txSqls: string[] = [];
    const poolSqls: string[] = [];

    const mockPool: SqlQueryable = {
      async query<TRow>(sql: string, params: readonly unknown[] = []) {
        poolSqls.push(sql);
        if (sql.includes('WITH upserted AS')) {
          return {
            rows: [
              {
                status: 'in_progress',
                lock_token: String(params[2]),
                claimed: true,
              },
            ] as TRow[],
          };
        }
        return { rows: [] };
      },
    };

    const prismaTx = createPrismaQueryable({
      async $queryRawUnsafe<T>(query: string): Promise<T> {
        txSqls.push(query);
        return [{ message_id: 'msg_1' }] as T;
      },
    });

    const store = new PostgresInboxStore({
      db: mockPool,
      tableName: 'billing.inbox_messages',
    });

    const claim = await store.claim({
      consumer: 'wallet.credit',
      messageId: 'msg_1',
      leaseTtlMs: 30_000,
    });
    expect(claim.status).toBe('claimed');
    if (claim.status !== 'claimed') throw new Error('expected claimed');

    const ok = await store.markProcessed({
      consumer: 'wallet.credit',
      messageId: 'msg_1',
      lockToken: claim.lockToken,
      retentionTtlMs: 86_400_000,
      tx: prismaTx,
    });

    expect(ok).toBe(true);
    expect(poolSqls).toHaveLength(1);
    expect(txSqls).toHaveLength(1);
    expect(txSqls[0]).toContain('UPDATE "billing"."inbox_messages"');
  });
});

describe.runIf(Boolean(process.env.TEST_DATABASE_URL))(
  'PostgresInboxStore live PostgreSQL integration',
  () => {
    it('enforces atomic single-winner claim under concurrent workers', async () => {
      const pool = new Pool({ connectionString: process.env.TEST_DATABASE_URL });
      const tableName = 'inbox_ci_live_messages';

      try {
        await pool.query(`DROP TABLE IF EXISTS "${tableName}"`);
        await pool.query(buildInboxTableSql(tableName));

        const store = new PostgresInboxStore({ db: pool, tableName });
        const results = await Promise.all(
          Array.from({ length: 5 }, () =>
            store.claim({
              consumer: 'payments.settled',
              messageId: 'evt_concurrent_1',
              leaseTtlMs: 30_000,
            }),
          ),
        );

        const winners = results.filter((r) => r.status === 'claimed');
        const inProgress = results.filter((r) => r.status === 'in_progress');
        expect(winners).toHaveLength(1);
        expect(inProgress).toHaveLength(4);

        const marked = await store.markProcessed({
          consumer: 'payments.settled',
          messageId: 'evt_concurrent_1',
          lockToken: winners[0]!.lockToken,
          retentionTtlMs: 60_000,
        });
        expect(marked).toBe(true);

        const replay = await store.claim({
          consumer: 'payments.settled',
          messageId: 'evt_concurrent_1',
          leaseTtlMs: 30_000,
        });
        expect(replay).toEqual({ status: 'processed' });
      } finally {
        await pool.end();
      }
    });
  },
);
