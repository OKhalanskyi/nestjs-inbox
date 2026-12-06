import { randomUUID } from 'node:crypto';
import { DEFAULT_INBOX_TABLE } from '../constants.js';
import type { InboxClaimResult, InboxStore } from '../interfaces.js';

const IDENTIFIER_PART_RE = /^[a-zA-Z_][a-zA-Z0-9_]*$/;

export function quotePostgresTableName(tableName: string): string {
  const parts = tableName.split('.');
  if (
    parts.length < 1 ||
    parts.length > 2 ||
    parts.some((p) => !IDENTIFIER_PART_RE.test(p))
  ) {
    throw new Error(
      `Invalid PostgreSQL table identifier "${tableName}". Expected "table" or "schema.table".`,
    );
  }
  return parts.map((p) => `"${p}"`).join('.');
}

/**
 * Generates idempotent PostgreSQL DDL for the transactional inbox table and its expiry index.
 */
export function buildInboxTableSql(
  tableName: string = DEFAULT_INBOX_TABLE,
): string {
  const quotedTable = quotePostgresTableName(tableName);
  const indexName = `"idx_${tableName.replace('.', '_')}_expires_at"`;

  return [
    `CREATE TABLE IF NOT EXISTS ${quotedTable} (`,
    `  consumer TEXT NOT NULL,`,
    `  message_id TEXT NOT NULL,`,
    `  status TEXT NOT NULL,`,
    `  lock_token TEXT,`,
    `  expires_at TIMESTAMPTZ NOT NULL,`,
    `  processed_at TIMESTAMPTZ,`,
    `  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),`,
    `  PRIMARY KEY (consumer, message_id)`,
    `);`,
    `CREATE INDEX IF NOT EXISTS ${indexName}`,
    `  ON ${quotedTable} (expires_at ASC);`,
  ].join('\n');
}

export interface SqlQueryable {
  query<TRow = Record<string, unknown>>(
    sql: string,
    params?: readonly unknown[],
  ): Promise<{ rows: TRow[] }>;
}

export interface PrismaRawClientLike {
  $queryRawUnsafe<T = unknown>(query: string, ...values: unknown[]): Promise<T>;
}

export function createPrismaQueryable(client: PrismaRawClientLike): SqlQueryable {
  return {
    async query<TRow = Record<string, unknown>>(
      sql: string,
      params: readonly unknown[] = [],
    ): Promise<{ rows: TRow[] }> {
      const rows = await client.$queryRawUnsafe<TRow[]>(sql, ...params);
      return { rows };
    },
  };
}

export interface PostgresInboxStoreOptions {
  /** Default pool / connection used for `claim`, `release`, and `markProcessed` when `tx` is omitted. */
  db: SqlQueryable;
  /** Table name (`"inbox_messages"` or `"billing.inbox_messages"`). */
  tableName?: string;
}

interface RawClaimRow {
  status: 'in_progress' | 'processed';
  lock_token: string | null;
  claimed: boolean;
}

export class PostgresInboxStore implements InboxStore<SqlQueryable> {
  private readonly db: SqlQueryable;
  private readonly quotedTable: string;

  constructor(options: PostgresInboxStoreOptions) {
    this.db = options.db;
    this.quotedTable = quotePostgresTableName(
      options.tableName ?? DEFAULT_INBOX_TABLE,
    );
  }

  async claim(params: {
    consumer: string;
    messageId: string;
    leaseTtlMs: number;
    now?: Date;
  }): Promise<InboxClaimResult> {
    for (let attempt = 0; attempt < 2; attempt++) {
      const now = params.now ?? new Date();
      const expiresAt = new Date(now.getTime() + params.leaseTtlMs);
      const lockToken = randomUUID();

      const sql = [
        `WITH upserted AS (`,
        `  INSERT INTO ${this.quotedTable} (consumer, message_id, status, lock_token, expires_at, processed_at, updated_at)`,
        `  VALUES ($1, $2, 'in_progress', $3, $5::timestamptz, NULL, $4::timestamptz)`,
        `  ON CONFLICT (consumer, message_id) DO UPDATE`,
        `    SET status = 'in_progress',`,
        `        lock_token = EXCLUDED.lock_token,`,
        `        expires_at = EXCLUDED.expires_at,`,
        `        processed_at = NULL,`,
        `        updated_at = EXCLUDED.updated_at`,
        `    WHERE ${this.quotedTable}.expires_at <= $4::timestamptz`,
        `  RETURNING status, lock_token, TRUE AS claimed`,
        `)`,
        `SELECT status, lock_token, claimed FROM upserted`,
        `UNION ALL`,
        `SELECT status, lock_token, FALSE AS claimed`,
        `FROM ${this.quotedTable}`,
        `WHERE consumer = $1 AND message_id = $2`,
        `  AND NOT EXISTS (SELECT 1 FROM upserted)`,
        `LIMIT 1`,
      ].join('\n');

      const { rows } = await this.db.query<RawClaimRow>(sql, [
        params.consumer,
        params.messageId,
        lockToken,
        now,
        expiresAt,
      ]);

      const row = rows[0];
      if (!row) {
        continue;
      }

      if (row.claimed) {
        return { status: 'claimed', lockToken: row.lock_token ?? lockToken };
      }

      return row.status === 'processed'
        ? { status: 'processed' }
        : { status: 'in_progress' };
    }

    throw new Error(
      `Failed to claim inbox message "${params.messageId}" for consumer "${params.consumer}"`,
    );
  }

  async markProcessed(params: {
    consumer: string;
    messageId: string;
    lockToken: string;
    retentionTtlMs: number;
    tx?: SqlQueryable;
    now?: Date;
  }): Promise<boolean> {
    const runner = params.tx ?? this.db;
    const now = params.now ?? new Date();
    const expiresAt = new Date(now.getTime() + params.retentionTtlMs);

    const sql = [
      `UPDATE ${this.quotedTable}`,
      `SET status = 'processed',`,
      `    lock_token = NULL,`,
      `    processed_at = $4::timestamptz,`,
      `    expires_at = $5::timestamptz,`,
      `    updated_at = $4::timestamptz`,
      `WHERE consumer = $1`,
      `  AND message_id = $2`,
      `  AND status = 'in_progress'`,
      `  AND lock_token = $3`,
      `RETURNING message_id`,
    ].join('\n');

    const { rows } = await runner.query<{ message_id: string }>(sql, [
      params.consumer,
      params.messageId,
      params.lockToken,
      now,
      expiresAt,
    ]);
    return rows.length > 0;
  }

  async release(params: {
    consumer: string;
    messageId: string;
    lockToken: string;
  }): Promise<void> {
    const sql = [
      `DELETE FROM ${this.quotedTable}`,
      `WHERE consumer = $1`,
      `  AND message_id = $2`,
      `  AND status = 'in_progress'`,
      `  AND lock_token = $3`,
    ].join('\n');

    await this.db.query(sql, [
      params.consumer,
      params.messageId,
      params.lockToken,
    ]);
  }

  /** Removes expired inbox entries and returns the count of deleted rows. */
  async pruneExpired(now: Date = new Date()): Promise<number> {
    const sql = [
      `DELETE FROM ${this.quotedTable}`,
      `WHERE expires_at <= $1::timestamptz`,
      `RETURNING message_id`,
    ].join('\n');

    const { rows } = await this.db.query<{ message_id: string }>(sql, [now]);
    return rows.length;
  }
}
