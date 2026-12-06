# nestjs-inbox

[![npm version](https://img.shields.io/npm/v/@okhalanskyi/nestjs-inbox.svg)](https://www.npmjs.com/package/@okhalanskyi/nestjs-inbox)
[![CI](https://github.com/OKhalanskyi/nestjs-inbox/actions/workflows/ci.yml/badge.svg)](https://github.com/OKhalanskyi/nestjs-inbox/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](./LICENSE)

Transactional Inbox and idempotent message consumer module for NestJS — guarantee **at-most-once** side effects over **at-least-once** message brokers (AWS SQS, NATS JetStream, Kafka, RabbitMQ, BullMQ, and incoming webhooks) using PostgreSQL or Redis with lease fencing.

## Why

At-least-once brokers routinely redeliver messages after network blips, consumer rebalances, or visibility-timeout expirations. Naive `"SELECT processed -> run handler -> INSERT processed"` checks break under concurrent redeliveries or prematurely ACK messages that another worker is still processing:

- **Safe ACK vs NACK separation** — Already-completed duplicates return `{ executed: false, reason: 'duplicate_processed' }` (safe to ACK and delete from the queue), while concurrent redeliveries arriving while another replica is still executing throw `InboxMessageInProgressError` (so the broker keeps the message unacked in case the first replica crashes).
- **Atomic transactional completion (`PostgresInboxStore`)** — Call `await ctx.commitWithTransaction(tx)` inside your `pg` or Prisma transaction so your domain writes and the inbox `'processed'` marker commit atomically in a single PostgreSQL transaction.
- **Consumer-group isolation** — Composite `(consumer, message_id)` keys let multiple independent subscribers in the same service fan out over the same domain event ID without blocking one another.
- **Crash-safe leases + `lockToken` fencing** — Expired `in_progress` leases are reclaimed automatically if a worker pod dies mid-flight, while `lockToken` checks fence off zombie workers.
- **PostgreSQL, Redis & in-memory stores included** — Zero runtime dependencies beyond NestJS peerDependencies.

## Installation

```bash
npm install @okhalanskyi/nestjs-inbox
```

## Database Schema (PostgreSQL)

```ts
import { buildInboxTableSql } from '@okhalanskyi/nestjs-inbox';

console.log(buildInboxTableSql('inbox_messages'));
```

```sql
CREATE TABLE IF NOT EXISTS "inbox_messages" (
  consumer TEXT NOT NULL,
  message_id TEXT NOT NULL,
  status TEXT NOT NULL,
  lock_token TEXT,
  expires_at TIMESTAMPTZ NOT NULL,
  processed_at TIMESTAMPTZ,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (consumer, message_id)
);
CREATE INDEX IF NOT EXISTS "idx_inbox_messages_expires_at"
  ON "inbox_messages" (expires_at ASC);
```

## Quick Start

### 1. Register `InboxModule`

```ts
import { Module } from '@nestjs/common';
import { Pool } from 'pg';
import { InboxModule, PostgresInboxStore } from '@okhalanskyi/nestjs-inbox';

@Module({
  imports: [
    InboxModule.forRootAsync({
      inject: [Pool],
      useFactory: (pool: Pool) => ({
        store: new PostgresInboxStore({ db: pool, tableName: 'inbox_messages' }),
        leaseTtlMs: 60_000,
        retentionTtlMs: 7 * 24 * 60 * 60 * 1_000,
      }),
    }),
  ],
})
export class AppModule {}
```

### 2. Wrap SQS / NATS / Kafka Consumer Handlers with `inbox.runOnce()`

```ts
import { Injectable } from '@nestjs/common';
import {
  InboxMessageInProgressError,
  InboxService,
  createPrismaQueryable,
  type SqlQueryable,
} from '@okhalanskyi/nestjs-inbox';

@Injectable()
export class BillingEventsConsumer {
  constructor(
    private readonly inbox: InboxService<SqlQueryable>,
    private readonly prisma: PrismaService,
  ) {}

  async onInvoicePaidMessage(messageId: string, payload: InvoicePaidEvent): Promise<void> {
    try {
      const outcome = await this.inbox.runOnce(
        { consumer: 'ledger.credit-wallet', messageId },
        async (ctx) => {
          await this.prisma.$transaction(async (tx) => {
            await tx.wallet.update({
              where: { userId: payload.userId },
              data: { balance: { increment: payload.amountCents } },
            });

            // Commits 'processed' status atomically in the same DB transaction
            await ctx.commitWithTransaction(createPrismaQueryable(tx));
          });
        },
      );

      // Both `{ executed: true }` and `{ executed: false, reason: 'duplicate_processed' }`
      // are safe to ACK on the broker.
    } catch (err) {
      if (err instanceof InboxMessageInProgressError) {
        // Another worker is actively processing this message — do NOT ACK yet.
        throw err;
      }
      throw err;
    }
  }
}
```

## Declarative `@IdempotentConsumer()` Decorator

For consumers where you do not need manual transaction composition (`commitWithTransaction`), decorate any `@Injectable()` provider or controller method with `@IdempotentConsumer()`:

```ts
import { Injectable } from '@nestjs/common';
import { IdempotentConsumer } from '@okhalanskyi/nestjs-inbox';

@Injectable()
export class OrdersEventsConsumer {
  @IdempotentConsumer({
    consumer: 'orders.fulfill',
    messageId: (event: { eventId: string; orderId: string }) => event.eventId,
  })
  async onOrderPaid(event: { eventId: string; orderId: string }) {
    await this.fulfillmentService.ship(event.orderId);
  }
}
```

- First delivery executes `onOrderPaid` and marks `(consumer, messageId)` as `'processed'`.
- Duplicate processed deliveries skip the method body and resolve `undefined` (safe to ACK).
- Concurrent in-flight deliveries throw `InboxMessageInProgressError` (leave unacked).

## Redis Store Option

For stateless workers where idempotency state lives in Redis (`ioredis`):

```ts
import Redis from 'ioredis';
import { InboxModule, RedisInboxStore } from '@okhalanskyi/nestjs-inbox';

InboxModule.forRoot({
  store: new RedisInboxStore(new Redis(process.env.REDIS_URL!)),
});
```

## Delivery Semantics Matrix

| State of `(consumer, messageId)` | `inbox.runOnce()` Behavior | Broker Action |
| :--- | :--- | :--- |
| Unseen or expired `in_progress` lease | Claims with `lockToken`, executes handler, marks `processed` | **ACK** |
| Already `processed` (unexpired) | Skips handler, returns `{ executed: false, reason: 'duplicate_processed' }` | **ACK** (idempotent duplicate) |
| Active `in_progress` on another worker | Throws `InboxMessageInProgressError` | **NACK / Leave unacked** for visibility retry |
| Handler throws an error | Releases `lockToken`-fenced claim and rethrows error | **NACK / Retry** |

## Related Packages (NestJS Reliability Suite)

- [`@okhalanskyi/nestjs-idempotency`](https://github.com/OKhalanskyi/nestjs-idempotency) — **Inbound HTTP layer:** Atomic `Idempotency-Key` request deduplication & response replay for Express and Fastify (Redis & PostgreSQL).
- [`@okhalanskyi/nestjs-outbox`](https://github.com/OKhalanskyi/nestjs-outbox) — **Producer layer:** Transactional Outbox for NestJS & PostgreSQL (`FOR UPDATE SKIP LOCKED` relay, batch publishing, backoff & dead-lettering).
- [`@okhalanskyi/nestjs-inbox`](https://github.com/OKhalanskyi/nestjs-inbox) — **Consumer layer:** Transactional Inbox & idempotent message consumer for SQS, NATS JetStream, Kafka, and webhooks.

## License

[MIT](./LICENSE)
