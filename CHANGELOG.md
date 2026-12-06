# Changelog

## 0.2.0 (2026-12-06)

- Added `@IdempotentConsumer({ consumer?, messageId, leaseTtlMs?, retentionTtlMs? })` declarative method decorator and `InboxExplorer` (`OnModuleInit` provider/controller method wrapper preserving reflection metadata).
- Added Related Packages cross-links (`@okhalanskyi/nestjs-idempotency` and `@okhalanskyi/nestjs-outbox`).

## 0.1.0 (2026-12-06)

- Initial release with `InboxModule`, `InboxService.runOnce()` (with `commitWithTransaction(tx)`), `InboxMessageInProgressError`, `PostgresInboxStore`, `RedisInboxStore`, and `MemoryInboxStore`.
