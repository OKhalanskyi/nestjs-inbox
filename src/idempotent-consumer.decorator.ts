import { SetMetadata } from '@nestjs/common';
import { IDEMPOTENT_CONSUMER_METADATA } from './constants.js';
import type { IdempotentConsumerOptions } from './interfaces.js';

/**
 * Wraps a NestJS provider/controller method in `InboxService.runOnce(...)`:
 * - Executes once on first delivery and returns the handler's result.
 * - Skips execution and resolves `undefined` when already `'processed'`.
 * - Throws `InboxMessageInProgressError` when another live worker holds the lease.
 */
export function IdempotentConsumer<TArgs extends any[] = any[]>(
  options: IdempotentConsumerOptions<TArgs>,
): MethodDecorator {
  return SetMetadata(IDEMPOTENT_CONSUMER_METADATA, options);
}
