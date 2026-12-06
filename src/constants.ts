export const INBOX_OPTIONS = Symbol('INBOX_OPTIONS');
export const INBOX_STORE = Symbol('INBOX_STORE');
export const IDEMPOTENT_CONSUMER_METADATA = Symbol('IDEMPOTENT_CONSUMER_METADATA');

export const DEFAULT_INBOX_TABLE = 'inbox_messages';
export const DEFAULT_LEASE_TTL_MS = 60_000;
export const DEFAULT_RETENTION_TTL_MS = 7 * 24 * 60 * 60 * 1_000; // 7 days
