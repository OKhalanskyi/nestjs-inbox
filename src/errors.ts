/**
 * Thrown when an incoming message is currently being processed by another active
 * worker whose visibility lease has not expired yet.
 *
 * Message consumers (SQS, NATS JetStream, Kafka, RabbitMQ) should NOT acknowledge
 * the message when catching this error so the broker redelivers it if the first
 * worker crashes before completing.
 */
export class InboxMessageInProgressError extends Error {
  readonly consumer: string;
  readonly messageId: string;

  constructor(consumer: string, messageId: string) {
    super(
      `Inbox message "${messageId}" for consumer "${consumer}" is currently being processed by another worker`,
    );
    this.name = 'InboxMessageInProgressError';
    this.consumer = consumer;
    this.messageId = messageId;
  }
}
