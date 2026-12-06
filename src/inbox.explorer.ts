import { Inject, Injectable, type OnModuleInit } from '@nestjs/common';
import { MetadataScanner, ModulesContainer, Reflector } from '@nestjs/core';
import { IDEMPOTENT_CONSUMER_METADATA } from './constants.js';
import { InboxService } from './inbox.service.js';
import type { IdempotentConsumerOptions } from './interfaces.js';

const WRAPPED_METHOD = Symbol('INBOX_WRAPPED_METHOD');

@Injectable()
export class InboxExplorer implements OnModuleInit {
  constructor(
    @Inject(ModulesContainer)
    private readonly modulesContainer: ModulesContainer,
    @Inject(MetadataScanner)
    private readonly metadataScanner: MetadataScanner,
    @Inject(Reflector)
    private readonly reflector: Reflector,
    @Inject(InboxService)
    private readonly inbox: InboxService,
  ) {}

  onModuleInit(): void {
    for (const moduleRef of this.modulesContainer.values()) {
      for (const wrapper of moduleRef.providers.values()) {
        if (!wrapper.isDependencyTreeStatic()) {
          continue;
        }
        this.wrapInstance(wrapper.instance);
      }
      for (const wrapper of moduleRef.controllers.values()) {
        if (!wrapper.isDependencyTreeStatic()) {
          continue;
        }
        this.wrapInstance(wrapper.instance);
      }
    }
  }

  private wrapInstance(instance: unknown): void {
    if (!instance || typeof instance !== 'object') {
      return;
    }

    const prototype = Object.getPrototypeOf(instance);
    if (!prototype) {
      return;
    }

    const className = instance.constructor?.name || 'AnonymousConsumer';
    const methodNames = this.metadataScanner.getAllMethodNames(prototype);

    for (const methodName of methodNames) {
      const record = instance as Record<string, any>;
      const original = record[methodName];
      if (typeof original !== 'function' || original[WRAPPED_METHOD]) {
        continue;
      }

      const options = this.reflector.get<IdempotentConsumerOptions | undefined>(
        IDEMPOTENT_CONSUMER_METADATA,
        original,
      );
      if (!options) {
        continue;
      }

      const consumerName = options.consumer ?? `${className}.${methodName}`;
      const inbox = this.inbox;

      const wrapped = async function (this: unknown, ...args: unknown[]) {
        const messageId = String(options.messageId(...args)).trim();
        if (!messageId) {
          throw new Error(
            `@IdempotentConsumer("${consumerName}"): messageId extractor returned an empty ID`,
          );
        }

        const outcome = await inbox.runOnce(
          {
            consumer: consumerName,
            messageId,
            leaseTtlMs: options.leaseTtlMs,
            retentionTtlMs: options.retentionTtlMs,
          },
          () => original.apply(this, args),
        );

        return outcome.executed ? outcome.result : undefined;
      };

      for (const metaKey of Reflect.getMetadataKeys(original)) {
        const metaVal = Reflect.getMetadata(metaKey, original);
        Reflect.defineMetadata(metaKey, metaVal, wrapped);
      }
      Object.defineProperty(wrapped, WRAPPED_METHOD, { value: true });

      record[methodName] = wrapped;
    }
  }
}
