import { Module, type DynamicModule, type Provider } from '@nestjs/common';
import { MetadataScanner } from '@nestjs/core';
import { INBOX_OPTIONS, INBOX_STORE } from './constants.js';
import { InboxExplorer } from './inbox.explorer.js';
import { InboxService } from './inbox.service.js';
import type {
  InboxModuleAsyncOptions,
  InboxModuleOptions,
} from './interfaces.js';
import { MemoryInboxStore } from './stores/memory.store.js';

@Module({})
export class InboxModule {
  static forRoot(options: InboxModuleOptions = {}): DynamicModule {
    const isGlobal = options.isGlobal ?? true;

    const providers: Provider[] = [
      {
        provide: INBOX_OPTIONS,
        useValue: options,
      },
      {
        provide: INBOX_STORE,
        useFactory: (opts: InboxModuleOptions) =>
          opts.store ?? new MemoryInboxStore(),
        inject: [INBOX_OPTIONS],
      },
      MetadataScanner,
      InboxService,
      InboxExplorer,
    ];

    return {
      global: isGlobal,
      module: InboxModule,
      providers,
      exports: [INBOX_STORE, INBOX_OPTIONS, InboxService],
    };
  }

  static forRootAsync(options: InboxModuleAsyncOptions): DynamicModule {
    const isGlobal = options.isGlobal ?? true;

    const providers: Provider[] = [
      {
        provide: INBOX_OPTIONS,
        useFactory: options.useFactory,
        inject: options.inject ?? [],
      },
      {
        provide: INBOX_STORE,
        useFactory: (opts: InboxModuleOptions) =>
          opts.store ?? new MemoryInboxStore(),
        inject: [INBOX_OPTIONS],
      },
      MetadataScanner,
      InboxService,
      InboxExplorer,
    ];

    return {
      global: isGlobal,
      module: InboxModule,
      imports: options.imports ?? [],
      providers,
      exports: [INBOX_STORE, INBOX_OPTIONS, InboxService],
    };
  }
}
