import 'reflect-metadata';
import { Test } from '@nestjs/testing';
import { describe, expect, it } from 'vitest';
import {
  InboxMessageInProgressError,
  InboxModule,
  InboxService,
} from '../src/index.js';

describe('InboxModule & InboxService.runOnce()', () => {
  it('executes handler once, skips processed duplicates, and isolates consumer groups', async () => {
    const moduleRef = await Test.createTestingModule({
      imports: [InboxModule.forRoot()],
    }).compile();

    const app = await moduleRef.init();
    const inbox = app.get(InboxService);

    let walletCredits = 0;
    let emailSends = 0;

    const first = await inbox.runOnce(
      { consumer: 'wallet.credit', messageId: 'evt_100' },
      async () => {
        walletCredits += 1;
        return { credited: 500 };
      },
    );
    expect(first).toEqual({ executed: true, result: { credited: 500 } });

    const duplicate = await inbox.runOnce(
      { consumer: 'wallet.credit', messageId: 'evt_100' },
      async () => {
        walletCredits += 1;
        return { credited: 500 };
      },
    );
    expect(duplicate).toEqual({ executed: false, reason: 'duplicate_processed' });
    expect(walletCredits).toBe(1);

    // Different consumer group processes the same event ID independently
    const otherConsumer = await inbox.runOnce(
      { consumer: 'notifications.receipt', messageId: 'evt_100' },
      async () => {
        emailSends += 1;
        return 'sent';
      },
    );
    expect(otherConsumer).toEqual({ executed: true, result: 'sent' });
    expect(emailSends).toBe(1);

    await app.close();
  });

  it('throws InboxMessageInProgressError on concurrent in-flight delivery and releases lease on error', async () => {
    const moduleRef = await Test.createTestingModule({
      imports: [
        InboxModule.forRootAsync({
          useFactory: () => ({ leaseTtlMs: 30_000 }),
        }),
      ],
    }).compile();

    const app = await moduleRef.init();
    const inbox = app.get(InboxService);

    let releaseHandler!: () => void;
    const gate = new Promise<void>((resolve) => {
      releaseHandler = resolve;
    });

    const inFlight = inbox.runOnce(
      { consumer: 'orders.fulfill', messageId: 'evt_inflight' },
      async () => {
        await gate;
        return 'ok';
      },
    );

    await new Promise((r) => setTimeout(r, 10));

    // Concurrent redelivery must NOT return duplicate_processed (must throw so broker keeps message unacked)
    await expect(
      inbox.runOnce(
        { consumer: 'orders.fulfill', messageId: 'evt_inflight' },
        async () => 'should-not-run',
      ),
    ).rejects.toThrow(InboxMessageInProgressError);

    releaseHandler();
    await expect(inFlight).resolves.toEqual({ executed: true, result: 'ok' });

    // Error inside handler releases lease so subsequent retry succeeds
    await expect(
      inbox.runOnce(
        { consumer: 'orders.fulfill', messageId: 'evt_transient_err' },
        async () => {
          throw new Error('Downstream timeout');
        },
      ),
    ).rejects.toThrow('Downstream timeout');

    const recovered = await inbox.runOnce(
      { consumer: 'orders.fulfill', messageId: 'evt_transient_err' },
      async () => 'recovered',
    );
    expect(recovered).toEqual({ executed: true, result: 'recovered' });

    await app.close();
  });
});
