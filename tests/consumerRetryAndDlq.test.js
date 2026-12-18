const { consumeQueue } = require('../src/rabbit');

function buildMockChannel() {
  let registeredHandler;
  return {
    prefetch: jest.fn().mockResolvedValue(),
    consume: jest.fn().mockImplementation((_q, cb) => {
      registeredHandler = cb;
      return Promise.resolve({ consumerTag: 'ctag-test' });
    }),
    publish: jest.fn().mockReturnValue(true),
    ack: jest.fn(),
    nack: jest.fn(),
    trigger: (msg) => registeredHandler(msg),
  };
}

describe('Consumer Manual Ack, Idempotency, TTL Retries, and DLQ', () => {
  test('skips duplicate eventId via processedIds and acks', async () => {
    const channel = buildMockChannel();
    const handler = jest.fn().mockResolvedValue();

    await consumeQueue(channel, {
      queue: 'payment.queue',
      prefetch: 5,
      handler,
    });

    const msg = {
      content: Buffer.from(JSON.stringify({ eventId: 'evt-1', data: { bookingId: 'BK-1' } })),
      properties: { messageId: 'evt-1', headers: {} },
    };

    await channel.trigger(msg);
    await channel.trigger(msg);

    expect(handler).toHaveBeenCalledTimes(1);
    expect(channel.ack).toHaveBeenCalledTimes(2);
  });

  test('routes malformed JSON to DLX via nack(requeue=false)', async () => {
    const channel = buildMockChannel();
    await consumeQueue(channel, {
      queue: 'payment.queue',
      handler: jest.fn(),
    });

    const badMsg = {
      content: Buffer.from('{not-json'),
      properties: { messageId: 'bad-1' },
    };
    await channel.trigger(badMsg);

    expect(channel.nack).toHaveBeenCalledWith(badMsg, false, false);
    expect(channel.ack).not.toHaveBeenCalled();
  });

  test('routes retryable failure to retryExchange until maxRetries, then DLQ', async () => {
    const channel = buildMockChannel();
    const err = new Error('Gateway timeout');
    err.retryable = true;

    await consumeQueue(channel, {
      queue: 'payment.queue',
      maxRetries: 2,
      retryExchange: 'payment.exchange',
      retryRoutingKey: 'payment.retry',
      dlxExchange: 'dlx.exchange',
      dlqRoutingKey: 'payment.dlq',
      handler: jest.fn().mockRejectedValue(err),
    });

    const firstAttempt = {
      content: Buffer.from(JSON.stringify({ eventId: 'evt-retry', data: {} })),
      properties: { messageId: 'evt-retry', headers: {} },
    };
    await channel.trigger(firstAttempt);

    expect(channel.publish).toHaveBeenLastCalledWith(
      'payment.exchange',
      'payment.retry',
      firstAttempt.content,
      expect.objectContaining({
        headers: expect.objectContaining({ 'x-retry-count': 1 }),
      })
    );
    expect(channel.ack).toHaveBeenCalledWith(firstAttempt);

    const exhaustedAttempt = {
      content: Buffer.from(JSON.stringify({ eventId: 'evt-retry', data: {} })),
      properties: { messageId: 'evt-retry', headers: { 'x-retry-count': 2 } },
    };
    await channel.trigger(exhaustedAttempt);

    expect(channel.publish).toHaveBeenLastCalledWith(
      'dlx.exchange',
      'payment.dlq',
      exhaustedAttempt.content,
      expect.objectContaining({
        headers: expect.objectContaining({
          'x-retry-count': 2,
          'x-last-error': 'Gateway timeout',
        }),
      })
    );
    expect(channel.ack).toHaveBeenCalledWith(exhaustedAttempt);
  });
});
