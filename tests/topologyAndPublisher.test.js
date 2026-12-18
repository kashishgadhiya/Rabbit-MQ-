const { EXCHANGES, QUEUES, setupTopology } = require('../src/topology');
const { connectRabbitMQ, publishEvent } = require('../src/rabbit');

describe('Topology, Publisher Confirms, and Connection', () => {
  test('setupTopology declares all 5 exchanges, queues, TTL/DLX args, and bindings', async () => {
    const channel = {
      assertExchange: jest.fn().mockResolvedValue({}),
      assertQueue: jest.fn().mockResolvedValue({}),
      bindQueue: jest.fn().mockResolvedValue({}),
    };

    await setupTopology(channel);

    expect(channel.assertExchange).toHaveBeenCalledWith('booking.exchange', 'topic', { durable: true });
    expect(channel.assertExchange).toHaveBeenCalledWith('payment.exchange', 'direct', { durable: true });
    expect(channel.assertExchange).toHaveBeenCalledWith('booking.fanout.exchange', 'fanout', { durable: true });
    expect(channel.assertExchange).toHaveBeenCalledWith('retry.exchange', 'direct', { durable: true });
    expect(channel.assertExchange).toHaveBeenCalledWith('dlx.exchange', 'direct', { durable: true });

    expect(channel.assertQueue).toHaveBeenCalledWith(
      QUEUES.PAYMENT.name,
      expect.objectContaining({
        durable: true,
        arguments: {
          'x-dead-letter-exchange': 'dlx.exchange',
          'x-dead-letter-routing-key': 'payment.dlq',
        },
      })
    );

    expect(channel.assertQueue).toHaveBeenCalledWith(
      QUEUES.PAYMENT_RETRY.name,
      expect.objectContaining({
        durable: true,
        arguments: expect.objectContaining({
          'x-dead-letter-exchange': 'payment.exchange',
          'x-dead-letter-routing-key': 'payment.process',
        }),
      })
    );

    expect(channel.bindQueue).toHaveBeenCalledWith(
      QUEUES.AUDIT.name,
      EXCHANGES.FANOUT.name,
      ''
    );
  });

  test('publishEvent publishes persistent JSON envelope and awaits ConfirmChannel waitForConfirms', async () => {
    const channel = {
      publish: jest.fn().mockReturnValue(true),
      waitForConfirms: jest.fn().mockResolvedValue(),
      once: jest.fn(),
    };

    const envelope = await publishEvent(channel, {
      exchange: EXCHANGES.BOOKING.name,
      routingKey: 'booking.created',
      data: { bookingId: 'BK-900' },
      correlationId: 'corr-900',
      messageId: 'msg-900',
    });

    expect(envelope).toMatchObject({
      eventId: 'msg-900',
      eventType: 'booking.created',
      correlationId: 'corr-900',
      data: { bookingId: 'BK-900' },
    });

    expect(channel.waitForConfirms).toHaveBeenCalledTimes(1);
    const [, , buffer, options] = channel.publish.mock.calls[0];
    expect(JSON.parse(buffer.toString('utf-8'))).toEqual(envelope);
    expect(options).toMatchObject({
      persistent: true,
      contentType: 'application/json',
      messageId: 'msg-900',
      correlationId: 'corr-900',
    });
  });

  test('connectRabbitMQ opens channels and closes cleanly', async () => {
    const fakeChannel = { close: jest.fn().mockResolvedValue() };
    const fakeConfirmChannel = { close: jest.fn().mockResolvedValue() };
    const fakeConn = {
      on: jest.fn(),
      createChannel: jest.fn().mockResolvedValue(fakeChannel),
      createConfirmChannel: jest.fn().mockResolvedValue(fakeConfirmChannel),
      close: jest.fn().mockResolvedValue(),
    };

    const rmq = await connectRabbitMQ({
      url: 'amqp://localhost',
      amqpLib: { connect: jest.fn().mockResolvedValue(fakeConn) },
    });

    expect(await rmq.createChannel()).toBe(fakeChannel);
    expect(await rmq.createConfirmChannel()).toBe(fakeConfirmChannel);
    expect(rmq.isConnected()).toBe(true);

    await rmq.close();
    expect(fakeConn.close).toHaveBeenCalledTimes(1);
  });
});
