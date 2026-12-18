const { createRpcClient, startRpcServer } = require('../src/rabbit');
const { createPaymentHandler, createInventoryHandlers } = require('../src/workers');

describe('RPC Pattern, Payment Handler, and Inventory Handlers', () => {
  test('createRpcClient sends correlationId & replyTo and resolves matching RPC response', async () => {
    let replyConsumer;
    let serverConsumer;

    const clientChannel = {
      assertQueue: jest.fn().mockResolvedValue({ queue: 'amq.gen-reply-1' }),
      consume: jest.fn().mockImplementation((_q, cb) => {
        replyConsumer = cb;
        return Promise.resolve({ consumerTag: 'reply-tag' });
      }),
      sendToQueue: jest.fn().mockImplementation((_q, buf, props) => {
        serverConsumer({ content: buf, properties: props });
        return true;
      }),
    };

    const serverChannel = {
      prefetch: jest.fn().mockResolvedValue(),
      consume: jest.fn().mockImplementation((_q, cb) => {
        serverConsumer = cb;
        return Promise.resolve({ consumerTag: 'rpc-srv' });
      }),
      sendToQueue: jest.fn().mockImplementation((_replyTo, buf, props) => {
        replyConsumer({ content: buf, properties: props });
        return true;
      }),
      ack: jest.fn(),
    };

    await startRpcServer(serverChannel, 'inventory.rpc.queue', async (req) => ({
      hotelId: req.hotelId,
      available: 7,
    }));

    const rpcClient = await createRpcClient(clientChannel, { timeoutMs: 1000 });
    const res = await rpcClient.call('inventory.rpc.queue', {
      action: 'CHECK_AVAILABILITY',
      hotelId: 'HTL-MUM-101',
    });

    expect(res).toEqual({ hotelId: 'HTL-MUM-101', available: 7 });
    expect(serverChannel.ack).toHaveBeenCalledTimes(1);
    rpcClient.close();
  });

  test('createPaymentHandler succeeds on retry after transient_once and stays idempotent', async () => {
    const confirmChannel = {
      publish: jest.fn().mockReturnValue(true),
      waitForConfirms: jest.fn().mockResolvedValue(),
    };
    const handlePayment = createPaymentHandler(confirmChannel);

    const event = {
      eventId: 'e-pay-1',
      correlationId: 'corr-pay-1',
      data: {
        bookingId: 'BK-PAY-1',
        totalAmount: 250,
        simulateFailure: 'payment_transient_once',
      },
    };

    await expect(handlePayment(event, { retryCount: 0 })).rejects.toThrow(/503/);

    const tx = await handlePayment(event, { retryCount: 1 });
    expect(tx.bookingId).toBe('BK-PAY-1');
    expect(confirmChannel.publish).toHaveBeenCalledTimes(1);

    const tx2 = await handlePayment(event, { retryCount: 1 });
    expect(tx2.transactionId).toBe(tx.transactionId);
    expect(confirmChannel.publish).toHaveBeenCalledTimes(1);
  });

  test('createInventoryHandlers reserves rooms and releases them on cancellation', async () => {
    const confirmChannel = {
      publish: jest.fn().mockReturnValue(true),
      waitForConfirms: jest.fn().mockResolvedValue(),
    };
    const inventory = createInventoryHandlers(confirmChannel);

    expect(
      inventory.checkAvailability({ hotelId: 'HTL-MUM-101', roomType: 'EXECUTIVE_SUITE' })
        .availability.available
    ).toBe(4);

    await inventory.handleEvent({
      eventType: 'booking.created',
      correlationId: 'corr-inv',
      data: {
        bookingId: 'BK-INV-1',
        hotelId: 'HTL-MUM-101',
        roomType: 'EXECUTIVE_SUITE',
        rooms: 2,
      },
    });

    expect(
      inventory.checkAvailability({ hotelId: 'HTL-MUM-101', roomType: 'EXECUTIVE_SUITE' })
        .availability.available
    ).toBe(2);

    await inventory.handleEvent({
      eventType: 'booking.cancelled',
      correlationId: 'corr-inv',
      data: { bookingId: 'BK-INV-1' },
    });

    expect(
      inventory.checkAvailability({ hotelId: 'HTL-MUM-101', roomType: 'EXECUTIVE_SUITE' })
        .availability.available
    ).toBe(4);
  });
});
