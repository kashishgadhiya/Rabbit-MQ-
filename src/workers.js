require('dotenv').config();
const { randomUUID } = require('crypto');
const { EXCHANGES, QUEUES, setupTopology } = require('./topology');
const { connectRabbitMQ, publishEvent, consumeQueue, startRpcServer } = require('./rabbit');

function createInventoryState() {
  return {
    'HTL-MUM-101': {
      DELUXE_OCEAN_VIEW: { total: 10, available: 10, ratePerNight: 120 },
      EXECUTIVE_SUITE: { total: 4, available: 4, ratePerNight: 240 },
      STANDARD_KING: { total: 15, available: 15, ratePerNight: 85 },
    },
    'HTL-DEL-202': {
      EXECUTIVE_SUITE: { total: 6, available: 6, ratePerNight: 210 },
      STANDARD_KING: { total: 20, available: 20, ratePerNight: 75 },
    },
  };
}

function createPaymentHandler(confirmChannel, chargedBookings = new Map()) {
  return async (event, { retryCount }) => {
    const { bookingId, totalAmount, currency = 'USD', simulateFailure } = event.data || {};
    if (!bookingId) {
      const err = new Error('Missing bookingId');
      err.retryable = false;
      throw err;
    }

    if (chargedBookings.has(bookingId)) {
      console.warn(`[Payment] Already charged ${bookingId}, skipping duplicate charge`);
      return chargedBookings.get(bookingId);
    }

    if (simulateFailure === 'payment_transient') {
      const err = new Error('Payment gateway timeout');
      err.retryable = true;
      throw err;
    }

    if (simulateFailure === 'payment_transient_once' && retryCount === 0) {
      const err = new Error('Payment gateway 503 on first try');
      err.retryable = true;
      throw err;
    }

    if (simulateFailure === 'payment_permanent') {
      await publishEvent(confirmChannel, {
        exchange: EXCHANGES.PAYMENT.name,
        routingKey: 'payment.failed',
        eventType: 'payment.failed',
        correlationId: event.correlationId,
        data: { bookingId, reason: 'CARD_DECLINED' },
      });
      const err = new Error('Card declined');
      err.retryable = false;
      throw err;
    }

    const tx = {
      transactionId: `TX-${randomUUID().slice(0, 8).toUpperCase()}`,
      bookingId,
      amount: totalAmount,
      currency,
    };
    chargedBookings.set(bookingId, tx);

    await publishEvent(confirmChannel, {
      exchange: EXCHANGES.PAYMENT.name,
      routingKey: 'payment.succeeded',
      eventType: 'payment.succeeded',
      correlationId: event.correlationId,
      data: tx,
    });
    console.log(`[Payment] Charged ${bookingId} -> ${tx.transactionId} (corr=${event.correlationId})`);
    return tx;
  };
}

function createInventoryHandlers(confirmChannel, rooms = createInventoryState(), reservations = new Map()) {
  function checkAvailability({ hotelId, roomType }) {
    const hotel = rooms[hotelId];
    if (!hotel) return { hotelId, found: false, rooms: {} };
    if (roomType) {
      return { hotelId, found: Boolean(hotel[roomType]), roomType, availability: hotel[roomType] || null };
    }
    return { hotelId, found: true, rooms: hotel };
  }

  async function handleEvent(event) {
    const { bookingId, hotelId, roomType, rooms: count = 1, simulateFailure } = event.data || {};

    if (event.eventType === 'booking.created') {
      if (simulateFailure === 'inventory_transient') {
        const err = new Error('Inventory lock timeout');
        err.retryable = true;
        throw err;
      }
      if (reservations.has(bookingId)) return reservations.get(bookingId);

      const stock = rooms[hotelId]?.[roomType];
      if (!stock || stock.available < count) {
        const reason = !stock ? 'UNKNOWN_ROOM' : 'INSUFFICIENT_INVENTORY';
        await publishEvent(confirmChannel, {
          exchange: EXCHANGES.BOOKING.name,
          routingKey: 'inventory.failed',
          eventType: 'inventory.failed',
          correlationId: event.correlationId,
          data: { bookingId, hotelId, roomType, rooms: count, reason },
        });
        console.warn(`[Inventory] Failed for ${bookingId}: ${reason}`);
        return null;
      }

      stock.available -= count;
      const resv = { bookingId, hotelId, roomType, count, status: 'RESERVED' };
      reservations.set(bookingId, resv);

      await publishEvent(confirmChannel, {
        exchange: EXCHANGES.BOOKING.name,
        routingKey: 'inventory.reserved',
        eventType: 'inventory.reserved',
        correlationId: event.correlationId,
        data: { bookingId, hotelId, roomType, rooms: count, remainingAvailable: stock.available },
      });
      console.log(`[Inventory] Reserved ${count}x ${roomType} for ${bookingId} (left=${stock.available})`);
      return resv;
    }

    if (event.eventType === 'booking.cancelled') {
      const existing = reservations.get(bookingId);
      if (!existing || existing.status === 'RELEASED') return null;

      const stock = rooms[existing.hotelId]?.[existing.roomType];
      if (stock) stock.available = Math.min(stock.total, stock.available + existing.count);
      existing.status = 'RELEASED';

      await publishEvent(confirmChannel, {
        exchange: EXCHANGES.BOOKING.name,
        routingKey: 'inventory.released',
        eventType: 'inventory.released',
        correlationId: event.correlationId,
        data: { bookingId, hotelId: existing.hotelId, roomType: existing.roomType, rooms: existing.count },
      });
      console.log(`[Inventory] Released rooms for cancelled booking ${bookingId}`);
      return existing;
    }

    return null;
  }

  return { checkAvailability, handleEvent };
}

function applyStatusEvent(bookings, event) {
  const bookingId = event.data?.bookingId;
  const booking = bookings.get(bookingId);
  if (!booking) return null;

  if (event.eventType === 'payment.succeeded') {
    booking.paymentStatus = 'SUCCEEDED';
    booking.timeline.push({ step: 'payment.succeeded', at: new Date().toISOString(), detail: event.data.transactionId });
  } else if (event.eventType === 'payment.failed') {
    booking.paymentStatus = 'FAILED';
    booking.timeline.push({ step: 'payment.failed', at: new Date().toISOString(), detail: event.data.reason });
  } else if (event.eventType === 'inventory.reserved') {
    booking.inventoryStatus = 'RESERVED';
    booking.timeline.push({ step: 'inventory.reserved', at: new Date().toISOString(), detail: `${event.data.rooms} room(s)` });
  } else if (event.eventType === 'inventory.failed') {
    booking.inventoryStatus = 'FAILED';
    booking.timeline.push({ step: 'inventory.failed', at: new Date().toISOString(), detail: event.data.reason });
  } else if (event.eventType === 'inventory.released') {
    booking.inventoryStatus = 'RELEASED';
    booking.timeline.push({ step: 'inventory.released', at: new Date().toISOString(), detail: `${event.data.rooms} room(s)` });
  } else if (event.eventType === 'booking.cancelled') {
    booking.status = 'CANCELLED';
    booking.timeline.push({ step: 'booking.cancelled', at: new Date().toISOString(), detail: 'Cancelled by customer' });
  }

  let finalOutcome = null;
  if (booking.status === 'PENDING') {
    if (booking.paymentStatus === 'FAILED' || booking.inventoryStatus === 'FAILED') {
      booking.status = 'FAILED';
      finalOutcome = 'booking.failed';
    } else if (booking.paymentStatus === 'SUCCEEDED' && booking.inventoryStatus === 'RESERVED') {
      booking.status = 'CONFIRMED';
      finalOutcome = 'booking.confirmed';
    }
  }

  booking.updatedAt = new Date().toISOString();
  return { booking, finalOutcome };
}

async function startWorkers({ channel, confirmChannel, bookings = null }) {
  const processedIds = new Set();
  const paymentHandler = createPaymentHandler(confirmChannel);
  const inventory = createInventoryHandlers(confirmChannel);

  const tags = [];

  tags.push(
    await consumeQueue(channel, {
      queue: QUEUES.PAYMENT.name,
      retryExchange: EXCHANGES.PAYMENT.name,
      retryRoutingKey: 'payment.retry',
      dlxExchange: EXCHANGES.DLX.name,
      dlqRoutingKey: 'payment.dlq',
      processedIds,
      handler: paymentHandler,
    })
  );

  tags.push(
    await consumeQueue(channel, {
      queue: QUEUES.INVENTORY.name,
      retryExchange: EXCHANGES.RETRY.name,
      retryRoutingKey: 'inventory.retry',
      dlxExchange: EXCHANGES.DLX.name,
      dlqRoutingKey: 'inventory.dlq',
      processedIds,
      handler: inventory.handleEvent,
    })
  );

  tags.push(
    await startRpcServer(channel, QUEUES.INVENTORY_RPC.name, async (req) => {
      if (req.action === 'CHECK_AVAILABILITY') {
        return inventory.checkAvailability(req);
      }
      throw new Error(`Unknown RPC action: ${req.action}`);
    })
  );

  tags.push(
    await consumeQueue(channel, {
      queue: QUEUES.NOTIFICATION.name,
      retryExchange: EXCHANGES.RETRY.name,
      retryRoutingKey: 'notification.retry',
      dlxExchange: EXCHANGES.DLX.name,
      dlqRoutingKey: 'notification.dlq',
      processedIds,
      handler: async (event) => {
        const email = event.data?.customer?.email || 'guest';
        console.log(`[Notification] Sent ${event.eventType} email/SMS to ${email} (booking=${event.data?.bookingId})`);
      },
    })
  );

  tags.push(
    await consumeQueue(channel, {
      queue: QUEUES.AUDIT.name,
      maxRetries: 0,
      processedIds,
      handler: async (event) => {
        console.log(`[Audit-Fanout] Recorded ${event.eventType} for ${event.data?.bookingId} (status=${event.data?.status})`);
      },
    })
  );

  if (bookings) {
    tags.push(
      await consumeQueue(channel, {
        queue: QUEUES.BOOKING_STATUS.name,
        maxRetries: 0,
        processedIds,
        handler: async (event) => {
          const result = applyStatusEvent(bookings, event);
          if (result?.finalOutcome) {
            await publishEvent(confirmChannel, {
              exchange: EXCHANGES.FANOUT.name,
              routingKey: '',
              eventType: result.finalOutcome,
              correlationId: event.correlationId,
              data: result.booking,
            });
            console.log(`[Status] Booking ${result.booking.bookingId} -> ${result.booking.status} (fanout sent)`);
          }
        },
      })
    );
  }

  console.log(`[Workers] ${tags.length} RabbitMQ consumers active`);

  return {
    async stop() {
      for (const tag of tags) {
        try {
          await channel.cancel(tag);
        } catch (_err) {}
      }
    },
  };
}

if (require.main === module) {
  let rmq;
  let channel;
  let workerHandle;
  let shuttingDown = false;

  const boot = async () => {
    rmq = await connectRabbitMQ({
      onReconnect: async (conn) => {
        channel = await conn.createChannel();
        const confirmChannel = await conn.createConfirmChannel();
        await setupTopology(confirmChannel);
        workerHandle = await startWorkers({ channel, confirmChannel });
      },
    });
    channel = await rmq.createChannel();
    const confirmChannel = await rmq.createConfirmChannel();
    await setupTopology(confirmChannel);
    workerHandle = await startWorkers({ channel, confirmChannel });
  };

  const shutdown = async () => {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log('[Workers] Graceful shutdown...');
    if (workerHandle) await workerHandle.stop();
    if (rmq) await rmq.close();
    process.exit(0);
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);

  boot().catch((err) => {
    console.error('[Workers] Fatal error:', err.message);
    process.exit(1);
  });
}

module.exports = {
  createPaymentHandler,
  createInventoryHandlers,
  applyStatusEvent,
  startWorkers,
};
