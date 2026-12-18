require('dotenv').config();
const express = require('express');
const { randomUUID } = require('crypto');
const { EXCHANGES, QUEUES, setupTopology } = require('./topology');
const { connectRabbitMQ, publishEvent, createRpcClient } = require('./rabbit');
const { startWorkers } = require('./workers');

const PORT = Number(process.env.PORT || 3000);

function createApp({
  bookings = new Map(),
  publishBooking,
  cancelBooking,
  checkAvailability,
  isConnected = () => true,
}) {
  const app = express();
  app.use(express.json());

  app.use((req, res, next) => {
    req.correlationId = req.header('x-correlation-id') || randomUUID();
    res.setHeader('x-correlation-id', req.correlationId);
    next();
  });

  app.get('/health', (_req, res) => {
    const up = isConnected();
    res.status(up ? 200 : 503).json({
      status: up ? 'ok' : 'degraded',
      rabbitmq: up ? 'connected' : 'disconnected',
    });
  });

  app.get('/api/rooms/:hotelId/availability', async (req, res, next) => {
    try {
      const result = await checkAvailability(
        {
          action: 'CHECK_AVAILABILITY',
          hotelId: req.params.hotelId,
          roomType: req.query.roomType || null,
        },
        req.correlationId
      );
      return res.json({ correlationId: req.correlationId, ...result });
    } catch (err) {
      return next(err);
    }
  });

  app.post('/api/bookings', async (req, res, next) => {
    try {
      const { hotelId, roomType, checkIn, checkOut, totalAmount, customer } = req.body || {};
      if (!hotelId || !roomType || !checkIn || !checkOut || typeof totalAmount !== 'number' || totalAmount <= 0 || !customer?.email) {
        return res.status(400).json({
          error: 'Required: hotelId, roomType, checkIn, checkOut, positive totalAmount, customer.email',
        });
      }

      const bookingId = req.body.bookingId || `BK-${randomUUID().slice(0, 8).toUpperCase()}`;
      const booking = {
        bookingId,
        hotelId,
        roomType,
        rooms: Number(req.body.rooms || 1),
        checkIn,
        checkOut,
        guests: Number(req.body.guests || 1),
        totalAmount,
        currency: req.body.currency || 'USD',
        customer: { name: customer.name || 'Guest', email: customer.email },
        simulateFailure: req.body.simulateFailure || null,
        status: 'PENDING',
        paymentStatus: 'PENDING',
        inventoryStatus: 'PENDING',
        createdAt: new Date().toISOString(),
        updatedAt: new Date().toISOString(),
        timeline: [{ step: 'booking.created', at: new Date().toISOString(), detail: 'Published to RabbitMQ' }],
      };

      bookings.set(bookingId, booking);
      const envelope = await publishBooking(booking, req.correlationId);

      console.log(`[API] Accepted ${bookingId} -> published booking.created (corr=${req.correlationId})`);
      return res.status(202).json({
        message: 'Booking accepted for async processing',
        bookingId,
        status: booking.status,
        correlationId: req.correlationId,
        eventId: envelope.eventId,
      });
    } catch (err) {
      return next(err);
    }
  });

  app.get('/api/bookings', (_req, res) => {
    const list = Array.from(bookings.values());
    res.json({ count: list.length, bookings: list });
  });

  app.get('/api/bookings/:bookingId', (req, res) => {
    const booking = bookings.get(req.params.bookingId);
    if (!booking) return res.status(404).json({ error: 'Booking not found' });
    return res.json(booking);
  });

  app.post('/api/bookings/:bookingId/cancel', async (req, res, next) => {
    try {
      const booking = bookings.get(req.params.bookingId);
      if (!booking) return res.status(404).json({ error: 'Booking not found' });
      if (booking.status === 'CANCELLED') return res.status(409).json({ error: 'Already cancelled' });

      booking.status = 'CANCELLED';
      booking.updatedAt = new Date().toISOString();
      booking.timeline.push({ step: 'booking.cancelled', at: booking.updatedAt, detail: 'Cancelled via API' });

      const envelope = await cancelBooking(booking, req.correlationId);
      return res.status(202).json({
        message: 'Cancellation published',
        bookingId: booking.bookingId,
        status: booking.status,
        correlationId: req.correlationId,
        eventId: envelope.eventId,
      });
    } catch (err) {
      return next(err);
    }
  });

  app.use((err, req, res, _next) => {
    console.error(`[API] Error (corr=${req.correlationId}):`, err.message);
    res.status(500).json({ error: err.message, correlationId: req.correlationId });
  });

  return app;
}

if (require.main === module) {
  const bookings = new Map();
  let rmq;
  let confirmChannel;
  let workerChannel;
  let rpcChannel;
  let rpcClient;
  let workerHandle;
  let server;
  let shuttingDown = false;

  const setup = async () => {
    confirmChannel = await rmq.createConfirmChannel();
    await setupTopology(confirmChannel);
    workerChannel = await rmq.createChannel();
    rpcChannel = await rmq.createChannel();
    rpcClient = await createRpcClient(rpcChannel);
    workerHandle = await startWorkers({ channel: workerChannel, confirmChannel, bookings });
  };

  const shutdown = async () => {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log('[API] Graceful shutdown...');
    if (server) await new Promise((resolve) => server.close(resolve));
    if (workerHandle) await workerHandle.stop();
    if (rpcClient) rpcClient.close();
    if (rmq) await rmq.close();
    process.exit(0);
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);

  (async () => {
    rmq = await connectRabbitMQ({ onReconnect: setup });
    await setup();

    const app = createApp({
      bookings,
      publishBooking: (booking, correlationId) =>
        publishEvent(confirmChannel, {
          exchange: EXCHANGES.BOOKING.name,
          routingKey: 'booking.created',
          eventType: 'booking.created',
          data: booking,
          correlationId,
        }),
      cancelBooking: (booking, correlationId) =>
        publishEvent(confirmChannel, {
          exchange: EXCHANGES.BOOKING.name,
          routingKey: 'booking.cancelled',
          eventType: 'booking.cancelled',
          data: booking,
          correlationId,
        }),
      checkAvailability: (payload, correlationId) =>
        rpcClient.call(QUEUES.INVENTORY_RPC.name, payload, correlationId),
      isConnected: () => rmq.isConnected(),
    });

    server = app.listen(PORT, () => {
      console.log(`[API] StayFlow ready on http://localhost:${PORT}`);
    });
  })().catch((err) => {
    console.error('[API] Failed to start:', err.message);
    process.exit(1);
  });
}

module.exports = { createApp };
