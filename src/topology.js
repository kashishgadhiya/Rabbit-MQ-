const RETRY_DELAY_MS = Number(process.env.RABBITMQ_RETRY_DELAY_MS || 3000);

const EXCHANGES = {
  BOOKING: { name: 'booking.exchange', type: 'topic' },
  PAYMENT: { name: 'payment.exchange', type: 'direct' },
  FANOUT: { name: 'booking.fanout.exchange', type: 'fanout' },
  RETRY: { name: 'retry.exchange', type: 'direct' },
  DLX: { name: 'dlx.exchange', type: 'direct' },
};

const QUEUES = {
  PAYMENT: {
    name: 'payment.queue',
    options: {
      durable: true,
      arguments: {
        'x-dead-letter-exchange': EXCHANGES.DLX.name,
        'x-dead-letter-routing-key': 'payment.dlq',
      },
    },
    bindings: [
      { exchange: EXCHANGES.BOOKING.name, key: 'booking.created' },
      { exchange: EXCHANGES.PAYMENT.name, key: 'payment.process' },
    ],
  },
  PAYMENT_RETRY: {
    name: 'payment.retry.queue',
    options: {
      durable: true,
      arguments: {
        'x-message-ttl': RETRY_DELAY_MS,
        'x-dead-letter-exchange': EXCHANGES.PAYMENT.name,
        'x-dead-letter-routing-key': 'payment.process',
      },
    },
    bindings: [{ exchange: EXCHANGES.PAYMENT.name, key: 'payment.retry' }],
  },
  PAYMENT_DLQ: {
    name: 'payment.dlq',
    options: { durable: true },
    bindings: [{ exchange: EXCHANGES.DLX.name, key: 'payment.dlq' }],
  },

  INVENTORY: {
    name: 'inventory.queue',
    options: {
      durable: true,
      arguments: {
        'x-dead-letter-exchange': EXCHANGES.DLX.name,
        'x-dead-letter-routing-key': 'inventory.dlq',
      },
    },
    bindings: [
      { exchange: EXCHANGES.BOOKING.name, key: 'booking.created' },
      { exchange: EXCHANGES.BOOKING.name, key: 'booking.cancelled' },
      { exchange: EXCHANGES.RETRY.name, key: 'inventory.process' },
    ],
  },
  INVENTORY_RETRY: {
    name: 'inventory.retry.queue',
    options: {
      durable: true,
      arguments: {
        'x-message-ttl': RETRY_DELAY_MS,
        'x-dead-letter-exchange': EXCHANGES.RETRY.name,
        'x-dead-letter-routing-key': 'inventory.process',
      },
    },
    bindings: [{ exchange: EXCHANGES.RETRY.name, key: 'inventory.retry' }],
  },
  INVENTORY_DLQ: {
    name: 'inventory.dlq',
    options: { durable: true },
    bindings: [{ exchange: EXCHANGES.DLX.name, key: 'inventory.dlq' }],
  },

  NOTIFICATION: {
    name: 'notification.queue',
    options: {
      durable: true,
      arguments: {
        'x-dead-letter-exchange': EXCHANGES.DLX.name,
        'x-dead-letter-routing-key': 'notification.dlq',
      },
    },
    bindings: [
      { exchange: EXCHANGES.BOOKING.name, key: 'booking.created' },
      { exchange: EXCHANGES.BOOKING.name, key: 'booking.cancelled' },
      { exchange: EXCHANGES.FANOUT.name, key: '' },
      { exchange: EXCHANGES.RETRY.name, key: 'notification.process' },
    ],
  },
  NOTIFICATION_RETRY: {
    name: 'notification.retry.queue',
    options: {
      durable: true,
      arguments: {
        'x-message-ttl': RETRY_DELAY_MS,
        'x-dead-letter-exchange': EXCHANGES.RETRY.name,
        'x-dead-letter-routing-key': 'notification.process',
      },
    },
    bindings: [{ exchange: EXCHANGES.RETRY.name, key: 'notification.retry' }],
  },
  NOTIFICATION_DLQ: {
    name: 'notification.dlq',
    options: { durable: true },
    bindings: [{ exchange: EXCHANGES.DLX.name, key: 'notification.dlq' }],
  },

  AUDIT: {
    name: 'audit.queue',
    options: { durable: true },
    bindings: [{ exchange: EXCHANGES.FANOUT.name, key: '' }],
  },

  BOOKING_STATUS: {
    name: 'booking.status.queue',
    options: { durable: true },
    bindings: [
      { exchange: EXCHANGES.PAYMENT.name, key: 'payment.succeeded' },
      { exchange: EXCHANGES.PAYMENT.name, key: 'payment.failed' },
      { exchange: EXCHANGES.BOOKING.name, key: 'inventory.*' },
      { exchange: EXCHANGES.BOOKING.name, key: 'booking.cancelled' },
    ],
  },

  INVENTORY_RPC: {
    name: 'inventory.rpc.queue',
    options: { durable: true },
    bindings: [],
  },
};

async function setupTopology(channel) {
  for (const ex of Object.values(EXCHANGES)) {
    await channel.assertExchange(ex.name, ex.type, { durable: true });
  }

  for (const q of Object.values(QUEUES)) {
    await channel.assertQueue(q.name, q.options);
    for (const b of q.bindings) {
      await channel.bindQueue(q.name, b.exchange, b.key);
    }
  }
}

module.exports = { EXCHANGES, QUEUES, setupTopology };
