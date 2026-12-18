const { randomUUID } = require('crypto');
const amqp = require('amqplib');

const RABBITMQ_URL =
  process.env.RABBITMQ_URL ||
  'amqp://stayflow:stayflow_secret@localhost:5672/stayflow';
const DEFAULT_PREFETCH = Number(process.env.RABBITMQ_PREFETCH || 10);
const DEFAULT_MAX_RETRIES = Number(process.env.RABBITMQ_MAX_RETRIES || 3);
const RPC_TIMEOUT_MS = Number(process.env.RABBITMQ_RPC_TIMEOUT_MS || 5000);

async function connectRabbitMQ({ url = RABBITMQ_URL, amqpLib = amqp, onReconnect } = {}) {
  let connection = null;
  let closing = false;
  let attempts = 0;

  async function open() {
    connection = await amqpLib.connect(url);
    attempts = 0;
    console.log('[RabbitMQ] Connected');

    connection.on('error', (err) => {
      console.error('[RabbitMQ] Connection error:', err.message);
    });

    connection.on('blocked', (reason) => {
      console.warn('[RabbitMQ] Connection blocked:', reason);
    });

    connection.on('unblocked', () => {
      console.log('[RabbitMQ] Connection unblocked');
    });

    connection.on('close', () => {
      connection = null;
      if (closing) return;
      const delay = Math.min(1000 * Math.pow(2, attempts), 30000);
      attempts += 1;
      console.warn(`[RabbitMQ] Disconnected. Reconnecting in ${delay}ms...`);
      const timer = setTimeout(async () => {
        if (closing) return;
        try {
          await open();
          if (onReconnect) await onReconnect(api);
        } catch (err) {
          console.error('[RabbitMQ] Reconnect failed:', err.message);
        }
      }, delay);
      if (typeof timer.unref === 'function') timer.unref();
    });

    return connection;
  }

  await open();

  const api = {
    isConnected: () => Boolean(connection),
    createChannel: () => connection.createChannel(),
    createConfirmChannel: () => connection.createConfirmChannel(),
    async close() {
      closing = true;
      if (connection) {
        await connection.close();
        connection = null;
      }
      console.log('[RabbitMQ] Connection closed');
    },
  };

  return api;
}

async function publishEvent(
  channel,
  { exchange, routingKey = '', eventType, data, correlationId = randomUUID(), messageId = randomUUID() }
) {
  const envelope = {
    eventId: messageId,
    eventType: eventType || routingKey,
    timestamp: new Date().toISOString(),
    correlationId,
    data,
  };

  const body = Buffer.from(JSON.stringify(envelope), 'utf-8');
  const ok = channel.publish(exchange, routingKey, body, {
    persistent: true,
    contentType: 'application/json',
    messageId,
    correlationId,
    type: envelope.eventType,
  });

  if (!ok) {
    await new Promise((resolve) => channel.once('drain', resolve));
  }

  if (typeof channel.waitForConfirms === 'function') {
    await channel.waitForConfirms();
  }

  return envelope;
}

async function consumeQueue(
  channel,
  {
    queue,
    prefetch = DEFAULT_PREFETCH,
    maxRetries = DEFAULT_MAX_RETRIES,
    retryExchange,
    retryRoutingKey,
    dlxExchange,
    dlqRoutingKey,
    processedIds = new Set(),
    handler,
  }
) {
  await channel.prefetch(prefetch);

  const { consumerTag } = await channel.consume(
    queue,
    async (msg) => {
      if (!msg) return;

      let event;
      try {
        event = JSON.parse(msg.content.toString('utf-8'));
      } catch (_err) {
        console.error(`[${queue}] Invalid JSON -> sending to DLQ`);
        channel.nack(msg, false, false);
        return;
      }

      const headers = msg.properties?.headers || {};
      const retryCount = Number(headers['x-retry-count'] || 0);
      const eventId = event.eventId || msg.properties?.messageId;
      const dedupKey = eventId ? `${queue}:${eventId}` : null;

      if (dedupKey && processedIds.has(dedupKey)) {
        console.warn(`[${queue}] Duplicate skipped: ${eventId}`);
        channel.ack(msg);
        return;
      }

      try {
        await handler(event, { retryCount });
        if (dedupKey) processedIds.add(dedupKey);
        channel.ack(msg);
      } catch (err) {
        const canRetry = err.retryable !== false && retryExchange && retryRoutingKey && retryCount < maxRetries;

        if (canRetry) {
          const nextRetry = retryCount + 1;
          console.warn(`[${queue}] Failed (${err.message}). Retry ${nextRetry}/${maxRetries} via TTL queue`);
          channel.publish(retryExchange, retryRoutingKey, msg.content, {
            persistent: true,
            contentType: 'application/json',
            messageId: eventId,
            correlationId: event.correlationId,
            headers: { ...headers, 'x-retry-count': nextRetry, 'x-last-error': err.message },
          });
          channel.ack(msg);
          return;
        }

        console.error(`[${queue}] Permanent failure / retries exhausted -> ${dlqRoutingKey || 'DLQ'}: ${err.message}`);
        if (dlxExchange && dlqRoutingKey) {
          channel.publish(dlxExchange, dlqRoutingKey, msg.content, {
            persistent: true,
            contentType: 'application/json',
            messageId: eventId,
            correlationId: event.correlationId,
            headers: {
              ...headers,
              'x-retry-count': retryCount,
              'x-last-error': err.message,
              'x-failed-at': new Date().toISOString(),
            },
          });
          channel.ack(msg);
        } else {
          channel.nack(msg, false, false);
        }
      }
    },
    { noAck: false }
  );

  return consumerTag;
}

async function createRpcClient(channel, { timeoutMs = RPC_TIMEOUT_MS } = {}) {
  const { queue: replyQueue } = await channel.assertQueue('', { exclusive: true });
  const pending = new Map();

  await channel.consume(
    replyQueue,
    (msg) => {
      if (!msg) return;
      const entry = pending.get(msg.properties?.correlationId);
      if (!entry) return;
      clearTimeout(entry.timer);
      pending.delete(msg.properties.correlationId);

      const data = JSON.parse(msg.content.toString('utf-8'));
      if (data?.error) entry.reject(new Error(data.error));
      else entry.resolve(data);
    },
    { noAck: true }
  );

  return {
    call(queueName, payload, correlationId = randomUUID()) {
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          pending.delete(correlationId);
          reject(new Error(`RPC timeout after ${timeoutMs}ms`));
        }, timeoutMs);

        pending.set(correlationId, { resolve, reject, timer });
        channel.sendToQueue(queueName, Buffer.from(JSON.stringify(payload)), {
          correlationId,
          replyTo: replyQueue,
          contentType: 'application/json',
        });
      });
    },
    close() {
      for (const entry of pending.values()) {
        clearTimeout(entry.timer);
        entry.reject(new Error('RPC client closed'));
      }
      pending.clear();
    },
  };
}

async function startRpcServer(channel, queueName, handler) {
  await channel.prefetch(10);
  const { consumerTag } = await channel.consume(
    queueName,
    async (msg) => {
      if (!msg) return;
      let response;
      try {
        const req = JSON.parse(msg.content.toString('utf-8'));
        response = await handler(req);
      } catch (err) {
        response = { error: err.message };
      }

      if (msg.properties?.replyTo) {
        channel.sendToQueue(
          msg.properties.replyTo,
          Buffer.from(JSON.stringify(response)),
          { correlationId: msg.properties.correlationId, contentType: 'application/json' }
        );
      }
      channel.ack(msg);
    },
    { noAck: false }
  );
  return consumerTag;
}

module.exports = {
  connectRabbitMQ,
  publishEvent,
  consumeQueue,
  createRpcClient,
  startRpcServer,
};
