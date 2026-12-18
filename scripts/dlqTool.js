require('dotenv').config();
const { EXCHANGES, QUEUES, setupTopology } = require('../src/topology');
const { connectRabbitMQ } = require('../src/rabbit');

const DLQ_TARGETS = {
  [QUEUES.PAYMENT_DLQ.name]: { exchange: EXCHANGES.PAYMENT.name, key: 'payment.process' },
  [QUEUES.INVENTORY_DLQ.name]: { exchange: EXCHANGES.RETRY.name, key: 'inventory.process' },
  [QUEUES.NOTIFICATION_DLQ.name]: { exchange: EXCHANGES.RETRY.name, key: 'notification.process' },
};

async function inspect(channel) {
  const rows = [];
  for (const name of Object.keys(DLQ_TARGETS)) {
    const info = await channel.checkQueue(name);
    rows.push({ queue: name, messages: info.messageCount, consumers: info.consumerCount });
  }
  console.table(rows);
}

async function replay(channel, targetQueue) {
  const list = targetQueue ? [targetQueue] : Object.keys(DLQ_TARGETS);
  for (const name of list) {
    const target = DLQ_TARGETS[name];
    if (!target) throw new Error(`Unknown DLQ: ${name}`);

    let count = 0;
    while (true) {
      const msg = await channel.get(name, { noAck: false });
      if (!msg) break;

      const headers = { ...(msg.properties?.headers || {}) };
      delete headers['x-last-error'];
      delete headers['x-failed-at'];
      headers['x-retry-count'] = 0;

      channel.publish(target.exchange, target.key, msg.content, {
        persistent: true,
        contentType: 'application/json',
        messageId: msg.properties?.messageId,
        correlationId: msg.properties?.correlationId,
        headers,
      });
      channel.ack(msg);
      count += 1;
    }
    console.log(`Replayed ${count} message(s) from ${name} -> ${target.exchange} (${target.key})`);
  }
}

async function main() {
  const [cmd = 'inspect', target] = process.argv.slice(2);
  const rmq = await connectRabbitMQ();
  try {
    const channel = await rmq.createChannel();
    await setupTopology(channel);
    if (cmd === 'inspect') await inspect(channel);
    else if (cmd === 'replay') await replay(channel, target);
    else console.error('Usage: node scripts/dlqTool.js [inspect|replay] [dlqName]');
  } finally {
    await rmq.close();
  }
}

main().catch((err) => {
  console.error('DLQ tool error:', err.message);
  process.exitCode = 1;
});
