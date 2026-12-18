# RabbitMQ Concepts Reference & Interview Talking Points

## 1. Exchange Types Used
- **Topic (`booking.exchange`)**: Flexible pattern routing (`booking.created`, `inventory.*`). Ideal for domain events where consumers opt into specific event families.
- **Direct (`payment.exchange`, `retry.exchange`, `dlx.exchange`)**: Exact routing-key matching for point-to-point commands, retry routing, and dead-letter routing.
- **Fanout (`booking.fanout.exchange`)**: Broadcasts finalized booking outcomes to every bound queue (`notification.queue` and `audit.queue`) without caring about routing keys.

## 2. Reliability Guarantees
- **Publisher Confirms**: Standard `channel.publish()` is asynchronous fire-and-forget. Using `ConfirmChannel` + `waitForConfirms()` ensures RabbitMQ accepted and persisted the message before the API returns `202 Accepted`.
- **Durable Queues + Persistent Messages**: `durable: true` keeps queue metadata on disk; `persistent: true` (`deliveryMode: 2`) writes message payloads to disk.
- **Manual Ack + Prefetch**: `noAck: false` ensures unacknowledged messages are requeued if a worker crashes. `prefetch(N)` bounds in-flight messages per consumer so fast workers don't hoard messages or run out of memory.

## 3. Error Handling: Retry vs. Requeue vs. DLQ
- Never naively `nack(msg, false, true)` (immediate requeue) on errors: it creates a tight CPU-burning crash loop.
- **Malformed JSON (poison pill)**: `nack(msg, false, false)` sends it straight to `dlx.exchange` -> `*.dlq`.
- **Transient failure**: Republish to a `*.retry.queue` with `x-message-ttl` and `x-retry-count`. When TTL expires, RabbitMQ dead-letters it back to the work exchange.
- **Exhausted retries / permanent failure**: Route to `*.dlq` with `x-last-error` and `x-failed-at` headers for inspection and manual replay (`scripts/dlqTool.js`).

## 4. At-Least-Once Delivery & Idempotency
RabbitMQ guarantees **at-least-once** delivery (duplicates can happen on network drops or unacked crashes). Consumers must be **idempotent**: StayFlow deduplicates by `eventId` (`processedIds` set in `consumeQueue`) and checks domain state (`chargedBookings`, `reservations`) so redeliveries never double-charge or over-reserve.
