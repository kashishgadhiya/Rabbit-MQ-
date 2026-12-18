# StayFlow – Simple Production-Level Node.js + RabbitMQ Project

A clean, easy-to-read **Node.js + Express + RabbitMQ** hotel reservation project designed specifically to learn production-grade RabbitMQ patterns without extra boilerplate.

Start RabbitMQ with Docker, run `npm start`, and read through just **4 clean files** in `src/`.

> **Visual & Walkthrough Guides:**
> - [docs/architecture.md](docs/architecture.md) — Architecture Mermaid diagrams + line-by-line code walkthrough
> - [docs/rabbitmq-concepts.md](docs/rabbitmq-concepts.md) — RabbitMQ concepts & interview notes
> - [docs/stayflow-architecture.html](docs/stayflow-architecture.html) — Interactive browser SVG architecture diagram

## Project Structure

```text
stayflow-rabbitmq/
├── src/
│   ├── topology.js      # All exchanges, queues, bindings, TTL retry & DLQ rules
│   ├── rabbit.js        # Connect/reconnect, publish (confirms), consume (retry/DLQ/idempotency), RPC
│   ├── workers.js       # Payment, Inventory (+ RPC), Notification, Audit, and Booking Status handlers
│   └── server.js        # Express REST API + starts RabbitMQ & workers + graceful shutdown
├── scripts/             # Load/failure simulation & DLQ inspect/replay CLI
├── tests/               # Jest unit & API tests
├── docs/                # Architecture diagrams & guides
├── docker-compose.yml   # RabbitMQ 3.13 Management container
└── package.json
```

## RabbitMQ Concepts Covered

| Concept | Where It Lives |
|---|---|
| **Topic Exchange** | `booking.exchange` routes `booking.created`, `booking.cancelled`, `inventory.*` |
| **Direct Exchange** | `payment.exchange`, `retry.exchange`, `dlx.exchange` |
| **Fanout Exchange** | `booking.fanout.exchange` broadcasts outcomes to `notification.queue` & `audit.queue` |
| **Durable Queues & Persistent Messages** | `durable: true` queues + `persistent: true` envelopes |
| **Publisher Confirms** | `createConfirmChannel()` + `waitForConfirms()` before HTTP `202` |
| **Manual Acknowledgement & Prefetch** | `{ noAck: false }`, `ack`/`nack`, `channel.prefetch(N)` |
| **TTL Retries & Dead Letter Exchange (DLQ)** | `*.retry.queue` (`x-message-ttl`) -> retry loop -> `*.dlq` |
| **Idempotency** | `processedIds` (`eventId` deduplication) + per-booking state guards |
| **Competing Consumers** | Run `npm run workers` in a 2nd terminal alongside `npm start` |
| **Correlation ID** | HTTP `x-correlation-id` -> AMQP `correlationId` -> console logs |
| **RPC Pattern** | `GET /api/rooms/:hotelId/availability` via `createRpcClient` + `startRpcServer` |
| **Graceful Shutdown** | `SIGINT`/`SIGTERM` cancels consumers and closes HTTP & RabbitMQ cleanly |

## Quick Start

### 1. Install Dependencies
```bash
npm install
```

### 2. Start RabbitMQ (Docker)
```bash
npm run infra:up
```
- AMQP Broker: `localhost:5672` (vhost `stayflow`)
- Management UI: `http://localhost:15672` (`stayflow` / `stayflow_secret`)

### 3. Start the App
```bash
npm start
```
*(Optional: run `npm run workers` in another terminal to watch **Competing Consumers** share the queues.)*

## Try the Patterns

### 1. Check Room Availability (RabbitMQ RPC)
```bash
curl http://localhost:3000/api/rooms/HTL-MUM-101/availability
```

### 2. Create a Booking (Async Event Flow)
```bash
curl -X POST http://localhost:3000/api/bookings \
  -H "Content-Type: application/json" \
  -d '{
    "hotelId": "HTL-MUM-101",
    "roomType": "DELUXE_OCEAN_VIEW",
    "rooms": 1,
    "checkIn": "2026-12-24",
    "checkOut": "2026-12-28",
    "totalAmount": 480,
    "customer": { "name": "Aarav Sharma", "email": "aarav@example.com" }
  }'
```
Then poll `GET http://localhost:3000/api/bookings/<bookingId>` to see `PENDING` -> `CONFIRMED` and the async `timeline`.

### 3. Test Self-Healing TTL Retry
Pass `"simulateFailure": "payment_transient_once"` — fails once -> waits 3s in `payment.retry.queue` -> succeeds on retry.

### 4. Test Dead Letter Queue (DLQ) & Replay
Pass `"simulateFailure": "payment_transient"` (exhausts 3 retries) or `"payment_permanent"` (immediate DLQ):
```bash
npm run dlq:inspect
npm run dlq:replay
```

### 5. Simulate Load & Mixed Failures
```bash
node scripts/simulateBookings.js --count=30 --mode=mixed
```

## Run Tests
```bash
npm test
```
