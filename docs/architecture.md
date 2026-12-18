# StayFlow Architecture & Line-by-Line Walkthrough

> **Interactive Diagram:** Open [docs/stayflow-architecture.html](stayflow-architecture.html) in any browser for the interactive 3-tab SVG topology viewer.  
> **Concept Reference:** See [docs/rabbitmq-concepts.md](rabbitmq-concepts.md) for exchange types, reliability guarantees, and interview talking points.

---

## Part 1: Visual Architecture (Mermaid Diagrams)

### 1. Event & Queue Flow

One booking fans out to payment, inventory, and notification in parallel. Results flow back as events, and `bookingStatusWorker` confirms the booking once **both** payment and inventory succeed. The final outcome is broadcast through the fanout exchange to notifications and audit.

```mermaid
flowchart LR
    API["HTTP POST /api/bookings (ConfirmChannel -> 202)"]
    BEX["booking.exchange (Topic)"]
    PQ["payment.queue (booking.created)"]
    IQ["inventory.queue (created / cancelled)"]
    NQ1["notification.queue (created / cancelled)"]
    PW(["paymentWorker"])
    IW(["inventoryWorker"])
    NW(["notificationWorker"])

    API --> BEX
    BEX --> PQ --> PW
    BEX --> IQ --> IW
    BEX --> NQ1 --> NW

    PEX["payment.exchange (Direct)"]
    BSQ["booking.status.queue (payment.* + inventory.*)"]
    BSW(["bookingStatusWorker (PENDING -> CONFIRMED / FAILED)"])
    FEX["booking.fanout.exchange (Fanout)"]
    NQ2["notification.queue"]
    AQ["audit.queue"]

    PW -->|"payment.succeeded / failed"| PEX
    IW -->|"inventory.reserved / failed"| BEX
    PEX --> BSQ
    BEX --> BSQ
    BSQ --> BSW
    BSW -->|"booking.confirmed / failed"| FEX
    FEX --> NQ2
    FEX --> AQ
```

### 2. Retry & Dead-Letter Queue (DLQ) Flow

Nobody consumes `payment.retry.queue`. RabbitMQ holds each failed message for `3000ms` (`x-message-ttl`), then dead-letters it back to `payment.exchange` (`payment.process`) → `payment.queue`, so **no Node.js timers are needed** and retries survive app restarts. Failures that are permanent, out of retries, or malformed JSON go to `payment.dlq` instead.

```mermaid
flowchart LR
    PQ["payment.queue (consumed by paymentWorker)"]
    PEX["payment.exchange (Direct)"]
    PRQ["payment.retry.queue (x-message-ttl: 3000ms, no consumer)"]
    DLX["dlx.exchange (Dead Letter Exchange)"]
    DLQ["payment.dlq (inspect / replay with dlqTool)"]

    PQ -->|"transient error"| PEX
    PEX -->|"payment.retry"| PRQ
    PRQ -->|"TTL expires -> dead-letter to payment.process"| PEX
    PEX -->|"payment.process"| PQ

    PQ -->|"retries exhausted / poison JSON (nack requeue=false)"| DLX
    DLX -->|"payment.dlq"| DLQ
```

### 3. RPC Availability Flow

Request-response over queues: each pending call is stored in a `Map` by `correlationId`, and the reply on the client's exclusive auto-delete reply queue resolves the matching Promise before the HTTP response is sent.

```mermaid
sequenceDiagram
    participant HTTP as "GET /api/rooms/:hotelId/availability (Express + RpcClient)"
    participant RPCQ as "inventory.rpc.queue"
    participant IW as "inventoryWorker (startRpcServer)"
    participant ReplyQ as "Exclusive Reply Queue (auto-delete, per client)"

    HTTP->>RPCQ: "1. call { action, hotelId } (correlationId + replyTo)"
    RPCQ->>IW: "2. consume request"
    IW->>ReplyQ: "3. sendToQueue(replyTo, answer, { correlationId })"
    ReplyQ->>HTTP: "4. match correlationId -> resolve Promise -> HTTP 200 JSON"
```

---

## Part 2: Episode-by-Episode, Line-by-Line Walkthrough

### Episode 1: The 5 Exchanges & How Routing Works ([src/topology.js](file:///d:/PROJECTS/Rabbit-MQ/src/topology.js))

Open **[src/topology.js](file:///d:/PROJECTS/Rabbit-MQ/src/topology.js#L3-L9)**:

| Line | Exchange | Type | Why It Exists |
|---|---|---|---|
| Line 4 | `booking.exchange` | **Topic** | Matches dot-separated patterns (`booking.created`, `booking.cancelled`, `inventory.*`) so multiple queues opt into only the lifecycle events they care about. |
| Line 5 | `payment.exchange` | **Direct** | Exact 1-to-1 key matching for payment commands (`payment.process`), retries (`payment.retry`), and payment results (`payment.succeeded`, `payment.failed`). |
| Line 6 | `booking.fanout.exchange` | **Fanout** | Ignores routing keys and broadcasts finalized booking outcomes to **every** bound queue (`notification.queue` and `audit.queue`). |
| Line 7 | `retry.exchange` | **Direct** | Routes delayed TTL retry messages back to `inventory.queue` and `notification.queue`. |
| Line 8 | `dlx.exchange` | **Direct** | Dead Letter Exchange routing permanently failed or corrupt messages into `payment.dlq`, `inventory.dlq`, and `notification.dlq`. |

#### How Queues Wire Retry & DLQ ([src/topology.js](file:///d:/PROJECTS/Rabbit-MQ/src/topology.js#L11-L42))
- **Lines 12–25 (`payment.queue`)**:
  - `durable: true` preserves queue metadata across restarts.
  - `x-dead-letter-exchange: 'dlx.exchange'` + `x-dead-letter-routing-key: 'payment.dlq'` means any rejected message (`nack(msg, false, false)`) goes straight to `payment.dlq`.
  - Bound to `booking.exchange` (`booking.created`) for new bookings AND `payment.exchange` (`payment.process`) for retried payments.
- **Lines 26–37 (`payment.retry.queue`)**:
  - Bound to `payment.exchange` (`payment.retry`) and has **no consumer**.
  - `x-message-ttl: 3000` holds failed messages for 3 seconds, then expires them into `payment.exchange` (`payment.process`) → right back into `payment.queue`.
- **Lines 135–146 (`setupTopology`)**: Asserts all exchanges, queues, and bindings idempotently on boot.

---

### Episode 2: Connection, Publisher Confirms, Consumer Engine & RPC ([src/rabbit.js](file:///d:/PROJECTS/Rabbit-MQ/src/rabbit.js))

- **Lines 11–71 (`connectRabbitMQ`)**:
  - Opens a single AMQP connection (`amqpLib.connect(url)`), logs `blocked`/`unblocked` broker memory alerts, and reconnects with exponential backoff (`1s → 2s → 4s ... 30s`) while calling `onReconnect` so consumers re-subscribe.
- **Lines 73–103 (`publishEvent`)**:
  - Wraps payload in `{ eventId, eventType, timestamp, correlationId, data }`.
  - Sets `persistent: true` (`deliveryMode: 2`) on line 87.
  - Handles backpressure via `'drain'` (lines 94–96) and awaits `channel.waitForConfirms()` (lines 98–100) so the API knows RabbitMQ accepted the message before returning `202`.
- **Lines 105–191 (`consumeQueue`)**:
  - Line 119: `await channel.prefetch(prefetch)` bounds in-flight unacknowledged messages.
  - Lines 126–133: Invalid JSON → `channel.nack(msg, false, false)` → DLQ.
  - Lines 138–144: Checks `processedIds` (`${queue}:${eventId}`) → skips duplicates (**Idempotency**).
  - Lines 146–149: Runs `handler`, marks `processedIds`, calls `channel.ack(msg)`.
  - Lines 151–165: Transient error with `retryCount < maxRetries` → republishes to `retryExchange` with `x-retry-count + 1` and `ack`s original.
  - Lines 167–184: Permanent failure or retries exhausted → publishes to `dlxExchange` -> `*.dlq` with `x-last-error` and `x-failed-at`.
- **Lines 193–265 (`createRpcClient` & `startRpcServer`)**:
  - Client creates an exclusive auto-delete reply queue (line 194), tracks pending calls by `correlationId` (lines 215–226), and resolves the matching Promise when the reply arrives (lines 197–211).
  - Server consumes `inventory.rpc.queue`, runs the handler, and calls `sendToQueue(msg.properties.replyTo, ...)` with the same `correlationId` (lines 253–260).

---

### Episode 3: Trace One Booking Step-by-Step ([src/server.js](file:///d:/PROJECTS/Rabbit-MQ/src/server.js) & [src/workers.js](file:///d:/PROJECTS/Rabbit-MQ/src/workers.js))

1. **Client sends `POST /api/bookings`** → [src/server.js](file:///d:/PROJECTS/Rabbit-MQ/src/server.js#L50-L94):
   - Lines 20–24 attach a `correlationId` (`x-correlation-id` header or generated UUID).
   - Line 80 saves `{ status: 'PENDING', paymentStatus: 'PENDING', inventoryStatus: 'PENDING' }` in `bookings`.
   - Lines 81 & 178–185 publish `booking.created` to **`booking.exchange` (Topic)** over `confirmChannel` and return **`202 Accepted`**.
2. **`booking.exchange` routes `booking.created` to 3 queues in parallel**:
   - `payment.queue` → `createPaymentHandler` ([src/workers.js](file:///d:/PROJECTS/Rabbit-MQ/src/workers.js#L20-L77)) checks `chargedBookings`, charges the booking, and publishes `payment.succeeded` to **`payment.exchange` (Direct)**.
   - `inventory.queue` → `createInventoryHandlers` ([src/workers.js](file:///d:/PROJECTS/Rabbit-MQ/src/workers.js#L79-L152)) deducts room stock and publishes `inventory.reserved` to **`booking.exchange` (Topic)**.
   - `notification.queue` → sends the initial booking-received email/SMS log.
3. **`booking.status.queue` aggregates results** → [src/workers.js](file:///d:/PROJECTS/Rabbit-MQ/src/workers.js#L154-L281):
   - Receives `payment.succeeded` (from `payment.exchange`) and `inventory.reserved` (from `booking.exchange` via `inventory.*`).
   - `applyStatusEvent` (lines 154–192) flips `status` to `'CONFIRMED'` once **both** succeed (or `'FAILED'` if either fails), returning `finalOutcome`.
   - Lines 269–275 publish `booking.confirmed` to **`booking.fanout.exchange` (Fanout)**.
4. **Fanout broadcasts to 2 queues simultaneously**:
   - `notification.queue` sends the final confirmation email/SMS.
   - `audit.queue` writes an independent audit log entry.
5. **Graceful shutdown** ([src/server.js](file:///d:/PROJECTS/Rabbit-MQ/src/server.js#L158-L170)):
   - On `SIGINT` / `SIGTERM`, stops Express, cancels consumer tags (`workerHandle.stop()`), closes `rpcClient`, and closes the RabbitMQ connection cleanly.
