# StayFlow Architecture

> **Interactive Diagram:** Open [docs/stayflow-architecture.html](stayflow-architecture.html) in a browser for the interactive 3-tab SVG topology viewer.  
> **Concept Reference:** See [docs/rabbitmq-concepts.md](rabbitmq-concepts.md) for exchange types, reliability guarantees, and interview notes.

---

## 1. Event & Queue Flow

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

---

## 2. Retry & Dead-Letter Queue (DLQ) Flow

Nobody consumes `payment.retry.queue`. RabbitMQ holds each failed message for `3000ms` (`x-message-ttl`), then dead-letters it back to `payment.exchange` (`payment.process`) → `payment.queue`, so **no Node.js timers are needed** and retries survive app restarts. Failures that are permanent, out of retries, or malformed JSON go to `payment.dlq` instead (and can be inspected or replayed with `scripts/dlqTool.js`).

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

*(The same TTL retry and DLQ pattern also protects `inventory.queue` and `notification.queue` via `retry.exchange` and `dlx.exchange`.)*

---

## 3. RPC Availability Flow

Request-response over queues: each pending call is stored by `correlationId`, and the reply on the client's exclusive auto-delete reply queue resolves the matching Promise before the HTTP response is sent.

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

## 4. Exchanges & Core Modules

### Exchanges ([`src/topology.js`](../src/topology.js))

| Exchange | Type | Role |
|---|---|---|
| `booking.exchange` | `topic` | Routes `booking.created`, `booking.cancelled`, and `inventory.*` events |
| `payment.exchange` | `direct` | Routes `payment.process`, `payment.retry`, `payment.succeeded`, and `payment.failed` |
| `booking.fanout.exchange` | `fanout` | Broadcasts `booking.confirmed` and `booking.failed` to `notification.queue` and `audit.queue` |
| `retry.exchange` | `direct` | Routes TTL-delayed retries for `inventory.queue` and `notification.queue` |
| `dlx.exchange` | `direct` | Routes permanently failed or corrupt messages to `*.dlq` |

### Core Files
- [`src/topology.js`](../src/topology.js) — Declares all exchanges, durable queues, bindings, TTL retry arguments, and DLX routing.
- [`src/rabbit.js`](../src/rabbit.js) — Connection management (exponential-backoff reconnect), persistent publishing with Publisher Confirms, `consumeQueue` (prefetch, manual ack, idempotency, retry, DLQ), and RPC client/server.
- [`src/workers.js`](../src/workers.js) — Payment, Inventory (+ RPC), Notification, Audit, and Booking Status handlers.
- [`src/server.js`](../src/server.js) — Express REST API, RabbitMQ startup, and graceful shutdown on `SIGINT`/`SIGTERM`.
