# Webhooks & WebSockets — Interview Q&A + FastAPI Code Examples

> Clean Markdown version of your `webhooks-and-socker` notes with production-style FastAPI code examples for every concept.

---

## 1. Why Are WebSockets Better Than Long Polling and Short Polling?

### Short Polling
The client asks the server every X seconds: *"Any update?"*
- Most requests return no new data.
- ❌ Wastes bandwidth and CPU.
- ❌ High HTTP request/header overhead.

### Long Polling
The client sends an HTTP request, and the server holds it open until new data arrives or a timeout occurs.
- Better than short polling, **but**:
- ❌ Still creates repeated HTTP connections after every response.
- ❌ Harder to scale at high concurrency.
- ❌ Ties up server/worker resources holding open requests.

### WebSockets (The Real Advantage)
- A **single persistent, full-duplex** connection over TCP (upgraded once from HTTP via `101 Switching Protocols`).
- Server can push data **instantly** to the client without waiting for a request.
- No repeated HTTP handshake/header cycle.

> **Interview-ready answer:**  
> *"WebSockets are better because they establish a persistent, full-duplex connection. Unlike short or long polling, they don't repeatedly open HTTP connections, which reduces network overhead, latency, and server load. The server can push updates instantly instead of waiting for clients to ask."*

**Key words interviewers listen for:** `persistent connection`, `full-duplex`, `server push`, `lower latency`.

### Code Example: FastAPI WebSocket `ConnectionManager` (Per-User & Broadcast)

```python
from collections import defaultdict
from fastapi import FastAPI, WebSocket, WebSocketDisconnect

app = FastAPI()


class ConnectionManager:
    """Tracks active WebSocket connections per user_id."""

    def __init__(self) -> None:
        self.active_connections: dict[str, set[WebSocket]] = defaultdict(set)

    async def connect(self, user_id: str, websocket: WebSocket) -> None:
        await websocket.accept()
        self.active_connections[user_id].add(websocket)

    def disconnect(self, user_id: str, websocket: WebSocket) -> None:
        self.active_connections[user_id].discard(websocket)
        if not self.active_connections[user_id]:
            self.active_connections.pop(user_id, None)

    async def send_to_user(self, user_id: str, message: dict) -> None:
        """Push an event only to the relevant user's open sockets."""
        dead_sockets: list[WebSocket] = []
        for ws in list(self.active_connections.get(user_id, ())):
            try:
                await ws.send_json(message)
            except Exception:
                dead_sockets.append(ws)
        for ws in dead_sockets:
            self.disconnect(user_id, ws)


manager = ConnectionManager()


@app.websocket("/ws/{user_id}")
async def websocket_endpoint(websocket: WebSocket, user_id: str):
    # In production, verify a JWT token from query/headers before accepting
    await manager.connect(user_id, websocket)
    try:
        while True:
            # Keep connection alive / listen for client pings or messages
            _ = await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(user_id, websocket)
```

---

## 2. If a Webhook Comes From Stripe and 100 Users Are Connected via WebSockets, Should Stripe Talk to All 100 Users Directly?

### Short Answer
❌ **No.** Stripe should **never** talk directly to users' WebSockets.

### Why Not?
1. **Context:** Stripe doesn't know your users or which WebSocket belongs to which user—Stripe only knows your backend webhook URL.
2. **Security:** Exposing user WebSocket endpoints externally is a major security risk; you lose signature verification, authorization, and tenant isolation.
3. **Architecture:** **Webhooks are server-to-server** (`Stripe → FastAPI`), while **WebSockets are server-to-client** (`FastAPI → Browser`).

### Correct Flow
```text
Stripe
  ↓  (1 signed HTTP POST webhook)
Your Backend (FastAPI)
  ↓  (verify HMAC signature + business logic + lookup user_id)
WebSocket Manager
  ↓  (push only to the matching user_id)
Only relevant connected user(s)
```

> **Interview-ready answer:**  
> *"Stripe should only send a single signed webhook to our backend. Our server verifies the signature, processes the event, maps it to the right user/tenant, and pushes a WebSocket message only to that relevant connected client. This keeps security, control, and scalability intact."*

### Code Example: Signed Webhook → Fast Ack → Targeted WebSocket Push

```python
import hashlib
import hmac
import json
from fastapi import BackgroundTasks, FastAPI, Header, HTTPException, Request

WEBHOOK_SECRET = b"whsec_super_secret_key"


def verify_hmac_signature(payload: bytes, signature_header: str) -> None:
    expected = hmac.new(WEBHOOK_SECRET, payload, hashlib.sha256).hexdigest()
    # Always use compare_digest to prevent timing attacks
    if not hmac.compare_digest(expected, signature_header):
        raise HTTPException(status_code=401, detail="Invalid webhook signature")


async def process_stripe_event(event: dict) -> None:
    """Runs outside the HTTP response path so Stripe gets a fast 200 OK."""
    if event.get("type") == "payment_intent.succeeded":
        user_id = event["data"]["object"]["metadata"]["user_id"]
        amount = event["data"]["object"]["amount_received"]
        # Push ONLY to the user who paid (not all 100 connected users)
        await manager.send_to_user(
            user_id,
            {"event": "payment_succeeded", "amount": amount},
        )


@app.post("/webhooks/stripe")
async def stripe_webhook(
    request: Request,
    background_tasks: BackgroundTasks,
    x_signature: str = Header(...),
):
    raw_body = await request.body()
    verify_hmac_signature(raw_body, x_signature)

    event = json.loads(raw_body)
    background_tasks.add_task(process_stripe_event, event)
    return {"received": True}
```

---

## 3. What Might Break First If Your FastAPI App Receives 1,000 Webhooks Per Minute?

`1,000 webhooks/min` ≈ `~17 req/sec` average (with much higher burst spikes). This tests your **scaling & bottleneck instincts**.

### Likely Breaking Points (In Order)

1. **Database (Most common failure)**
   - Too many concurrent writes and row lock contention.
   - Slow queries or connection pool exhaustion (`QueuePool limit reached`).
   - Duplicate webhook retries creating race conditions if you don't enforce idempotency.
2. **Webhook Endpoint / Event Loop**
   - CPU spikes from heavy JSON parsing or blocking sync code inside `async def` saturating the event loop.
3. **Background Workers / Task Queue**
   - If downstream processing (DB writes, third-party APIs, emails) is slower than incoming rate, queue backlog grows and delays processing.
4. **WebSocket Broadcasting**
   - Sending too many messages at once, slow/dead clients blocking sequential `await ws.send_json(...)` loops, and memory pressure.
   - Multi-worker trap: If you run 4 Uvicorn workers, Worker 1 receives the webhook while the user's WebSocket lives on Worker 3 — solved via **Redis Pub/Sub**.

> **Interview-ready answer:**  
> *"The database or synchronous downstream processing would likely break first. At 1,000 webhooks per minute (especially during bursts), doing heavy DB work inside the HTTP handler causes lock contention, slow responses, and provider retries. The right pattern is: verify the HMAC signature, enforce idempotency with the `event_id`, push the payload onto a queue (Redis/Celery/RabbitMQ), and return `200 OK` immediately—then use Redis Pub/Sub if WebSocket servers run across multiple workers."*

### Code Example: Idempotency + Queue Pattern (Preventing Duplicate Retries)

```python
import json
from fastapi import HTTPException, Request

# Example using an async Redis client (redis.asyncio)
async def handle_webhook_safely(request: Request, redis, queue):
    raw_body = await request.body()
    event = json.loads(raw_body)
    event_id = event.get("id")
    if not event_id:
        raise HTTPException(status_code=400, detail="Missing event id")

    # Atomic idempotency check: only process each event_id once (24h TTL)
    is_new = await redis.set(f"webhook:seen:{event_id}", "1", nx=True, ex=86400)
    if not is_new:
        # Already processed or queued — return 200 so provider stops retrying
        return {"status": "duplicate_ignored"}

    # Enqueue to Celery / RabbitMQ / Redis Streams instead of doing heavy DB writes inline
    await queue.enqueue("process_webhook", event)
    return {"status": "queued"}
```

### Multi-Worker WebSocket Scaling (Redis Pub/Sub Pattern)

```python
# When Worker A receives the webhook, publish to Redis:
await redis.publish(f"ws:user:{user_id}", json.dumps({"event": "payment_succeeded"}))

# Each FastAPI worker runs a background listener subscribing to "ws:user:*"
# and forwards messages only to sockets held in its own local ConnectionManager.
```

---

## 4. Webhooks vs. WebSockets — Quick Comparison

| Feature | Webhooks | WebSockets |
|---|---|---|
| **Direction** | Server → Server | Server ↔ Client (Full-Duplex) |
| **Connection** | One-time HTTP `POST` | Persistent TCP/WS connection |
| **Use Case** | Event delivery (Stripe, GitHub, WhatsApp) | Real-time streaming (chat, live alerts) |
| **State** | Stateless | Stateful connection |
| **Reliability** | Provider retries via HTTP (`2xx` ack) | Client reconnect + heartbeat (`ping/pong`) |
| **Security** | HMAC signature (`compare_digest`) + timestamp check | JWT / session auth on handshake |
