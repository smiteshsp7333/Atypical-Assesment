# Real-Time Order Updates (Postgres LISTEN/NOTIFY + WebSockets)

A backend service that pushes `orders` table changes to connected clients the
moment they happen — no polling.

## Problem

Clients need to know instantly when a row in `orders` is inserted, updated,
or deleted, without repeatedly asking the server "did anything change?".

## Approach

**Postgres triggers → `LISTEN`/`NOTIFY` → WebSocket broadcast.**

1. **Database layer (`schema.sql`)**
   A trigger fires automatically on every `INSERT`, `UPDATE`, and `DELETE` on
   `orders`. It packages the affected row as JSON and calls
   `pg_notify('orders_channel', payload)`. This happens *inside Postgres
   itself* — no application code is required to remember to publish an event,
   so it's impossible to change the table and forget to notify.

2. **Backend service (`server.js`)**
   A single, dedicated Postgres connection issues `LISTEN orders_channel` and
   stays open. Whenever `pg_notify` fires, Postgres pushes the payload down
   that same connection — this is a push mechanism, not a poll. The Node
   process receives it as an event and immediately **broadcasts it to every
   connected WebSocket client**. A newly-connecting client first gets a
   snapshot (`SELECT * FROM orders`) so it isn't blind until the next change.

3. **Client (`public/index.html`)**
   A plain browser page opens a WebSocket to the server and renders the
   `orders` table live, flashing rows as they change. No refresh, no polling
   loop — the UI updates the instant the server broadcasts.

### Why this approach (vs. alternatives)

| Option | Why not chosen as primary |
|---|---|
| Client polling (`setInterval` + REST) | Explicitly disallowed by the brief; wastes DB/network resources; update latency bounded by poll interval. |
| Application-level pub/sub only (emit event from app code on every write) | Fragile — any write path that bypasses the app's data layer (a script, an admin console, another service) silently skips the notification. Triggers guarantee correctness at the source. |
| Kafka/Debezium-style CDC (log-based, reads the WAL) | The "correct" answer at real enterprise scale (see Scalability below), but heavy infrastructure for this assignment's scope. Mentioned below as the natural next step. |
| MongoDB Change Streams | Would work equally well and is arguably simpler, but the brief allows either; Postgres was chosen for the strongest guarantee of trigger-based correctness and because it's relational, matching the given schema tightly. |

### Scalability & efficiency notes

- **No polling anywhere in the pipeline** — satisfies the core requirement
  directly; DB load is proportional to actual writes, not to client count or
  time.
- **One Postgres connection for LISTEN, regardless of client count** — 1,000
  WebSocket clients still cost the database exactly one listener connection;
  the fan-out to clients happens in the Node process, not the DB.
- **Payload size** — `pg_notify` has an 8 KB payload limit. For a wide table
  this could be exceeded; the mitigation is to send only the primary key in
  the NOTIFY payload and have the listener re-fetch the row, trading a small
  extra query for headroom. Kept as row-in-payload here since `orders` is
  small.
- **Multi-instance scaling** — if the backend needs to run as more than one
  process (for HA or load), a single `LISTEN` connection per process still
  works because Postgres broadcasts to *every* listener on the channel, so
  each instance gets every event and re-broadcasts to its own WebSocket
  clients. For very high fan-out, insert a message broker (Redis Pub/Sub) or
  move to log-based CDC (Debezium → Kafka) so delivery is decoupled from
  Postgres's own notification limits.
- **Reconnection** — the browser client auto-reconnects and re-requests a
  snapshot, so a dropped connection self-heals instead of silently missing
  updates.

## Project structure

```
orders-realtime/
├── schema.sql       # orders table + trigger + notify function
├── server.js        # Express + ws server, Postgres LISTEN client, REST helpers
├── package.json
├── public/
│   └── index.html   # live-updating browser client
└── README.md
```

## Prerequisites

- Node.js 18+
- PostgreSQL 13+ running locally (or update the connection config)

## Setup

1. **Create the database and schema**

   ```bash
   createdb ordersdb
   psql -d ordersdb -f schema.sql
   ```

2. **Install dependencies**

   ```bash
   npm install
   ```

3. **Configure connection (optional)**
   Defaults assume `localhost:5432`, user `postgres`, password `postgres`,
   database `ordersdb`. Override with environment variables if needed:

   ```bash
   export PGHOST=localhost
   export PGPORT=5432
   export PGUSER=postgres
   export PGPASSWORD=postgres
   export PGDATABASE=ordersdb
   ```

4. **Run the server**

   ```bash
   npm start
   ```

   You should see:
   ```
   Server running at http://localhost:3000
   Listening for Postgres notifications on "orders_channel"...
   ```

5. **Open the client**
   Visit `http://localhost:3000` in a browser. It will show an empty (or
   existing) orders table and update live.

## Testing it end-to-end

With the server running, make changes to `orders` from a second terminal —
either directly in SQL or through the REST helpers — and watch the browser
page update instantly.

**Via `psql`:**
```bash
psql -d ordersdb -c "INSERT INTO orders (customer_name, product_name, status) VALUES ('Rahul Sharma', 'Wireless Mouse', 'pending');"
psql -d ordersdb -c "UPDATE orders SET status = 'shipped' WHERE customer_name = 'Rahul Sharma';"
psql -d ordersdb -c "DELETE FROM orders WHERE customer_name = 'Rahul Sharma';"
```

**Via REST (also triggers the same DB trigger path):**
```bash
curl -X POST http://localhost:3000/orders \
  -H "Content-Type: application/json" \
  -d '{"customer_name":"Priya Verma","product_name":"Bluetooth Speaker","status":"pending"}'

curl -X PATCH http://localhost:3000/orders/1 \
  -H "Content-Type: application/json" \
  -d '{"status":"shipped"}'

curl -X DELETE http://localhost:3000/orders/1
```

Each of these appears in the browser page within milliseconds, and in the
in-page event log at the bottom.

## Design decisions worth calling out in an interview

- The trigger — not the application — is the single source of truth for
  "something changed." Any write path (this API, a script, another service,
  even a manual `psql` session) is covered automatically.
- `updated_at` is stamped by a `BEFORE` trigger so it's always accurate,
  even if a caller forgets to set it; the `NOTIFY` fires from a separate
  `AFTER` trigger so the payload reflects the row exactly as committed.
- The LISTEN connection is intentionally *not* taken from the connection
  pool — pooled connections get recycled, which would silently drop the
  subscription. It's a single, dedicated, long-lived client.
