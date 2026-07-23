/**
 * server.js
 * ------------------------------------------------------------
 * Real-time order updates: Postgres LISTEN/NOTIFY -> WebSocket
 *
 * How it works:
 *  1. A dedicated, long-lived pg Client issues `LISTEN orders_channel`.
 *  2. Whenever a trigger in the DB fires `pg_notify('orders_channel', ...)`
 *     (see schema.sql), Postgres pushes that payload to us over the
 *     same connection — no polling, no wasted queries.
 *  3. We immediately fan that payload out to every connected
 *     WebSocket client.
 *  4. REST endpoints are provided only so you can trigger DB writes
 *     easily while testing; they are not part of the notification path.
 * ------------------------------------------------------------
 */

const express = require("express");
const http = require("http");
const { WebSocketServer } = require("ws");
const { Client, Pool } = require("pg");

const PORT = process.env.PORT || 3000;

const DB_CONFIG = {
  host: process.env.PGHOST || "localhost",
  port: process.env.PGPORT || 5432,
  user: process.env.PGUSER || "postgres",
  password: process.env.PGPASSWORD || "postgres",
  database: process.env.PGDATABASE || "ordersdb",
};

const app = express();
app.use(express.json());
app.use(express.static("public"));

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

// Pool for normal request/response queries (REST endpoints below).
const pool = new Pool(DB_CONFIG);

// Separate, single, persistent connection dedicated to LISTEN.
// A pooled connection must NOT be used for LISTEN because pools
// recycle connections — you'd silently lose your subscription.
const listenerClient = new Client(DB_CONFIG);

function broadcast(message) {
  const data = JSON.stringify(message);
  wss.clients.forEach((ws) => {
    if (ws.readyState === ws.OPEN) {
      ws.send(data);
    }
  });
}

async function startListener() {
  await listenerClient.connect();
  await listenerClient.query("LISTEN orders_channel");
  console.log('Listening for Postgres notifications on "orders_channel"...');

  listenerClient.on("notification", (msg) => {
    try {
      const payload = JSON.parse(msg.payload);
      console.log("DB change received:", payload.operation, payload.data.id);
      broadcast({ type: "order_change", ...payload });
    } catch (err) {
      console.error("Failed to parse notification payload:", err);
    }
  });

  listenerClient.on("error", (err) => {
    console.error("Listener connection error:", err);
  });
}

wss.on("connection", async (ws) => {
  console.log("Client connected. Total clients:", wss.clients.size);

  // Send current snapshot so a newly connected client isn't blind
  // until the next change happens.
  try {
    const { rows } = await pool.query(
      "SELECT * FROM orders ORDER BY id ASC"
    );
    ws.send(JSON.stringify({ type: "snapshot", data: rows }));
  } catch (err) {
    console.error("Failed to send snapshot:", err);
  }

  ws.on("close", () => {
    console.log("Client disconnected. Total clients:", wss.clients.size);
  });
});

// ------------------------------------------------------------
// REST endpoints — convenience for testing insert/update/delete.
// These are plain SQL writes; the trigger + LISTEN/NOTIFY path
// above is what actually produces the real-time push.
// ------------------------------------------------------------

app.get("/orders", async (req, res) => {
  const { rows } = await pool.query("SELECT * FROM orders ORDER BY id ASC");
  res.json(rows);
});

app.post("/orders", async (req, res) => {
  const { customer_name, product_name, status } = req.body;
  const { rows } = await pool.query(
    `INSERT INTO orders (customer_name, product_name, status)
     VALUES ($1, $2, COALESCE($3, 'pending')) RETURNING *`,
    [customer_name, product_name, status]
  );
  res.status(201).json(rows[0]);
});

app.patch("/orders/:id", async (req, res) => {
  const { status } = req.body;
  const { rows } = await pool.query(
    `UPDATE orders SET status = $1 WHERE id = $2 RETURNING *`,
    [status, req.params.id]
  );
  if (!rows.length) return res.status(404).json({ error: "Order not found" });
  res.json(rows[0]);
});

app.delete("/orders/:id", async (req, res) => {
  const { rows } = await pool.query(
    `DELETE FROM orders WHERE id = $1 RETURNING *`,
    [req.params.id]
  );
  if (!rows.length) return res.status(404).json({ error: "Order not found" });
  res.json({ deleted: rows[0] });
});

server.listen(PORT, () => {
  console.log(`Server running at http://localhost:${PORT}`);
  startListener().catch((err) => {
    console.error("Failed to start Postgres listener:", err);
    process.exit(1);
  });
});
