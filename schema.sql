-- ============================================================
-- schema.sql
-- Orders table + trigger-based change notification (CDC-lite)
-- ============================================================

DROP TABLE IF EXISTS orders;

CREATE TABLE orders (
    id            SERIAL PRIMARY KEY,
    customer_name TEXT NOT NULL,
    product_name  TEXT NOT NULL,
    status        TEXT NOT NULL DEFAULT 'pending'
                  CHECK (status IN ('pending', 'shipped', 'delivered')),
    updated_at    TIMESTAMP NOT NULL DEFAULT now()
);

-- ------------------------------------------------------------
-- BEFORE trigger: stamps updated_at. Must run BEFORE the row
-- is written, otherwise the new timestamp never persists.
-- ------------------------------------------------------------
CREATE OR REPLACE FUNCTION set_updated_at() RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS orders_set_updated_at ON orders;

CREATE TRIGGER orders_set_updated_at
BEFORE INSERT OR UPDATE ON orders
FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- ------------------------------------------------------------
-- AFTER trigger: fires on INSERT / UPDATE / DELETE,
-- packages the final committed row (+ operation type) as JSON,
-- and publishes it on a Postgres NOTIFY channel.
-- Clients (or our Node.js listener) subscribe with LISTEN.
-- Runs AFTER so it reports the row exactly as it was written,
-- including the updated_at value set by the trigger above.
-- ------------------------------------------------------------
CREATE OR REPLACE FUNCTION notify_order_change() RETURNS TRIGGER AS $$
DECLARE
    payload JSON;
BEGIN
    IF (TG_OP = 'DELETE') THEN
        payload := json_build_object(
            'operation', TG_OP,
            'data', row_to_json(OLD)
        );
    ELSE
        payload := json_build_object(
            'operation', TG_OP,
            'data', row_to_json(NEW)
        );
    END IF;

    -- pg_notify has an 8000-byte payload limit; fine for this row size.
    PERFORM pg_notify('orders_channel', payload::text);

    RETURN NULL; -- return value ignored for AFTER triggers
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS orders_notify_trigger ON orders;

CREATE TRIGGER orders_notify_trigger
AFTER INSERT OR UPDATE OR DELETE ON orders
FOR EACH ROW EXECUTE FUNCTION notify_order_change();
