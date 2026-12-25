CREATE TABLE IF NOT EXISTS demo_order (
    order_id VARCHAR(64) PRIMARY KEY,
    status VARCHAR(24) NOT NULL CHECK (status IN ('PENDING', 'PROCESSING', 'SHIPPED', 'CANCELLED'))
);

CREATE TABLE IF NOT EXISTS demo_payment (
    payment_id VARCHAR(64) PRIMARY KEY,
    order_id VARCHAR(64) NOT NULL REFERENCES demo_order(order_id),
    amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
    status VARCHAR(24) NOT NULL CHECK (status IN ('PENDING', 'CHARGED', 'REFUNDED')),
    gateway_reference VARCHAR(128),
    refund_reference VARCHAR(128),
    retry_failures_remaining INTEGER NOT NULL DEFAULT 0 CHECK (retry_failures_remaining >= 0)
);

CREATE TABLE IF NOT EXISTS demo_order_item (
    order_id VARCHAR(64) NOT NULL REFERENCES demo_order(order_id),
    sku VARCHAR(64) NOT NULL,
    warehouse VARCHAR(64) NOT NULL,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    status VARCHAR(24) NOT NULL CHECK (status IN ('PENDING', 'RESERVED', 'PACKED', 'SHIPPED')),
    PRIMARY KEY (order_id, sku)
);

CREATE TABLE IF NOT EXISTS demo_inventory (
    warehouse VARCHAR(64) NOT NULL,
    sku VARCHAR(64) NOT NULL,
    available_quantity INTEGER NOT NULL CHECK (available_quantity >= 0),
    PRIMARY KEY (warehouse, sku)
);

CREATE TABLE IF NOT EXISTS demo_stock_reservation (
    reservation_key VARCHAR(512) PRIMARY KEY,
    order_id VARCHAR(64) NOT NULL REFERENCES demo_order(order_id),
    warehouse VARCHAR(64) NOT NULL,
    sku VARCHAR(64) NOT NULL,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    status VARCHAR(24) NOT NULL CHECK (status IN ('HELD', 'RELEASED'))
);

CREATE TABLE IF NOT EXISTS demo_packing_station (
    warehouse VARCHAR(64) PRIMARY KEY,
    online BOOLEAN NOT NULL
);
