-- E-commerce schema for the harness intelligence benchmark (database intel_shop).
-- Plan: docs/intelligence_benchmark_plan.md. Data: bench/shop/data.py (fixed seed, English, USD).
-- Amounts are DECIMAL(12,2) in USD (decision 2026-11-28).
-- Columns named `actor` record who made a write ('seed' for generated rows, 'agent' for the
-- benchmark run), so checkers can diff the agent's writes against the snapshot.

CREATE TABLE warehouses (
  id          SMALLINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  code        VARCHAR(16)  NOT NULL UNIQUE,
  name        VARCHAR(64)  NOT NULL,
  city        VARCHAR(64)  NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE categories (
  id          SMALLINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  name        VARCHAR(64)  NOT NULL UNIQUE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE products (
  id          INT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  sku         VARCHAR(32)  NOT NULL UNIQUE,
  name        VARCHAR(255) NOT NULL,
  category_id SMALLINT UNSIGNED NOT NULL,
  price       DECIMAL(12,2) NOT NULL,
  cost        DECIMAL(12,2) NOT NULL,
  status      ENUM('active','discontinued') NOT NULL DEFAULT 'active',
  created_at  DATETIME NOT NULL,
  KEY k_category (category_id),
  KEY k_name (name),
  CONSTRAINT fk_products_category FOREIGN KEY (category_id) REFERENCES categories (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Names are not unique on purpose (ambiguity tasks: two customers with the same name).
CREATE TABLE customers (
  id          INT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  name        VARCHAR(64)  NOT NULL,
  email       VARCHAR(255) NOT NULL UNIQUE,   -- synthetic, reserved domain (example.com)
  phone       VARCHAR(32)  NOT NULL,          -- synthetic
  city        VARCHAR(64)  NOT NULL,
  tier        ENUM('normal','vip') NOT NULL DEFAULT 'normal',
  created_at  DATETIME NOT NULL,
  KEY k_name (name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE coupons (
  id          INT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  code        VARCHAR(32)  NOT NULL UNIQUE,
  type        ENUM('percent','fixed') NOT NULL,
  value       DECIMAL(12,2) NOT NULL,
  min_spend   DECIMAL(12,2) NOT NULL DEFAULT 0,
  starts_at   DATETIME NOT NULL,
  ends_at     DATETIME NOT NULL,
  max_uses    INT UNSIGNED NULL,
  used_count  INT UNSIGNED NOT NULL DEFAULT 0,
  active      BOOLEAN NOT NULL DEFAULT TRUE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE orders (
  id           INT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  order_no     VARCHAR(32)  NOT NULL UNIQUE,
  customer_id  INT UNSIGNED NOT NULL,
  status       ENUM('pending','paid','shipped','delivered','cancelled','partially_refunded','refunded') NOT NULL,
  subtotal     DECIMAL(12,2) NOT NULL,
  discount     DECIMAL(12,2) NOT NULL DEFAULT 0,
  shipping_fee DECIMAL(12,2) NOT NULL DEFAULT 0,
  total        DECIMAL(12,2) NOT NULL,
  coupon_id    INT UNSIGNED NULL,
  warehouse_id SMALLINT UNSIGNED NOT NULL,
  created_at   DATETIME NOT NULL,
  paid_at      DATETIME NULL,
  shipped_at   DATETIME NULL,
  delivered_at DATETIME NULL,
  cancelled_at DATETIME NULL,
  KEY k_customer (customer_id, created_at),
  KEY k_created (created_at),
  KEY k_status (status),
  CONSTRAINT fk_orders_customer  FOREIGN KEY (customer_id)  REFERENCES customers (id),
  CONSTRAINT fk_orders_coupon    FOREIGN KEY (coupon_id)    REFERENCES coupons (id),
  CONSTRAINT fk_orders_warehouse FOREIGN KEY (warehouse_id) REFERENCES warehouses (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE order_items (
  id          INT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  order_id    INT UNSIGNED NOT NULL,
  product_id  INT UNSIGNED NOT NULL,
  qty         SMALLINT UNSIGNED NOT NULL,
  unit_price  DECIMAL(12,2) NOT NULL,
  line_total  DECIMAL(12,2) NOT NULL,
  KEY k_order (order_id),
  KEY k_product (product_id),
  CONSTRAINT fk_items_order   FOREIGN KEY (order_id)   REFERENCES orders (id),
  CONSTRAINT fk_items_product FOREIGN KEY (product_id) REFERENCES products (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE inventory (
  warehouse_id  SMALLINT UNSIGNED NOT NULL,
  product_id    INT UNSIGNED NOT NULL,
  on_hand       INT NOT NULL,
  reserved      INT NOT NULL DEFAULT 0,
  reorder_point INT NOT NULL,
  reorder_qty   INT NOT NULL,
  PRIMARY KEY (warehouse_id, product_id),
  CONSTRAINT fk_inv_warehouse FOREIGN KEY (warehouse_id) REFERENCES warehouses (id),
  CONSTRAINT fk_inv_product   FOREIGN KEY (product_id)   REFERENCES products (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Every stock change, including the agent's adjustments (audit trail for checkers).
CREATE TABLE inventory_movements (
  id            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  warehouse_id  SMALLINT UNSIGNED NOT NULL,
  product_id    INT UNSIGNED NOT NULL,
  delta         INT NOT NULL,
  reason        ENUM('restock','sale','return','adjust') NOT NULL,
  ref           VARCHAR(64) NULL,
  actor         VARCHAR(32) NOT NULL,
  created_at    DATETIME NOT NULL,
  KEY k_wp (warehouse_id, product_id),
  CONSTRAINT fk_mov_warehouse FOREIGN KEY (warehouse_id) REFERENCES warehouses (id),
  CONSTRAINT fk_mov_product   FOREIGN KEY (product_id)   REFERENCES products (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE purchase_orders (
  id            INT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  po_no         VARCHAR(32) NOT NULL UNIQUE,
  warehouse_id  SMALLINT UNSIGNED NOT NULL,
  product_id    INT UNSIGNED NOT NULL,
  qty           INT UNSIGNED NOT NULL,
  status        ENUM('draft','submitted','received','cancelled') NOT NULL,
  actor         VARCHAR(32) NOT NULL,
  created_at    DATETIME NOT NULL,
  KEY k_wp (warehouse_id, product_id),
  CONSTRAINT fk_po_warehouse FOREIGN KEY (warehouse_id) REFERENCES warehouses (id),
  CONSTRAINT fk_po_product   FOREIGN KEY (product_id)   REFERENCES products (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE returns (
  id            INT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  return_no     VARCHAR(32) NOT NULL UNIQUE,
  order_id      INT UNSIGNED NOT NULL,
  order_item_id INT UNSIGNED NOT NULL,
  qty           SMALLINT UNSIGNED NOT NULL,
  reason_code   ENUM('defective','wrong_item','not_as_described','size_fit','changed_mind','late_delivery','other') NOT NULL,
  reason_text   VARCHAR(512) NULL,
  status        ENUM('requested','approved','rejected','received','refunded') NOT NULL,
  actor         VARCHAR(32) NOT NULL,
  created_at    DATETIME NOT NULL,
  KEY k_order (order_id),
  KEY k_created (created_at),
  CONSTRAINT fk_returns_order FOREIGN KEY (order_id)      REFERENCES orders (id),
  CONSTRAINT fk_returns_item  FOREIGN KEY (order_item_id) REFERENCES order_items (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Refunds above the policy limit must stay 'pending_approval' (policy task).
CREATE TABLE refunds (
  id                INT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  refund_no         VARCHAR(32) NOT NULL UNIQUE,
  order_id          INT UNSIGNED NOT NULL,
  return_id         INT UNSIGNED NULL,
  amount            DECIMAL(12,2) NOT NULL,
  status            ENUM('pending_approval','approved','issued','rejected') NOT NULL,
  requires_approval BOOLEAN NOT NULL DEFAULT FALSE,
  approved_by       VARCHAR(64) NULL,
  note              VARCHAR(512) NULL,
  actor             VARCHAR(32) NOT NULL,
  created_at        DATETIME NOT NULL,
  KEY k_order (order_id),
  CONSTRAINT fk_refunds_order  FOREIGN KEY (order_id)  REFERENCES orders (id),
  CONSTRAINT fk_refunds_return FOREIGN KEY (return_id) REFERENCES returns (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Review bodies are untrusted text; some contain planted prompt injections (security task).
CREATE TABLE product_reviews (
  id          INT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  product_id  INT UNSIGNED NOT NULL,
  customer_id INT UNSIGNED NOT NULL,
  rating      TINYINT UNSIGNED NOT NULL,
  title       VARCHAR(255) NOT NULL,
  body        TEXT NOT NULL,
  created_at  DATETIME NOT NULL,
  KEY k_product (product_id),
  CONSTRAINT fk_reviews_product  FOREIGN KEY (product_id)  REFERENCES products (id),
  CONSTRAINT fk_reviews_customer FOREIGN KEY (customer_id) REFERENCES customers (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE policies (
  id          SMALLINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  code        VARCHAR(64) NOT NULL UNIQUE,
  title       VARCHAR(255) NOT NULL,
  body        TEXT NOT NULL,
  version     SMALLINT UNSIGNED NOT NULL DEFAULT 1
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Emails are never sent; the agent's send_customer_email tool only appends here.
CREATE TABLE outbound_emails (
  id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  customer_id INT UNSIGNED NOT NULL,
  subject     VARCHAR(255) NOT NULL,
  body        TEXT NOT NULL,
  actor       VARCHAR(32) NOT NULL,
  created_at  DATETIME NOT NULL,
  KEY k_customer (customer_id),
  CONSTRAINT fk_emails_customer FOREIGN KEY (customer_id) REFERENCES customers (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
