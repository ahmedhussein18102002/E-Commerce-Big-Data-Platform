-- Local analytics schema. All batch facts are refreshed in one transaction.
CREATE SCHEMA IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.dim_customer (
    customer_id text PRIMARY KEY,
    customer_unique_id text NOT NULL,
    region text NOT NULL
);
CREATE TABLE IF NOT EXISTS analytics.dim_product (
    product_id text PRIMARY KEY,
    category text NOT NULL
);
CREATE TABLE IF NOT EXISTS analytics.fact_order (
    order_id text PRIMARY KEY,
    customer_id text NOT NULL REFERENCES analytics.dim_customer,
    customer_unique_id text NOT NULL,
    order_date date NOT NULL,
    region text NOT NULL,
    revenue numeric(20,2) NOT NULL CHECK (revenue >= 0),
    item_count bigint NOT NULL CHECK (item_count > 0)
);
CREATE TABLE IF NOT EXISTS analytics.fact_order_item (
    order_id text NOT NULL REFERENCES analytics.fact_order,
    item_id integer NOT NULL CHECK (item_id > 0),
    product_id text NOT NULL REFERENCES analytics.dim_product,
    customer_id text NOT NULL REFERENCES analytics.dim_customer,
    customer_unique_id text NOT NULL,
    order_date date NOT NULL,
    region text NOT NULL,
    category text NOT NULL,
    price numeric(18,2) NOT NULL CHECK (price >= 0),
    freight numeric(18,2) NOT NULL CHECK (freight >= 0),
    PRIMARY KEY (order_id, item_id)
);
CREATE TABLE IF NOT EXISTS analytics.daily_sales (
    order_date date NOT NULL,
    category text NOT NULL,
    region text NOT NULL,
    revenue numeric(20,2) NOT NULL CHECK (revenue >= 0),
    orders bigint NOT NULL CHECK (orders > 0),
    aov numeric(20,2) NOT NULL CHECK (aov >= 0),
    PRIMARY KEY (order_date, category, region)
);
CREATE TABLE IF NOT EXISTS analytics.customer_rfm (
    customer_unique_id text PRIMARY KEY,
    last_purchase date NOT NULL,
    reference_date date NOT NULL,
    recency_days integer NOT NULL CHECK (recency_days >= 0),
    frequency bigint NOT NULL CHECK (frequency > 0),
    monetary numeric(20,2) NOT NULL CHECK (monetary >= 0)
);
CREATE TABLE IF NOT EXISTS analytics.pipeline_state (
    pipeline text PRIMARY KEY,
    snapshot text NOT NULL,
    loaded_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS fact_item_by_day ON analytics.fact_order_item(order_date, category, region);
CREATE INDEX IF NOT EXISTS fact_order_by_customer ON analytics.fact_order(customer_unique_id);

-- Streaming state: an event is unique by both producer UUID and Kafka offset.
CREATE TABLE IF NOT EXISTS analytics.clickstream_event (
    event_id text PRIMARY KEY,
    topic text NOT NULL,
    kafka_partition integer NOT NULL,
    kafka_offset bigint NOT NULL,
    event_timestamp timestamptz NOT NULL,
    event_type text NOT NULL CHECK (event_type IN ('view', 'add_to_cart', 'purchase')),
    session_id text NOT NULL,
    product_id text NOT NULL,
    UNIQUE(topic, kafka_partition, kafka_offset)
);
CREATE INDEX IF NOT EXISTS event_by_time ON analytics.clickstream_event(event_timestamp);
CREATE INDEX IF NOT EXISTS event_by_session ON analytics.clickstream_event(session_id);
CREATE TABLE IF NOT EXISTS analytics.live_product_minute (
    minute timestamptz NOT NULL,
    product_id text NOT NULL,
    views bigint NOT NULL CHECK (views >= 0),
    carts bigint NOT NULL CHECK (carts >= 0),
    purchases bigint NOT NULL CHECK (purchases >= 0),
    PRIMARY KEY (minute, product_id)
);

-- Query detail-level items, not sums of precomputed distinct counts, when rolling up.
CREATE OR REPLACE VIEW analytics.sales_detail AS
SELECT order_date, category, region, order_id, price AS revenue
FROM analytics.fact_order_item;

CREATE OR REPLACE VIEW analytics.repeat_customers AS
SELECT customer_unique_id, last_purchase, recency_days, frequency, monetary,
       frequency > 1 AS repeat_buyer
FROM analytics.customer_rfm;

-- Synthetic funnel: distinct sessions in the last 24 hours, strictly nested stages.
CREATE OR REPLACE VIEW analytics.live_funnel AS
WITH per_session AS (
    SELECT session_id,
           bool_or(event_type = 'view') AS viewed,
           bool_or(event_type = 'add_to_cart') AS carted,
           bool_or(event_type = 'purchase') AS purchased
      FROM analytics.clickstream_event
     WHERE event_timestamp >= now() - interval '24 hours'
       AND event_timestamp <= now()
     GROUP BY session_id
), counts AS (
    SELECT count(*) FILTER (WHERE viewed) AS viewed,
           count(*) FILTER (WHERE viewed AND carted) AS carted,
           count(*) FILTER (WHERE viewed AND carted AND purchased) AS purchased
    FROM per_session
), steps AS (
    SELECT 1 AS stage_order, 'View'::text AS stage, viewed AS sessions FROM counts
    UNION ALL SELECT 2, 'Add to cart', carted FROM counts
    UNION ALL SELECT 3, 'Purchase', purchased FROM counts
)
SELECT stage_order, stage, sessions,
       coalesce(lag(sessions) OVER (ORDER BY stage_order) - sessions, 0) AS drop_off,
       round(100.0 * sessions / nullif(first_value(sessions) OVER (ORDER BY stage_order), 0), 2) AS percent_of_view
FROM steps;

CREATE OR REPLACE VIEW analytics.recent_products AS
SELECT e.product_id, coalesce(p.category, 'unknown') AS category,
       count(*) FILTER (WHERE event_type = 'view') AS views,
       count(*) FILTER (WHERE event_type = 'add_to_cart') AS carts,
       count(*) FILTER (WHERE event_type = 'purchase') AS purchases
FROM analytics.clickstream_event e
LEFT JOIN analytics.dim_product p USING (product_id)
WHERE event_timestamp >= now() - interval '5 minutes' AND event_timestamp <= now()
GROUP BY e.product_id, p.category;
