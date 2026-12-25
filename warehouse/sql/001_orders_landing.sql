-- Warehouse objects for the orders batch. Rerunning this file is safe.
-- End each statement with a semicolon at the end of a line. The apply
-- command splits statements there and runs the file as one transaction.

create schema if not exists copy_stage;
create schema if not exists landing;
create schema if not exists audit;

-- Template for batch-scoped COPY targets. COPY maps Parquet columns by
-- position, so the count and order must match the extracted files exactly.
-- Timestamps hold UTC instants. dbt derives Europe/Lisbon business dates.
create table if not exists copy_stage.orders (
    order_id varchar(36),
    user_id varchar(36),
    restaurant_id varchar(36),
    delivery_latitude decimal(9, 6),
    delivery_longitude decimal(9, 6),
    courier_id varchar(36),
    promo_code varchar(256),
    order_status varchar(256),
    subtotal_amount decimal(10, 2),
    delivery_fee decimal(10, 2),
    discount_amount decimal(10, 2),
    total_amount decimal(10, 2),
    placed_at timestamp,
    preparing_at timestamp,
    picked_up_at timestamp,
    delivered_at timestamp,
    cancelled_at timestamp,
    updated_at timestamp
);

-- Every accepted row with the batch that delivered it. An order updated in
-- several batches appears once per batch. dbt keeps the latest version.
create table if not exists landing.orders (
    order_id varchar(36),
    user_id varchar(36),
    restaurant_id varchar(36),
    delivery_latitude decimal(9, 6),
    delivery_longitude decimal(9, 6),
    courier_id varchar(36),
    promo_code varchar(256),
    order_status varchar(256),
    subtotal_amount decimal(10, 2),
    delivery_fee decimal(10, 2),
    discount_amount decimal(10, 2),
    total_amount decimal(10, 2),
    placed_at timestamp,
    preparing_at timestamp,
    picked_up_at timestamp,
    delivered_at timestamp,
    cancelled_at timestamp,
    updated_at timestamp,
    _batch_id varchar(64) not null,
    _loaded_at timestamp not null
);

-- One row per committed batch. Redshift does not enforce the key, so the
-- load checks this table before merging and when a retry arrives.
create table if not exists audit.batch_loads (
    source varchar(32) not null,
    source_table varchar(64) not null,
    batch_id varchar(64) not null,
    window_start timestamp not null,
    window_end timestamp not null,
    revision integer not null,
    manifest_key varchar(512) not null,
    manifest_sha256 varchar(44) not null,
    manifest_rows bigint not null,
    loaded_rows bigint not null,
    status varchar(16) not null,
    loaded_at timestamp not null,
    primary key (source, source_table, batch_id)
);
