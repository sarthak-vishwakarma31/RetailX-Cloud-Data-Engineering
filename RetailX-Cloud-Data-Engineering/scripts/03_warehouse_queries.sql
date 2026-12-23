
CREATE TABLE retailx_db.dim_date
WITH (
    format = 'PARQUET',
    external_location = 's3://retailx-project-2026-data/curated/dim_date/'
) AS
SELECT
    CAST(date_format(d, '%Y%m%d') AS INTEGER) AS date_key,
    CAST(d AS DATE) AS full_date,
    year(d) AS year,
    quarter(d) AS quarter,
    month(d) AS month,
    date_format(d, '%M') AS month_name,
    week(d) AS week_number,
    day(d) AS day,
    day_of_week(d) AS day_of_week,
    date_format(d, '%W') AS day_name,
    CASE
        WHEN day_of_week(d) IN (6, 7) THEN true
        ELSE false
    END AS is_weekend
FROM UNNEST(
    sequence(
        DATE '2026-10-01',
        DATE '2026-10-31',
        INTERVAL '1' DAY
    )
) AS t(d);

SELECT *
FROM retailx_db.dim_date
ORDER BY full_date;

CREATE TABLE retailx_db.dim_customer
WITH (
    format = 'PARQUET',
    external_location = 's3://retailx-project-2026-data/curated/dim_customer/'
) AS

SELECT
    ROW_NUMBER() OVER (
        ORDER BY customer_id
    ) AS customer_key,

    customer_id,
    customer_name,
    city,
    segment,
    TRY_CAST(signup_date AS DATE) AS signup_date,
    email

FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id
            ORDER BY customer_name
        ) AS rn
    FROM retailx_db.processed_customers
    WHERE customer_id IS NOT NULL
      AND TRIM(customer_id) <> ''
) c
WHERE rn = 1;

SELECT
    COUNT(*) AS total_customers,
    COUNT(DISTINCT customer_id) AS unique_customer_ids,
    COUNT(*) - COUNT(DISTINCT customer_id) AS duplicate_customer_ids
FROM retailx_db.dim_customer;

CREATE TABLE retailx_db.dim_store
WITH (
    format = 'PARQUET',
    external_location = 's3://retailx-project-2026-data/curated/dim_store/'
) AS
SELECT
    ROW_NUMBER() OVER (ORDER BY store_id) AS store_key,
    store_id,
    store_name,
    city,
    region,
    TRY_CAST(open_date AS DATE) AS open_date
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY store_id
            ORDER BY store_name
        ) AS rn
    FROM retailx_db.processed_stores
    WHERE store_id IS NOT NULL
      AND TRIM(store_id) <> ''
) s
WHERE rn = 1;

SELECT
    COUNT(*) AS total_stores,
    COUNT(DISTINCT store_id) AS unique_store_ids
FROM retailx_db.dim_store;

SELECT
    COUNT(*) AS total_update_rows,
    COUNT(DISTINCT product_id) AS unique_updated_products
FROM retailx_db.processed_product_updates;

SELECT *
FROM retailx_db.processed_product_updates
LIMIT 5;

CREATE TABLE retailx_db.dim_product
WITH (
    format = 'PARQUET',
    external_location = 's3://retailx-project-2026-data/curated/dim_product/'
) AS

WITH original_products AS (
    SELECT
        p.*,
        ROW_NUMBER() OVER (
            PARTITION BY product_id
            ORDER BY product_id
        ) AS rn
    FROM retailx_db.processed_products p
    WHERE product_id IS NOT NULL
      AND TRIM(product_id) <> ''
),

updated_products AS (
    SELECT
        u.*,
        ROW_NUMBER() OVER (
            PARTITION BY product_id
            ORDER BY effective_from
        ) AS rn
    FROM retailx_db.processed_product_updates u
    WHERE product_id IS NOT NULL
),

historical AS (
    SELECT
        p.product_id,
        p.product_name,
        p.category,
        p.unit_cost,
        p.list_price,
        p.supplier_id,
        DATE '1900-01-01' AS effective_from,
        DATE '2026-10-15' AS effective_to,
        false AS is_current
    FROM original_products p
    INNER JOIN updated_products u
        ON p.product_id = u.product_id
      AND u.rn = 1
    WHERE p.rn = 1
),

current_updated AS (
    SELECT
        product_id,
        product_name,
        category,
        unit_cost,
        list_price,
        supplier_id,
        TRY_CAST(effective_from AS DATE) AS effective_from,
        CAST(NULL AS DATE) AS effective_to,
        true AS is_current
    FROM updated_products
    WHERE rn = 1
),

unchanged AS (
    SELECT
        p.product_id,
        p.product_name,
        p.category,
        p.unit_cost,
        p.list_price,
        p.supplier_id,
        DATE '1900-01-01' AS effective_from,
        CAST(NULL AS DATE) AS effective_to,
        true AS is_current
    FROM original_products p
    LEFT JOIN updated_products u
        ON p.product_id = u.product_id
      AND u.rn = 1
    WHERE p.rn = 1
      AND u.product_id IS NULL
),

all_versions AS (
    SELECT * FROM historical
    UNION ALL
    SELECT * FROM current_updated
    UNION ALL
    SELECT * FROM unchanged
)

SELECT
    ROW_NUMBER() OVER (
        ORDER BY product_id, effective_from
    ) AS product_key,
    product_id,
    product_name,
    category,
    unit_cost,
    list_price,
    supplier_id,
    effective_from,
    effective_to,
    is_current
FROM all_versions;

SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT product_id) AS unique_products,
    SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_records,
    SUM(CASE WHEN NOT is_current THEN 1 ELSE 0 END) AS historical_records
FROM retailx_db.dim_product;

CREATE TABLE retailx_db.dim_channel
WITH (
    format = 'PARQUET',
    external_location = 's3://retailx-project-2026-data/curated/dim_channel/'
) AS
SELECT
    ROW_NUMBER() OVER (ORDER BY channel) AS channel_key,
    channel
FROM (
    SELECT DISTINCT TRIM(channel) AS channel
    FROM retailx_db.cleaned_cleaned_sales
    WHERE channel IS NOT NULL
      AND TRIM(channel) <> ''
);

CREATE TABLE retailx_db.dim_payment
WITH (
    format = 'PARQUET',
    external_location = 's3://retailx-project-2026-data/curated/dim_payment/'
) AS
SELECT
    ROW_NUMBER() OVER (ORDER BY payment_method) AS payment_key,
    payment_method
FROM (
    SELECT DISTINCT TRIM(payment_method) AS payment_method
    FROM retailx_db.cleaned_cleaned_sales
    WHERE payment_method IS NOT NULL
      AND TRIM(payment_method) <> ''
);

CREATE TABLE retailx_db.fact_sales
WITH (
    format = 'PARQUET',
    external_location = 's3://retailx-project-2026-data/curated/fact_sales/'
) AS

SELECT
    s.transaction_id,

    d.date_key,

    COALESCE(c.customer_key, 0) AS customer_key,
    COALESCE(st.store_key, 0) AS store_key,
    COALESCE(p.product_key, 0) AS product_key,
    COALESCE(ch.channel_key, 0) AS channel_key,
    COALESCE(pm.payment_key, 0) AS payment_key,

    TRY_CAST(s.quantity AS BIGINT) AS quantity,
    TRY_CAST(s.unit_price AS DECIMAL(18,2)) AS unit_price,
    TRY_CAST(s.discount_pct AS DECIMAL(10,2)) AS discount_pct,
    TRY_CAST(s.gross_amount AS DECIMAL(18,2)) AS gross_amount,
    TRY_CAST(s.net_amount AS DECIMAL(18,2)) AS net_amount,

    TRY_CAST(s.transaction_ts AS TIMESTAMP) AS transaction_ts

FROM retailx_db.cleaned_cleaned_sales s

LEFT JOIN retailx_db.dim_date d
    ON CAST(TRY_CAST(s.transaction_ts AS TIMESTAMP) AS DATE) = d.full_date

LEFT JOIN retailx_db.dim_customer c
    ON s.customer_id = c.customer_id

LEFT JOIN retailx_db.dim_store st
    ON s.store_id = st.store_id

LEFT JOIN retailx_db.dim_product p
    ON s.product_id = p.product_id
  AND p.is_current = true

LEFT JOIN retailx_db.dim_channel ch
    ON TRIM(s.channel) = ch.channel

LEFT JOIN retailx_db.dim_payment pm
    ON TRIM(s.payment_method) = pm.payment_method;

SELECT COUNT(*) AS total_fact_records
FROM retailx_db.fact_sales;

SELECT
    'Cleaned Sales' AS source,
    COUNT(*) AS total_records,
    SUM(TRY_CAST(gross_amount AS DECIMAL(18,2))) AS gross_sales,
    SUM(TRY_CAST(net_amount AS DECIMAL(18,2))) AS net_sales
FROM retailx_db.cleaned_cleaned_sales

UNION ALL

SELECT
    'Fact Sales' AS source,
    COUNT(*) AS total_records,
    SUM(gross_amount) AS gross_sales,
    SUM(net_amount) AS net_sales
FROM retailx_db.fact_sales;

SELECT
    COUNT(*) AS total_records,

    SUM(CASE WHEN customer_key = 0 THEN 1 ELSE 0 END) AS unknown_customers,

    SUM(CASE WHEN store_key = 0 THEN 1 ELSE 0 END) AS unknown_stores,

    SUM(CASE WHEN product_key = 0 THEN 1 ELSE 0 END) AS unknown_products,

    SUM(CASE WHEN channel_key = 0 THEN 1 ELSE 0 END) AS unknown_channels,

    SUM(CASE WHEN payment_key = 0 THEN 1 ELSE 0 END) AS unknown_payments,

    SUM(CASE WHEN date_key IS NULL THEN 1 ELSE 0 END) AS missing_dates

FROM retailx_db.fact_sales;

SELECT DISTINCT s.product_id
FROM retailx_db.cleaned_cleaned_sales s
LEFT JOIN retailx_db.dim_product p
    ON TRIM(s.product_id) = TRIM(p.product_id)
WHERE p.product_id IS NULL
LIMIT 20;

SELECT DISTINCT s.customer_id
FROM retailx_db.cleaned_cleaned_sales s
LEFT JOIN retailx_db.dim_customer c
    ON TRIM(s.customer_id) = TRIM(c.customer_id)
WHERE s.customer_id IS NOT NULL
  AND c.customer_id IS NULL
LIMIT 20;

SELECT
    CAST(TRY_CAST(transaction_ts AS TIMESTAMP) AS DATE) AS sales_date,
    COUNT(*) AS affected_records
FROM retailx_db.cleaned_cleaned_sales s
LEFT JOIN retailx_db.dim_date d
    ON CAST(TRY_CAST(s.transaction_ts AS TIMESTAMP) AS DATE) = d.full_date
WHERE d.date_key IS NULL
GROUP BY 1
ORDER BY 1;

CREATE TABLE retailx_db.dim_product_unknown
WITH (
    format = 'PARQUET',
    external_location = 's3://retailx-project-2026-data/curated/dim_product_unknown/'
) AS
SELECT
    CAST(0 AS BIGINT) AS product_key,
    'P99999' AS product_id,
    'Unknown Product' AS product_name,
    'Unknown' AS category,
    CAST(NULL AS DOUBLE) AS unit_cost,
    CAST(NULL AS DOUBLE) AS list_price,
    'UNKNOWN' AS supplier_id,
    DATE '1900-01-01' AS effective_from,
    CAST(NULL AS DATE) AS effective_to,
    true AS is_current;

CREATE TABLE retailx_db.fact_sales_final
WITH (
    format = 'PARQUET',
    external_location = 's3://retailx-project-2026-data/curated/fact_sales_final/'
) AS
SELECT
    s.transaction_id,
    COALESCE(d.date_key, 0) AS date_key,
    COALESCE(c.customer_key, 0) AS customer_key,
    COALESCE(st.store_key, 0) AS store_key,
    COALESCE(p.product_key, 0) AS product_key,
    COALESCE(ch.channel_key, 0) AS channel_key,
    COALESCE(pm.payment_key, 0) AS payment_key,
    TRY_CAST(s.quantity AS BIGINT) AS quantity,
    TRY_CAST(s.unit_price AS DECIMAL(18,2)) AS unit_price,
    TRY_CAST(s.discount_pct AS DECIMAL(10,2)) AS discount_pct,
    TRY_CAST(s.gross_amount AS DECIMAL(18,2)) AS gross_amount,
    TRY_CAST(s.net_amount AS DECIMAL(18,2)) AS net_amount,
    TRY_CAST(s.transaction_ts AS TIMESTAMP) AS transaction_ts
FROM retailx_db.cleaned_cleaned_sales s
LEFT JOIN retailx_db.dim_date d
    ON CAST(TRY_CAST(s.transaction_ts AS TIMESTAMP) AS DATE) = d.full_date
LEFT JOIN retailx_db.dim_customer c
    ON s.customer_id = c.customer_id
LEFT JOIN retailx_db.dim_store st
    ON s.store_id = st.store_id
LEFT JOIN retailx_db.dim_product p
    ON s.product_id = p.product_id
  AND p.is_current = true
LEFT JOIN retailx_db.dim_channel ch
    ON TRIM(s.channel) = ch.channel
LEFT JOIN retailx_db.dim_payment pm
    ON TRIM(s.payment_method) = pm.payment_method;

SELECT
    COUNT(*) AS total_records,
    SUM(CASE WHEN date_key = 0 THEN 1 ELSE 0 END) AS unknown_dates,
    SUM(CASE WHEN customer_key = 0 THEN 1 ELSE 0 END) AS unknown_customers,
    SUM(CASE WHEN product_key = 0 THEN 1 ELSE 0 END) AS unknown_products,
    SUM(gross_amount) AS gross_sales,
    SUM(net_amount) AS net_sales
FROM retailx_db.fact_sales_final;