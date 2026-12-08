-- Star schema. Dimension keys are MD5 hashes of natural attributes (computed in Flink),
-- so the streaming job can upsert rows independently and without lookups.
CREATE TABLE dim_customer (
    customer_key  CHAR(32) PRIMARY KEY,
    first_name    TEXT,
    last_name     TEXT,
    age           INT,
    email         TEXT,
    country       TEXT,
    postal_code   TEXT,
    pet_type      TEXT,
    pet_name      TEXT,
    pet_breed     TEXT,
    pet_category  TEXT
);

CREATE TABLE dim_seller (
    seller_key   CHAR(32) PRIMARY KEY,
    first_name   TEXT,
    last_name    TEXT,
    email        TEXT,
    country      TEXT,
    postal_code  TEXT
);

CREATE TABLE dim_product (
    product_key   CHAR(32) PRIMARY KEY,
    name          TEXT,
    category      TEXT,
    price         NUMERIC(12, 2),
    weight        NUMERIC(12, 2),
    color         TEXT,
    size          TEXT,
    brand         TEXT,
    material      TEXT,
    description   TEXT,
    rating        NUMERIC(3, 1),
    reviews       INT,
    release_date  DATE,
    expiry_date   DATE
);

CREATE TABLE dim_store (
    store_key  CHAR(32) PRIMARY KEY,
    name       TEXT,
    location   TEXT,
    city       TEXT,
    state      TEXT,
    country    TEXT,
    phone      TEXT,
    email      TEXT
);

CREATE TABLE dim_supplier (
    supplier_key  CHAR(32) PRIMARY KEY,
    name          TEXT,
    contact       TEXT,
    email         TEXT,
    phone         TEXT,
    address       TEXT,
    city          TEXT,
    country       TEXT
);

-- No FOREIGN KEY constraints: the sinks run in parallel, so a fact row can
-- arrive before its dimension row.
CREATE TABLE fact_sales (
    sale_key       CHAR(32) PRIMARY KEY,
    source_file    TEXT,
    source_row_id  INT,
    sale_date      DATE,
    customer_key   CHAR(32),
    seller_key     CHAR(32),
    product_key    CHAR(32),
    store_key      CHAR(32),
    supplier_key   CHAR(32),
    quantity       INT,
    total_price    NUMERIC(12, 2)
);
