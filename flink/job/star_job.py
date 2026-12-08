import os

from pyflink.table import EnvironmentSettings, TableEnvironment

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "pet_sales")
PG_URL = os.environ.get("PG_URL", "jdbc:postgresql://postgres:5432/starschema")
PG_USER = os.environ.get("PG_USER", "postgres")
PG_PASSWORD = os.environ.get("PG_PASSWORD", "postgres")

SOURCE_COLUMNS = """
    id, customer_first_name, customer_last_name, customer_age, customer_email,
    customer_country, customer_postal_code, customer_pet_type, customer_pet_name,
    customer_pet_breed, seller_first_name, seller_last_name, seller_email,
    seller_country, seller_postal_code, product_name, product_category, product_price,
    product_quantity, sale_date, sale_customer_id, sale_seller_id, sale_product_id,
    sale_quantity, sale_total_price, store_name, store_location, store_city,
    store_state, store_country, store_phone, store_email, pet_category,
    product_weight, product_color, product_size, product_brand, product_material,
    product_description, product_rating, product_reviews, product_release_date,
    product_expiry_date, supplier_name, supplier_contact, supplier_email,
    supplier_phone, supplier_address, supplier_city, supplier_country, source_file
"""

JDBC_OPTS = f"""
    'connector' = 'jdbc',
    'url' = '{PG_URL}',
    'username' = '{PG_USER}',
    'password' = '{PG_PASSWORD}',
    'sink.buffer-flush.max-rows' = '200',
    'sink.buffer-flush.interval' = '1s',
"""

# Natural-key hashes. CONCAT_WS skips NULLs, '|' separates parts.
KEYS = {
    "customer_key": "MD5(CONCAT_WS('|', customer_email))",
    "seller_key": "MD5(CONCAT_WS('|', seller_email))",
    "product_key": "MD5(CONCAT_WS('|', product_name, product_category, product_brand, "
                   "product_size, product_color, product_material, product_price, product_release_date))",
    "store_key": "MD5(CONCAT_WS('|', store_name, store_city, store_email))",
    "supplier_key": "MD5(CONCAT_WS('|', supplier_name, supplier_email))",
}


def to_date(col):
    return f"CASE WHEN {col} = '' THEN CAST(NULL AS DATE) ELSE CAST(TO_TIMESTAMP({col}, 'M/d/yyyy') AS DATE) END"


def to_int(col):
    return f"TRY_CAST({col} AS INT)"


def to_dec(col, p, s):
    return f"TRY_CAST({col} AS DECIMAL({p}, {s}))"


def sink_ddl(name, columns, pk):
    cols = ",\n    ".join("`%s` %s" % tuple(c.split(" ", 1)) for c in columns)
    return f"""
CREATE TABLE sink_{name} (
    {cols},
    PRIMARY KEY ({pk}) NOT ENFORCED
) WITH (
    {JDBC_OPTS}
    'table-name' = '{name}'
)"""


def main():
    t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    cfg = t_env.get_config()
    cfg.set("parallelism.default", "1")
    # JDBC sink flushes on checkpoints too; also gives Kafka offset tracking
    cfg.set("execution.checkpointing.interval", "10s")

    src_cols = ",\n    ".join(f"`{c.strip()}` STRING" for c in SOURCE_COLUMNS.split(",") if c.strip())
    t_env.execute_sql(f"""
CREATE TABLE src_sales (
    {src_cols}
) WITH (
    'connector' = 'kafka',
    'topic' = '{TOPIC}',
    'properties.bootstrap.servers' = '{BOOTSTRAP}',
    'properties.group.id' = 'flink-star-job',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
)""")

    t_env.execute_sql(sink_ddl("dim_customer", [
        "customer_key STRING", "first_name STRING", "last_name STRING", "age INT", "email STRING",
        "country STRING", "postal_code STRING", "pet_type STRING", "pet_name STRING",
        "pet_breed STRING", "pet_category STRING"], "customer_key"))
    t_env.execute_sql(sink_ddl("dim_seller", [
        "seller_key STRING", "first_name STRING", "last_name STRING", "email STRING",
        "country STRING", "postal_code STRING"], "seller_key"))
    t_env.execute_sql(sink_ddl("dim_product", [
        "product_key STRING", "name STRING", "category STRING", "price DECIMAL(12, 2)",
        "weight DECIMAL(12, 2)", "color STRING", "size STRING", "brand STRING", "material STRING",
        "description STRING", "rating DECIMAL(3, 1)", "reviews INT", "release_date DATE",
        "expiry_date DATE"], "product_key"))
    t_env.execute_sql(sink_ddl("dim_store", [
        "store_key STRING", "name STRING", "location STRING", "city STRING", "state STRING",
        "country STRING", "phone STRING", "email STRING"], "store_key"))
    t_env.execute_sql(sink_ddl("dim_supplier", [
        "supplier_key STRING", "name STRING", "contact STRING", "email STRING", "phone STRING",
        "address STRING", "city STRING", "country STRING"], "supplier_key"))
    t_env.execute_sql(sink_ddl("fact_sales", [
        "sale_key STRING", "source_file STRING", "source_row_id INT", "sale_date DATE",
        "customer_key STRING", "seller_key STRING", "product_key STRING", "store_key STRING",
        "supplier_key STRING", "quantity INT", "total_price DECIMAL(12, 2)"], "sale_key"))

    stmts = t_env.create_statement_set()
    stmts.add_insert_sql(f"""
INSERT INTO sink_dim_customer SELECT {KEYS['customer_key']}, customer_first_name, customer_last_name,
    {to_int('customer_age')}, customer_email, customer_country, customer_postal_code,
    customer_pet_type, customer_pet_name, customer_pet_breed, pet_category FROM src_sales""")
    stmts.add_insert_sql(f"""
INSERT INTO sink_dim_seller SELECT {KEYS['seller_key']}, seller_first_name, seller_last_name,
    seller_email, seller_country, seller_postal_code FROM src_sales""")
    stmts.add_insert_sql(f"""
INSERT INTO sink_dim_product SELECT {KEYS['product_key']}, product_name, product_category,
    {to_dec('product_price', 12, 2)}, {to_dec('product_weight', 12, 2)}, product_color, product_size,
    product_brand, product_material, product_description, {to_dec('product_rating', 3, 1)},
    {to_int('product_reviews')}, {to_date('product_release_date')}, {to_date('product_expiry_date')}
FROM src_sales""")
    stmts.add_insert_sql(f"""
INSERT INTO sink_dim_store SELECT {KEYS['store_key']}, store_name, store_location, store_city,
    store_state, store_country, store_phone, store_email FROM src_sales""")
    stmts.add_insert_sql(f"""
INSERT INTO sink_dim_supplier SELECT {KEYS['supplier_key']}, supplier_name, supplier_contact,
    supplier_email, supplier_phone, supplier_address, supplier_city, supplier_country FROM src_sales""")
    stmts.add_insert_sql(f"""
INSERT INTO sink_fact_sales SELECT MD5(CONCAT_WS('|', source_file, id)), source_file, {to_int('id')},
    {to_date('sale_date')}, {KEYS['customer_key']}, {KEYS['seller_key']}, {KEYS['product_key']},
    {KEYS['store_key']}, {KEYS['supplier_key']}, {to_int('sale_quantity')},
    {to_dec('sale_total_price', 12, 2)} FROM src_sales""")
    stmts.execute()


if __name__ == "__main__":
    main()
