CREATE DATABASE console;
USE catalog;
CREATE TABLE products (
    runtime_run_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    product_key VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    price_cents INT NOT NULL,
    PRIMARY KEY (runtime_run_id, product_key)
) ENGINE=InnoDB;
