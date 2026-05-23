CREATE DATABASE IF NOT EXISTS orderdb;
USE orderdb;

CREATE TABLE IF NOT EXISTS orders (
    id CHAR(36) PRIMARY KEY,
    user_id VARCHAR(36) NOT NULL,
    items JSON NOT NULL,
    status ENUM('PENDING','PROCESSING','COMPLETED','FAILED') NOT NULL DEFAULT 'PENDING',
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL,
    event_id CHAR(36) NOT NULL
);

CREATE TABLE IF NOT EXISTS inventory (
    sku VARCHAR(64) PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    stock INT NOT NULL,
    last_updated_at DATETIME NOT NULL
);

INSERT INTO inventory (sku, name, stock, last_updated_at) VALUES
('SKU-1','Product 1',100,NOW()),
('SKU-2','Product 2',50,NOW()),
('SKU-3','Product 3',75,NOW()),
('SKU-4','Product 4',30,NOW()),
('SKU-5','Product 5',10,NOW())
ON DUPLICATE KEY UPDATE
    name = VALUES(name),
    stock = VALUES(stock),
    last_updated_at = VALUES(last_updated_at);

CREATE TABLE IF NOT EXISTS outbox_events (
    id CHAR(36) PRIMARY KEY,
    aggregate_type VARCHAR(64) NOT NULL,
    aggregate_id CHAR(36) NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    payload JSON NOT NULL,
    created_at DATETIME NOT NULL,
    processed TINYINT(1) NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS processed_events (
    consumer_id VARCHAR(64) NOT NULL,
    event_id CHAR(36) NOT NULL,
    processed_at DATETIME NOT NULL,
    PRIMARY KEY (consumer_id, event_id)
);
