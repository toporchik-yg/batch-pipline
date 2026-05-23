
-- Таблица для сырого слоя
CREATE TABLE IF NOT EXISTS raw.transactions (
    transaction_id UUID PRIMARY KEY,
    customer_id INTEGER NOT NULL,
    product_id INTEGER NOT NULL,
    product_name VARCHAR(255),
    category VARCHAR(100),
    quantity SMALLINT CHECK (quantity > 0),
    unit_price DECIMAL(10,2),
    total_amount DECIMAL(10,2),
    discount_applied DECIMAL(3,2),
    order_date TIMESTAMP NOT NULL,
    payment_method VARCHAR(50),
    delivery_status VARCHAR(50),
    country VARCHAR(100),
    city VARCHAR(100),
    device_type VARCHAR(50),
    load_timestamp TIMESTAMP DEFAULT NOW(),
    source_system VARCHAR(50),
    batch_id VARCHAR(50)
);

-- Индексы для ускорения запросов
CREATE INDEX idx_order_date ON raw.transactions (order_date);
CREATE INDEX idx_customer_id ON raw.transactions (customer_id);
CREATE INDEX idx_product_id ON raw.transactions (product_id);
CREATE INDEX idx_delivery_status ON raw.transactions (delivery_status);
