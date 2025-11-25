-- Example SQL commands to simulate database changes for CDC testing

USE inventory;

-- Insert new customer
INSERT INTO customers (first_name, last_name, email) 
VALUES ('Sarah', 'Wilson', 'sarah.wilson@email.com');

-- Update existing customer
UPDATE customers 
SET email = 'john.doe.updated@email.com' 
WHERE id = 1;

-- Insert new product
INSERT INTO products (name, description, price, stock_quantity) 
VALUES ('Wireless Mouse', 'Ergonomic wireless mouse with USB receiver', 29.99, 200);

-- Update product price
UPDATE products 
SET price = 1199.99, updated_at = CURRENT_TIMESTAMP 
WHERE id = 1;

-- Insert new order
INSERT INTO orders (customer_id, total_amount, status) 
VALUES (5, 29.99, 'pending');

-- Update order status
UPDATE orders 
SET status = 'shipped', updated_at = CURRENT_TIMESTAMP 
WHERE id = 1;

-- Delete a customer (be careful with foreign key constraints)
-- DELETE FROM customers WHERE id = 4;

-- Insert order items for the new order
INSERT INTO order_items (order_id, product_id, quantity, unit_price) 
VALUES (5, 5, 1, 29.99);

-- Update stock quantity after order
UPDATE products 
SET stock_quantity = stock_quantity - 1 
WHERE id = 5;