
  
    

create or replace transient table ecommerce_db.gold.top_customers
    
    
    
    as (

WITH customers AS (
    SELECT * FROM ecommerce_db.silver.customers
),

orders AS (
    SELECT * FROM ecommerce_db.silver.orders
    WHERE status = 'completed'
),

order_items AS (
    SELECT * FROM ecommerce_db.silver.order_items
),

customer_stats AS (
    SELECT
        c.customer_id,
        c.first_name || ' ' || c.last_name    AS full_name,
        c.email,
        c.city,
        COUNT(DISTINCT o.order_id)             AS total_orders,
        SUM(oi.quantity)                       AS total_items_bought,
        ROUND(SUM(oi.total_price), 2)          AS total_spent,
        ROUND(AVG(oi.total_price), 2)          AS avg_order_value,
        MIN(o.order_date)                      AS first_order_date,
        MAX(o.order_date)                      AS last_order_date
    FROM customers c
    JOIN orders o     ON c.customer_id = o.customer_id
    JOIN order_items oi ON o.order_id  = oi.order_id
    GROUP BY c.customer_id, c.first_name, c.last_name, c.email, c.city
)

SELECT
    customer_id,
    full_name,
    email,
    city,
    total_orders,
    total_items_bought,
    total_spent,
    avg_order_value,
    first_order_date,
    last_order_date,
    RANK() OVER (ORDER BY total_spent DESC) AS spending_rank
FROM customer_stats
ORDER BY total_spent DESC
LIMIT 50
    )
;


  