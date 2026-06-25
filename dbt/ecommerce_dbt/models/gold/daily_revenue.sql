
  
    

create or replace transient table ecommerce_db.gold.daily_revenue
    
    
    
    as (

WITH orders AS (
    SELECT * FROM ecommerce_db.silver.orders
    WHERE status = 'completed'
),

order_items AS (
    SELECT * FROM ecommerce_db.silver.order_items
),

daily_revenue AS (
    SELECT
        o.order_date,
        COUNT(DISTINCT o.order_id)   AS total_orders,
        COUNT(oi.item_id)            AS total_items_sold,
        ROUND(SUM(oi.total_price), 2) AS total_revenue,
        ROUND(AVG(oi.total_price), 2) AS avg_item_value
    FROM orders o
    JOIN order_items oi ON o.order_id = oi.order_id
    GROUP BY o.order_date
)

SELECT
    order_date,
    total_orders,
    total_items_sold,
    total_revenue,
    avg_item_value,
    ROUND(SUM(total_revenue) OVER (ORDER BY order_date), 2) AS cumulative_revenue
FROM daily_revenue
ORDER BY order_date
    )
;


  