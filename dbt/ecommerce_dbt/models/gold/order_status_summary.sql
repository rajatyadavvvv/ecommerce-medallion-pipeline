
  
    

create or replace transient table ecommerce_db.gold.order_status_summary
    
    
    
    as (

WITH orders AS (
    SELECT * FROM ecommerce_db.silver.orders
),

order_items AS (
    SELECT * FROM ecommerce_db.silver.order_items
),

status_summary AS (
    SELECT
        o.status,
        COUNT(DISTINCT o.order_id)    AS total_orders,
        SUM(oi.quantity)              AS total_items,
        ROUND(SUM(oi.total_price), 2) AS total_value,
        ROUND(AVG(oi.total_price), 2) AS avg_order_value
    FROM orders o
    JOIN order_items oi ON o.order_id = oi.order_id
    GROUP BY o.status
)

SELECT
    status,
    total_orders,
    total_items,
    total_value,
    avg_order_value,
    ROUND(total_orders / SUM(total_orders) OVER () * 100, 2) AS order_share_pct
FROM status_summary
ORDER BY total_orders DESC
    )
;


  