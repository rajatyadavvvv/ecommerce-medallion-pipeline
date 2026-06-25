
  
    

create or replace transient table ecommerce_db.gold.category_performance
    
    
    
    as (

WITH order_items AS (
    SELECT * FROM ecommerce_db.silver.order_items
),

products AS (
    SELECT * FROM ecommerce_db.silver.products
),

orders AS (
    SELECT * FROM ecommerce_db.silver.orders
    WHERE status = 'completed'
),

category_stats AS (
    SELECT
        p.category,
        COUNT(DISTINCT o.order_id)    AS total_orders,
        SUM(oi.quantity)              AS total_units_sold,
        ROUND(SUM(oi.total_price), 2) AS total_revenue,
        ROUND(AVG(oi.unit_price), 2)  AS avg_unit_price,
        ROUND(AVG(oi.discount), 2)    AS avg_discount
    FROM order_items oi
    JOIN products p ON oi.product_id = p.product_id
    JOIN orders o   ON oi.order_id   = o.order_id
    GROUP BY p.category
)

SELECT
    category,
    total_orders,
    total_units_sold,
    total_revenue,
    avg_unit_price,
    avg_discount,
    ROUND(total_revenue / SUM(total_revenue) OVER () * 100, 2) AS revenue_share_pct
FROM category_stats
ORDER BY total_revenue DESC
    )
;


  