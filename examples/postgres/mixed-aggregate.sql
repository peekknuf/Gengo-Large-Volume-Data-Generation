SELECT p.category_id, count(*) AS items, sum(oi.quantity * oi.unit_price) AS revenue
FROM gengo.fact_order_items oi
JOIN gengo.dim_products p USING (product_id)
GROUP BY p.category_id
ORDER BY revenue DESC
LIMIT 10;
