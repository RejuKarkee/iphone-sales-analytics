-- Query 1: Total Revenue by Product
SELECT product_name, SUM(total_amount) AS revenue
FROM iphone_analytics.fact_sales f
JOIN iphone_analytics.dim_product p
ON f.product_id = p.product_id
GROUP BY p.product_name;

-- Query 2: Sales by Store
SELECT store_name, SUM(total_amount) AS revenue
FROM iphone_analytics.fact_sales f
JOIN iphone_analytics.dim_store s
ON f.store_id = s.store_id
GROUP BY s.store_name;

-- Monthly Revenue Trend
SELECT year(date_key), month(date_key), SUM(total_amount)
FROM iphone_analytics.fact_sales
GROUP BY year(date_key), month(date_key);