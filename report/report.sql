-- 1. Top 10 product_id có lượt view cao nhất trong ngày hiện tại
SELECT fpv.product_id, COUNT(fpv.product_id) AS count_view
FROM fact_product_views fpv
WHERE fpv."date" = CURRENT_DATE
GROUP BY fpv.product_id
ORDER BY count_view DESC
LIMIT 10; 

-- 2. Top 10 quốc gia có lượt view cao nhất trong ngày hiện tại (quốc gia được lấy dựa vào domain)
SELECT fpv.country_id, MAX(dc.name) AS country_name, COUNT(fpv.country_id) AS count_view
FROM fact_product_views fpv
	INNER JOIN dim_country dc ON fpv.country_id = dc.id 
WHERE fpv."date" = CURRENT_DATE
GROUP BY fpv.country_id
ORDER BY count_view DESC
LIMIT 10;

-- 3. Top 5 referrer_url có lượt view cao nhất trong ngày hiện tại
SELECT fpv.referrer_url, COUNT(fpv.country_id) AS count_view
FROM fact_product_views fpv
WHERE fpv."date" = CURRENT_DATE AND COALESCE(referrer_url, '') <> ''
GROUP BY fpv.referrer_url
ORDER BY count_view DESC
LIMIT 5;

-- 4. Với 1 quốc gia bất kỳ, lấy ra danh sách các store_id và lượt view tương ứng, sắp xếp theo lượt view giảm dần
SELECT fpv.store_id, COUNT(fpv.store_id) AS count_view
FROM fact_product_views fpv
	JOIN dim_country c ON fpv.country_id = c.id
WHERE c.code = 'de'
GROUP BY fpv.store_id
ORDER BY count_view DESC;

-- 5. Dữ liệu view phân bổ theo giờ của một product_id bất kỳ trong ngày
SELECT fpv."hour", fpv.product_id, COUNT(*) AS count_view
FROM fact_product_views fpv
WHERE fpv."date" = CURRENT_DATE AND COALESCE(product_id, '') <> ''
GROUP BY fpv."hour", fpv.product_id
ORDER BY fpv."hour", count_view DESC;

-- 6. Dữ liệu view theo giờ của từng browser, os 
SELECT fpv."hour", MAX(b.name) AS browser_name, MAX(o.name) AS os_name, COUNT(fpv.id) AS count_view
FROM fact_product_views fpv
	INNER JOIN dim_browser b ON fpv.browser_id = b.id
	INNER JOIN dim_os o ON fpv.os_id = o.id
GROUP BY fpv."hour", b.id, o.id
ORDER BY fpv."hour", count_view DESC;