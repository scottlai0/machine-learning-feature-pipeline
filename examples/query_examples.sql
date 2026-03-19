-- SQL Query Examples for ML Feature Pipeline
-- These queries demonstrate how to query computed features from BigQuery

-- ============================================================================
-- 1. Query Latest User Features
-- ============================================================================
SELECT 
    user_id,
    feature_timestamp,
    user_age,
    user_tenure_days,
    total_purchases_30d,
    total_spend_30d,
    avg_order_value_30d,
    days_since_last_purchase,
    purchase_frequency_score
FROM `your-project.feature_engineering.user_features`
WHERE DATE(feature_timestamp) = CURRENT_DATE()
ORDER BY user_id
LIMIT 100;


-- ============================================================================
-- 2. Check Feature Freshness
-- ============================================================================
SELECT 
    MAX(feature_timestamp) as latest_features,
    MIN(feature_timestamp) as oldest_features,
    COUNT(DISTINCT user_id) as users_with_features,
    TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(feature_timestamp), HOUR) as hours_since_update
FROM `your-project.feature_engineering.user_features`
WHERE DATE(feature_timestamp) >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY);


-- ============================================================================
-- 3. Feature Distribution Statistics
-- ============================================================================
SELECT 
    'total_purchases_30d' as feature_name,
    AVG(total_purchases_30d) as mean,
    STDDEV(total_purchases_30d) as stddev,
    MIN(total_purchases_30d) as min,
    MAX(total_purchases_30d) as max,
    APPROX_QUANTILES(total_purchases_30d, 100)[OFFSET(50)] as median,
    APPROX_QUANTILES(total_purchases_30d, 100)[OFFSET(25)] as q25,
    APPROX_QUANTILES(total_purchases_30d, 100)[OFFSET(75)] as q75
FROM `your-project.feature_engineering.user_features`
WHERE DATE(feature_timestamp) = CURRENT_DATE()

UNION ALL

SELECT 
    'avg_order_value_30d' as feature_name,
    AVG(avg_order_value_30d) as mean,
    STDDEV(avg_order_value_30d) as stddev,
    MIN(avg_order_value_30d) as min,
    MAX(avg_order_value_30d) as max,
    APPROX_QUANTILES(avg_order_value_30d, 100)[OFFSET(50)] as median,
    APPROX_QUANTILES(avg_order_value_30d, 100)[OFFSET(25)] as q25,
    APPROX_QUANTILES(avg_order_value_30d, 100)[OFFSET(75)] as q75
FROM `your-project.feature_engineering.user_features`
WHERE DATE(feature_timestamp) = CURRENT_DATE();


-- ============================================================================
-- 4. Create Training Dataset (Point-in-Time Correct)
-- ============================================================================
-- Example: Create churn prediction training dataset
WITH labels AS (
    -- Define churn label: users who didn't purchase in last 30 days
    SELECT 
        user_id,
        CASE 
            WHEN MAX(transaction_date) < DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY) THEN 1
            ELSE 0
        END as churned
    FROM `your-project.operational_data.transactions`
    WHERE transaction_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 90 DAY)
    GROUP BY user_id
)
SELECT 
    f.user_id,
    f.feature_timestamp,
    f.user_age,
    f.user_tenure_days,
    f.total_purchases_30d,
    f.total_spend_30d,
    f.avg_order_value_30d,
    f.days_since_last_purchase,
    f.purchase_frequency_score,
    l.churned as label
FROM `your-project.feature_engineering.user_features` f
INNER JOIN labels l ON f.user_id = l.user_id
WHERE DATE(f.feature_timestamp) = DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY);


-- ============================================================================
-- 5. Monitor Feature Completeness
-- ============================================================================
SELECT 
    DATE(feature_timestamp) as feature_date,
    COUNT(*) as total_records,
    COUNTIF(user_age IS NULL) as null_user_age,
    COUNTIF(total_purchases_30d IS NULL) as null_total_purchases,
    COUNTIF(avg_order_value_30d IS NULL) as null_avg_order_value,
    ROUND(COUNTIF(user_age IS NOT NULL) / COUNT(*) * 100, 2) as completeness_pct
FROM `your-project.feature_engineering.user_features`
WHERE DATE(feature_timestamp) >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
GROUP BY feature_date
ORDER BY feature_date DESC;


-- ============================================================================
-- 6. Compare Feature Values Over Time (Drift Detection)
-- ============================================================================
WITH baseline AS (
    SELECT 
        AVG(total_purchases_30d) as avg_purchases,
        STDDEV(total_purchases_30d) as std_purchases,
        AVG(avg_order_value_30d) as avg_order_value,
        STDDEV(avg_order_value_30d) as std_order_value
    FROM `your-project.feature_engineering.user_features`
    WHERE DATE(feature_timestamp) BETWEEN DATE_SUB(CURRENT_DATE(), INTERVAL 37 DAY) 
                                      AND DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
),
current AS (
    SELECT 
        AVG(total_purchases_30d) as avg_purchases,
        STDDEV(total_purchases_30d) as std_purchases,
        AVG(avg_order_value_30d) as avg_order_value,
        STDDEV(avg_order_value_30d) as std_order_value
    FROM `your-project.feature_engineering.user_features`
    WHERE DATE(feature_timestamp) >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
)
SELECT 
    'total_purchases_30d' as feature,
    b.avg_purchases as baseline_mean,
    c.avg_purchases as current_mean,
    ABS(c.avg_purchases - b.avg_purchases) / b.avg_purchases * 100 as pct_change,
    b.std_purchases as baseline_std,
    c.std_purchases as current_std
FROM baseline b, current c

UNION ALL

SELECT 
    'avg_order_value_30d' as feature,
    b.avg_order_value as baseline_mean,
    c.avg_order_value as current_mean,
    ABS(c.avg_order_value - b.avg_order_value) / b.avg_order_value * 100 as pct_change,
    b.std_order_value as baseline_std,
    c.std_order_value as current_std
FROM baseline b, current c;


-- ============================================================================
-- 7. Query Product Features
-- ============================================================================
SELECT 
    product_id,
    feature_timestamp,
    product_price,
    product_category,
    product_popularity_30d,
    product_revenue_30d,
    product_avg_rating,
    product_review_count
FROM `your-project.feature_engineering.product_features`
WHERE DATE(feature_timestamp) = CURRENT_DATE()
ORDER BY product_popularity_30d DESC
LIMIT 100;


-- ============================================================================
-- 8. Join User and Product Features for Recommendations
-- ============================================================================
SELECT 
    u.user_id,
    p.product_id,
    u.favorite_category,
    p.product_category,
    u.avg_order_value_30d,
    p.product_price,
    u.purchase_frequency_score,
    p.product_popularity_30d,
    p.product_avg_rating,
    -- Simple recommendation score
    CASE 
        WHEN u.favorite_category = p.product_category THEN 1.0
        ELSE 0.5
    END * p.product_avg_rating * LOG(p.product_popularity_30d + 1) as recommendation_score
FROM `your-project.feature_engineering.user_features` u
CROSS JOIN `your-project.feature_engineering.product_features` p
WHERE DATE(u.feature_timestamp) = CURRENT_DATE()
    AND DATE(p.feature_timestamp) = CURRENT_DATE()
    AND u.user_id = 'user_123'  -- Example user
ORDER BY recommendation_score DESC
LIMIT 10;


-- ============================================================================
-- 9. Feature Quality Metrics
-- ============================================================================
SELECT 
    DATE(feature_timestamp) as date,
    COUNT(*) as total_records,
    -- Completeness
    ROUND(AVG(CASE WHEN user_age IS NOT NULL THEN 1 ELSE 0 END) * 100, 2) as user_age_completeness,
    ROUND(AVG(CASE WHEN total_purchases_30d IS NOT NULL THEN 1 ELSE 0 END) * 100, 2) as purchases_completeness,
    -- Validity (no negative values)
    ROUND(AVG(CASE WHEN total_purchases_30d >= 0 THEN 1 ELSE 0 END) * 100, 2) as purchases_validity,
    ROUND(AVG(CASE WHEN total_spend_30d >= 0 THEN 1 ELSE 0 END) * 100, 2) as spend_validity,
    -- Consistency
    ROUND(AVG(CASE WHEN total_spend_30d >= 0 AND total_purchases_30d > 0 THEN 1 ELSE 0 END) * 100, 2) as consistency_score
FROM `your-project.feature_engineering.user_features`
WHERE DATE(feature_timestamp) >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
GROUP BY date
ORDER BY date DESC;


-- ============================================================================
-- 10. Export Features for ML Training
-- ============================================================================
-- Export to a new table for ML training
CREATE OR REPLACE TABLE `your-project.ml_datasets.churn_training_v1` AS
SELECT 
    user_id,
    feature_timestamp,
    user_age,
    user_tenure_days,
    total_purchases_30d,
    total_spend_30d,
    avg_order_value_30d,
    days_since_last_purchase,
    days_since_last_login,
    purchase_frequency_score,
    -- Add label (example: churned if no purchase in last 30 days)
    CASE 
        WHEN days_since_last_purchase > 30 THEN 1
        ELSE 0
    END as churned
FROM `your-project.feature_engineering.user_features`
WHERE DATE(feature_timestamp) = DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
    AND user_tenure_days >= 30;  -- Only users with sufficient history
