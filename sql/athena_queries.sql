-- Run these in the Athena console using your workgroup.
-- The table name matches what the Glue crawler registers.

-- 1. Preview processed data
SELECT *
FROM cases
LIMIT 20;

-- 2. Case counts by status and type
SELECT
    case_type,
    status,
    COUNT(*)           AS total_cases,
    AVG(amount_claimed) AS avg_amount
FROM cases
GROUP BY case_type, status
ORDER BY case_type, status;

-- 3. Resolution time analysis — closed cases only
SELECT
    district,
    case_type,
    COUNT(*)                        AS closed_cases,
    AVG(resolution_days)            AS avg_resolution_days,
    MIN(resolution_days)            AS fastest_days,
    MAX(resolution_days)            AS slowest_days
FROM cases
WHERE status = 'Closed'
  AND resolution_days IS NOT NULL
GROUP BY district, case_type
ORDER BY avg_resolution_days DESC;

-- 4. Monthly filing trend
SELECT
    filed_year,
    filed_month,
    COUNT(*) AS cases_filed
FROM cases
GROUP BY filed_year, filed_month
ORDER BY filed_year, filed_month;

-- 5. High-value civil cases still open
SELECT
    case_id,
    filed_date,
    district,
    filing_party,
    amount_claimed
FROM cases
WHERE case_type = 'Civil'
  AND status = 'Open'
  AND amount_claimed > 500000
ORDER BY amount_claimed DESC;
