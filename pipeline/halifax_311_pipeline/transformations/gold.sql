CREATE OR REFRESH MATERIALIZED VIEW gold_resolution_by_request_type
COMMENT 'How long each request type takes to close (types with 20+ closed requests)'
AS SELECT
    description,
    count(*) AS closed_requests,
    CAST(round(avg(resolution_days), 0) AS INT) AS avg_days_to_close,
    CAST(percentile_approx(resolution_days, 0.5) AS INT) AS median_days_to_close
FROM silver_requests
WHERE closed_at IS NOT NULL AND closed_at >= opened_at
GROUP BY description
HAVING count(*) >= 20;

CREATE OR REFRESH MATERIALIZED VIEW gold_open_requests
COMMENT 'Requests still open and how long they have been waiting'
AS SELECT
  request_id, description, district, community, opened_at, dept_responsibility,
  datediff(current_date(), opened_at) AS days_open
FROM silver_requests
WHERE closed_at IS NULL;

CREATE OR REFRESH MATERIALIZED VIEW gold_requests_by_district
COMMENT 'Volume of requests and not resolved requests by district and community'
AS SELECT
    community,
    district,
    count(*) AS total_requests,
    count(*) FILTER(WHERE status != 'CLOSED') AS not_resolved_requests
FROM silver_requests
GROUP BY community, district;

CREATE OR REFRESH MATERIALIZED VIEW gold_requests_by_type_month
COMMENT 'Request volume by request_category and month'
AS SELECT date_trunc('MONTH', opened_at) as request_month, request_category, count(*) AS requests
FROM silver_requests
GROUP BY ALL;