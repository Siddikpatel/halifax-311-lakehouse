CREATE OR REFRESH STREAMING TABLE silver_requests_cleaned (
    CONSTRAINT has_opened_date EXPECT (opened_at IS NOT NULL) ON VIOLATION DROP ROW,
    CONSTRAINT has_id EXPECT (request_id IS NOT NULL) ON VIOLATION DROP ROW,
    CONSTRAINT closed_after_open EXPECT (closed_at IS NULL OR closed_at >= opened_at)
)
COMMENT 'Typed and cleaned service requests'
AS SELECT
    nullif(trim(REQUEST_ID), '') as request_id,
    initcap(nullif(trim(DESCRIPTION), '')) as description,
    upper(nullif(trim(STATUS), '')) as status,
    try_to_timestamp(regexp_replace(DATE_INITIATED, ',', ''), 'M/d/yyyy h:mm:ss a') as opened_at,
    try_to_timestamp(regexp_replace(DATE_CLOSED, ',', ''), 'M/d/yyyy h:mm:ss a') as closed_at,
    datediff(closed_at, opened_at) as resolution_days,
    try_cast(trim(DISTRICT) AS INT) AS district,
    upper(nullif(trim(INITIATED_BY), '')) AS initiated_by,
    try_cast(trim(PRIORITY) AS INT) AS priority,
    initcap(nullif(trim(ADDRESS), '')) as address,
    upper(nullif(trim(COMMUNITY), '')) AS community,
    upper(nullif(trim(REQUEST_CATEGORY), '')) AS request_category,
    initcap(nullif(trim(RESOLUTION), '')) AS resolution,
    try_cast(trim(LATITUDE) AS DOUBLE) AS latitude,
    try_cast(trim(LONGITUDE) AS DOUBLE) AS longitude,
    upper(nullif(trim(DEPT_RESPONSIBILITY), '')) AS dept_responsibility,
    upper(nullif(trim(WORK_ORDER), '')) AS work_order,
    _ingested_at,
    _source_file
FROM STREAM(bronze_requests);


CREATE OR REFRESH MATERIALIZED VIEW silver_requests
COMMENT 'One row per request, only keeps latest the version'
AS SELECT *
FROM silver_requests_cleaned
QUALIFY row_number() OVER (partition by request_id ORDER BY _ingested_at DESC) = 1;