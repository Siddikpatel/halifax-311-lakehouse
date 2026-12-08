CREATE OR REFRESH STREAMING TABLE bronze_requests
COMMENT 'Raw Halifax Cityworks service requests, one row per CSV line'
AS SELECT
 *,
 current_timestamp() AS _ingested_at,
 _metadata.file_path AS _source_file
FROM STREAM read_files(
    '/Volumes/halifax/service_requests/raw_files/',
    format => 'csv',
    header => true,
    inferColumnTypes => false
);