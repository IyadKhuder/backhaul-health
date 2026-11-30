ADD JAR '/connectors/flink-sql-connector-kafka-3.4.0-1.20.jar';

SET 'execution.target' = 'local';
SET 'execution.runtime-mode' = 'batch';
SET 'parallelism.default' = '1';
SET 'sql-client.execution.result-mode' = 'tableau';

CREATE TEMPORARY TABLE m6_features (
    mw_connection_no STRING,
    score_date DATE,
    observed_rows BIGINT,
    max_error_second DOUBLE,
    prev_day_max_error_second DOUBLE,
    error_second_change_1d DOUBLE,
    days_with_kpi_3d BIGINT,
    avg_max_error_second_3d DOUBLE,
    kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL
) WITH (
    'connector' = 'kafka',
    'topic' = 'backhaul-m6-features',
    'properties.bootstrap.servers' = 'localhost:9092',
    'properties.group.id' = 'backhaul-health-m6-feature-read',
    'format' = 'json',
    'scan.startup.mode' = 'specific-offsets',
    'scan.startup.specific-offsets' = 'partition:0,offset:0',
    'scan.bounded.mode' = 'specific-offsets',
    'scan.bounded.specific-offsets' = 'partition:0,offset:1356'
);

SELECT
    COUNT(*) AS feature_rows,
    COUNT(DISTINCT mw_connection_no) AS distinct_connections,
    COUNT(DISTINCT score_date) AS scoring_dates,
    MIN(kafka_offset) AS first_offset,
    MAX(kafka_offset) AS last_offset
FROM m6_features;

SELECT
    mw_connection_no,
    score_date,
    max_error_second,
    prev_day_max_error_second,
    error_second_change_1d,
    days_with_kpi_3d,
    avg_max_error_second_3d
FROM m6_features
ORDER BY max_error_second DESC, mw_connection_no ASC
LIMIT 10;