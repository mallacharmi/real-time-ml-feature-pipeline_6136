SET 'execution.checkpointing.interval' = '30s';
SET 'parallelism.default' = '1';
SET 'table.exec.source.idle-timeout' = '10s';

CREATE TABLE user_events (
    user_id       STRING,
    content_id    STRING,
    event_type    STRING,
    dwell_time_ms BIGINT,
    `timestamp`   STRING,
    event_time    AS TO_TIMESTAMP_LTZ(
                      CAST(UNIX_TIMESTAMP(`timestamp`, 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS BIGINT) * 1000,
                      3),
    WATERMARK FOR event_time AS event_time - INTERVAL '30' SECOND
) WITH (
    'connector'                    = 'kafka',
    'topic'                        = 'user-events',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id'          = 'flink-sql-ue',
    'scan.startup.mode'            = 'earliest-offset',
    'format'                       = 'json',
    'json.ignore-parse-errors'     = 'true'
);

CREATE TABLE content_metadata (
    content_id        STRING,
    category          STRING,
    creator_id        STRING,
    publish_timestamp STRING
) WITH (
    'connector'                    = 'kafka',
    'topic'                        = 'content-metadata',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id'          = 'flink-sql-cm',
    'scan.startup.mode'            = 'earliest-offset',
    'format'                       = 'json',
    'json.ignore-parse-errors'     = 'true'
);

CREATE TABLE feature_store (
    entity_id     STRING,
    feature_name  STRING,
    feature_value DOUBLE,
    computed_at   STRING
) WITH (
    'connector'                    = 'kafka',
    'topic'                        = 'feature-store',
    'properties.bootstrap.servers' = 'kafka:9092',
    'format'                       = 'json'
);

INSERT INTO feature_store
SELECT
    CONCAT(user_id, ':click_rate') AS entity_id,
    'click_rate'                   AS feature_name,
    CAST(SUM(CASE WHEN event_type='click' THEN 1.0 ELSE 0.0 END) / COUNT(*) AS DOUBLE) AS feature_value,
    CAST(TUMBLE_END(event_time, INTERVAL '60' MINUTE) AS STRING) AS computed_at
FROM user_events
GROUP BY user_id, TUMBLE(event_time, INTERVAL '60' MINUTE);

INSERT INTO feature_store
SELECT
    CONCAT(user_id, ':avg_dwell_time') AS entity_id,
    'avg_dwell_time'                   AS feature_name,
    CAST(AVG(CAST(dwell_time_ms AS DOUBLE)) AS DOUBLE) AS feature_value,
    CAST(TUMBLE_END(event_time, INTERVAL '60' MINUTE) AS STRING) AS computed_at
FROM user_events
GROUP BY user_id, TUMBLE(event_time, INTERVAL '60' MINUTE);

INSERT INTO feature_store
SELECT
    CONCAT(content_id, ':engagement_rate') AS entity_id,
    'engagement_rate'                      AS feature_name,
    CAST(
        SUM(CASE WHEN event_type IN ('like','share') THEN 1.0 ELSE 0.0 END)
        / NULLIF(SUM(CASE WHEN event_type='view' THEN 1.0 ELSE 0.0 END), 0)
    AS DOUBLE)                             AS feature_value,
    CAST(HOP_END(event_time, INTERVAL '5' MINUTE, INTERVAL '15' MINUTE) AS STRING) AS computed_at
FROM user_events
GROUP BY content_id, HOP(event_time, INTERVAL '5' MINUTE, INTERVAL '15' MINUTE);

-- category_affinity_score: regular streaming join (no primary key needed)
-- Both sides are kafka sources; Flink buffers both in state and joins naturally
INSERT INTO feature_store
SELECT
    CONCAT(ue.user_id, ':category:', cm.category) AS entity_id,
    'category_affinity_score'                      AS feature_name,
    CAST(COUNT(*) AS DOUBLE)                        AS feature_value,
    CAST(TUMBLE_END(ue.event_time, INTERVAL '60' MINUTE) AS STRING) AS computed_at
FROM user_events AS ue
JOIN content_metadata AS cm ON ue.content_id = cm.content_id
GROUP BY ue.user_id, cm.category, TUMBLE(ue.event_time, INTERVAL '60' MINUTE);
