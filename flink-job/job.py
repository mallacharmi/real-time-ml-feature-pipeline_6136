import logging, os, time, tempfile
logging.basicConfig(level=logging.INFO, format="%(asctime)s [FLINK-JOB] %(levelname)s — %(message)s")
log = logging.getLogger(__name__)

BOOTSTRAP           = os.getenv("BOOTSTRAP_SERVERS",               "kafka:9092")
USER_EVENTS_TOPIC   = os.getenv("USER_EVENTS_TOPIC",               "user-events")
CONTENT_META_TOPIC  = os.getenv("CONTENT_METADATA_TOPIC",          "content-metadata")
FEATURE_STORE_TOPIC = os.getenv("FEATURE_STORE_TOPIC",             "feature-store")
WATERMARK_S         = int(os.getenv("WATERMARK_DELAY_SECONDS",     "30"))
TUMBLING_MIN        = int(os.getenv("TUMBLING_WINDOW_MINUTES",     "60"))
SLIDING_MIN         = int(os.getenv("SLIDING_WINDOW_MINUTES",      "15"))
SLIDING_SLIDE_MIN   = int(os.getenv("SLIDING_WINDOW_SLIDE_MINUTES","5"))
JM_HOST             = os.getenv("FLINK_JOBMANAGER_HOST",           "flink-jobmanager")
JM_PORT             = os.getenv("FLINK_JOBMANAGER_PORT",           "8081")

def _write_flink_conf():
    conf_dir = tempfile.mkdtemp(prefix="flink-conf-")
    with open(os.path.join(conf_dir, "flink-conf.yaml"), "w") as f:
        f.write(f"jobmanager.rpc.address: {JM_HOST}\nrest.address: {JM_HOST}\nrest.port: {JM_PORT}\nparallelism.default: 1\nexecution.checkpointing.interval: 30000\n")
    os.environ["FLINK_CONF_DIR"] = conf_dir

def _wait_for_kafka():
    from kafka import KafkaConsumer
    deadline = time.time() + 120
    while time.time() < deadline:
        try:
            c = KafkaConsumer(bootstrap_servers=BOOTSTRAP, request_timeout_ms=5000, consumer_timeout_ms=2000)
            c.topics(); c.close(); log.info("Kafka ready."); return
        except Exception as e:
            log.warning("Kafka not ready (%s), retrying...", e); time.sleep(5)

def main():
    _write_flink_conf()
    _wait_for_kafka()
    time.sleep(10)

    from pyflink.table import EnvironmentSettings, TableEnvironment
    t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    cfg = t_env.get_config()
    cfg.set("rest.address", JM_HOST); cfg.set("rest.port", JM_PORT)
    cfg.set("parallelism.default", "1"); cfg.set("execution.checkpointing.interval", "30s")
    cfg.set("table.exec.source.idle-timeout", "10s")

    t_env.execute_sql(f"""
CREATE TABLE IF NOT EXISTS user_events (
    user_id       STRING,
    content_id    STRING,
    event_type    STRING,
    dwell_time_ms BIGINT,
    `timestamp`   STRING,
    event_time    AS TO_TIMESTAMP_LTZ(
                      CAST(UNIX_TIMESTAMP(`timestamp`, 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS BIGINT) * 1000, 3),
    WATERMARK FOR event_time AS event_time - INTERVAL '{WATERMARK_S}' SECOND
) WITH (
    'connector'='kafka','topic'='{USER_EVENTS_TOPIC}',
    'properties.bootstrap.servers'='{BOOTSTRAP}','properties.group.id'='flink-sql-ue',
    'scan.startup.mode'='earliest-offset','format'='json','json.ignore-parse-errors'='true'
)""")

    t_env.execute_sql(f"""
CREATE TABLE IF NOT EXISTS content_metadata (
    content_id STRING, category STRING, creator_id STRING, publish_timestamp STRING
) WITH (
    'connector'='kafka','topic'='{CONTENT_META_TOPIC}',
    'properties.bootstrap.servers'='{BOOTSTRAP}','properties.group.id'='flink-sql-cm',
    'scan.startup.mode'='earliest-offset','format'='json','json.ignore-parse-errors'='true'
)""")

    t_env.execute_sql(f"""
CREATE TABLE IF NOT EXISTS feature_store (
    entity_id STRING, feature_name STRING, feature_value DOUBLE, computed_at STRING
) WITH (
    'connector'='kafka','topic'='{FEATURE_STORE_TOPIC}',
    'properties.bootstrap.servers'='{BOOTSTRAP}','format'='json'
)""")

    ss = t_env.create_statement_set()

    ss.add_insert_sql(f"""
INSERT INTO feature_store SELECT
    CONCAT(user_id,':click_rate'), 'click_rate',
    CAST(SUM(CASE WHEN event_type='click' THEN 1.0 ELSE 0.0 END)/COUNT(*) AS DOUBLE),
    CAST(TUMBLE_END(event_time,INTERVAL '{TUMBLING_MIN}' MINUTE) AS STRING)
FROM user_events GROUP BY user_id, TUMBLE(event_time,INTERVAL '{TUMBLING_MIN}' MINUTE)""")

    ss.add_insert_sql(f"""
INSERT INTO feature_store SELECT
    CONCAT(user_id,':avg_dwell_time'), 'avg_dwell_time',
    CAST(AVG(CAST(dwell_time_ms AS DOUBLE)) AS DOUBLE),
    CAST(TUMBLE_END(event_time,INTERVAL '{TUMBLING_MIN}' MINUTE) AS STRING)
FROM user_events GROUP BY user_id, TUMBLE(event_time,INTERVAL '{TUMBLING_MIN}' MINUTE)""")

    ss.add_insert_sql(f"""
INSERT INTO feature_store SELECT
    CONCAT(content_id,':engagement_rate'), 'engagement_rate',
    CAST(SUM(CASE WHEN event_type IN ('like','share') THEN 1.0 ELSE 0.0 END)
        /NULLIF(SUM(CASE WHEN event_type='view' THEN 1.0 ELSE 0.0 END),0) AS DOUBLE),
    CAST(HOP_END(event_time,INTERVAL '{SLIDING_SLIDE_MIN}' MINUTE,INTERVAL '{SLIDING_MIN}' MINUTE) AS STRING)
FROM user_events GROUP BY content_id, HOP(event_time,INTERVAL '{SLIDING_SLIDE_MIN}' MINUTE,INTERVAL '{SLIDING_MIN}' MINUTE)""")

    ss.add_insert_sql(f"""
INSERT INTO feature_store SELECT
    CONCAT(ue.user_id,':category:',cm.category), 'category_affinity_score',
    CAST(COUNT(*) AS DOUBLE),
    CAST(TUMBLE_END(ue.event_time,INTERVAL '{TUMBLING_MIN}' MINUTE) AS STRING)
FROM user_events AS ue
JOIN content_metadata AS cm ON ue.content_id = cm.content_id
GROUP BY ue.user_id, cm.category, TUMBLE(ue.event_time,INTERVAL '{TUMBLING_MIN}' MINUTE)""")

    log.info("Submitting to Flink...")
    result = ss.execute()
    jc = result.get_job_client()
    if jc: log.info("SUCCESS — Job ID: %s", jc.get_job_id())

    while True:
        time.sleep(60)
        if jc:
            try: log.info("Job status: %s", jc.get_job_status().result())
            except Exception as e: log.warning("Status poll: %s", e)

if __name__ == "__main__":
    main()
