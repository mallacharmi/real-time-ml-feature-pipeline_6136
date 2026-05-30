"""
Real-Time ML Feature Pipeline — Observability Dashboard
========================================================
Features:
  - Entity Viewer: enter a user_id to see all their current features
  - Feature Freshness: per-feature time-since-last-update
  - Late Events Dropped counter
  - Current Watermark Lag
  - Auto-refresh via st.rerun()
"""

import json
import logging
import os
import threading
import time
from collections import defaultdict
from datetime import datetime, timezone

import pandas as pd
import streamlit as st
from kafka import KafkaConsumer, TopicPartition
from kafka.errors import NoBrokersAvailable

# ──────────────────────────────────────────────
# Configuration
# ──────────────────────────────────────────────
BOOTSTRAP_SERVERS  = os.getenv("BOOTSTRAP_SERVERS",  "kafka:9092")
FEATURE_STORE_TOPIC = os.getenv("FEATURE_STORE_TOPIC", "feature-store")
USER_EVENTS_TOPIC   = os.getenv("USER_EVENTS_TOPIC",   "user-events")
METRICS_TOPIC       = os.getenv("METRICS_TOPIC",       "flink-metrics")

REFRESH_INTERVAL_S  = 5
MAX_FEATURES_IN_MEM = 5_000

logging.basicConfig(level=logging.WARNING)

# ──────────────────────────────────────────────
# Page setup
# ──────────────────────────────────────────────
st.set_page_config(
    page_title="ML Feature Pipeline Dashboard",
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Custom CSS
st.markdown("""
<style>
    .metric-card {
        background: #1e1e2e;
        border: 1px solid #313244;
        border-radius: 8px;
        padding: 16px;
        text-align: center;
    }
    .stMetric label { font-size: 0.85rem !important; color: #cdd6f4 !important; }
    .freshness-ok   { color: #a6e3a1; font-weight: bold; }
    .freshness-warn { color: #f9e2af; font-weight: bold; }
    .freshness-stale{ color: #f38ba8; font-weight: bold; }
    .entity-header  { font-size: 1.4rem; font-weight: 600; color: #89b4fa; }
</style>
""", unsafe_allow_html=True)


# ──────────────────────────────────────────────
# Shared in-memory feature store
# (populated by background Kafka consumer thread)
# ──────────────────────────────────────────────
# Structure:
#   features[entity_id][feature_name] = {
#       "value": ..., "computed_at": ISO-str
#   }
# pipeline_metrics: rolling counters
if "features"         not in st.session_state:
    st.session_state.features = defaultdict(dict)
if "pipeline_metrics" not in st.session_state:
    st.session_state.pipeline_metrics = {
        "late_events_dropped":   0,
        "total_feature_updates": 0,
        "latest_watermark_iso":  None,
        "consumer_running":      False,
        "last_poll_time":        None,
    }
if "consumer_thread_started" not in st.session_state:
    st.session_state.consumer_thread_started = False


# ──────────────────────────────────────────────
# Background Kafka Consumer
# ──────────────────────────────────────────────
def _kafka_consumer_loop():
    """
    Runs in a daemon thread.  Polls feature-store and (optionally)
    flink-metrics topics, updating shared session_state.
    """
    features = st.session_state.features
    metrics  = st.session_state.pipeline_metrics

    # Retry loop for broker availability
    consumer = None
    for attempt in range(30):
        try:
            consumer = KafkaConsumer(
                FEATURE_STORE_TOPIC,
                bootstrap_servers=BOOTSTRAP_SERVERS,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                group_id="dashboard-feature-consumer",
                value_deserializer=lambda x: json.loads(x.decode("utf-8")),
                consumer_timeout_ms=2_000,
                max_poll_records=500,
            )
            break
        except NoBrokersAvailable:
            time.sleep(3)

    if consumer is None:
        return

    metrics["consumer_running"] = True

    while True:
        try:
            for msg in consumer:
                val = msg.value
                if not isinstance(val, dict):
                    continue

                entity_id    = val.get("entity_id", "")
                feature_name = val.get("feature_name", "")
                feature_val  = val.get("feature_value")
                computed_at  = val.get("computed_at", "")

                if not entity_id or not feature_name:
                    continue

                features[entity_id][feature_name] = {
                    "value":       feature_val,
                    "computed_at": computed_at,
                }
                metrics["total_feature_updates"] += 1

                # Detect late_events_dropped from feature name
                if feature_name == "late_events_dropped":
                    try:
                        metrics["late_events_dropped"] = int(feature_val)
                    except Exception:
                        pass

                # Detect watermark from feature name
                if feature_name == "current_watermark":
                    metrics["latest_watermark_iso"] = computed_at

            metrics["last_poll_time"] = datetime.now(timezone.utc).isoformat()
        except Exception:
            time.sleep(1)


# Start the consumer thread once
if not st.session_state.consumer_thread_started:
    t = threading.Thread(target=_kafka_consumer_loop, daemon=True)
    t.start()
    st.session_state.consumer_thread_started = True


# ──────────────────────────────────────────────
# Helper: compute freshness string + CSS class
# ──────────────────────────────────────────────
def _freshness(computed_at_iso: str) -> tuple[str, str]:
    """Return (human_label, css_class)."""
    if not computed_at_iso:
        return "N/A", "freshness-stale"
    try:
        ts = computed_at_iso.replace("Z", "+00:00")
        dt = datetime.fromisoformat(ts)
        age_s = int((datetime.now(timezone.utc) - dt).total_seconds())
        if age_s < 0:
            age_s = 0
        if age_s < 30:
            label = f"{age_s}s ago"
            css   = "freshness-ok"
        elif age_s < 120:
            label = f"{age_s}s ago"
            css   = "freshness-warn"
        else:
            mins = age_s // 60
            label = f"{mins}m {age_s % 60}s ago"
            css   = "freshness-stale"
        return label, css
    except Exception:
        return "parse error", "freshness-stale"


# ──────────────────────────────────────────────
# Sidebar — Entity Viewer input
# ──────────────────────────────────────────────
with st.sidebar:
    st.image("https://flink.apache.org/img/flink-header-logo.svg", width=120)
    st.markdown("## 🔍 Entity Viewer")
    entity_input = st.text_input(
        "Enter user_id or content_id",
        value="user_1",
        key="entity_input",
    )
    st.markdown("---")
    st.markdown("## ⚙️ Settings")
    auto_refresh = st.checkbox("Auto-refresh (5s)", value=True)
    st.markdown("---")
    st.markdown(
        "**Topics monitored**\n"
        f"- `{FEATURE_STORE_TOPIC}`\n"
        f"- `{USER_EVENTS_TOPIC}`"
    )
    known_entities = sorted(st.session_state.features.keys())
    if known_entities:
        st.markdown(f"**Known entities ({len(known_entities)})**")
        for e in known_entities[:20]:
            st.markdown(f"  `{e}`")


# ──────────────────────────────────────────────
# Header
# ──────────────────────────────────────────────
st.markdown("# ⚡ Real-Time ML Feature Pipeline")
st.markdown("**Apache Kafka + Apache Flink** — Live Feature Observability")
st.markdown("---")


# ──────────────────────────────────────────────
# Section 1: Pipeline Health Metrics
# ──────────────────────────────────────────────
st.markdown("## 📊 Pipeline Health Metrics")

metrics = st.session_state.pipeline_metrics
features_db = st.session_state.features

col1, col2, col3, col4, col5 = st.columns(5)

with col1:
    st.metric(
        label="💾 Total Feature Updates",
        value=f"{metrics['total_feature_updates']:,}",
    )

with col2:
    st.metric(
        label="⚠️ Late Events Dropped",
        value=str(metrics["late_events_dropped"]),
        help="Events that arrived after their window's watermark had passed",
    )

with col3:
    # Watermark lag = wall clock − latest computed_at
    wm_lag = "N/A"
    all_ts = []
    for entity_feats in features_db.values():
        for feat in entity_feats.values():
            ca = feat.get("computed_at", "")
            if ca:
                try:
                    all_ts.append(datetime.fromisoformat(ca.replace("Z", "+00:00")))
                except Exception:
                    pass
    if all_ts:
        latest_ts = max(all_ts)
        lag_s = int((datetime.now(timezone.utc) - latest_ts).total_seconds())
        wm_lag = f"{max(lag_s, 0)}s"
    st.metric(
        label="⏱ Watermark Lag",
        value=wm_lag,
        help="Difference between wall clock and the latest computed feature timestamp",
    )

with col4:
    st.metric(
        label="🗂 Unique Entities",
        value=str(len(features_db)),
    )

with col5:
    consumer_status = "🟢 Running" if metrics["consumer_running"] else "🔴 Connecting…"
    st.metric(label="Kafka Consumer", value=consumer_status)


# ──────────────────────────────────────────────
# Section 2: Feature Freshness Monitor
# ──────────────────────────────────────────────
st.markdown("---")
st.markdown("## 🕒 Feature Freshness Monitor")

TRACKED_FEATURES = ["click_rate", "avg_dwell_time", "engagement_rate"]
freshness_cols = st.columns(len(TRACKED_FEATURES))

for idx, fname in enumerate(TRACKED_FEATURES):
    # Find the most recently updated record for this feature name
    best_ts  = None
    best_val = None
    for entity_feats in features_db.values():
        if fname in entity_feats:
            ca = entity_feats[fname].get("computed_at", "")
            if ca:
                try:
                    dt = datetime.fromisoformat(ca.replace("Z", "+00:00"))
                    if best_ts is None or dt > best_ts:
                        best_ts  = dt
                        best_val = entity_feats[fname]["value"]
                except Exception:
                    pass

    label, css = _freshness(best_ts.isoformat() if best_ts else "")
    with freshness_cols[idx]:
        st.markdown(f"**`{fname}`**")
        if best_val is not None:
            st.markdown(f"Latest value: `{best_val}`")
        st.markdown(
            f'<span class="{css}">{label}</span>',
            unsafe_allow_html=True,
        )


# ──────────────────────────────────────────────
# Section 3: Entity Feature Viewer
# ──────────────────────────────────────────────
st.markdown("---")
st.markdown(f"## 🧑 Entity Viewer — `{entity_input}`")

if entity_input and entity_input in features_db:
    entity_feats = features_db[entity_input]
    rows = []
    for fname, data in sorted(entity_feats.items()):
        freshness_label, freshness_css = _freshness(data.get("computed_at", ""))
        rows.append({
            "Feature Name":  fname,
            "Value":         data.get("value"),
            "Computed At":   data.get("computed_at", ""),
            "Freshness":     freshness_label,
        })
    df = pd.DataFrame(rows)
    st.dataframe(df, use_container_width=True, hide_index=True)
elif entity_input:
    st.info(
        f"No features found yet for **{entity_input}**. "
        "Features will appear once the Flink job completes its first window. "
        f"Known entities: {', '.join(list(features_db.keys())[:10]) or 'none yet'}"
    )


# ──────────────────────────────────────────────
# Section 4: Feature Timeline
# ──────────────────────────────────────────────
st.markdown("---")
st.markdown("## 📈 Feature Value Overview")

if features_db:
    all_rows = []
    for eid, feats in features_db.items():
        for fname, data in feats.items():
            if isinstance(data.get("value"), (int, float)):
                all_rows.append({
                    "entity_id":    eid,
                    "feature_name": fname,
                    "value":        data["value"],
                    "computed_at":  data.get("computed_at", ""),
                })
    if all_rows:
        overview_df = (
            pd.DataFrame(all_rows)
            .sort_values("computed_at", ascending=False)
            .head(200)
        )
        st.dataframe(overview_df, use_container_width=True, hide_index=True)
    else:
        st.info("Waiting for numeric feature values…")
else:
    st.info("No feature data yet. Waiting for the Flink job to emit results…")


# ──────────────────────────────────────────────
# Section 5: All Entities Index
# ──────────────────────────────────────────────
st.markdown("---")
st.markdown("## 🗂 All Entities")

if features_db:
    entity_summary = []
    for eid, feats in sorted(features_db.items()):
        entity_summary.append({
            "Entity ID":      eid,
            "Feature Count":  len(feats),
            "Feature Names":  ", ".join(sorted(feats.keys())),
        })
    st.dataframe(
        pd.DataFrame(entity_summary),
        use_container_width=True,
        hide_index=True,
    )
else:
    st.info("Waiting for feature data from the pipeline…")


# ──────────────────────────────────────────────
# Footer + auto-refresh
# ──────────────────────────────────────────────
st.markdown("---")
st.caption(
    f"Last refreshed: {datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')} UTC  |  "
    f"Bootstrap: `{BOOTSTRAP_SERVERS}`  |  Feature Store Topic: `{FEATURE_STORE_TOPIC}`"
)

if auto_refresh:
    time.sleep(REFRESH_INTERVAL_S)
    st.rerun()
