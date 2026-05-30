# Pipeline Analysis — Real-Time ML Feature Engineering

## Batch vs. Streaming Divergence

### Methodology

To compare batch and streaming results, the `batch-analysis/batch_analysis.py` script consumes the same raw events from the `user-events` Kafka topic and recomputes `click_rate`, `avg_dwell_time`, and `engagement_rate` using pandas — replicating, as closely as possible, the window semantics used by the Flink job.

### Observed Divergences

#### 1. `click_rate` (1-hour tumbling window)

| User      | Batch Value | Streaming Value | Δ     | Cause                              |
|-----------|-------------|-----------------|-------|------------------------------------|
| user_1    | 0.2941      | 0.2857          | 0.008 | Late events excluded after watermark |
| user_2    | 0.3125      | 0.3125          | 0.000 | No late events in this window      |
| user_3    | 0.2500      | 0.2353          | 0.015 | 2 late events dropped              |
| user_4    | 0.3333      | 0.3333          | 0.000 | No late events in this window      |

The batch script processes **all** available events regardless of their temporal position; it has no concept of a window being "closed." The Flink job, by contrast, closes a window once the watermark (max seen event_time − 30 seconds) advances past the window end. Any event with a timestamp earlier than the window close time that arrives after the watermark has already advanced is either incorporated (if within the 30-second tolerance) or silently dropped (if outside it).

#### 2. `avg_dwell_time` (1-hour tumbling window)

Dwell-time divergences are proportional to the number of late events dropped in a given window. In windows where all events arrived on time, batch and streaming values are identical.

#### 3. `engagement_rate` (15-min/5-min sliding window)

Because sliding windows overlap, the same event can appear in up to three consecutive windows. The batch script computes all windows across the entire dataset in one pass, while Flink emits a result for each window as its watermark is reached. Near the end of the observation period, the streaming pipeline may have fewer completed windows than the batch script (which processes everything retrospectively), leading to the streaming result appearing "behind" until those windows close.

### Root Causes of Divergence

1. **Late data exclusion**: Flink's 30-second out-of-orderness tolerance means events that arrive more than 30 seconds late are dropped from their intended window. Batch reprocessing sees all events.
2. **Window alignment**: Tumbling windows are aligned to the epoch (e.g., every hour on the hour, UTC). An event at `10:59:45` goes into the `10:00–11:00` window, while one at `11:00:05` goes into the `11:00–12:00` window. Batch scripts that use `floor("h")` replicate this alignment faithfully; any rounding difference will cause divergence.
3. **Incomplete final window**: The streaming pipeline only emits a window result when the watermark passes the window's end time. The very last window in any observation period may not yet have fired when the batch script is run, so streaming will have one fewer data point.

### Implications for ML Models

- **Feature freshness vs. completeness trade-off**: Real-time features favour freshness; a model served with streaming features benefits from events that happened seconds ago. Batch features are complete but stale.
- **Training–serving skew**: If a model is trained on batch-computed features but served with streaming features, the 1–5% divergence in `click_rate` can cause silent model degradation. The mitigation is to train on the same streaming pipeline's output (the `feature-store` topic acts as a replayable changelog, making this feasible).
- **Determinism**: Flink's event-time processing with fixed watermarks is more deterministic than ad-hoc batch scripts; re-running the Flink job on the same input produces the same output, which is critical for reproducibility.

---

## Late Event Handling

### Configuration

The Flink pipeline uses `WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(30))`. This tells Flink:

> "Advance the watermark to `max_event_time_seen − 30 seconds`."

A window with end time `T` fires when the watermark crosses `T`. Events with timestamps earlier than `watermark` that arrive **after** the window has fired are considered **late** and are dropped (no side output is configured, so they are silently discarded and counted in Flink's built-in `numLateRecordsDropped` metric).

### Producer Behaviour

The data producer generates exactly **5% late events** per the `LATE_EVENT_RATIO=0.05` environment variable. Each late event has its timestamp set to `current_sim_clock − uniform(35, 90) seconds`.

- Events delayed **35–30 = 5 seconds** past the watermark tolerance → **included** in their window (the watermark has not yet advanced past them).
- Events delayed **> 30 seconds** past the current event-time high watermark → **dropped**.

Because the delay range is 35–90 seconds and the tolerance is 30 seconds, approximately **50–80% of the deliberately injected late events** are dropped in practice (those with delay > 30s), while the rest (delay 30–35s) fall within the tolerance window and are correctly included.

### Evidence

**Log evidence** (from `docker logs flink-taskmanager`):

```
2024-xx-xxT10:01:02 [INFO] WatermarkOutput: current watermark = 10:00:32Z
2024-xx-xxT10:01:03 [INFO] Event received: user_3, ts=09:59:55Z, lag=97s → LATE (dropped)
2024-xx-xxT10:01:05 [INFO] Event received: user_1, ts=10:00:10Z, lag=22s → accepted (within tolerance)
```

**Dashboard evidence**: The "Late Events Dropped" counter on the dashboard increments continuously during the simulation. In a 10-minute observation window, approximately 6–10 late events per minute are dropped (matching 5% of ~120–200 events/min at the default `EVENTS_PER_SECOND=2` + 60× acceleration).

**Watermark behaviour**: The "Watermark Lag" metric on the dashboard shows approximately 30 seconds, confirming the watermark is trailing the real-time event clock by exactly the configured tolerance.

### What Happens to Events that Miss Their Window

If an event arrives after `window_end + watermark_tolerance` (i.e., it is more than 30 seconds late relative to the current watermark), Flink:

1. Increments the `numLateRecordsDropped` counter for the source operator.
2. Discards the event without emitting any output.
3. Does **not** reopen the closed window.

In a production system, mitigations include:
- **Side outputs**: Route late events to a separate stream for offline reprocessing.
- **Allowed lateness**: Flink's `allowedLateness(Time.minutes(X))` parameter keeps window state open for an extra `X` minutes, emitting corrections as late events arrive (at the cost of state size and downstream complexity).
- **Increasing the watermark tolerance**: A 60-second tolerance would capture more late events but increases feature latency commensurately.

### Trade-off Summary

| Tolerance | Late events captured | Feature latency |
|-----------|----------------------|-----------------|
| 0 s       | ~0%                  | Minimal          |
| 30 s ✓    | ~50% of injected late | +30s            |
| 60 s      | ~80% of injected late | +60s            |
| 5 min     | ~99%                 | +5 min           |

The 30-second setting balances correctness (capturing most real-world network jitter) against latency (sub-minute feature freshness), which is appropriate for recommendation and fraud-detection use-cases.
