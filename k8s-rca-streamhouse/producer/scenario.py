"""Scripted multi-deployment scenario.

Five rollouts run together. Error rate on each deploy_id is scored on its own
history, the same split ML_DETECT_ANOMALIES gets from PARTITION BY deploy_id.
Only payments steps outside its trained bound. The other four stay quiet, so a
finding for one deploy cannot move because a neighbour is being analyzed.

The local RCA rules follow agent/prompt.md. On Confluent the streaming agent
replaces this function; the inputs and the labels stay the same.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

WINDOW_COUNT = 24
WINDOW_SECONDS = 20
BASE = datetime(2026, 12, 3, 6, 0, 0, tzinfo=timezone.utc)
TRAIN_MIN = 12
LATENCY_WATCH_MS = 200.0
ERROR_WATCH_PCT = 2.0
DISK_FILL_WINDOW = 16
DISK_CLEANUP_PCT = 85.0

DEPLOYMENTS = (
    {
        "deploy_id": "dep-checkout-1042",
        "service": "checkout",
        "namespace": "shop",
        "version": "2.8.0",
        "previous_version": "2.7.4",
        "cluster": "prod-east",
        "start": 0,
        "succeed": 3,
        "degrade": None,
    },
    {
        "deploy_id": "dep-payments-221",
        "service": "payments",
        "namespace": "shop",
        "version": "4.1.3",
        "previous_version": "4.1.2",
        "cluster": "prod-east",
        "start": 0,
        "succeed": None,
        "degrade": 14,
        "recover": 20,
    },
    {
        "deploy_id": "dep-inventory-88",
        "service": "inventory",
        "namespace": "shop",
        "version": "1.9.2",
        "previous_version": "1.9.1",
        "cluster": "prod-east",
        "start": 0,
        "succeed": 4,
        "degrade": None,
    },
    {
        "deploy_id": "dep-search-15",
        "service": "search",
        "namespace": "shop",
        "version": "3.0.1",
        "previous_version": "2.9.0",
        "cluster": "prod-east",
        "start": 0,
        "succeed": 6,
        "degrade": None,
    },
    {
        "deploy_id": "dep-notify-7",
        "service": "notifications",
        "namespace": "shop",
        "version": "0.4.0",
        "previous_version": "0.3.9",
        "cluster": "prod-east",
        "start": 16,
        "succeed": 19,
        "degrade": None,
    },
)

REVIEWERS = (
    {"author": "Priya", "role": "SRE"},
    {"author": "Luis", "role": "service owner"},
    {"author": "Mina", "role": "oncall"},
)

# First APPROVE confirms the action. Later votes are recorded and do not delay it.
VOTES = (
    {"deploy_id": "dep-payments-221", "author": "Priya", "verdict": "APPROVE", "action": "ROLLBACK", "window": 15},
    {"deploy_id": "dep-payments-221", "author": "Luis", "verdict": "APPROVE", "action": "ROLLBACK", "window": 18},
    {"deploy_id": "dep-search-15", "author": "Luis", "verdict": "APPROVE", "action": "CLEANUP", "window": 17},
    {"deploy_id": "dep-search-15", "author": "Mina", "verdict": "APPROVE", "action": "CLEANUP", "window": 22},
)

_ERROR_LOGS = (
    "connection pool exhausted",
    "timeout calling ledger",
    "upstream 503 from ledger",
)


def unit(deploy_id: str, window: int) -> float:
    """Deterministic value in [-0.5, 0.5]. Stable across processes."""
    n = 0
    for ch in deploy_id:
        n = (n * 33 + ord(ch)) % 10007
    n = (n * 17 + window * 13) % 10007
    return (n / 10007) - 0.5


def window_start(index: int) -> datetime:
    return BASE + timedelta(seconds=index * WINDOW_SECONDS)


def stamp(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def reviews_for(deploy_id: str, window: int, action: str) -> dict:
    """Reviewer panel for one deploy at one window. The earliest APPROVE is enough."""
    if action not in ("ROLLBACK", "CLEANUP"):
        return {"needed": False, "reviewers": [], "taken_by": None}
    reviewers = []
    for person in REVIEWERS:
        vote = next(
            (
                item
                for item in VOTES
                if item["deploy_id"] == deploy_id
                and item["author"] == person["author"]
                and item["action"] == action
                and item["window"] <= window
            ),
            None,
        )
        reviewers.append(
            {
                "author": person["author"],
                "role": person["role"],
                "verdict": vote["verdict"] if vote else None,
                "window": vote["window"] if vote else None,
            }
        )
    approvals = [row for row in reviewers if row["verdict"] == "APPROVE"]
    taken = min(approvals, key=lambda row: row["window"]) if approvals else None
    return {"needed": True, "reviewers": reviewers, "taken_by": taken}


def _active(spec: dict, window: int) -> bool:
    return spec["start"] <= window < WINDOW_COUNT


def _outage(spec: dict, window: int) -> bool:
    start = spec.get("degrade")
    if start is None or window < start:
        return False
    recover = spec.get("recover")
    return recover is None or window < recover


def error_rate(spec: dict, window: int) -> float:
    j = unit(spec["deploy_id"], window)
    if _outage(spec, window):
        return round(7.4 + j * 0.6, 2)
    baselines = {
        "checkout": 0.35,
        "payments": 0.50,
        "inventory": 0.48,
        "search": 0.28,
        "notifications": 0.22,
    }
    return round(baselines[spec["service"]] + j * 0.08, 2)


def latency_p99(spec: dict, window: int) -> float:
    j = unit(spec["deploy_id"], window + 3)
    if spec["service"] == "inventory":
        return round(40 + window * 9 + j * 2, 1)
    if _outage(spec, window):
        return round(380 + j * 20, 1)
    return round(85 + j * 8, 1)


def restart_count(spec: dict, window: int) -> int:
    start = spec.get("degrade")
    if spec["service"] != "payments" or start is None or window < start:
        return 0
    recover = spec.get("recover")
    peak = window if recover is None else min(window, recover - 1)
    return min(5, 2 + (peak - start))


def cpu_pct(spec: dict, window: int) -> float:
    j = unit(spec["deploy_id"], window + 7)
    if _outage(spec, window):
        return round(82 + j * 6, 1)
    return round(34 + j * 8, 1)


def disk_used_pct(spec: dict, window: int) -> float:
    j = unit(spec["deploy_id"], window + 11)
    if spec["service"] == "search" and window >= DISK_FILL_WINDOW:
        return round(92 + j * 1.2, 1)
    base = {"checkout": 37.0, "payments": 41.0, "inventory": 34.0, "search": 43.0, "notifications": 29.0}
    return round(base[spec["service"]] + j * 1.2, 1)


def log_bytes_mb(spec: dict, window: int) -> float:
    j = unit(spec["deploy_id"], window + 19)
    if spec["service"] == "search" and window >= DISK_FILL_WINDOW:
        return round(2400 + j * 40, 1)
    base = {"checkout": 90.0, "payments": 110.0, "inventory": 70.0, "search": 130.0, "notifications": 40.0}
    return round(base[spec["service"]] + j * 8, 1)


def is_anomaly(values: list[float], floor: float = 1.0) -> bool:
    """Stand-in for ML_DETECT_ANOMALIES on one deploy_id.

    The first TRAIN_MIN points are the healthy baseline and stay frozen.
    A later point is an anomaly only when it clears that bound by at least
    ``floor`` (one percentage point for rates, 50 MB for log volume).
    """
    if len(values) < TRAIN_MIN + 1:
        return False
    train = values[:TRAIN_MIN]
    mean = sum(train) / len(train)
    var = sum((v - mean) ** 2 for v in train) / len(train)
    upper = mean + max(4 * (var**0.5), floor)
    return values[-1] > upper and values[-1] > mean


def rollout_events(spec: dict) -> list[tuple[int, str, int]]:
    """(window, event_type, replicas_ready) in time order."""
    start = spec["start"]
    events = [(start, "STARTED", 1)]
    mid = start + 1
    succeed = spec["succeed"]
    degrade = spec["degrade"]
    mid_ok = (degrade is None or mid < degrade) and (succeed is None or mid < succeed)
    if mid_ok:
        events.append((mid, "PROGRESSING", 4))
    if succeed is not None and (degrade is None or succeed < degrade):
        events.append((succeed, "SUCCEEDED", 6))
    if degrade is not None:
        events.append((degrade, "DEGRADED", 3))
    recover = spec.get("recover")
    if recover is not None:
        events.append((recover, "ROLLED_BACK", 6))
    return events


def status_at(spec: dict, window: int) -> tuple[str, int] | None:
    if not _active(spec, window):
        return None
    current = None
    for event_window, event_type, ready in rollout_events(spec):
        if event_window <= window:
            current = (event_type, ready)
    return current


def _prior_clause(prior: dict | None, action: str) -> str:
    if not prior:
        return "No historical decision exists for this deploy_id yet."
    held = " That historical call still holds." if prior["recommended_action"] == action else ""
    return (
        f"Historical decision at window {prior['window'] + 1} was "
        f"{prior['recommended_action']}.{held}"
    )


def classify(spec: dict, point: dict, anomaly: bool, prior: dict | None) -> dict:
    """Same priority order as agent/prompt.md, including the prior finding."""
    service = spec["service"]
    version = spec["version"]
    rolled_back = prior is not None and prior["recommended_action"] == "ROLLBACK"
    if anomaly:
        action = "ROLLBACK"
        return {
            "severity": "INCIDENT",
            "hypothesis": (
                f"{service} {version} lifted error rate to {point['error_rate']}% "
                f"above the trained bound, with container restarts and ledger errors."
            ),
            "confidence": 0.94,
            "recommended_action": action,
            "issue": "Payment issue",
            "evidence": point["sample_error"] or "error rate above the trained bound",
            "reasoning": (
                f"{_prior_clause(prior, action)} "
                f"The anomaly flag is the only signal that opens an incident. "
                f"Roll back to {spec['previous_version']}. "
                f"This finding is only about {spec['deploy_id']}."
            ),
        }
    if point.get("anomaly_disk") or point.get("anomaly_log_volume"):
        action = "CLEANUP"
        return {
            "severity": "WATCH",
            "hypothesis": (
                f"{service} {version} disk is {point['disk_used_pct']}% and log volume is "
                f"{point['log_bytes_mb']} MB, past the {int(DISK_CLEANUP_PCT)}% cleanup line."
            ),
            "confidence": 0.91,
            "recommended_action": action,
            "issue": "Disk full",
            "evidence": point["sample_error"] or "disk and log volume above the trained bound",
            "reasoning": (
                f"{_prior_clause(prior, action)} "
                "ML_DETECT_ANOMALIES flagged disk_used_pct and log_bytes_mb for this deploy_id. "
                "Clean up pod logs. Do not roll this deployment back."
            ),
        }
    if rolled_back and point["error_rate"] < ERROR_WATCH_PCT:
        action = "NONE"
        return {
            "severity": "NOMINAL",
            "hypothesis": (
                f"{service} {version} error rate {point['error_rate']}% is back inside the trained bound "
                f"after the historical rollback."
            ),
            "confidence": 0.9,
            "recommended_action": action,
            "issue": "",
            "evidence": "error rate inside the trained bound",
            "reasoning": (
                f"{_prior_clause(prior, action)} "
                f"The earlier ROLLBACK stands. Leftover restart counts from that incident "
                f"do not open a new watch. Leave {spec['deploy_id']} on {spec['previous_version']}."
            ),
        }
    if point["restart_count"] > 0 or point["error_rate"] >= ERROR_WATCH_PCT:
        return {
            "severity": "WATCH",
            "hypothesis": (
                f"{service} {version} shows restarts or an error rate of {point['error_rate']}% "
                f"while the anomaly flag is still false."
            ),
            "confidence": 0.7,
            "recommended_action": "HOLD",
            "issue": "",
            "evidence": f"error rate {point['error_rate']}% and {point['restart_count']} restarts",
            "reasoning": (
                f"{_prior_clause(prior, 'HOLD')} "
                "Restarts and a raw error rate cannot open an incident while the detector is quiet. "
                "Hold the rollout and keep watching this deploy_id."
            ),
        }
    if point["latency_p99_ms"] >= LATENCY_WATCH_MS:
        return {
            "severity": "WATCH",
            "hypothesis": (
                f"{service} {version} p99 latency is {point['latency_p99_ms']} ms. "
                f"Error rate is still inside the trained bound."
            ),
            "confidence": 0.62,
            "recommended_action": "WATCH",
            "issue": "",
            "evidence": f"p99 {point['latency_p99_ms']} ms",
            "reasoning": (
                f"{_prior_clause(prior, 'WATCH')} "
                "Latency crossed the watch line. The error-rate detector has not fired, "
                "so this stays a watch on this deploy_id alone."
            ),
        }
    return {
        "severity": "NOMINAL",
        "hypothesis": (
            f"{service} {version} error rate {point['error_rate']}% is inside the trained bound."
        ),
        "confidence": 0.86,
        "recommended_action": "NONE",
        "issue": "",
        "evidence": "none",
        "reasoning": (
            f"{_prior_clause(prior, 'NONE')} "
            f"No anomaly, no restart burst, and latency is under {int(LATENCY_WATCH_MS)} ms. "
            f"Leave {spec['deploy_id']} running."
        ),
    }


def _point(
    spec: dict,
    window: int,
    history: list[float],
    disk_history: list[float],
    log_history: list[float],
    prior: dict | None,
    trail: list[dict],
) -> dict:
    rate = error_rate(spec, window)
    history.append(rate)
    disk = disk_used_pct(spec, window)
    logs_mb = log_bytes_mb(spec, window)
    disk_history.append(disk)
    log_history.append(logs_mb)
    anomaly = is_anomaly(history)
    anomaly_disk = is_anomaly(disk_history, floor=1.0)
    anomaly_logs = is_anomaly(log_history, floor=50.0)
    sample = None
    logs = 0
    if _outage(spec, window):
        sample = _ERROR_LOGS[window % len(_ERROR_LOGS)]
        logs = 3
    elif spec["service"] == "search" and window >= DISK_FILL_WINDOW:
        sample = "log directory full, disk above threshold"
    status, ready = status_at(spec, window)
    point = {
        "deploy_id": spec["deploy_id"],
        "service": spec["service"],
        "namespace": spec["namespace"],
        "version": spec["version"],
        "previous_version": spec["previous_version"],
        "cluster": spec["cluster"],
        "status": status,
        "replicas_desired": 6,
        "replicas_ready": ready,
        "error_rate": rate,
        "latency_p99_ms": latency_p99(spec, window),
        "restart_count": restart_count(spec, window),
        "cpu_pct": cpu_pct(spec, window),
        "disk_used_pct": disk,
        "log_bytes_mb": logs_mb,
        "error_logs": logs,
        "sample_error": sample,
        "anomaly_error_rate": anomaly,
        "anomaly_disk": anomaly_disk,
        "anomaly_log_volume": anomaly_logs,
        "error_rate_series": [round(v, 2) for v in history],
    }
    point["rca"] = classify(spec, point, anomaly, prior)
    decided = {
        "window": window,
        "severity": point["rca"]["severity"],
        "recommended_action": point["rca"]["recommended_action"],
    }
    trail.append(decided)
    point["rca"]["prior_action"] = prior["recommended_action"] if prior else None
    point["rca"]["prior_window"] = prior["window"] if prior else None
    point["decisions"] = [dict(item) for item in trail]
    return point


def build_scenario() -> dict:
    histories = {spec["deploy_id"]: [] for spec in DEPLOYMENTS}
    disk_histories = {spec["deploy_id"]: [] for spec in DEPLOYMENTS}
    log_histories = {spec["deploy_id"]: [] for spec in DEPLOYMENTS}
    priors: dict[str, dict | None] = {spec["deploy_id"]: None for spec in DEPLOYMENTS}
    trails: dict[str, list[dict]] = {spec["deploy_id"]: [] for spec in DEPLOYMENTS}
    frames = []
    for window in range(WINDOW_COUNT):
        deployments = []
        for spec in DEPLOYMENTS:
            if not _active(spec, window):
                continue
            point = _point(
                spec,
                window,
                histories[spec["deploy_id"]],
                disk_histories[spec["deploy_id"]],
                log_histories[spec["deploy_id"]],
                priors[spec["deploy_id"]],
                trails[spec["deploy_id"]],
            )
            priors[spec["deploy_id"]] = {
                "window": window,
                "recommended_action": point["rca"]["recommended_action"],
                "severity": point["rca"]["severity"],
            }
            point["review"] = reviews_for(
                spec["deploy_id"], window, point["rca"]["recommended_action"]
            )
            deployments.append(point)
        frames.append(
            {
                "window": window,
                "window_start": stamp(window_start(window)),
                "window_end": stamp(window_start(window + 1)),
                "deployments": deployments,
            }
        )
    return {
        "window_seconds": WINDOW_SECONDS,
        "window_count": WINDOW_COUNT,
        "train_min": TRAIN_MIN,
        "anomaly_deploy_id": "dep-payments-221",
        "anomaly_window": 14,
        "frames": frames,
    }


def _metric_rows(
    spec: dict,
    window: int,
    rate: float,
    latency: float,
    restarts: int,
    cpu: float,
    disk: float,
    log_mb: float,
) -> list[dict]:
    start = window_start(window)
    rows = []
    for offset in (2, 7, 12, 17):
        j = unit(spec["deploy_id"], window * 10 + offset) * 0.04
        rows.append(
            {
                "deploy_id": spec["deploy_id"],
                "service": spec["service"],
                "error_rate": round(rate + j, 2),
                "latency_p99_ms": round(latency + j * 10, 1),
                "restart_count": restarts,
                "cpu_pct": round(cpu + j * 5, 1),
                "disk_used_pct": round(disk + j, 1),
                "log_bytes_mb": round(log_mb + j * 2, 1),
                "event_time": stamp(start + timedelta(seconds=offset)),
            }
        )
    return rows


def topic_records(scenario: dict | None = None) -> dict[str, list[dict]]:
    """Raw topic rows. Metrics in a window average back to the frame value."""
    scenario = scenario or build_scenario()
    deployment_events: list[dict] = []
    pod_logs: list[dict] = []
    metrics: list[dict] = []
    feedback: list[dict] = []
    findings: list[dict] = []

    for spec in DEPLOYMENTS:
        for event_window, event_type, ready in rollout_events(spec):
            deployment_events.append(
                {
                    "deploy_id": spec["deploy_id"],
                    "service": spec["service"],
                    "namespace": spec["namespace"],
                    "version": spec["version"],
                    "previous_version": spec["previous_version"],
                    "cluster": spec["cluster"],
                    "event_type": event_type,
                    "replicas_desired": 6,
                    "replicas_ready": ready,
                    "event_time": stamp(window_start(event_window) + timedelta(seconds=1)),
                }
            )

    roles = {person["author"]: person["role"] for person in REVIEWERS}
    for vote in VOTES:
        feedback.append(
            {
                "deploy_id": vote["deploy_id"],
                "author": vote["author"],
                "role": roles[vote["author"]],
                "verdict": vote["verdict"],
                "action": vote["action"],
                "message": f"{vote['verdict']} {vote['action']}",
                "event_time": stamp(window_start(vote["window"]) + timedelta(seconds=5)),
            }
        )

    by_window = {frame["window"]: frame for frame in scenario["frames"]}
    for window, frame in by_window.items():
        start = window_start(window)
        for dep in frame["deployments"]:
            spec = next(s for s in DEPLOYMENTS if s["deploy_id"] == dep["deploy_id"])
            metrics.extend(
                _metric_rows(
                    spec,
                    window,
                    dep["error_rate"],
                    dep["latency_p99_ms"],
                    dep["restart_count"],
                    dep["cpu_pct"],
                    dep["disk_used_pct"],
                    dep["log_bytes_mb"],
                )
            )
            pod = f"{spec['service']}-{spec['deploy_id'].rsplit('-', 1)[-1]}-0"
            pod_logs.append(
                {
                    "deploy_id": spec["deploy_id"],
                    "service": spec["service"],
                    "pod": pod,
                    "level": "INFO",
                    "message": "readiness probe ok",
                    "event_time": stamp(start + timedelta(seconds=9)),
                }
            )
            if dep["sample_error"]:
                for offset in (4, 10, 15):
                    pod_logs.append(
                        {
                            "deploy_id": spec["deploy_id"],
                            "service": spec["service"],
                            "pod": pod,
                            "level": "ERROR",
                            "message": dep["sample_error"],
                            "event_time": stamp(start + timedelta(seconds=offset)),
                        }
                    )
            rca = dep["rca"]
            findings.append(
                {
                    "deploy_id": dep["deploy_id"],
                    "service": dep["service"],
                    "version": dep["version"],
                    "status": dep["status"],
                    "window_time": frame["window_end"],
                    "anomaly_error_rate": dep["anomaly_error_rate"],
                    "error_rate": dep["error_rate"],
                    "severity": rca["severity"],
                    "hypothesis": rca["hypothesis"],
                    "confidence": rca["confidence"],
                    "recommended_action": rca["recommended_action"],
                    "evidence": rca["evidence"],
                    "reasoning": rca["reasoning"],
                    "prior_action": rca["prior_action"],
                    "prior_window": None if rca["prior_window"] is None else rca["prior_window"] + 1,
                }
            )

    def by_time(rows: list[dict]) -> list[dict]:
        return sorted(rows, key=lambda row: row["event_time"] if "event_time" in row else row["window_time"])

    return {
        "deployment_events": by_time(deployment_events),
        "pod_logs": by_time(pod_logs),
        "metrics": by_time(metrics),
        "human_feedback": by_time(feedback),
        "rca_findings": by_time(findings),
    }
