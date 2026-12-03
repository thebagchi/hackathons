"""One-shot deploy of the RCA pipeline onto a Confluent Flink pool.

The dashboard calls ``start`` once. That submits the SQL files in order, leaves
the continuous statements running, then produces the dummy topics. A second
click is refused while the first job is still going.
"""

from __future__ import annotations

import base64
import json
import subprocess
import threading
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
QUICKSTART = ROOT.parent / "quickstart-streamhouse"
ENV_FILE = ROOT / "confluent.env"
CARD = QUICKSTART / "tmp" / "agentic-pit-decisions-card.env"

STEPS = (
    ("sources", ROOT / "sql" / "01_sources.sql"),
    ("current_deployments", ROOT / "sql" / "02_current_deployments.sql"),
    ("windows", ROOT / "sql" / "03_error_rate_windows.sql"),
    ("deployment_impact", ROOT / "sql" / "04_deployment_impact.sql"),
    ("decision_history", ROOT / "sql" / "06_latest_decision.sql"),
    ("agent", ROOT / "agent" / "rca_agent.sql"),
    ("human_decisions", ROOT / "sql" / "07_human_decisions.sql"),
)

REQUIRED = (
    "flink_rest_endpoint",
    "organization_id",
    "environment_id",
    "compute_pool_id",
    "catalog",
    "database",
    "flink_api_key",
    "flink_api_secret",
    "kafka_bootstrap",
    "kafka_api_key",
    "kafka_api_secret",
    "kafka_cluster_id",
)

ALIASES = {
    "flink_rest_endpoint": ("flink_rest_endpoint", "F1_FLINK_REST_ENDPOINT"),
    "organization_id": ("organization_id", "F1_ORGANIZATION_ID"),
    "environment_id": ("environment_id", "F1_ENVIRONMENT_ID"),
    "compute_pool_id": ("compute_pool_id", "F1_COMPUTE_POOL_ID"),
    "catalog": ("catalog", "F1_CATALOG"),
    "database": ("database", "F1_DATABASE"),
    "flink_api_key": ("flink_api_key", "F1_FLINK_API_KEY"),
    "flink_api_secret": ("flink_api_secret", "F1_FLINK_API_SECRET"),
    "kafka_bootstrap": ("kafka_bootstrap", "F1_KAFKA_BOOTSTRAP"),
    "kafka_api_key": ("kafka_api_key", "F1_KAFKA_API_KEY"),
    "kafka_api_secret": ("kafka_api_secret", "F1_KAFKA_API_SECRET"),
    "kafka_cluster_id": ("kafka_cluster_id", "F1_CLUSTER_ID"),
}

_lock = threading.Lock()
_state = {"state": "idle", "log": [], "error": None, "source": None}


class DeployError(Exception):
    pass


def parse_env(text: str) -> dict[str, str]:
    found: dict[str, str] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        found[key.strip()] = value.strip().strip('"').strip("'")
    return found


def canonical(raw: dict[str, str]) -> dict[str, str]:
    out: dict[str, str] = {}
    for name, keys in ALIASES.items():
        for key in keys:
            value = (raw.get(key) or "").strip()
            if value:
                out[name] = value
                break
    return out


def missing(creds: dict[str, str]) -> list[str]:
    return [name for name in REQUIRED if not creds.get(name)]


def load_saved() -> tuple[dict[str, str], str | None]:
    for path, label in ((ENV_FILE, "confluent.env"), (CARD, "quickstart credential card")):
        if path.exists():
            creds = canonical(parse_env(path.read_text(encoding="utf-8-sig")))
            if not missing(creds):
                return creds, label
    return {}, None


def save_env(creds: dict[str, str]) -> None:
    lines = [f"{name}={creds[name]}" for name in REQUIRED]
    for name in REQUIRED:
        for key in ALIASES[name]:
            if key.startswith("F1_"):
                lines.append(f"{key}={creds[name]}")
    ENV_FILE.write_text("\n".join(lines) + "\n", encoding="utf-8")


def f1_sql_command(sql_path: Path, card: Path | None = None) -> list[str]:
    """Submit one SQL file the way the pit-decisions lab does.

    ``uv run f1-sql`` is ``scripts.pit_decisions.sql_shell:main`` in quickstart-streamhouse.
    """
    return [
        "uv",
        "run",
        "--project",
        str(QUICKSTART),
        "f1-sql",
        "--creds",
        str(card or CARD),
        "--file",
        str(sql_path),
    ]


EXPECTED_TABLES = {
    "deployment_events",
    "pod_logs",
    "metrics",
    "human_feedback",
    "current_deployments",
    "error_rate_windows",
    "error_log_windows",
    "deployment_impact",
    "rca_findings",
    "latest_decision",
    "human_decisions",
}
REQUIRED_TO_CONNECT = {"current_deployments", "rca_findings"}


def table_name(row) -> str:
    if isinstance(row, list):
        return str(row[0]).strip("`") if row else ""
    if isinstance(row, dict):
        for key in ("name", "table_name", "table name"):
            if row.get(key):
                return str(row[key]).strip("`")
        values = list(row.values())
        return str(values[0]).strip("`") if values else ""
    return str(row).strip("`")


def connect_report(names: set[str]) -> tuple[bool, list[str], list[str]]:
    """Whether this catalog already has the RCA deployment, plus present and missing tables."""
    present = sorted(EXPECTED_TABLES & names)
    absent = sorted(EXPECTED_TABLES - names)
    return REQUIRED_TO_CONNECT <= names, present, absent


def connection() -> dict:
    creds, source = load_saved()
    with _lock:
        job = dict(_state)
    return {
        "configured": bool(creds),
        "source": source,
        "catalog": creds.get("catalog", ""),
        "database": creds.get("database", ""),
        "state": job["state"],
    }


def status() -> dict:
    with _lock:
        return {"state": _state["state"], "log": list(_state["log"]), "error": _state["error"]}


def _log(line: str) -> None:
    with _lock:
        _state["log"].append(line)


def split_statements(text: str) -> list[str]:
    """Split on a semicolon that ends a line and is not inside a comment."""
    statements: list[str] = []
    buffer: list[str] = []
    for line in text.splitlines():
        buffer.append(line)
        stripped = line.strip()
        if stripped.endswith(";") and not stripped.startswith("--"):
            sql = "\n".join(buffer).strip().rstrip(";").strip()
            buffer = []
            if sql:
                statements.append(sql)
    tail = "\n".join(buffer).strip().rstrip(";").strip()
    if tail and not tail.lstrip().startswith("--"):
        statements.append(tail)
    return statements


def pipeline() -> list[tuple[str, str]]:
    steps: list[tuple[str, str]] = []
    for label, path in STEPS:
        for sql in split_statements(path.read_text(encoding="utf-8-sig")):
            steps.append((label, sql))
    return steps


def _already(message: str) -> bool:
    text = message.lower()
    return "already exists" in text or "already defined" in text


def submission_outcome(returncode: int, output: str) -> str:
    """Classify one f1-sql submit.

    ``skip`` means that object is already in the catalog. The caller moves on
    to the next statement. A file-level skip would drop the statements after
    the one that already exists, including the latest_decision insert.
    """
    if returncode == 0:
        return "ok"
    if _already(output):
        return "skip"
    return "fail"


def f1_sql_exec(sql: str, card: Path | None = None) -> list[str]:
    """Submit one statement through the pit-decisions SQL shell."""
    return [
        "uv",
        "run",
        "--project",
        str(QUICKSTART),
        "f1-sql",
        "--creds",
        str(card or CARD),
        "--exec",
        sql,
    ]


def _request(method: str, url: str, auth: tuple[str, str], body: dict | None = None) -> dict:
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method)
    token = base64.b64encode(f"{auth[0]}:{auth[1]}".encode()).decode()
    req.add_header("Authorization", f"Basic {token}")
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=60) as res:
            raw = res.read().decode()
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode(errors="replace")[:800]
        raise RuntimeError(f"{exc.code}: {detail}") from exc


def _submit(creds: dict[str, str], sql: str, seq: int) -> str:
    endpoint = creds["flink_rest_endpoint"].rstrip("/")
    url = (
        f"{endpoint}/sql/v1/organizations/{creds['organization_id']}"
        f"/environments/{creds['environment_id']}/statements"
    )
    name = f"rca-{int(time.time())}-{seq}-{uuid.uuid4().hex[:8]}"
    _request(
        "POST",
        url,
        (creds["flink_api_key"], creds["flink_api_secret"]),
        {
            "name": name,
            "spec": {
                "statement": sql,
                "compute_pool_id": creds["compute_pool_id"],
                "properties": {
                    "sql.current-catalog": creds["catalog"],
                    "sql.current-database": creds["database"],
                },
            },
        },
    )
    return name


def _wait(creds: dict[str, str], name: str, timeout: int = 180) -> str:
    endpoint = creds["flink_rest_endpoint"].rstrip("/")
    url = (
        f"{endpoint}/sql/v1/organizations/{creds['organization_id']}"
        f"/environments/{creds['environment_id']}/statements/{name}"
    )
    auth = (creds["flink_api_key"], creds["flink_api_secret"])
    deadline = time.time() + timeout
    phase = "PENDING"
    while time.time() < deadline:
        body = _request("GET", url, auth)
        phase = (body.get("status") or {}).get("phase", "")
        if phase in {"RUNNING", "COMPLETED"}:
            return phase
        if phase in {"FAILED", "STOPPED"}:
            detail = (body.get("status") or {}).get("detail", "")
            raise RuntimeError(f"{phase}: {detail}"[:800])
        time.sleep(2)
    raise RuntimeError(f"timed out waiting for {name} (last phase {phase})")


def _statement_url(creds: dict[str, str], name: str = "") -> str:
    endpoint = creds["flink_rest_endpoint"].rstrip("/")
    base = (
        f"{endpoint}/sql/v1/organizations/{creds['organization_id']}"
        f"/environments/{creds['environment_id']}/statements"
    )
    return f"{base}/{name}" if name else base


def _stop(creds: dict[str, str], name: str) -> None:
    try:
        _request("DELETE", _statement_url(creds, name), (creds["flink_api_key"], creds["flink_api_secret"]))
    except Exception:
        return


def _read_rows(creds: dict[str, str], name: str, limit: int = 200, timeout: int = 45) -> list:
    """Read statement results.

    A streaming SELECT stays RUNNING and the first results page is often empty.
    Follow ``next`` until a row arrives, the page ends, or ``timeout`` elapses.
    """
    auth = (creds["flink_api_key"], creds["flink_api_secret"])
    url = _statement_url(creds, name) + "/results"
    rows: list = []
    empty_streak = 0
    deadline = time.time() + timeout
    while url and len(rows) < limit and time.time() < deadline:
        page = _request("GET", url, auth)
        data = (page.get("results") or {}).get("data") or []
        if data:
            empty_streak = 0
            for item in data:
                row = item.get("row") if isinstance(item, dict) else item
                if row is not None:
                    rows.append(row)
                    if len(rows) >= limit:
                        break
        else:
            empty_streak += 1
            if rows and empty_streak >= 2:
                break
            time.sleep(1)
        nxt = (page.get("metadata") or {}).get("next") or ""
        if data and not nxt:
            break
        if nxt:
            url = nxt
    return rows


def _connect(creds: dict[str, str]) -> None:
    name = ""
    try:
        _log(f"looking up tables in {creds['catalog']} / {creds['database']}")
        name = _submit(creds, "SHOW TABLES", 1)
        _wait(creds, name, timeout=60)
        found = {table_name(row) for row in _read_rows(creds, name)}
        ok, present, absent = connect_report(found)
        _log(f"found {len(present)} RCA tables")
        for table in absent:
            _log(f"missing {table}")
        if not ok:
            raise RuntimeError(
                "No RCA deployment in this catalog. Use Deploy pipeline to create current_deployments and rca_findings."
            )
        _log(f"connected to {creds['catalog']} / {creds['database']}")
        with _lock:
            _state["state"] = "connected"
            _state["error"] = None
    except Exception as exc:
        message = str(exc)[:800]
        with _lock:
            _state["state"] = "error"
            _state["error"] = message
        _log(message)
    finally:
        if name:
            _stop(creds, name)


def approve(deploy_id: str, author: str, action: str) -> dict:
    """Record one reviewer's approval on human_feedback_raw. Flink keeps the earliest."""
    creds, _source = load_saved()
    if not creds:
        raise DeployError("Add the Confluent connection, then approve.")
    row = feedback_row(deploy_id, author, action)
    _publish(creds, {"human_feedback": [row]})
    return row


def _produce(creds: dict[str, str]) -> None:
    from producer.scenario import build_scenario, topic_records

    topics = topic_records(build_scenario())
    topics.pop("rca_findings", None)
    _publish(creds, topics)


def _publish(creds: dict[str, str], topics: dict[str, list[dict]]) -> None:
    try:
        from confluent_kafka import Producer
    except ImportError:
        _produce_rest(creds, topics)
        return

    conf = {"bootstrap.servers": creds["kafka_bootstrap"]}
    if creds["kafka_api_key"]:
        conf.update(
            {
                "security.protocol": "SASL_SSL",
                "sasl.mechanism": "PLAIN",
                "sasl.username": creds["kafka_api_key"],
                "sasl.password": creds["kafka_api_secret"],
            }
        )
    producer = Producer(conf)
    sent = 0
    for topic, rows in topics.items():
        for row in rows:
            producer.produce(f"{topic}_raw", key=row["deploy_id"].encode(), value=json.dumps(row).encode())
            sent += 1
            if sent % 100 == 0:
                producer.poll(0)
                _log(f"produced {sent} records")
    producer.flush(60)
    _log(f"produced {sent} records")


def _produce_rest(creds: dict[str, str], topics: dict[str, list[dict]]) -> None:
    host = creds["kafka_bootstrap"].split(":")[0]
    base = f"https://{host}/kafka/v3/clusters/{creds['kafka_cluster_id']}/topics"
    auth = (creds["kafka_api_key"], creds["kafka_api_secret"])
    sent = 0
    for topic, rows in topics.items():
        for row in rows:
            _request(
                "POST",
                f"{base}/{topic}_raw/records",
                auth,
                {"key": {"type": "STRING", "data": row["deploy_id"]}, "value": {"type": "JSON", "data": row}},
            )
            sent += 1
            if sent % 50 == 0:
                _log(f"produced {sent} records")
    _log(f"produced {sent} records")


def _run(creds: dict[str, str]) -> None:
    try:
        if not (QUICKSTART / "pyproject.toml").exists():
            raise RuntimeError(
                "quickstart-streamhouse must sit next to this project. "
                "From that directory run uv run deploy --lab agentic-pit-decisions, "
                "which writes the credential card and llm_textgen_model."
            )
        with _lock:
            source = _state.get("source")
        card = CARD if source == "quickstart credential card" and CARD.exists() else ENV_FILE
        if card is ENV_FILE:
            save_env(creds)
        for label, sql in pipeline():
            _log(f"{label}: {' '.join(sql.split()[:2])}")
            completed = subprocess.run(
                f1_sql_exec(sql, card),
                cwd=str(QUICKSTART),
                capture_output=True,
                text=True,
                timeout=900,
                check=False,
            )
            output = "\n".join(part for part in (completed.stdout, completed.stderr) if part).strip()
            outcome = submission_outcome(completed.returncode, output)
            if outcome == "skip":
                _log(f"{label}: already exists, left as-is")
                continue
            for line in output.splitlines()[-4:]:
                _log(line[:240])
            if outcome == "fail":
                raise RuntimeError(output[-800:] or f"f1-sql failed on {label}")
        _log("producing dummy topics")
        _produce(creds)
        _log("pipeline is running")
        with _lock:
            _state["state"] = "done"
    except Exception as exc:
        message = str(exc)[:800]
        with _lock:
            _state["state"] = "error"
            _state["error"] = message
        _log(message)


def as_records(rows: list, columns: list[str]) -> list[dict]:
    """Map Flink result rows onto named columns. A leading changelog op is ignored."""
    records: list[dict] = []
    for row in rows:
        if isinstance(row, dict) and set(columns) <= set(row):
            records.append({name: row[name] for name in columns})
            continue
        values = list(row.values()) if isinstance(row, dict) else list(row) if isinstance(row, list) else []
        if values and str(values[0]) in {"+I", "-U", "+U", "-D"}:
            values = values[1:]
        if len(values) < len(columns):
            continue
        records.append(dict(zip(columns, values[: len(columns)])))
    return records


HUMAN_ACTIONS = ("ROLLBACK", "CLEANUP")


def feedback_row(deploy_id: str, author: str, action: str, when: datetime | None = None) -> dict:
    """One human approval, in the shape human_feedback_raw already parses."""
    from producer.scenario import REVIEWERS, stamp

    roles = {person["author"]: person["role"] for person in REVIEWERS}
    if author not in roles:
        raise DeployError("Unknown reviewer. Use Priya, Luis, or Mina.")
    kind = (action or "").strip().upper()
    if kind not in HUMAN_ACTIONS:
        raise DeployError("Action must be ROLLBACK or CLEANUP.")
    if not str(deploy_id or "").strip():
        raise DeployError("deploy_id is required.")
    moment = when or datetime.now(timezone.utc)
    return {
        "deploy_id": str(deploy_id),
        "author": author,
        "role": roles[author],
        "verdict": "APPROVE",
        "action": kind,
        "message": f"APPROVE {kind}",
        "event_time": stamp(moment),
    }


def review_panel(approvals: list[dict]) -> dict:
    """Three reviewers on every live card. The earliest APPROVE is the one that counts."""
    from producer.scenario import REVIEWERS

    taken_row = None
    for row in sorted(approvals, key=lambda item: str(item.get("decided_at") or "")):
        if str(row.get("verdict") or "APPROVE").strip().upper() != "APPROVE":
            continue
        taken_row = row
        break
    taken_author = str(taken_row.get("author") or "") if taken_row else ""
    reviewers = [
        {
            "author": person["author"],
            "role": person["role"],
            "verdict": "APPROVE" if person["author"] == taken_author else None,
            "window": 0,
        }
        for person in REVIEWERS
    ]
    taken = None
    if taken_row:
        taken = {
            "author": taken_author,
            "role": taken_row.get("role") or "",
            "verdict": "APPROVE",
            "action": str(taken_row.get("action") or ""),
            "window": 0,
        }
    return {"needed": True, "reviewers": reviewers, "taken_by": taken}


def issue_name(action: str | None, service: str | None) -> str:
    kind = (action or "").strip().upper()
    if kind == "ROLLBACK":
        return "Payment issue" if (service or "") == "payments" else "Error-rate incident"
    if kind == "CLEANUP":
        return "Disk full"
    return ""


def merge_board(deployments: list[dict], decisions: list[dict], approvals: list[dict]) -> list[dict]:
    """One console card per deploy_id from the cluster tables."""
    cards: dict[str, dict] = {}

    def card_for(deploy_id: str, service: str = "") -> dict:
        if deploy_id not in cards:
            cards[deploy_id] = {
                "deploy_id": deploy_id,
                "service": service,
                "version": "",
                "status": "",
                "replicas_ready": 0,
                "replicas_desired": 0,
                "error_rate": None,
                "latency_p99_ms": None,
                "restart_count": None,
                "disk_used_pct": None,
                "sample_error": "",
                "error_rate_series": [],
                "decisions": [],
                "review": {"needed": False, "reviewers": [], "taken_by": None},
                "rca": {
                    "severity": "NOMINAL",
                    "hypothesis": "Waiting for the streaming agent on this Confluent cluster.",
                    "confidence": 0,
                    "recommended_action": "NONE",
                    "issue": "",
                },
            }
        return cards[deploy_id]

    for row in deployments:
        card = card_for(str(row["deploy_id"]), str(row.get("service") or ""))
        card["service"] = str(row.get("service") or card["service"])
        card["version"] = str(row.get("version") or "")
        card["status"] = str(row.get("status") or "")
        card["replicas_ready"] = row.get("replicas_ready") or 0
        card["replicas_desired"] = row.get("replicas_desired") or 0
    for row in decisions:
        card = card_for(str(row["deploy_id"]), str(row.get("service") or ""))
        if row.get("service"):
            card["service"] = str(row["service"])
        action = str(row.get("recommended_action") or "NONE")
        decided_at = str(row.get("decided_at") or "")
        previous = str(card["rca"].get("decided_at") or "")
        if previous and decided_at < previous:
            continue
        try:
            confidence = float(row.get("confidence") or 0)
        except (TypeError, ValueError):
            confidence = 0
        card["rca"] = {
            "severity": str(row.get("severity") or "NOMINAL"),
            "hypothesis": str(row.get("hypothesis") or ""),
            "confidence": confidence,
            "recommended_action": action,
            "issue": issue_name(action, card["service"]),
            "decided_at": decided_at,
        }
        card["decisions"] = [{"window": 0, "recommended_action": action}]
    by_deploy: dict[str, list[dict]] = {}
    for row in approvals:
        by_deploy.setdefault(str(row.get("deploy_id")), []).append(row)
    for card in cards.values():
        card["review"] = review_panel(by_deploy.get(card["deploy_id"], []))
    return list(cards.values())


def _select(creds: dict[str, str], sql: str, columns: list[str], seq: int) -> list[dict]:
    name = ""
    try:
        name = _submit(creds, sql, seq)
        _wait(creds, name, timeout=90)
        return as_records(_read_rows(creds, name, timeout=20), columns)
    finally:
        if name:
            _stop(creds, name)


def live_board() -> dict:
    """Read the current rollouts and findings from the Confluent Flink catalog."""
    creds, source = load_saved()
    if not creds:
        return {
            "configured": False,
            "source": None,
            "catalog": "",
            "database": "",
            "deployments": [],
            "error": "Add the Confluent connection, then deploy or connect.",
        }
    catalog = creds.get("catalog", "")
    database = creds.get("database", "")
    try:
        deployments = _select(
            creds,
            "SELECT deploy_id, service, version, status, replicas_ready, replicas_desired FROM current_deployments",
            ["deploy_id", "service", "version", "status", "replicas_ready", "replicas_desired"],
            1,
        )
        decisions = _select(
            creds,
            "SELECT deploy_id, service, severity, recommended_action, hypothesis, confidence, decided_at FROM latest_decision",
            ["deploy_id", "service", "severity", "recommended_action", "hypothesis", "confidence", "decided_at"],
            2,
        )
        try:
            approvals = _select(
                creds,
                "SELECT deploy_id, author, role, verdict, `action`, decided_at FROM human_decisions",
                ["deploy_id", "author", "role", "verdict", "action", "decided_at"],
                3,
            )
        except Exception:
            approvals = []
    except Exception as exc:
        return {
            "configured": True,
            "source": source,
            "catalog": catalog,
            "database": database,
            "deployments": [],
            "error": str(exc)[:400],
        }
    return {
        "configured": True,
        "source": source,
        "catalog": catalog,
        "database": database,
        "deployments": merge_board(deployments, decisions, approvals),
        "error": None,
    }


def start(overrides: dict[str, str] | None = None, mode: str = "deploy") -> dict:
    """Start a deploy or a connect. Raises DeployError when it cannot start."""
    mode = "connect" if mode == "connect" else "deploy"
    supplied = canonical(overrides or {})
    if supplied:
        absent = missing(supplied)
        if absent:
            raise DeployError("Missing connection fields: " + ", ".join(absent))
        save_env(supplied)
        creds, source = supplied, "confluent.env"
    else:
        creds, source = load_saved()
        if not creds:
            raise DeployError("Add the Confluent connection, then choose Deploy or Connect.")

    with _lock:
        if _state["state"] == "running":
            raise DeployError("A deploy or connect is already running.")
        _state["state"] = "running"
        _state["log"] = [f"{mode} using {source}"]
        _state["error"] = None
        _state["source"] = source

    target = _connect if mode == "connect" else _run
    threading.Thread(target=target, args=(creds,), daemon=True).start()
    return status()
