"""MOE Singapore NetVision - streaming network quality & app correlation dashboard.

Serves the dashboard UI and a JSON API backed by Unity Catalog tables produced
by the 'NetVision Streaming Ingestion' pipeline (workspace.network_quality),
which continuously ingests the simulated telemetry / flow / ITSM streams from
the telemetry_stream volume. Acknowledge / Escalate actions write back to the
incident_actions table.
"""

import json
import os
import re
import time
import uuid
from datetime import datetime, timezone

from databricks.sdk import WorkspaceClient
from flask import Flask, jsonify, render_template, request

CATALOG_SCHEMA = "workspace.network_quality"
WAREHOUSE_ID = os.environ.get("NETVISION_WAREHOUSE_ID", "784dbe88773874cf")
CACHE_TTL_SECONDS = 20

app = Flask(__name__)
w = WorkspaceClient()

_cache = {"ts": 0.0, "payload": None}


def _rows(sql):
    res = w.statement_execution.execute_statement(
        statement=sql, warehouse_id=WAREHOUSE_ID, wait_timeout="50s"
    )
    state = getattr(res.status.state, "value", res.status.state)
    if state != "SUCCEEDED":
        error = getattr(res.status, "error", None)
        raise RuntimeError(f"SQL statement failed ({state}): {error}")
    columns = [c.name for c in res.manifest.schema.columns]
    rows = []
    for raw in res.result.data_array or []:
        vals = raw if isinstance(raw, list) else json.loads(raw)
        rows.append(dict(zip(columns, vals)))
    return rows


def _num(row, key):
    value = row.get(key)
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _int(row, key):
    value = _num(row, key)
    return int(value) if value is not None else None


def build_payload():
    schools = _rows(
        f"""SELECT school_id, code, name, level, zone, area, map_x, map_y, isp,
               gateway_ip, students, primary_app
            FROM {CATALOG_SCHEMA}.schools ORDER BY school_id"""
    )
    status = {
        r["school_id"]: r
        for r in _rows(
            f"""SELECT school_id, date_format(ts, 'yyyy-MM-dd HH:mm:ss') AS ts,
                   latency_ms, jitter_ms, loss_pct, severity
                FROM {CATALOG_SCHEMA}.school_status"""
        )
    }
    incidents = _rows(
        f"""SELECT incident_id, school_id, category, severity, status,
               date_format(surfaced_at, 'yyyy-MM-dd HH:mm:ss') AS surfaced_at,
               duration_min, primary_app, root_cause, timeline
            FROM {CATALOG_SCHEMA}.incidents ORDER BY surfaced_at"""
    )
    ticks = _rows(
        f"""SELECT school_id, date_format(ts, 'yyyy-MM-dd HH:mm:ss') AS ts,
               latency_ms, loss_pct
            FROM {CATALOG_SCHEMA}.telemetry
            WHERE ts >= (SELECT max(ts) - INTERVAL 3 HOUR FROM {CATALOG_SCHEMA}.telemetry)
            ORDER BY ts"""
    )
    hourly = _rows(
        f"""SELECT school_id, date_format(day, 'yyyy-MM-dd') AS day, hour,
               avg_latency_ms, avg_loss_pct
            FROM {CATALOG_SCHEMA}.hourly_telemetry"""
    )
    app_hourly = _rows(
        f"""SELECT school_id, date_format(day, 'yyyy-MM-dd') AS day, hour, app, avg_mbps
            FROM {CATALOG_SCHEMA}.app_usage_hourly"""
    )
    actions = _rows(
        f"""SELECT incident_id, action,
               date_format(action_ts, 'yyyy-MM-dd HH:mm:ss') AS action_ts
            FROM {CATALOG_SCHEMA}.incident_actions ORDER BY action_ts"""
    )

    latest_major = {}
    for inc in incidents:
        if inc["category"] == "major":
            latest_major[inc["school_id"]] = inc  # ordered by surfaced_at -> last wins

    school_list = []
    for s in schools:
        st = status.get(s["school_id"], {})
        inc = latest_major.get(s["school_id"])
        school_list.append(
            {
                "id": s["school_id"],
                "code": s["code"],
                "name": s["name"],
                "level": s["level"],
                "zone": s["zone"],
                "area": s["area"],
                "mapPos": {"x": _num(s, "map_x"), "y": _num(s, "map_y")},
                "isp": s["isp"],
                "ip": s["gateway_ip"],
                "students": _int(s, "students"),
                "primaryApp": (inc or {}).get("primary_app") or s["primary_app"],
                "severity": st.get("severity", "Healthy"),
                "latency": _num(st, "latency_ms"),
                "loss": _num(st, "loss_pct"),
                "jitter": _num(st, "jitter_ms"),
                "incident": (
                    {
                        "incident_id": inc["incident_id"],
                        "severity": inc["severity"],
                        "status": inc["status"],
                        "surfaced_at": inc["surfaced_at"],
                        "root_cause": inc["root_cause"],
                        "timeline": json.loads(inc["timeline"] or "[]"),
                    }
                    if inc
                    else None
                ),
            }
        )

    payload = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "last_updated": max((t["ts"] for t in ticks), default=None),
        "schools": school_list,
        "ticks": [
            {
                "school_id": t["school_id"],
                "ts": t["ts"],
                "lat": _num(t, "latency_ms"),
                "loss": _num(t, "loss_pct"),
            }
            for t in ticks
        ],
        "hourly": [
            {
                "school_id": h["school_id"],
                "day": h["day"],
                "hour": _int(h, "hour"),
                "lat": _num(h, "avg_latency_ms"),
                "loss": _num(h, "avg_loss_pct"),
            }
            for h in hourly
        ],
        "app_hourly": [
            {
                "school_id": a["school_id"],
                "day": a["day"],
                "hour": _int(a, "hour"),
                "app": a["app"],
                "mbps": _num(a, "avg_mbps"),
            }
            for a in app_hourly
        ],
        "incidents": [
            {"school_id": i["school_id"], "ts": i["surfaced_at"], "cause": i["root_cause"]}
            for i in incidents
        ],
        "actions": actions,
    }
    return payload


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/dashboard")
def api_dashboard():
    now = time.time()
    if _cache["payload"] is None or now - _cache["ts"] > CACHE_TTL_SECONDS:
        _cache["payload"] = build_payload()
        _cache["ts"] = now
    return jsonify(_cache["payload"])


@app.route("/api/incident", methods=["POST"])
def api_incident():
    body = request.get_json(force=True, silent=True) or {}
    incident_id = str(body.get("incident_id", ""))
    action = str(body.get("action", ""))
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", incident_id) or action not in ("ack", "escalate"):
        return jsonify({"error": "invalid request"}), 400
    sql = (
        f"INSERT INTO {CATALOG_SCHEMA}.incident_actions VALUES "
        f"('{uuid.uuid4()}', '{incident_id}', '{action}', "
        f"'netvision-dashboard', current_timestamp())"
    )
    _rows(sql)
    _cache["ts"] = 0.0  # invalidate cache
    return jsonify({"ok": True})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8080")))
