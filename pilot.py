#!/usr/bin/env python3
"""Scan OCI service limits, render a private dashboard and deliver state changes."""
import argparse
from collections import Counter, defaultdict
from contextlib import contextmanager
from datetime import datetime, timezone
from fnmatch import fnmatchcase
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import shlex
import sqlite3
import sys
import tempfile
import threading
import time
from pilot_requests import MANUAL_REQUEST_URLS, fixed_limit_info, request_path

BASE = Path(__file__).resolve().parent
DEFAULT_DIR = Path.home() / ".local/state/oci-limit-pilot"
DEFAULT_WORKERS = 4
WORKER_COUNTS = range(1, 9)
REGION_COUNTS = range(1, 9)
DEFAULT_POLICY = {"warn_percent": 80, "critical_percent": 90,
                  "warn_remaining": None, "critical_remaining": None, "enabled": True}
MATCH_KEYS = {"service", "limit", "region", "scope", "kind", "compartment", "subscription"}
DEFAULT_RULES = [{"service": "database", "limit": "exadata-*-server-*",
                  "warn_remaining": 1, "critical_remaining": 0}]


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def finite(value):
    return type(value) in (int, float) and math.isfinite(value)


def validate_policy(policy):
    for key, value in policy.items():
        if key == "enabled":
            if type(value) is not bool:
                raise ValueError("enabled must be true or false")
        elif value is None and key.endswith("_remaining"):
            continue
        elif not finite(value) or value < 0 or (key.endswith("_percent") and value > 100):
            raise ValueError(f"Invalid threshold for {key}")
    if policy["warn_percent"] > policy["critical_percent"]:
        raise ValueError("warn_percent must be at or below critical_percent")
    warn, critical = policy["warn_remaining"], policy["critical_remaining"]
    if warn is not None and critical is not None and warn < critical:
        raise ValueError("warn_remaining must be at or above critical_remaining")


def settings(path=None):
    cfg = json.loads(Path(path).expanduser().read_text()) if path else {}
    allowed = {"regions", "services", "compartments", "subscription_id", "thresholds",
               "rules", "ocir", "notifications", "stale_after_hours", "email", "complete_policy_inventory",
               "inventory_settings_file", "complete_inventory", "workers", "parallel_regions"}
    if not isinstance(cfg, dict) or set(cfg) - allowed:
        raise ValueError("Unrecognized top-level setting in pilot configuration")
    workers = cfg.get("workers", DEFAULT_WORKERS)
    if type(workers) is not int or workers not in WORKER_COUNTS:
        raise ValueError("workers must be an integer from 1 to 8")
    if "parallel_regions" in cfg:
        count = cfg["parallel_regions"]
        if type(count) is not int or count not in REGION_COUNTS:
            raise ValueError(f"parallel_regions must be an integer from 1 to {REGION_COUNTS[-1]}")
    for key in ("services", "compartments"):
        value = cfg.get(key, [])
        if not isinstance(value, list) or not all(isinstance(x, str) and x for x in value):
            raise ValueError(f"{key} must be a list of nonempty names or identifiers")
    regions = cfg.get("regions", "all")
    if regions != "all" and not (isinstance(regions, list) and regions
                                  and all(isinstance(x, str) and x.strip() for x in regions)):
        raise ValueError("regions must be 'all' or a nonempty list of region names")
    if "subscription_id" in cfg and not isinstance(cfg["subscription_id"], str):
        raise ValueError("subscription_id must be a subscription OCID")
    if type(cfg.get("complete_policy_inventory", False)) is not bool:
        raise ValueError("complete_policy_inventory must be a boolean")
    if type(cfg.get("complete_inventory", False)) is not bool:
        raise ValueError("complete_inventory must be a boolean")
    if "inventory_settings_file" in cfg:
        filename = cfg["inventory_settings_file"]
        if not isinstance(filename, str) or not filename.strip():
            raise ValueError("inventory_settings_file must name a settings file")
        file = Path(path).expanduser().parent / Path(filename).expanduser()
        if not file.is_file():
            raise ValueError("The configured inventory_settings_file does not exist")
        cfg["inventory_settings_file"] = str(file.resolve())
    ocir = cfg.get("ocir", {})
    cap_fields = {"complete_regional_inventory", "repository_limit", "images_per_repository_limit", "storage_gb_limit"}
    if not isinstance(ocir, dict) or set(ocir) - cap_fields - {"enabled", "region_overrides"}:
        raise ValueError("Unrecognized OCIR setting")
    if type(ocir.get("enabled", True)) is not bool or not isinstance(ocir.get("region_overrides", {}), dict):
        raise ValueError("Invalid OCIR enabled flag or regional overrides")
    for override in ocir.get("region_overrides", {}).values():
        if not isinstance(override, dict) or set(override) - cap_fields:
            raise ValueError("Unrecognized OCIR regional override")
    email = cfg.get("email", {})
    if not isinstance(email, dict) or set(email) - {"enabled", "compartments", "daily_limits", "complete_regional_visibility"}:
        raise ValueError("Unrecognized email setting")
    custom = cfg.get("thresholds", {})
    if not isinstance(custom, dict) or set(custom) - DEFAULT_POLICY.keys():
        raise ValueError("Unrecognized thresholds setting")
    default = {**DEFAULT_POLICY, **custom}
    validate_policy(default)
    rules = cfg.get("rules", [])
    if not isinstance(rules, list):
        raise ValueError("rules must be a list")
    for rule in rules:
        if not isinstance(rule, dict) or not MATCH_KEYS.intersection(rule) or set(rule) - MATCH_KEYS - DEFAULT_POLICY.keys() - {"draft"}:
            raise ValueError("Each rule needs a valid scope selector and threshold fields")
        if any(not isinstance(rule[k], str) for k in MATCH_KEYS.intersection(rule)):
            raise ValueError("Rule selectors must be strings")
        validate_policy({**default, **{k: v for k, v in rule.items() if k in DEFAULT_POLICY}})
        draft = rule.get("draft")
        if draft is not None and (not isinstance(draft, dict) or set(draft) != {"total", "reason"}
                                  or type(draft["total"]) is not int or draft["total"] <= 0
                                  or not isinstance(draft["reason"], str) or not draft["reason"].strip()):
            raise ValueError("A rule draft needs a positive integer total and a business reason")
    notifications = cfg.get("notifications", {})
    if not isinstance(notifications, dict) or set(notifications) - {"topic_id", "region", "delivery_mode", "requestable_only"}:
        raise ValueError("notifications accepts topic_id, region, delivery_mode and requestable_only")
    if notifications and not all(isinstance(notifications.get(k), str) and notifications[k].strip() for k in ("topic_id", "region")):
        raise ValueError("Configure both the existing Notifications topic_id and its region")
    if notifications.get("delivery_mode", "per_region") not in ("per_region", "per_scan"):
        raise ValueError("notifications.delivery_mode must be per_region or per_scan")
    if type(notifications.get("requestable_only", False)) is not bool:
        raise ValueError("notifications.requestable_only must be a boolean")
    if notifications.get("requestable_only") and notifications.get("delivery_mode") != "per_scan":
        raise ValueError("notifications.requestable_only requires per_scan delivery_mode")
    hours = cfg.get("stale_after_hours", 24)
    if not finite(hours) or hours <= 0:
        raise ValueError("stale_after_hours must be positive")
    return {**cfg, "thresholds": default, "rules": DEFAULT_RULES + rules, "regions": regions,
            "notifications": notifications, "stale_after_hours": hours, "workers": workers}


def quick_scan_settings(cfg, config):
    """Limit collection to one region and the configured VCN and OCIR scope."""
    selected = {name.strip() for name in cfg.get("services", [])}
    services = [name for name in ("vcn", "ocir") if not selected or name in selected]
    if not cfg.get("ocir", {}).get("enabled", True) and "ocir" in services:
        services.remove("ocir")
    if not services:
        raise ValueError("Quick scan needs vcn or enabled ocir in the selected services.")
    regions = cfg["regions"]
    region = config["region"] if regions == "all" else regions[0].strip()
    return {**cfg, "regions": [region], "services": services,
            "compartments": cfg.get("compartments") or [config["tenancy"]]}


def policy_for(row, cfg):
    policy = cfg["thresholds"].copy()
    for rule in cfg["rules"]:
        if all(fnmatchcase(str(row.get(k) or ""), rule[k]) for k in MATCH_KEYS.intersection(rule)):
            policy.update((k, v) for k, v in rule.items() if k in DEFAULT_POLICY)
    validate_policy(policy)
    return policy


def prepare_configured_drafts(conn, cfg):
    from pilot_requests import save_draft
    rules = [r for r in cfg["rules"] if "draft" in r]
    if not rules:
        return
    for raw, in conn.execute("SELECT data FROM observations").fetchall():
        row = json.loads(raw)
        if (row["level"] not in ("Warning", "Critical") or row["kind"] != "service_limit"
                or row.get("eligible") is not True or row.get("compartment") != row["tenancy"]):
            continue
        suggestion = None
        for rule in rules:
            if all(fnmatchcase(str(row.get(k) or ""), rule[k]) for k in MATCH_KEYS.intersection(rule)):
                suggestion = rule["draft"]
        if suggestion and suggestion["total"] > row["maximum"]:
            save_draft(conn, row, suggestion["total"], suggestion["reason"])


def annotate_fixed(row):
    info = fixed_limit_info(row)
    if info:
        row.update(fixed_limit=True, fixed_limit_note=info[0], fixed_limit_url=info[1], eligible=False)


def suppress_pending_fixed(conn):
    # A pending notification may have been queued by a version without fixed-limit classification.
    pending = conn.execute("""SELECT DISTINCT o.id,o.data FROM events e JOIN observations o ON e.id=o.id
        WHERE e.sent IS NULL AND e.topic IS NOT NULL""")
    ids = [(ident,) for ident, data in pending if fixed_limit_info(json.loads(data))]
    conn.executemany("UPDATE events SET topic=NULL,topic_region=NULL WHERE id=? AND sent IS NULL", ids)


def classify(row, policy):
    used, maximum = row.get("used"), row.get("maximum")
    fixed = fixed_limit_info(row) is not None
    lower_bound = row["status"] == "partial" and row.get("lower_bound") is True
    if (row["status"] != "measured" and not lower_bound) or not finite(used) or used < 0 or not finite(maximum) or maximum < 0:
        return ("Fixed" if fixed else "Coverage"), None, None
    percent, remaining = (100 * used / maximum if maximum else None), maximum - used
    if fixed:
        return "Fixed", percent, remaining
    if maximum == 0:
        if used > 0:
            return ("Critical" if policy["enabled"] else "Muted"), None, -used
        return ("Coverage" if lower_bound else "No allocation"), None, 0
    if not policy["enabled"]:
        return "Muted", percent, remaining
    for name, prefix in (("Critical", "critical"), ("Warning", "warn")):
        headroom = policy[prefix + "_remaining"]
        if percent >= policy[prefix + "_percent"] or (headroom is not None and remaining <= headroom):
            return name, percent, remaining
    return ("Coverage" if lower_bound else "Healthy"), percent, remaining


def family(row):
    service, name = row["service"].lower(), row["limit"].lower()
    if service in ("queue", "streaming"):
        return service.title()
    if service == "ocir":
        return "Container Registry"
    if "exadata" in name and "server" in name:
        return "Exadata servers"
    if service == "compute" and any(s in name for s in ("standard-e3-", "standard-e5-")):
        return "Compute E3 / E5"
    if service == "block-storage" and any(s in name for s in ("storage", "boot", "volume")):
        return "Block and boot volumes"
    if "email" in service and any(s in name for s in ("email", "accepted", "sendrate")):
        return "Email Delivery"
    if "identity" in service and ("polic" in name or "statements" in name):
        return "IAM policies"
    if "region" in name and ("subscr" in name or service == "regions"):
        return "Region subscriptions"
    if service == "load-balancer" and ("bandwidth" in name or "flex" in name):
        return "Flexible load balancers"
    if service == "database" and any(s in name for s in ("e5", "ocpu", "storage")):
        return "Database rollout capacity"
    if "connect" in service and "cross-connect" in name:
        return "FastConnect"
    return ""


def row_id(row):
    if row.get("tracks_service_limit"):
        # Keep alert history when inventory temporarily supplies the same native measurement.
        row = {**row, "kind": "service_limit"}
    keys = ("tenancy", "service", "limit", "region", "availability_domain", "compartment",
            "subscription", "scope", "kind")
    key = json.dumps([row.get(k) or "" for k in keys], separators=(",", ":"))
    return hashlib.sha256(key.encode()).hexdigest()[:24]


def quantity(value, unit):
    if abs(value) == 1 and unit in ("seconds", "minutes", "hours", "days"):
        unit = unit[:-1]
    return f"{value:g} {unit}" if unit else f"{value:g}"


def database(directory):
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    conn = sqlite3.connect(directory / "state.sqlite3", timeout=30)
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS observations (id TEXT PRIMARY KEY, data TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS levels (id TEXT PRIMARY KEY, level TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS topic_refresh (id TEXT PRIMARY KEY);
        CREATE TABLE IF NOT EXISTS events (
            seq INTEGER PRIMARY KEY, id TEXT NOT NULL, happened TEXT NOT NULL, level TEXT NOT NULL,
            body TEXT NOT NULL, topic TEXT, topic_region TEXT, sent TEXT, request_path TEXT
        );
    """)
    if "request_path" not in {column[1] for column in conn.execute("PRAGMA table_info(events)")}:
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            # Another scanner or dashboard process may have completed the migration first.
            if "request_path" not in {column[1] for column in conn.execute("PRAGMA table_info(events)")}:
                conn.execute("ALTER TABLE events ADD COLUMN request_path TEXT")
                # Older scans stored a lower root quota as a separate observation.
                # Restore that evidence before classifying the matching service limit.
                for raw, in conn.execute("SELECT data FROM observations").fetchall():
                    quota = json.loads(raw)
                    if (quota.get("kind") != "compartment_quota" or quota.get("compartment") != quota.get("tenancy")
                            or not finite(quota.get("maximum")) or not quota.get("observed_at")):
                        continue
                    key = row_id(dict(quota, kind="service_limit"))
                    saved = conn.execute("SELECT data FROM observations WHERE id=?", (key,)).fetchone()
                    if saved:
                        native = json.loads(saved[0])
                        if native.get("kind") == "service_limit" and native.get("observed_at") == quota["observed_at"]:
                            native["effective_quota_value"] = quota["maximum"]
                            conn.execute("UPDATE observations SET data=? WHERE id=?", (json.dumps(native), key))
                legacy = conn.execute("""SELECT e.seq,e.happened,e.level,o.data
                    FROM events e JOIN observations o ON o.id=e.id""")
                updates = []
                for seq, happened, level, raw in legacy:
                    row = json.loads(raw)
                    observed_level = "Healthy" if level == "Recovered" else level
                    if row.get("observed_at") == happened and row.get("level") == observed_level:
                        updates.append((request_path(row), seq))
                conn.executemany("UPDATE events SET request_path=? WHERE seq=?", updates)
    return conn


def meta(conn, key):
    row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
    return json.loads(row[0]) if row else None


def put_meta(conn, key, value):
    conn.execute("INSERT OR REPLACE INTO meta VALUES (?,?)", (key, json.dumps(value)))


def bind_scan(conn, principal):
    previous = meta(conn, "principal")
    if previous is not None and previous != principal:
        raise ValueError("This state directory belongs to another scanning identity. Select a separate --state-dir.")


def configure_alerts(conn, principal, topic):
    """Bind any durable alerts to this identity and remember which breaches need the new destination."""
    bind_scan(conn, principal)
    put_meta(conn, "principal", principal)
    # Changing when we publish to a topic must preserve its pending and delivered alerts.
    topic = {k: topic[k] for k in ("topic_id", "region")} if topic else {}
    previous_topic = meta(conn, "topic") or {}
    if topic == previous_topic:
        return
    if previous_topic:
        conn.execute("UPDATE events SET topic=NULL,topic_region=NULL WHERE sent IS NULL AND topic=? AND topic_region=?",
                     (previous_topic["topic_id"], previous_topic["region"]))
    conn.execute("DELETE FROM topic_refresh")
    if topic:
        conn.execute("INSERT INTO topic_refresh SELECT id FROM levels WHERE level IN ('Warning','Critical')")
    put_meta(conn, "topic", topic)


def evaluated_row(item, cfg, now):
    row = dict(item)
    annotate_fixed(row)
    policy = policy_for(row, cfg)
    level, percent, remaining = classify(row, policy)
    row.update(id=row_id(row), level=level, percent=percent, remaining=remaining, policy=policy,
               family=family(row), observed_at=now)
    row["request_path"] = request_path(row)
    return row


def record_transition(conn, row, topic):
    level, identifier, now = row["level"], row["id"], row["observed_at"]
    percent, remaining = row["percent"], row["remaining"]
    if level == "Coverage":
        return
    saved = conn.execute("""SELECT level, topic_refresh.id IS NOT NULL FROM levels
                             LEFT JOIN topic_refresh USING(id) WHERE levels.id=?""", (identifier,)).fetchone()
    old, refresh = saved if saved else (None, False)
    if level == old and not refresh:
        return
    # A smaller visible subset cannot prove a previous critical alert has cleared.
    if row.get("lower_bound") and old == "Critical" and level == "Warning":
        return
    breach = level in ("Warning", "Critical")
    recovery = level == "Healthy" and old in ("Warning", "Critical")
    if breach or recovery:
        title = level if breach else "Recovered"
        at_least = "at least " if row.get("lower_bound") else ""
        at_most = "at most " if row.get("lower_bound") else ""
        unit = row.get("unit")
        ratio = f" ({at_least}{percent:.1f}%)" if percent is not None else ""
        ceiling_source = f"\nCeiling source: {row['maximum_source']}" if row.get("maximum_source") else ""
        body = (f"{title} | {row['service']} / {row['limit']}\n"
                f"Scope: {row['region']} / {row.get('scope_label') or row['scope']}\n"
                f"Tenancy: {row['tenancy']}\nCompartment: {row.get('compartment') or 'tenancy'}\n"
                f"Observed: {at_least}{quantity(row['used'], unit)} of {quantity(row['maximum'], unit)}{ratio}. "
                f"Headroom {at_most}{quantity(remaining, unit)}.\n"
                f"Source: {row['source']}{ceiling_source}\nAt: {now}\nObservation: {identifier}")
        path = row["request_path"]
        destination = {} if topic.get("requestable_only") and path != "pilot" else topic
        conn.execute("INSERT INTO events(id,happened,level,body,topic,topic_region,request_path) VALUES (?,?,?,?,?,?,?)",
                     (identifier, now, title, body, destination.get("topic_id"), destination.get("region"), path))
    if level != old:
        conn.execute("INSERT OR REPLACE INTO levels VALUES (?,?)", (identifier, level))
    if refresh:
        conn.execute("DELETE FROM topic_refresh WHERE id=?", (identifier,))


def record_region_alerts(conn, rows, cfg, principal):
    now = utc_now()
    seen = set()
    with conn:
        configure_alerts(conn, principal, cfg["notifications"])
        for item in rows:
            row = evaluated_row(item, cfg, now)
            if row["id"] in seen:
                raise ValueError(f"Duplicate observation from collectors: {row['service']}/{row['limit']} {row['scope']}")
            seen.add(row["id"])
            record_transition(conn, row, cfg["notifications"])


def store_scan(conn, observations, cfg, principal, regions, now):
    topic = cfg["notifications"]
    seen = set()
    scope = {k: cfg.get(k) for k in ("regions", "services", "compartments", "subscription_id", "ocir", "email")}
    previous = {i: json.loads(data) for i, data in conn.execute("SELECT id,data FROM observations")}
    gaps = {(r["region"], r["service"]) for r in observations
            if r["kind"] == "coverage" and r["status"] == "error"}
    with conn:
        configure_alerts(conn, principal, topic)
        suppress_pending_fixed(conn)
        conn.execute("DELETE FROM observations")
        for item in observations:
            row = evaluated_row(item, cfg, now)
            identifier = row["id"]
            if identifier in seen:
                raise ValueError(f"Duplicate observation from collectors: {row['service']}/{row['limit']} {row['scope']}")
            seen.add(identifier)
            if row["status"] == "measured" or (row.get("lower_bound") and finite(row.get("used"))):
                row["last_measured_at"] = row.get("sample_at") or now
            elif identifier in previous:
                row["last_measured_at"] = previous[identifier].get("last_measured_at")
            conn.execute("INSERT INTO observations VALUES (?,?)", (identifier, json.dumps(row, allow_nan=False)))
            record_transition(conn, row, topic)
        if scope == meta(conn, "scope"):
            for identifier in previous.keys() - seen:
                old_row = previous[identifier]
                loc = old_row.get("api_region") or old_row["region"]
                if not ({(loc, old_row["service"]), (loc, "limits")} & gaps) or old_row["kind"] == "coverage":
                    continue
                old_row.update(status="stale", level="Coverage", eligible=False, used=None, maximum=None,
                               percent=None, remaining=None, note="Regional lookup failed. See the last measurement time.")
                old_row["request_path"] = request_path(old_row)
                conn.execute("INSERT INTO observations VALUES (?,?)", (identifier, json.dumps(old_row)))
        conn.execute("DELETE FROM levels WHERE id NOT IN (SELECT id FROM observations)")
        put_meta(conn, "scope", scope)
        conn.execute("DELETE FROM topic_refresh WHERE id NOT IN (SELECT id FROM levels)")
        put_meta(conn, "scan", {"time": now, "regions": regions, "stale_after_hours": cfg["stale_after_hours"]})


def digest_body(pending, *, requestable_only=False):
    levels = ("Critical", "Warning", "Recovered")
    totals = Counter()
    by_region = defaultdict(Counter)
    examples = defaultdict(list)
    for event in pending:
        _, level, body = event[:3]
        # Use the recorded scope, even if a later scan no longer observes this limit.
        heading, _, rest = body.partition("\n")
        scope = rest.partition("\n")[0]
        region = scope[7:].partition(" / ")[0] if scope.startswith("Scope: ") else ""
        region = region or "Unknown region"
        totals[level] += 1
        by_region[region][level] += 1
        if len(examples[level]) < 6:
            limit_name = heading.partition(" | ")[2]
            manual = " | Increase can be requested manually" if len(event) > 3 and event[3] == "manual" else ""
            examples[level].append(f"{level} | {region[:64]} | {limit_name[:120]}{manual}")

    def counts(group):
        return ", ".join(f"{group[level]} {level}" for level in levels if group[level])

    lines = [f"OCI service limit alert changes ({len(pending)} total)", counts(totals)]
    if requestable_only:
        lines.append("Showing only limits eligible for an increase request through pilot.py.")
    lines.extend(["", "By region"])
    # Bound both line count and label length to stay below the 64 KiB ONS message limit in UTF-8.
    regions = sorted(by_region)
    for region in regions[:64]:
        lines.append(f"{region[:64]}: {counts(by_region[region])}")
    if len(regions) > 64:
        lines.append(f"Plus {len(regions) - 64} other regions.")
    sample = [line for level in levels for line in examples[level]][:6]
    lines.extend(["", f"Selected changes ({len(sample)} of {len(pending)})", *sample, "",
                  "Open Alert history in the private dashboard for the latest 200 individual changes."])
    return "\n".join(lines)


def publish_pending(conn, cfg, config, signer):
    topic = cfg["notifications"]
    if not topic:
        return
    with conn:
        suppress_pending_fixed(conn)
        if topic.get("requestable_only"):
            # A retry may include older events queued before the filter was enabled.
            # Keep excluded events in local history, including legacy alerts with unknown eligibility.
            conn.execute("""UPDATE events SET topic=NULL,topic_region=NULL WHERE topic=? AND topic_region=?
                            AND sent IS NULL AND request_path IS NOT 'pilot'""", (topic["topic_id"], topic["region"]))
    pending = conn.execute("""SELECT seq,level,body,request_path FROM events
                              WHERE topic=? AND topic_region=? AND sent IS NULL ORDER BY seq""",
                           (topic["topic_id"], topic["region"])).fetchall()
    if not pending:
        return
    import oci
    auth_kwargs = {"signer": signer} if signer is not None else {}
    client = oci.ons.NotificationDataPlaneClient(dict(config, region=topic["region"]), **auth_kwargs)
    if topic.get("delivery_mode") == "per_scan":
        body = digest_body(pending, requestable_only=topic.get("requestable_only", False))
        message = oci.ons.models.MessageDetails(title="OCI limits | Scan digest", body=body)
        client.publish_message(topic["topic_id"], message, retry_strategy=oci.retry.NoneRetryStrategy())
        with conn:
            delivered = utc_now()
            conn.executemany("UPDATE events SET sent=? WHERE seq=?", ((delivered, event[0]) for event in pending))
        return
    for seq, level, body, path in pending:
        if path == "manual":
            body += "\nIncrease can be requested manually."
        message = oci.ons.models.MessageDetails(title=f"OCI limits | {level}", body=f"{body}\nEvent: {seq}")
        client.publish_message(topic["topic_id"], message)
        with conn:
            conn.execute("UPDATE events SET sent=? WHERE seq=?", (utc_now(), seq))


def dashboard(conn, directory):
    with (directory / "dashboard.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        with conn:
            conn.execute("BEGIN")
            return render_snapshot(conn, directory)


def render_snapshot(conn, directory):
    scan = meta(conn, "scan")
    if not scan:
        raise ValueError("Run scan or demo to populate this state directory first")
    rows = [json.loads(data) for data, in conn.execute("SELECT data FROM observations ORDER BY id")]
    for row in rows:
        if fixed_limit_info(row):
            annotate_fixed(row)
            row["level"], row["percent"], row["remaining"] = classify(row, row.get("policy") or DEFAULT_POLICY)
        row["request_path"] = request_path(row)
        if row["request_path"] == "manual":
            row["manual_request_url"] = MANUAL_REQUEST_URLS[row["service"], row["limit"]]
    events = [dict(zip(("id", "time", "level", "body", "request_path", "delivery"), r)) for r in conn.execute("""
        SELECT id,happened,level,body,request_path,CASE WHEN sent IS NOT NULL THEN 'Published'
        WHEN topic IS NOT NULL THEN 'Pending' ELSE 'Local' END FROM events ORDER BY seq DESC LIMIT 200""")]
    requests = []
    if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='increase_drafts'").fetchone():
        for ident, raw, state, remote in conn.execute("SELECT id,draft,state,remote_id FROM increase_drafts ORDER BY rowid DESC"):
            draft = json.loads(raw)
            scope = draft["scope"]
            requests.append({"id": ident, "service": scope["service"], "limit": scope["limit"], "scope": scope["scope"],
                             "region": scope["region"], "total": draft["total"], "state": state, "remote": remote})
    payload = {"scan": scan, "principal": meta(conn, "principal"), "rows": rows, "events": events, "requests": requests}
    if payload["principal"]["tenancy"] != "demo":
        payload["draft_command"] = shlex.join([
            sys.executable, str(BASE / "pilot.py"), "--state-dir", str(directory.resolve()), "draft",
        ])
    document = (BASE / "pilot_dashboard.html").read_text(encoding="utf-8")
    data = json.dumps(payload, allow_nan=False, separators=(",", ":")).replace("<", r"\u003c")
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=directory, delete=False) as stream:
        temp = Path(stream.name)
        try:
            stream.write(document.replace("__SCAN_DATA__", data))
        except BaseException:
            temp.unlink(missing_ok=True)
            raise
    destination = directory / "dashboard.html"
    temp.replace(destination)
    return destination


def auth(args):
    import oci
    if args.instance_principal:
        signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
        return oci, {"tenancy": signer.tenancy_id, "region": signer.region}, signer
    config = oci.config.from_file(str(Path(args.oci_config).expanduser()), args.profile)
    return oci, config, None


def resolve_regions(oci, config, signer, requested):
    if requested != "all":
        return list(dict.fromkeys(region.strip() for region in requested))
    client = oci.identity.IdentityClient(config, signer=signer) if signer else oci.identity.IdentityClient(config)
    subscriptions = oci.pagination.list_call_get_all_results(client.list_region_subscriptions, config["tenancy"]).data
    ready = sorted({s.region_name for s in subscriptions if s.status == "READY"})
    if not ready:
        raise ValueError("No READY subscribed regions returned. Configure an explicit region list to scan a known scope.")
    return ready


def demo_rows():
    values = [
        ("database","exadata-storage-server-x11m-hc-count",7,8,"Example AD 1"),
        ("compute","standard-e5-core-count",3860,4000,"Example AD 2"),
        ("block-storage","total-storage-gb",145000,240000,"Example AD 1"),
        ("email-delivery","max-emails-day",81000,100000,"us-ashburn-1"),
        ("identity","policies-count",60,200,"tenancy"),
        ("regions","subscribed-region-count",3,6,"tenancy"),
        ("load-balancer","flexible-bandwidth-mbps",1300,5000,"us-ashburn-1"),
        ("ocir","storage-gb",432,500,"us-ashburn-1"),
        ("ocir","images-per-repository",3450,10000,"example-repository"),
        ("database","exadata-database-server-x9m-count",None,6,"Example AD 2"),
    ]
    for service, limit, used, maximum, scope in values:
        region = "GLOBAL" if scope == "tenancy" else "us-ashburn-1"
        yield {"tenancy":"demo", "compartment":"demo", "service":service, "limit":limit,
               "scope":scope, "region":region, "api_region":"us-ashburn-1", "kind":"inventory" if service=="ocir" else "service_limit",
               "used":used, "maximum":maximum, "eligible":limit=="standard-e5-core-count",
               "scope_type":"AD" if scope.startswith("Example AD") else "GLOBAL" if region=="GLOBAL" else "REGION",
               "status":"measured" if used is not None else "unavailable",
               "source":"Synthetic sample", "note":"Usage unavailable in this example." if used is None else "",
               "availability_domain":scope if scope.startswith("Example AD") else None}

    # Match the live inventory schema while keeping the offline demo independent of the OCI SDK.
    yield {"tenancy": "demo", "compartment": "demo", "service": "vcn", "limit": "internet-gateway-count",
           "region": "us-ashburn-1", "api_region": "us-ashburn-1", "scope": "PER_VCN", "scope_type": "PER_VCN",
           "scope_label": "Peak per VCN", "kind": "inventory", "used": 1, "maximum": 1,
           "status": "measured", "source": "Synthetic sample of VCN inventory", "eligible": False}
    yield {"tenancy": "demo", "compartment": "demo", "service": "vcn", "limit": "nat-gateway-count",
           "region": "us-ashburn-1", "api_region": "us-ashburn-1", "scope": "PER_VCN", "scope_type": "PER_VCN",
           "scope_label": "Peak per VCN", "kind": "inventory", "used": 1, "maximum": 1, "lower_bound": True,
           "status": "partial", "source": "Synthetic sample of VCN inventory", "eligible": False}
    yield {"tenancy": "demo", "compartment": "demo", "service": "streaming", "limit": "message-retention",
           "region": "us-ashburn-1", "api_region": "us-ashburn-1", "scope": "PER_STREAM",
           "scope_type": "PER_STREAM", "scope_label": "Peak across visible streams", "kind": "functional_limit",
           "used": 6, "maximum": 7, "unit": "days", "maximum_display": "7 days",
           "maximum_source": "Documented functional limit (sample)", "source": "Synthetic sample of Streaming inventory",
           "status": "partial", "lower_bound": True, "eligible": False,
           "note": "One visible stream retains messages for six days."}


HEARTBEAT_SECONDS = 30


@contextmanager
def scan_progress(enabled):
    """Report a live stage even when a synchronous SDK read is retrying."""
    if not enabled:
        yield lambda message: None
        return

    changed = threading.Condition()
    stage = ""
    started = time.monotonic()
    finished = False

    def report(message):
        nonlocal stage, started
        with changed:
            stage, started = message, time.monotonic()
            print(stage, file=sys.stderr, flush=True)
            changed.notify()

    def set_detail(message):
        nonlocal stage
        with changed:
            stage = message

    report.detail = set_detail

    def resume(message, since):
        nonlocal stage, started
        with changed:
            stage, started = message, since
            changed.notify()

    report.resume = resume

    def heartbeat():
        with changed:
            while not finished:
                if changed.wait(timeout=HEARTBEAT_SECONDS):
                    continue
                if stage and not finished:
                    elapsed = int(time.monotonic() - started)
                    print(f"Still working ({elapsed}s since last update) — {stage}", file=sys.stderr, flush=True)

    thread = threading.Thread(target=heartbeat, name="scan-progress", daemon=True)
    thread.start()
    try:
        yield report
    finally:
        with changed:
            finished = True
            changed.notify()
        thread.join()


def scan(args, conn, directory, cfg):
    lock = (directory / "scan.lock").open("a")
    with lock, scan_progress(args.command == "scan") as progress:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError("A scan is already running in this state directory") from exc
        if args.command == "demo":
            principal = {"tenancy":"demo", "identity":"Synthetic example"}
            sample_rule = {"service":"compute", "limit":"standard-e5-core-count",
                           "draft":{"total":4500, "reason":"Synthetic example of a planned expansion"}}
            cfg = {**cfg, "notifications":{}, "rules":[sample_rule, *cfg["rules"]]}
            regions = ["us-ashburn-1"]
            rows = list(demo_rows())
        else:
            progress("Loading the OCI SDK and authenticating")
            from limits_inventory import collector
            import pilot_collect
            from pilot_regions import collect_additional, collect_regions
            settings_file = cfg.get("inventory_settings_file", BASE / "limits-settings.conf")
            cfg = {**cfg, "inventory_settings": collector.load_script_settings(settings_file),
                   "workers": getattr(args, "workers", None) or cfg["workers"]}
            if getattr(args, "parallel_regions", None) is not None:
                cfg["parallel_regions"] = args.parallel_regions
            sdk, config, signer = auth(args)
            if getattr(args, "quick", False):
                cfg = quick_scan_settings(cfg, config)
            identity = config.get("user")
            if signer is not None:
                cert = signer.leaf_certificate_retriever.get_certificate_as_certificate()
                identity = cert.subject.rfc4514_string()
            principal = {"tenancy":config["tenancy"], "identity":identity}
            bind_scan(conn, principal)
            discovery_error = None
            progress("Resolving regions for the scan")
            try:
                regions = resolve_regions(sdk, config, signer, cfg["regions"])
            except Exception as exc:
                if cfg["regions"] != "all":
                    raise
                regions = [config["region"]]
                discovery_error = {"service":"identity", "limit":"region-discovery", "region":config["region"],
                                   "scope":config["tenancy"], "tenancy":config["tenancy"], "kind":"coverage",
                                   "eligible":False, "used":None, "maximum":None, "status":"error",
                                   "source":"IAM.ListRegionSubscriptions",
                                   "note":f"Region discovery failed ({type(exc).__name__}). Scanned the configured region only."}
            if "parallel_regions" in cfg or cfg["notifications"]:
                from pilot_region_progress import RegionProgress
                count = min(len(regions), cfg.get("parallel_regions", 1))
                workers = cfg["workers"]
                progress(f"Scanning up to {count} regions at once with {workers} workers per region "
                         f"(up to {count * workers} concurrent reads)")
                regional = RegionProgress(progress, regions, heartbeat_seconds=HEARTBEAT_SECONDS)

                def deliver_region(region, regional_rows):
                    record_region_alerts(conn, regional_rows, cfg, principal)
                    try:
                        publish_pending(conn, cfg, config, signer)
                    except sqlite3.Error:
                        raise
                    except Exception as exc:
                        # The checkpoint is durable; a delivery outage must not discard a scan.
                        print(f"Notifications delivery pending after region {regions.index(region) + 1} of {len(regions)} "
                              f"({type(exc).__name__}). Queued messages will be retried.", file=sys.stderr, flush=True)

                try:
                    topic = cfg["notifications"]
                    per_region = topic and topic.get("delivery_mode", "per_region") == "per_region"
                    callbacks = {"on_region": deliver_region} if per_region else {}
                    rows = collect_regions(config, signer, regions, cfg, regional, **callbacks)
                except KeyboardInterrupt:
                    progress(regional.summary(interrupted=True))
                    raise
                progress(regional.summary())
            else:
                rows = list(pilot_collect.collect_limits(config, signer, regions, cfg, progress=progress))
                rows.extend(collect_additional(config, signer, regions, cfg, rows, progress))
            if discovery_error:
                rows.append(discovery_error)
            progress("Saving observations and rendering the dashboard")
        store_scan(conn, rows, cfg, principal, regions, utc_now())
        prepare_configured_drafts(conn, cfg)
        destination = dashboard(conn, directory)
        print(f"{len(rows)} observations in {destination}", flush=True)
        if args.command == "scan" and cfg["notifications"]:
            progress("Publishing pending notifications")
            publish_pending(conn, cfg, config, signer)
            dashboard(conn, directory)
        return 2 if any(r["status"] == "error" for r in rows) else 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", help="Private pilot JSON configuration")
    parser.add_argument("--state-dir", type=Path, help="Private state directory, one per scanning identity")
    parser.add_argument("--profile", default="DEFAULT", help="OCI API-key profile")
    parser.add_argument("--oci-config", default="~/.oci/config")
    parser.add_argument("--instance-principal", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)
    scan_parser = sub.add_parser("scan", help="Scan the configured regions and publish configured alerts")
    scan_parser.add_argument("--quick", action="store_true",
                             help="Scan VCN and Container Registry in one region, respecting configured filters")
    scan_parser.add_argument("--workers", type=int, choices=WORKER_COUNTS, metavar="1-8",
                             help="Maximum concurrent availability or inventory reads per active region (default 4)")
    scan_parser.add_argument("--parallel-regions", type=int, choices=REGION_COUNTS, metavar=f"1-{REGION_COUNTS[-1]}",
                             help="How many regions to scan at once (default 1). Show progress in region order "
                                  "and report observed throttles. Use 8 with --workers 4 for up to 32 reads.")
    sub.add_parser("demo", help="Generate an offline dashboard with synthetic observations")
    sub.add_parser("dashboard", help="Regenerate the dashboard from the last committed scan")
    import pilot_requests
    pilot_requests.add_request_commands(sub)
    args = parser.parse_args(argv)
    default_dir = DEFAULT_DIR
    if args.command == "demo":
        default_dir = DEFAULT_DIR / "demo"
    elif getattr(args, "quick", False):
        default_dir = DEFAULT_DIR / "quick"
    directory = (args.state_dir or default_dir).expanduser()
    os.umask(0o077)
    conn = database(directory)
    try:
        if args.command == "dashboard":
            print(dashboard(conn, directory))
            return 0
        if getattr(args, "request_command", None):
            if (meta(conn, "principal") or {}).get("tenancy") == "demo" and args.request_command != "draft":
                raise ValueError("The synthetic workspace supports local drafts only. Select your live state directory for OCI request operations.")
            result = pilot_requests.run_request_command(args, conn, lambda: auth(args))
            if meta(conn, "scan"):
                dashboard(conn, directory)
            return result
        return scan(args, conn, directory, settings(args.config))
    except KeyboardInterrupt:
        if args.command not in ("scan", "demo"):
            raise
        print("Scan interrupted.", file=sys.stderr)
        return 130
    except (ValueError, OSError, RuntimeError, sqlite3.Error) as exc:
        print(f"Pilot: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:
        print(f"Pilot operation failed: {type(exc).__name__} ({getattr(exc, 'code', 'see configuration and access')})", file=sys.stderr)
        return 1
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
