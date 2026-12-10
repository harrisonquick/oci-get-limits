"""Human-reviewed OCI service limit increase requests. No background submission."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import fcntl
import hashlib
import json
import math
from pathlib import Path
import sqlite3
import sys
import threading
import uuid


MANUAL = "Use the limit increase workflow for the tenancy's realm and service."
GOV = "https://docs.oracle.com/en-us/iaas/Content/gov-cloud/servicelimitsusgov.htm"
FINAL = {"SUCCEEDED", "FAILED", "CANCELED", "PARTIALLY_SUCCEEDED"}
RECOVERY_GRACE = timedelta(minutes=15)
_MEMORY_DISPATCH = threading.Lock()
SCOPE_FIELDS = ("tenancy", "service", "limit", "region", "scope", "scope_type", "availability_domain", "subscription")

# Exact service/limit pairs for ceilings Oracle explicitly documents as fixed.
# Missing approval metadata and service defaults alone do not establish this.
IAM_HIERARCHY = ("Oracle sets a hard limit of 500 policy statements per compartment hierarchy.",
                 "https://docs.oracle.com/en-us/iaas/Content/Identity/policymgmt/policy-limits-compartment-hierarchy.htm")
FIXED_LIMITS = {
    ("vcn", "internet-gateway-count"): (
        "A VCN can have one internet gateway. Its public subnets can share it.",
        "https://docs.oracle.com/en-us/iaas/Content/Network/Tasks/managingIGs.htm"),
    ("container-engine", "cluster-count"): (
        "Oracle fixes the regional count of basic Kubernetes clusters. Enhanced clusters have a separate allowance.",
        "https://docs.oracle.com/en-us/iaas/Content/General/service-limits/default.htm#Container_Engine_for_Kubernetes_Limits"),
    ("identity", "policy-statements-per-compartment-chain-count"): IAM_HIERARCHY,
    ("identity", "policy-statements-per-compartment-hierarchy"): IAM_HIERARCHY,
}

# Oracle documents an increase for NAT gateways per VCN even when the scanner
# can only observe that limit through VCN inventory.
MANUAL_REQUEST_URLS = {
    ("vcn", "nat-gateway-count"): "https://docs.oracle.com/en-us/iaas/Content/Network/Tasks/NATgateway.htm",
}


def fixed_limit_info(row):
    if row.get("kind") in ("compartment_quota", "coverage"):
        return None
    return FIXED_LIMITS.get((row.get("service"), row.get("limit")))


def _json(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=True, allow_nan=False)


def _hash(value):
    return hashlib.sha256(_json(value).encode()).hexdigest()


def _schema(conn):
    conn.execute("""CREATE TABLE IF NOT EXISTS increase_drafts (
        id TEXT PRIMARY KEY, scope_key TEXT NOT NULL, draft TEXT NOT NULL,
        token TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'draft',
        remote_id TEXT, approval TEXT)""")
    conn.execute("""CREATE TABLE IF NOT EXISTS increase_recoveries (
        draft_id TEXT NOT NULL, prior_token TEXT NOT NULL, approval TEXT NOT NULL,
        verified_by TEXT NOT NULL, verified_at TEXT NOT NULL, evidence TEXT NOT NULL)""")
    conn.execute("""CREATE UNIQUE INDEX IF NOT EXISTS one_pending_increase
        ON increase_drafts(scope_key) WHERE state IN ('uncertain', 'submitted')""")


def _number(value):
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def _check_observation(obs):
    if info := fixed_limit_info(obs):
        raise ValueError(info[0])
    if obs.get("kind") != "service_limit" or obs.get("status") != "measured" or obs.get("eligible") is not True:
        raise ValueError("Choose a measured service limit eligible for an increase.")
    if not _number(obs.get("maximum")) or not _number(obs.get("used")):
        raise ValueError("This limit needs a numeric ceiling and a current usage measurement.")
    if any(not isinstance(obs.get(k), str) or not obs[k].strip() for k in ("tenancy", "service", "limit", "region", "scope")):
        raise ValueError("The observation is missing its tenancy, service, limit, region or scope.")
    if obs.get("compartment") != obs["tenancy"]:
        raise ValueError("A tenancy-level measurement is required. Review any compartment quota with its owner.")
    scope = obs.get("scope_type")
    if scope not in ("GLOBAL", "REGION", "AD") or (scope == "AD") != bool(obs.get("availability_domain")):
        raise ValueError("The limit scope or availability domain is ambiguous.")
    expected = {"GLOBAL": obs["tenancy"], "REGION": obs["region"], "AD": obs.get("availability_domain")}
    if obs["scope"] != expected.get(scope) or (scope == "GLOBAL") != (obs["region"] == "GLOBAL"):
        raise ValueError("The geographic scope is inconsistent with the observation.")
    if scope == "GLOBAL" and not obs.get("api_region"):
        raise ValueError("The global observation has no OCI API region.")
    if obs.get("external_location"):
        raise ValueError("Use the subscription's multicloud request workflow.")


def _request_region(obs):
    return obs.get("api_region") if obs["scope_type"] == "GLOBAL" else obs.get("region")


def _supports_submission(obs, region_realms):
    return obs["tenancy"].startswith("ocid1.tenancy.oc1.") and region_realms.get(_request_region(obs)) == "oc1"


def _lower_quota(quota, maximum):
    return _number(quota) and quota < maximum


def request_path(obs):
    """Classify the saved evidence; IAM and current OCI values are checked at submission."""
    if fixed_limit_info(obs):
        return "fixed"
    manual = (obs.get("kind") in ("service_limit", "inventory")
              and (obs.get("service"), obs.get("limit")) in MANUAL_REQUEST_URLS)
    fallback = "manual" if manual else "unavailable"
    try:
        _check_observation(obs)
    except ValueError:
        return fallback
    if obs["tenancy"] == "demo" or _lower_quota(obs.get("effective_quota_value"), obs["maximum"]):
        return fallback
    try:
        from oci.regions import REGION_REALMS
    except ModuleNotFoundError:
        # A saved live scan may be opened by a Python installation without the OCI SDK.
        return "pilot" if obs.get("request_path") == "pilot" and obs["tenancy"].startswith("ocid1.tenancy.oc1.") else fallback
    return "pilot" if _supports_submission(obs, REGION_REALMS) else fallback


def save_draft(conn, observation, requested_total, reason):
    """Return an immutable draft ID. Creating a draft only changes the local database."""
    _check_observation(observation)
    if type(requested_total) is not int or requested_total <= observation["maximum"]:
        raise ValueError("The requested new total must be an integer above the current service limit.")
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError("Enter the business reason for the requested total.")
    obs = {k: observation.get(k) for k in (*SCOPE_FIELDS, "compartment", "api_region", "maximum")}
    scope = {k: obs[k] for k in SCOPE_FIELDS}
    draft = {"scope": obs, "total": requested_total, "reason": reason.strip()}
    ident = _hash(draft)[:24]
    with conn:
        _schema(conn)
        conn.execute("""INSERT INTO increase_drafts(id, scope_key, draft, token) VALUES(?,?,?,?)
                     ON CONFLICT(id) DO NOTHING""", (ident, _hash(scope), _json(draft), str(uuid.uuid4())))
    return ident


def _pages(operation, *args, **kwargs):
    seen = set()
    while True:
        response = operation(*args, **kwargs)
        data = response.data
        yield from (data if isinstance(data, list) else data.items)
        token = response.headers.get("opc-next-page")
        if not token:
            return
        if token in seen:
            raise ValueError("OCI repeated a page token. Inventory is incomplete.")
        seen.add(token)
        kwargs["page"] = token


def _clients(loaded, obs):
    oci, config, signer = loaded
    tenant = obs["tenancy"]
    if config.get("tenancy") != tenant or not config.get("user") or signer is not None:
        raise ValueError("Select a user API-key profile for the observed tenancy.")
    region = _request_region(obs)
    if not _supports_submission(obs, oci.regions.REGION_REALMS):
        raise ValueError(f"Submission requires a recognized OC1 commercial region. {MANUAL} US government guidance: {GOV}")
    scoped = dict(config, region=region)
    return (oci, oci.limits.LimitsClient(scoped),
            oci.limits_increase.LimitsIncreaseClient(scoped), region, config["user"])


def _live(limits, obs, config):
    sub = {"subscription_id": obs["subscription"]} if obs.get("subscription") else {}
    ad = {"availability_domain": obs["availability_domain"]} if obs.get("availability_domain") else {}
    service, name, tenant = obs["service"], obs["limit"], obs["tenancy"]
    definitions = [d for d in _pages(limits.list_limit_definitions, tenant, service_name=service, name=name, **sub)
                   if d.service_name == service and d.name == name and d.scope_type == obs["scope_type"]]
    if (len(definitions) != 1 or definitions[0].is_eligible_for_limit_increase is not True
            or definitions[0].is_deprecated):
        raise ValueError("Live OCI data does not confirm this limit is measurable and eligible.")
    values = [v.value for v in _pages(limits.list_limit_values, tenant, service, name=name,
                                      scope_type=obs["scope_type"], **ad, **sub)
              if v.name == name and v.scope_type == obs["scope_type"] and (v.availability_domain or None) == (obs.get("availability_domain") or None)]
    if len(values) != 1 or not _number(values[0]):
        raise ValueError("OCI did not return one verified service limit for this scope.")
    a = None
    if definitions[0].is_resource_availability_supported is not False:
        a = limits.get_resource_availability(service, name, tenant, **ad, **sub).data
    used = getattr(a, "fractional_usage", None)
    if used is None:
        used = getattr(a, "used", None)
    if used is None and obs["scope_type"] == "GLOBAL" and not sub and (
            service, name) == ("regions", "subscribed-region-count"):
        from pilot_collect import _all_pages, _inventory
        used, _, _ = _inventory(config, None, obs, _all_pages)
    if not _number(used):
        raise ValueError("OCI did not return a current usage measurement. " + MANUAL)
    quota = getattr(a, "effective_quota_value", None)
    return values[0], used, quota if _number(quota) else None


def _matches(item, obs, region):
    return (item.service_name == obs["service"] and item.limit_name == obs["limit"]
            and (obs["scope_type"] == "GLOBAL" or item.region == region)
            and (item.scope or "") == (obs.get("availability_domain") or ""))


def _search(client, obs, region, ident, own_only=False):
    """Search requests visible in the tenancy root, the request container used by this CLI."""
    name = f"Limit increase {ident}"
    filters = {"display_name": name} if own_only else {}
    for summary in _pages(client.list_limits_increase_requests, obs["tenancy"], **filters):
        if summary.compartment_id != obs["tenancy"] or (summary.subscription_id or None) != (obs.get("subscription") or None):
            continue
        ours = summary.display_name == name and (summary.freeform_tags or {}).get("limit-monitor-draft") == ident
        if own_only and not ours:
            continue
        if not ours and summary.lifecycle_state in FINAL:
            continue
        request = client.get_limits_increase_request(summary.id).data
        for item in request.limits_increase_item_requests:
            if _matches(item, obs, region) and (ours or item.lifecycle_state not in FINAL):
                return request, ours
    return None, False


def _answers(client, obs, reader):
    rows = _pages(client.list_limits_increase_questions, obs["tenancy"], service_name=obs["service"], limit_name=obs["limit"])
    answers = []
    seen = set()
    for q in rows:
        if q.service != obs["service"] or (q.limit_name and q.limit_name != obs["limit"]) or not q.id or q.id in seen:
            raise ValueError("OCI returned an ambiguous questionnaire. " + MANUAL)
        seen.add(q.id)
        if q.question_type not in ("TEXT", "NUMBER", "RADIO"):
            # OCI documents a string response but no multi-select serialization contract.
            raise ValueError("Use the Console for this questionnaire type. " + MANUAL)
        print(_json({"question": q.question_text, "required": q.is_required, "options": q.options or {}}))
        value = reader("Answer (enter an option key when shown): ").strip()
        if not value and q.is_required is False:
            continue
        if not value or (q.options and value not in q.options):
            raise ValueError("The answer is missing or does not match a listed option key.")
        if q.question_type == "NUMBER":
            try:
                valid = Decimal(value).is_finite()
            except InvalidOperation:
                valid = False
            if not valid:
                raise ValueError("A numeric answer is required.")
        answers.append({"id": q.id, "question_response": value})
    return answers


def _reconcile(conn, ident, request):
    state = request.lifecycle_state
    with conn:
        conn.execute("UPDATE increase_drafts SET state=?, remote_id=? WHERE id=?",
                     (state if state in FINAL else "submitted", request.id, ident))
    print(_json({"request": request.id, "state": state,
                 "items": [{"limit": x.limit_name, "state": x.lifecycle_state} for x in request.limits_increase_item_requests]}))


@contextmanager
def _dispatch_lock(conn):
    # Separate from SQLite's short transactions so other scans and readers
    # continue while the SDK call is in flight. A process exit releases flock.
    filename = next(path for _, name, path in conn.execute("PRAGMA database_list") if name == "main")
    busy = "Another submission or recovery is in progress in this state directory."
    if not filename:
        if not _MEMORY_DISPATCH.acquire(blocking=False):
            raise ValueError(busy)
        try:
            yield
        finally:
            _MEMORY_DISPATCH.release()
        return
    with Path(filename).with_name("increase.lock").open("a") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError(busy) from exc
        yield


def _recover(conn, ident, token, client, obs, region, user, reader):
    with _dispatch_lock(conn):
        row = conn.execute("SELECT state, token, approval FROM increase_drafts WHERE id=?", (ident,)).fetchone()
        if row[0] != "uncertain" or row[1] != token:
            raise ValueError("The submission state changed. Check request-status.")
        audit = json.loads(row[2] or "{}")
        if audit.get("user") != user:
            raise ValueError("Recovery requires the OCI user who approved the original submission.")
        match, ours = _search(client, obs, region, ident)
        if match and ours:
            _reconcile(conn, ident, match)
            return
        if match:
            raise ValueError(f"An open request already covers this limit: {match.id}")
        if not sys.stdin.isatty() and reader is input:
            raise ValueError("Release requires a human at an interactive terminal.")
        approval_time = datetime.fromisoformat(audit["time"])
        earliest = approval_time + RECOVERY_GRACE
        if datetime.now(timezone.utc) < earliest:
            raise ValueError(f"Check request-status again after {earliest.isoformat()} before releasing this intent.")
        print(_json({"draft": ident, "scope": obs, "previous_approval": audit["time"], "opc_request_id": audit.get("opc_request_id")}))
        print("Verify through OCI Support or independent dispatch evidence that the original create "
              "was never accepted. An empty request list cannot establish this.")
        evidence = reader("Record the evidence for confirmed non-acceptance (blank cancels): ").strip()
        if not evidence or reader(f"Type RELEASE {ident} to permit a new, separately approved submission: ") != f"RELEASE {ident}":
            raise ValueError("Release was not approved.")
        match, ours = _search(client, obs, region, ident)
        if match and ours:
            _reconcile(conn, ident, match)
            return
        if match:
            raise ValueError(f"An open request already covers this limit: {match.id}")
        with conn:
            released = conn.execute("""UPDATE increase_drafts SET state='draft', token=?, approval=NULL
                                     WHERE id=? AND state='uncertain' AND token=? AND remote_id IS NULL""",
                                    (str(uuid.uuid4()), ident, token)).rowcount
            if released != 1:
                raise ValueError("The submission state changed. Check request-status.")
            conn.execute("INSERT INTO increase_recoveries VALUES (?,?,?,?,?,?)",
                         (ident, token, row[2], user, datetime.now(timezone.utc).isoformat(), evidence))
        print("Confirmed absence recorded. Run submit to approve a new request.")


def _request(conn, args, loaded, reader):
    _schema(conn)
    ident = args.draft_id
    record = conn.execute("SELECT draft, token, state, remote_id FROM increase_drafts WHERE id=?", (ident,)).fetchone()
    if record is None:
        raise ValueError("Unknown draft ID.")
    draft, token, state, remote_id = record
    draft = json.loads(draft)
    if _hash(draft)[:24] != ident:
        raise ValueError("The stored draft differs from its original content.")
    obs = draft["scope"]
    oci, limits, client, region, user = _clients(loaded, obs)
    scoped_config = dict(loaded[1], region=region)
    if remote_id:
        request = client.get_limits_increase_request(remote_id).data
        _reconcile(conn, ident, request)
        if request.lifecycle_state in ("SUCCEEDED", "PARTIALLY_SUCCEEDED"):
            ceiling, _, _ = _live(limits, obs, scoped_config)
            print(_json({"effective_service_limit": ceiling, "requested_total_visible": ceiling >= draft["total"]}))
        return
    if args.request_command == "recover":
        if state != "uncertain":
            raise ValueError("Recover applies to an uncertain submission. Use request-status for this draft.")
        return _recover(conn, ident, token, client, obs, region, user, reader)
    status_only = args.request_command == "request-status"
    request, ours = _search(client, obs, region, ident, own_only=status_only or state == "uncertain")
    if request and ours:
        _reconcile(conn, ident, request)
        return
    if state == "uncertain":
        raise ValueError(f"Prior submission outcome is unknown. Reconcile in OCI using the display name 'Limit increase {ident}' and use recover only after confirmed non-acceptance.")
    if status_only:
        print(_json({"draft": ident, "state": state}))
        return
    if info := fixed_limit_info(obs):
        raise ValueError(info[0])
    if request:
        raise ValueError(f"An open request already covers this limit: {request.id}")
    if not sys.stdin.isatty() and reader is input:
        raise ValueError("Submit requires a human at an interactive terminal.")
    maximum, used, quota = _live(limits, obs, scoped_config)
    if maximum != obs["maximum"]:
        raise ValueError("The service limit changed. Scan again and review a fresh draft.")
    if _lower_quota(quota, maximum):
        raise ValueError("A lower compartment quota applies. Review it with the tenancy administrator.")
    answers = _answers(client, obs, reader)
    print(_json({"draft": ident, "submitter": user, "scope": obs, "live_usage": used, "current_limit": maximum,
                 "requested_total": draft["total"], "reason": draft["reason"], "answers": answers}))
    if reader(f"Type SUBMIT {ident} to send this request to Oracle: ") != f"SUBMIT {ident}":
        raise ValueError("Approval was not given.")
    if _live(limits, obs, scoped_config) != (maximum, used, quota):
        raise ValueError("Live usage or the limit changed during approval. Review the refreshed values.")
    request, ours = _search(client, obs, region, ident)
    if request and ours:
        _reconcile(conn, ident, request)
        return
    if request:
        raise ValueError(f"An open request already covers this limit: {request.id}")
    models = oci.limits_increase.models
    item = models.CreateLimitsIncreaseItemRequestDetails(
        service_name=obs["service"], limit_name=obs["limit"], region=region, scope=obs.get("availability_domain") or None,
        value=draft["total"], questionnaire_response=[models.LimitsIncreaseItemQuestionRequest(**a) for a in answers])
    payload = models.CreateLimitsIncreaseRequestDetails(
        display_name=f"Limit increase {ident}", compartment_id=obs["tenancy"], subscription_id=obs.get("subscription") or None,
        justification=draft["reason"], limits_increase_item_requests=[item], freeform_tags={"limit-monitor-draft": ident})
    with _dispatch_lock(conn):
        _create(conn, client, oci, payload, ident, token, user, answers, used)


def _create(conn, client, oci, payload, ident, token, user, answers, used):
    try:
        with conn:
            claimed = conn.execute("""UPDATE increase_drafts SET state='uncertain', approval=?
                                   WHERE id=? AND state='draft' AND token=?""",
                                   (_json({"user": user, "answers": answers, "used": used, "opc_request_id": token,
                                           "time": datetime.now(timezone.utc).isoformat()}), ident, token)).rowcount
    except sqlite3.IntegrityError as e:
        raise ValueError("Another local draft already has a pending request for this scope.") from e
    if claimed != 1:
        raise ValueError("This draft was already submitted or claimed. Check request-status.")
    # Commit the intent before the network call. After a timeout or crash, only reconcile;
    # never issue a second Create with a guessed outcome or a different questionnaire.
    try:
        result = client.create_limits_increase_request(payload, opc_retry_token=token, opc_request_id=token,
                                                        retry_strategy=oci.retry.NoneRetryStrategy())
    except Exception as e:
        if getattr(e, "status", None) in (400, 401, 403, 404, 422):
            with conn:
                conn.execute("UPDATE increase_drafts SET state='draft', token=? WHERE id=? AND state='uncertain'",
                             (str(uuid.uuid4()), ident))
            raise ValueError(f"OCI rejected the request (HTTP {e.status}). Review the profile and payload.") from e
        raise ValueError("Submission outcome is unknown. Use request-status to reconcile before taking further action.") from e
    _reconcile(conn, ident, result.data)


def add_request_commands(subparsers):
    draft = subparsers.add_parser("draft", help="Prepare an increase request locally")
    draft.set_defaults(request_command="draft")
    draft.add_argument("observation_id")
    draft.add_argument("--total", type=int, required=True)
    draft.add_argument("--reason", required=True)
    for cmd, help_text in (("submit", "Review and submit a draft interactively"),
                           ("request-status", "Look up a request by its local draft ID"),
                           ("recover", "Reconcile or release an uncertain submission after confirmed non-acceptance")):
        p = subparsers.add_parser(cmd, help=help_text)
        p.set_defaults(request_command=cmd)
        p.add_argument("draft_id")


def run_request_command(args, conn, config_loader):
    try:
        if args.request_command == "draft":
            row = conn.execute("SELECT data FROM observations WHERE id=?", (args.observation_id,)).fetchone()
            if not row:
                raise ValueError("Unknown observation ID in this state directory. Use the draft command "
                                 "from the latest dashboard, including its --state-dir option.")
            print(save_draft(conn, json.loads(row[0]), args.total, args.reason))
        else:
            _request(conn, args, config_loader(), input)
        return 0
    except (EOFError, KeyboardInterrupt):
        print("Interrupted. Check request-status if submission had started.", file=sys.stderr)
    except (ValueError, sqlite3.Error) as e:
        print(str(e), file=sys.stderr)
    except Exception as e:
        status = getattr(e, "status", None)
        print(f"OCI request could not be verified ({type(e).__name__}, HTTP {status}).", file=sys.stderr)
    return 1
