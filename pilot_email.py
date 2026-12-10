"""Optional rolling 24-hour Email Delivery accepted-message estimate."""

from concurrent.futures import CancelledError
from datetime import datetime, timedelta, timezone


HOUR = timedelta(hours=1)
SOURCE = "OCI Monitoring EmailsAccepted (24-hour estimate)"
QUERY = "EmailsAccepted[1h].grouping().count()"


def _window_end():
    # Use finished UTC hours and leave time for metrics to arrive.
    return (datetime.now(timezone.utc) - timedelta(minutes=5)).replace(minute=0, second=0, microsecond=0)


def _client(config, signer, region):
    import oci

    return oci.monitoring.MonitoringClient({**config, "region": region},
                                          **({"signer": signer} if signer is not None else {}))


def _query(client, compartment, tenancy, start, end):
    import oci

    # OCI timestamps identify the end of the bucket; end_time is exclusive.
    details = oci.monitoring.models.SummarizeMetricsDataDetails(
        namespace="oci_emaildelivery", query=QUERY, resolution="1h",
        start_time=start, end_time=end + timedelta(minutes=1))
    return client.summarize_metrics_data(
        compartment_id=compartment, compartment_id_in_subtree=compartment == tenancy,
        summarize_metrics_data_details=details).data


def _whole_count(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    return value >= 0 and (isinstance(value, int) or value.is_integer())


def _buckets(series, expected):
    if len(series) > 1:
        raise ValueError("OCI returned multiple streams for the grouped metric.")
    values = {}
    if not series:
        return values
    for point in series[0].aggregated_datapoints:
        stamp = point.timestamp
        if not isinstance(stamp, datetime) or stamp.utcoffset() is None:
            raise ValueError("The metric stream contains an undated point.")
        if stamp not in expected:
            continue
        if not _whole_count(point.value) or (stamp in values and values[stamp] != point.value):
            raise ValueError("The metric stream contains inconsistent counts.")
        values[stamp] = int(point.value)
    return values


def collect_email(config, signer, regions, options, native_rows, *, check_cancelled=None):
    """Estimate accepted-message volume when a regional daily usage value is missing."""
    email = options.get("email") or {}
    enabled = email.get("enabled", False)
    complete = email.get("complete_regional_visibility", False)
    if type(enabled) is not bool or type(complete) is not bool:
        raise ValueError("Email enabled and complete_regional_visibility must be booleans.")
    if not enabled:
        return []
    tenancy = config["tenancy"]
    selected = email.get("compartments", options.get("compartments", []))
    if not isinstance(selected, list) or not all(isinstance(item, str) and item.strip() for item in selected):
        raise ValueError("Email compartments must be a list of compartment OCIDs.")
    # A recursive root query includes all descendants; a child query is nonrecursive.
    compartments = [tenancy] if not selected or tenancy in selected else list(dict.fromkeys(selected))
    caps = email.get("daily_limits", {})
    if not isinstance(caps, dict) or any(not _whole_count(v) or v <= 0 for v in caps.values()):
        raise ValueError("Email daily_limits must map region names to positive integer allowances.")

    end = _window_end()
    start = end - 24 * HOUR
    expected = {start + i * HOUR for i in range(1, 25)}
    native = [r for r in native_rows if r.get("tenancy") == tenancy
              and r.get("service") in ("email", "email-delivery") and r.get("limit") == "max-emails-day"
              and r.get("kind") != "compartment_quota" and not r.get("subscription")]
    rows = []
    for region in dict.fromkeys(regions):
        if check_cancelled:
            check_cancelled()
        regional = [r for r in native if r.get("region") == region]
        if any(r.get("compartment") == tenancy and r.get("kind") == "service_limit"
               and r.get("status") == "measured" for r in regional):
            continue
        ceilings = set()
        for r in regional:
            value = r.get("service_maximum")
            if value is None and r.get("kind") == "service_limit":
                value = r.get("maximum")
            if _whole_count(value):
                ceilings.add(value)
        cap = next(iter(ceilings)) if len(ceilings) == 1 else None
        if not ceilings:
            cap = caps.get(region)
        row = dict(tenancy=tenancy, region=region, scope=region, compartment=tenancy, subscription=None,
                   scope_label="Regional accepted-message estimate", service="email-delivery",
                   limit="emails-accepted-24h-estimate", kind="estimate", eligible=False,
                   used=None, maximum=cap, status="unavailable", source=SOURCE, sample_at=None,
                   window_start=start.isoformat(), window_end=end.isoformat())
        notes = [f"24 hours ending {end.isoformat()}. Accepted messages estimate sending volume. "
                 "The sending quota counts recipients and 2 MB chunks."]
        if cap:
            allowance_source = "the regional Limits API" if ceilings else "private regional configuration"
            notes.append(f"Daily allowance from {allowance_source}.")
        if options.get("subscription_id"):
            notes.append("Email metrics cannot isolate the selected subscription.")
        else:
            _read_region(row, notes, config, signer, region, tenancy, compartments, expected, start, end, complete,
                         check_cancelled)
        row["note"] = " ".join(notes)
        rows.append(row)
    return rows


def _read_region(row, notes, config, signer, region, tenancy, compartments, expected, start, end, complete,
                 check_cancelled):
    points = []
    failures = []
    try:
        client = _client(config, signer, region)
    except CancelledError:
        raise
    except Exception as exc:
        row["status"] = "error"
        notes.append(f"Monitoring client initialization failed ({type(exc).__name__}).")
        return
    for compartment in compartments:
        if check_cancelled:
            check_cancelled()
        try:
            points.append(_buckets(_query(client, compartment, tenancy, start, end), expected))
        except CancelledError:
            raise
        except Exception as exc:
            status = getattr(exc, "status", None)
            failures.append(f"HTTP {status}" if isinstance(status, int) else type(exc).__name__)
    stamps = {stamp for values in points for stamp in values}
    if not stamps:
        row["status"] = "error" if failures else "unavailable"
        notes.append("No usable metric samples were returned.")
    else:
        row["used"] = sum(sum(values.values()) for values in points)
        row["sample_at"] = max(stamps).isoformat()
        notes.append(f"Latest metric bucket ended {row['sample_at']}.")
        row["status"] = "measured"
        if not complete or failures or any(len(values) != 24 for values in points):
            row["status"] = "partial"
        elif not row["maximum"]:
            row["status"] = "unavailable"
    if failures:
        notes.append(f"{len(failures)} compartment queries failed ({', '.join(sorted(set(failures)))}).")
    if any(len(values) < 24 for values in points):
        notes.append("Some hourly buckets are missing. The displayed total covers observed hours only.")
    if not complete:
        notes.append("Coverage of all regional sending compartments has not been verified.")
    if not row["maximum"]:
        notes.append("No unambiguous positive daily sending allowance was available.")
