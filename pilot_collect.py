"""Read scoped OCI Limits observations for the pilot dashboard."""

from collections import deque
from concurrent.futures import CancelledError
from contextlib import nullcontext
from dataclasses import dataclass, field
from fnmatch import fnmatchcase
from functools import lru_cache
import math
import time

import oci
from pilot_parallel import NativeReader, prefetch, public_name as _progress_name


# These patterns surface coverage gaps. Only OCI supplies ceilings and eligibility.
WATCH = {
    "compute": ("standard-e3-core*-count", "standard-e3-memory*-count",
                "standard-e5-core*-count", "standard-e5-memory*-count"),
    "block-storage": ("total-storage-gb",),
    "database": ("exadata-database-server-x9m*-count", "exadata-storage-server-x9m*-count",
                 "exadata-database-server-x11m*-count", "exadata-storage-server-x11m-hc-count",
                 "vm-block-storage-gb"),
    "identity": ("policies-count",),
    "regions": ("subscribed-region-count",),
    "email-delivery": ("max-emails-day",),
    "load-balancer": ("*flexible*bandwidth*",),
}
TENANCY_INVENTORIES = {("regions", "subscribed-region-count"), ("identity", "policies-count")}
STATUS_RANK = {"error": 0, "unavailable": 1, "partial": 2, "measured": 3}


@dataclass
class LimitReadState:
    completed: set = field(default_factory=set)
    confirmed_global: set = field(default_factory=set)
    fallback_triggers: set = field(default_factory=set)


def _quality(row):
    """Prefer authoritative measurements, then the strongest verified bound among equal-status rows."""
    used = row.get("used")
    numeric = type(used) in (int, float) and math.isfinite(used) and used >= 0
    bounded = row.get("lower_bound") is True and numeric
    authoritative = row["status"] == "measured" and row["source"] == "Limits.GetResourceAvailability"
    return STATUS_RANK[row["status"]], authoritative, bounded, numeric, used if bounded else 0


def _names(value):
    if isinstance(value, str):
        value = value.split(",")
    return list(dict.fromkeys(name.strip() for name in (value or []) if name.strip()))


def _all_pages(operation, *args, **kwargs):
    return oci.pagination.list_call_get_all_results(operation, *args, **kwargs).data


def _reason(exc):
    # ServiceError's full string may contain request URLs and other request data.
    return " ".join(str(part) for part in (
        getattr(exc, "status", None), getattr(exc, "code", None) or type(exc).__name__
    ) if part is not None)


def _coverage(base, limit, source, note, status="unavailable"):
    return dict(base, limit=limit, kind="coverage", source=source, status=status, note=note)


def _inventory(config, signer, row, pages):
    """Only use a tenancy-wide inventory when every contributing list succeeds."""
    if ((row["service"], row["limit"]) not in TENANCY_INVENTORIES
            or row.get("scope_type") != "GLOBAL" or row["compartment"] != row["tenancy"]
            or row.get("subscription")):
        raise ValueError("This scope has no tenancy-wide inventory fallback.")
    identity = oci.identity.IdentityClient(config, signer=signer) if signer else oci.identity.IdentityClient(config)
    tenancy = row["tenancy"]
    if row["service"] == "regions":
        subscriptions = pages(identity.list_region_subscriptions, tenancy)
        if not subscriptions or any(s.status != "READY" for s in subscriptions):
            return None, "IAM.ListRegionSubscriptions", "Current region subscriptions are empty or still changing."
        return len({s.region_name for s in subscriptions}), "IAM.ListRegionSubscriptions", ""

    compartments = pages(identity.list_compartments, tenancy, compartment_id_in_subtree=True,
                              access_level="ANY", lifecycle_state="ACTIVE")
    policy_ids = set()
    for compartment in [tenancy] + [c.id for c in compartments]:
        policies = pages(identity.list_policies, compartment, lifecycle_state="ACTIVE")
        policy_ids.update(p.id for p in policies)
    return len(policy_ids), "IAM.ListCompartments + IAM.ListPolicies", ""


def _observe(client, config, signer, row, definition, allow_tree_inventory=True, prefetched=None, scan_context=None):
    """Keep Oracle's published ceiling separate from a compartment administrator's quota."""
    root = row["compartment"] == row["tenancy"]
    if not root:
        row.update(kind="inventory", maximum=None, maximum_source=None, eligible=False)
    if row["scope_type"] not in {"AD", "REGION", "GLOBAL"}:
        return [dict(row, note="OCI did not identify a supported geographic scope.")]
    if row["scope_type"] == "AD" and not row["availability_domain"]:
        return [dict(row, note="No availability domain was returned for this AD limit.")]

    available = None
    note = ""
    source = "Limits.GetResourceAvailability"
    status = "unavailable"
    can_read_usage = getattr(definition, "is_resource_availability_supported", None)
    if can_read_usage is False:
        note = "Usage is unsupported for this definition."
        source = "Limits.ListLimitDefinitions"
    else:
        args = {}
        if row["subscription"]:
            args["subscription_id"] = row["subscription"]
        if row["availability_domain"]:
            args["availability_domain"] = row["availability_domain"]
        try:
            key = (row["service"], row["limit"], row["compartment"], row["availability_domain"], row["subscription"])
            response = prefetched.pop(key, None) if prefetched else None
            if isinstance(response, Exception):
                raise response
            if response is None:
                response = client.get_resource_availability(row["service"], row["limit"], row["compartment"], **args)
            available = response.data
        except CancelledError:
            raise
        except Exception as exc:
            note = "Usage lookup returned " + _reason(exc) + "."
            http_status = getattr(exc, "status", None)
            status = "unavailable" if http_status in (401, 403, 404) else "error"
            row["usage_access_denied"] = http_status == 403 or (
                http_status == 404 and getattr(exc, "code", None) == "NotAuthorizedOrNotFound")

    used = getattr(available, "fractional_usage", None)
    if used is None:
        used = getattr(available, "used", None)
    effective = getattr(available, "effective_quota_value", None)
    if effective is not None and effective < 0:
        effective = None
    has_inventory = (row["service"], row["limit"]) in TENANCY_INVENTORIES
    if row["service"] == "identity" and not allow_tree_inventory:
        has_inventory = False
    unverified_policy_inventory = False
    if used is None and has_inventory and row["scope_type"] == "GLOBAL" and root and not row["subscription"]:
        row["eligible"] = False
        if row["service"] == "identity":
            # The operator who submits a request may have different visibility.
            unverified_policy_inventory = not row["complete_policy_inventory"]
        try:
            if scan_context:
                scan_context.check()
            used, source, note = _inventory(config, signer, row, scan_context.pages if scan_context else _all_pages)
            if unverified_policy_inventory:
                note = "Policy inventory can be filtered by IAM. Full tenancy policy visibility is unconfirmed."
                if used == 0:
                    used = None
                elif used is not None and used > 0 and row["maximum"] is not None:
                    row["lower_bound"] = True
            if used is None or unverified_policy_inventory:
                status = "partial"
        except CancelledError:
            raise
        except Exception as exc:
            source = "IAM inventory"
            note = "Tenancy inventory is incomplete (" + _reason(exc) + ")."
            status = "partial"

    if used is not None and used >= 0:
        status = "measured" if row["maximum"] is not None and not unverified_policy_inventory else "partial"
    else:
        used = None
        note = note or "OCI returned no usage measurement."
    row.update(used=used, source=source, status=status)
    if effective is not None:
        row["effective_quota_value"] = effective
    notes = [note] if note else []
    if definition is None:
        notes.append("Limit definition and increase eligibility are unknown.")
    if not root and effective is None:
        notes.append("Compartment usage has no comparable local quota.")
    elif root and row["maximum"] is None:
        notes.append("No published ceiling is available for this scope.")
    row["note"] = " ".join(notes)
    result = [row] if root or effective is None else []
    if effective is not None:
        result.append(dict(row, kind="compartment_quota", maximum=effective, eligible=False,
                           maximum_source="Limits.GetResourceAvailability",
                           status="measured" if used is not None and not unverified_policy_inventory else status,
                           note=("Effective quota from a compartment policy. " + note).strip()))
    return result


def _service_observations(client, config, signer, base, compartments, filters, completed, visible_children,
                          progress=None, stage="", allow_tree_inventory=True, advertised=None, reader=None, scan_context=None):
    pages = scan_context.pages if scan_context else _all_pages
    coverage = []
    arguments = dict(compartment_id=base["tenancy"], service_name=base["service"], **filters)
    try:
        definitions = {d.name: d for d in pages(client.list_limit_definitions, **arguments)}
    except CancelledError:
        raise
    except Exception as exc:
        definitions = {}
        coverage.append(_coverage(base, "list-limit-definitions", "Limits.ListLimitDefinitions", _reason(exc), "error"))
    try:
        values = list(pages(client.list_limit_values, **arguments))
    except CancelledError:
        raise
    except Exception as exc:
        values = []
        coverage.append(_coverage(base, "list-limit-values", "Limits.ListLimitValues", _reason(exc), "error"))
    yield from coverage
    with_values = {v.name for v in values}
    names = with_values.union(definitions)
    if advertised is not None:
        advertised.update(names)
    if not names and not coverage:
        yield _coverage(base, "catalog", "Limits.ListLimitDefinitions / ListLimitValues",
                        "OCI returned no definitions or values for this service.")
    family = "email-delivery" if base["service"] == "email" else base["service"]
    for pattern in WATCH.get(family, ()):
        if not coverage and not any(fnmatchcase(name, pattern) for name in names):
            yield _coverage(base, pattern, "Limits catalog", "The regional catalog did not advertise this watch pattern.")

    # Definition-only rows stay visible even when OCI omits their limit values.
    items = values + [definitions[name] for name in sorted(definitions.keys() - with_values)]
    prepared, pending = [], {}
    for item in items:
        definition = definitions.get(item.name)
        scope_type = getattr(item, "scope_type", None) or getattr(definition, "scope_type", None)
        domain = getattr(item, "availability_domain", None)
        region = "GLOBAL" if scope_type == "GLOBAL" else base["api_region"]
        scope = base["tenancy"] if scope_type == "GLOBAL" else domain or region
        maximum = getattr(item, "value", None)
        if maximum is not None and maximum < 0:
            maximum = None
        template = dict(base, limit=item.name, region=region, scope=scope, scope_type=scope_type,
                        availability_domain=domain, maximum=maximum, service_maximum=maximum,
                        maximum_source="Limits.ListLimitValues" if maximum is not None else None,
                        eligible=getattr(definition, "is_eligible_for_limit_increase", None) is True
                        and not getattr(definition, "is_deprecated", False))
        prepared.append((template, definition))
        if (reader and reader.capacity > 1 and scope_type in ("REGION", "GLOBAL", "AD")
                and (scope_type != "AD" or domain) and getattr(definition, "is_resource_availability_supported", None) is not False):
            for compartment in compartments:
                if (base["service"], item.name, region, scope, compartment) not in completed:
                    pending[(base["service"], item.name, compartment, domain, base["subscription"])] = None

    cached = prefetch(pending, reader, progress, stage) if pending else {}
    used_parallel = bool(cached)
    last_notice = time.monotonic()
    for index, (template, definition) in enumerate(prepared, 1):
        if progress:
            detail = f"{stage} — limit {index}/{len(items)} ({_progress_name(template['limit'])})"
            now = time.monotonic()
            if (not used_parallel and index == 1 and len(items) >= 20) or now - last_notice >= 15:
                progress(detail)
                last_notice = now
            elif callable(getattr(progress, "detail", None)):
                progress.detail(detail)
        targets = deque(compartments)
        while targets:
            if scan_context:
                scan_context.check()
            compartment = targets.popleft()
            key = (base["service"], template["limit"], template["region"], template["scope"], compartment)
            if key in completed:
                continue
            row = dict(template, compartment=compartment)
            observations = _observe(reader or client, config, signer, row, definition, allow_tree_inventory, cached, scan_context)
            if (definition is not None and all(r["status"] == "measured" and r["source"] == "Limits.GetResourceAvailability"
                                               for r in observations)):
                completed.add(key)
            elif (visible_children and compartment == row["tenancy"] and row.get("usage_access_denied")
                  and getattr(definition, "is_resource_availability_supported", None) is True):
                targets.extend(visible_children(key))
            yield from observations


def collect_limits(config, signer, regions, options, progress=None, *, scan_context=None, read_state=None):
    """Collect the regional catalog and compare usages and ceilings at matching scopes.

    Pass region names or 'all'. Options are services, compartments, subscription_id,
    and complete_policy_inventory (requires full tenancy IAM policy visibility).
    An empty compartments selection queries the tenancy; an explicit selection queries
    only the listed compartments. The returned records are JSON-serializable.
    """
    pages = scan_context.pages if scan_context else _all_pages
    tenancy = config["tenancy"]
    workers = options.get("workers", 1)
    if type(workers) is not int or not 1 <= workers <= 8:
        raise ValueError("workers must be an integer from 1 through 8")
    compartments = _names(options.get("compartments")) or [tenancy]
    selected = _names(options.get("services"))
    if selected == ["ocir"]:
        return []  # The registry adapter handles this selection independently.
    selected = [service for service in selected if service != "ocir"]
    inventory = None
    supplemental = set()
    if options.get("inventory_settings") is not None:
        import pilot_inventory as inventory
        supplemental = inventory.MANUAL_SERVICES | inventory.collector.FUNCTIONAL_LIMITS_BY_SERVICE.keys()
    subscription = options.get("subscription_id") or None
    filters = {"subscription_id": subscription} if subscription else {}
    regions = _names(regions) or [config["region"]]
    base = dict(tenancy=tenancy, compartment=tenancy, subscription=subscription, service="limits",
                limit="", region=config["region"], api_region=config["region"], scope=config["region"],
                scope_type="REGION", availability_domain=None, kind="service_limit", used=None, maximum=None,
                service_maximum=None, maximum_source=None, eligible=False, status="unavailable",
                complete_policy_inventory=options.get("complete_policy_inventory") is True,
                source="Limits.ListLimitValues", note="")
    credentials = {"signer": signer} if signer else {}
    if regions == ["all"]:
        try:
            identity = oci.identity.IdentityClient(config, **credentials)
            subscribed = pages(identity.list_region_subscriptions, tenancy)
            regions = list(dict.fromkeys(s.region_name for s in subscribed if s.status == "READY"))
        except CancelledError:
            raise
        except Exception as exc:
            return [_coverage(base, "subscribed-regions", "IAM.ListRegionSubscriptions", _reason(exc), "error")]
        if not regions:
            return [_coverage(base, "subscribed-regions", "IAM.ListRegionSubscriptions", "No READY region was returned.")]

    rows = []

    all_regions = scan_context.regions if scan_context else regions

    def discover_children():
        try:
            identity = oci.identity.IdentityClient(dict(config, region=all_regions[0]), **credentials)
            children = pages(identity.list_compartments, tenancy, compartment_id_in_subtree=True,
                                  access_level="ACCESSIBLE", lifecycle_state="ACTIVE")
            ids = list(dict.fromkeys(child.id for child in children if child.id and child.id != tenancy))
            return ids, None
        except CancelledError:
            raise
        except Exception as exc:
            return [], _reason(exc)

    @lru_cache(maxsize=1)
    def accessible_children():
        if scan_context:
            return scan_context.compartments(discover_children)
        return discover_children()

    @lru_cache(maxsize=1)
    def visible_children():
        ids, error = accessible_children()
        if ids:
            return ids
        note = ("Child compartment discovery returned " + error + ". Select an authorized compartment explicitly." if error else
                "No visible active child compartments were returned. A compartment can be selected explicitly.")
        status = "error" if error else "unavailable"
        rows.append(_coverage(dict(base, region="GLOBAL", api_region=all_regions[0], scope_type="GLOBAL", scope=tenancy),
                              "accessible-compartments", "IAM.ListCompartments", note, status))
        return []

    def inventory_compartments():
        ids, error = accessible_children()
        return [tenancy, *ids], error is None

    state = read_state if read_state is not None else LimitReadState()
    completed, confirmed_global = state.completed, state.confirmed_global

    def fallback_for(key):
        if read_state is not None:
            state.fallback_triggers.add(key)
        return visible_children()

    fallback = None if options.get("compartments") else fallback_for
    for region in regions:
        if scan_context:
            scan_context.check()
        if progress:
            location = f"Region {all_regions.index(region) + 1}/{len(all_regions)} ({_progress_name(region)})"
            progress(f"{location} — discovering OCI services")
        region_config = dict(config, region=region)
        regional = dict(base, region=region, api_region=region, scope=region)
        # Legacy direct collector callers retain the SDK's sequential default.
        reader = (NativeReader(lambda cfg=region_config: oci.limits.LimitsClient(cfg, **credentials), workers,
                               progress=progress) if "workers" in options else None)
        try:
            client = oci.limits.LimitsClient(region_config, **credentials)
        except CancelledError:
            raise
        except Exception as exc:
            rows.append(_coverage(regional, "client", "Limits", _reason(exc), "error"))
            if not supplemental:
                continue
            client = None
        try:
            catalog = {s.name for s in pages(client.list_services, tenancy, **filters)} if client is not None else None
        except CancelledError:
            raise
        except Exception as exc:
            rows.append(_coverage(regional, "list-services", "Limits.ListServices", _reason(exc), "error"))
            # A caller can have permission to list values even when discovery is denied.
            catalog = None
        if catalog is None:
            services = [name for name in (selected or WATCH) if name != "ocir"]
        else:
            services = [name for name in selected if name in catalog] if selected else sorted(catalog)
            for missing in sorted(set(selected) - catalog - {"ocir"}):
                rows.append(_coverage(dict(regional, service=missing), "catalog", "Limits.ListServices",
                                      "The selected service was absent from the regional catalog."))
        if catalog == set() and not selected:
            rows.append(_coverage(regional, "catalog", "Limits.ListServices", "No services were discovered."))
            if not supplemental:
                continue
        if not selected and catalog is not None:
            expected = set(WATCH) - catalog
            if "email" in catalog:
                expected.discard("email-delivery")
            for missing in sorted(expected):
                rows.append(_coverage(dict(regional, service=missing), "catalog", "Limits.ListServices",
                                      "This watch family was absent from the regional catalog."))
        if supplemental:
            possible = [service for service in selected if service in supplemental] if selected else sorted(supplemental)
            services = list(dict.fromkeys([*services, *possible]))
        manager = inventory.InventoryExecutor(workers, progress=progress) if inventory else nullcontext()
        cancellation = scan_context.watch(reader, manager if inventory else None) if scan_context else nullcontext()
        with manager as executor, cancellation:
            for service_index, service in enumerate(services, 1):
                if scan_context:
                    scan_context.check()
                stage = ""
                if progress:
                    stage = f"{location} — service {service_index}/{len(services)} ({_progress_name(service)})"
                    progress(stage)
                    if reader is not None:
                        reader.stage = stage
                if executor is not None:
                    executor.stage = stage
                base_service = dict(regional, service=service)
                native = []
                advertised = set()
                if reader is not None and reader.halted:
                    native.append(_coverage(base_service, "rate-limit", "OCI Limits",
                                            "Remaining regional Limits calls were suspended after HTTP 429.", "error"))
                elif client is not None and (catalog is None or service in catalog):
                    native = list(_service_observations(client, region_config, signer, base_service,
                                  compartments, filters, completed, fallback, progress, stage,
                                  allow_tree_inventory=not (inventory and options.get("compartments")),
                                  advertised=advertised, reader=reader, scan_context=scan_context))
                confirmed_global.update((r["service"], r["limit"], r["compartment"]) for r in native
                                        if r["kind"] == "service_limit" and r["region"] == "GLOBAL"
                                        and r["source"] == "Limits.GetResourceAvailability" and r["status"] == "measured")
                if inventory and service in supplemental:
                    native = inventory.supplement(native, base_service, region_config, signer, compartments, options,
                                                  inventory_compartments, advertised, progress, stage, executor, confirmed_global)
                rows.extend(native)
        if reader is not None and reader.halted:
            rows.append(_coverage(regional, "availability-rate-limit", "Limits.GetResourceAvailability",
                                  "The server's cooldown exceeded the scan wait budget or all retry attempts were throttled. "
                                  "Remaining native Limits calls in this region were skipped.", "error"))

    return merge_observations(rows, confirmed_global)


def is_global_substitute(row):
    return row.get("native_scope_type") == "GLOBAL" or row.get("supplemental_only") or row["kind"] == "functional_limit"


def merge_observations(rows, confirmed_global):
    # A later region can return authoritative GLOBAL usage after an earlier region
    # fell back to visible inventory, which may have a different kind or geographic scope.
    best = {}
    for row in rows:
        if is_global_substitute(row) and (row["service"], row["limit"], row["compartment"]) in confirmed_global:
            continue
        # A comparable inventory fallback shares the same persisted identity as its native limit.
        kind = "service_limit" if row.get("tracks_service_limit") else row["kind"]
        key = (row["region"], row["scope"], row["service"], row["limit"], row["compartment"],
               row.get("availability_domain") or "", row.get("subscription") or "", kind)
        previous = best.get(key)
        if previous is None or _quality(row) > _quality(previous):
            best[key] = row
    return list(best.values())
