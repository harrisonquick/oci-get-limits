"""Read scoped OCI Limits observations for the pilot dashboard."""

from collections import deque
from fnmatch import fnmatchcase
from functools import lru_cache
import re

import oci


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


def _inventory(config, signer, row):
    """Only use a tenancy-wide inventory when every contributing list succeeds."""
    if ((row["service"], row["limit"]) not in TENANCY_INVENTORIES
            or row.get("scope_type") != "GLOBAL" or row["compartment"] != row["tenancy"]
            or row.get("subscription")):
        raise ValueError("This scope has no tenancy-wide inventory fallback.")
    identity = oci.identity.IdentityClient(config, signer=signer) if signer else oci.identity.IdentityClient(config)
    tenancy = row["tenancy"]
    if row["service"] == "regions":
        subscriptions = _all_pages(identity.list_region_subscriptions, tenancy)
        if not subscriptions or any(s.status != "READY" for s in subscriptions):
            return None, "IAM.ListRegionSubscriptions", "Current region subscriptions are empty or still changing."
        return len({s.region_name for s in subscriptions}), "IAM.ListRegionSubscriptions", ""

    compartments = _all_pages(identity.list_compartments, tenancy, compartment_id_in_subtree=True,
                              access_level="ANY", lifecycle_state="ACTIVE")
    policy_ids = set()
    for compartment in [tenancy] + [c.id for c in compartments]:
        policies = _all_pages(identity.list_policies, compartment, lifecycle_state="ACTIVE")
        policy_ids.update(p.id for p in policies)
    return len(policy_ids), "IAM.ListCompartments + IAM.ListPolicies", ""


def _observe(client, config, signer, row, definition):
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
            available = client.get_resource_availability(
                row["service"], row["limit"], row["compartment"], **args
            ).data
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
    unverified_policy_inventory = False
    if used is None and has_inventory and row["scope_type"] == "GLOBAL" and root and not row["subscription"]:
        if row["service"] == "identity":
            # The operator who submits a request may have different visibility.
            row["eligible"] = False
            unverified_policy_inventory = not row["complete_policy_inventory"]
        try:
            used, source, note = _inventory(config, signer, row)
            if unverified_policy_inventory:
                note = "Policy inventory can be filtered by IAM. Full tenancy policy visibility is unconfirmed."
                if used == 0:
                    used = None
            if used is None or unverified_policy_inventory:
                status = "partial"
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


def _service_observations(client, config, signer, base, compartments, filters, completed, visible_children):
    coverage = []
    arguments = dict(compartment_id=base["tenancy"], service_name=base["service"], **filters)
    try:
        definitions = {d.name: d for d in _all_pages(client.list_limit_definitions, **arguments)}
    except Exception as exc:
        definitions = {}
        coverage.append(_coverage(base, "list-limit-definitions", "Limits.ListLimitDefinitions", _reason(exc), "error"))
    try:
        values = list(_all_pages(client.list_limit_values, **arguments))
    except Exception as exc:
        values = []
        coverage.append(_coverage(base, "list-limit-values", "Limits.ListLimitValues", _reason(exc), "error"))
    yield from coverage
    with_values = {v.name for v in values}
    names = with_values.union(definitions)
    if not names and not coverage:
        yield _coverage(base, "catalog", "Limits.ListLimitDefinitions / ListLimitValues",
                        "OCI returned no definitions or values for this service.")
    family = "email-delivery" if base["service"] == "email" else base["service"]
    for pattern in WATCH.get(family, ()):
        if not coverage and not any(fnmatchcase(name, pattern) for name in names):
            yield _coverage(base, pattern, "Limits catalog", "The regional catalog did not advertise this watch pattern.")

    # Definition-only rows stay visible even when OCI omits their limit values.
    for item in values + [definitions[name] for name in sorted(definitions.keys() - with_values)]:
        definition = definitions.get(item.name)
        scope_type = getattr(item, "scope_type", None) or getattr(definition, "scope_type", None)
        domain = getattr(item, "availability_domain", None)
        region = "GLOBAL" if scope_type == "GLOBAL" else base["api_region"]
        scope = base["tenancy"] if scope_type == "GLOBAL" else domain or region
        maximum = getattr(item, "value", None)
        if maximum is not None and maximum < 0:
            maximum = None
        targets = deque(compartments)
        while targets:
            compartment = targets.popleft()
            key = (base["service"], item.name, region, scope, compartment)
            if key in completed:
                continue
            row = dict(base, limit=item.name, region=region, scope=scope, scope_type=scope_type,
                       availability_domain=domain, compartment=compartment, maximum=maximum, service_maximum=maximum,
                       maximum_source="Limits.ListLimitValues" if maximum is not None else None,
                       eligible=getattr(definition, "is_eligible_for_limit_increase", None) is True
                       and not getattr(definition, "is_deprecated", False))
            observations = _observe(client, config, signer, row, definition)
            if all(r["status"] == "measured" for r in observations) and definition is not None:
                completed.add(key)
            elif (visible_children and compartment == row["tenancy"] and row.get("usage_access_denied")
                  and getattr(definition, "is_resource_availability_supported", None) is True):
                targets.extend(visible_children())
            yield from observations


def _progress_name(value):
    # A valid public service/region key contains no OCID, URL, or terminal escapes.
    return value if re.fullmatch(r"[a-z0-9][a-z0-9-]{0,79}", value) else "(name withheld)"


def collect_limits(config, signer, regions, options, progress=None):
    """Collect the regional catalog and compare usages and ceilings at matching scopes.

    Pass region names or 'all'. Options are services, compartments, subscription_id,
    and complete_policy_inventory (requires full tenancy IAM policy visibility).
    An empty compartments selection queries the tenancy; an explicit selection queries
    only the listed compartments. The returned records are JSON-serializable.
    """
    tenancy = config["tenancy"]
    compartments = _names(options.get("compartments")) or [tenancy]
    selected = _names(options.get("services"))
    if selected == ["ocir"]:
        return []  # The registry adapter handles this selection independently.
    selected = [service for service in selected if service != "ocir"]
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
            subscribed = _all_pages(identity.list_region_subscriptions, tenancy)
            regions = list(dict.fromkeys(s.region_name for s in subscribed if s.status == "READY"))
        except Exception as exc:
            return [_coverage(base, "subscribed-regions", "IAM.ListRegionSubscriptions", _reason(exc), "error")]
        if not regions:
            return [_coverage(base, "subscribed-regions", "IAM.ListRegionSubscriptions", "No READY region was returned.")]

    rows = []

    @lru_cache(maxsize=1)
    def visible_children():
        # A Limits permission can be granted in a child compartment without a root grant.
        # Discover the active, visible subtree only when a supported root lookup is denied.
        try:
            identity = oci.identity.IdentityClient(dict(config, region=regions[0]), **credentials)
            children = _all_pages(identity.list_compartments, tenancy, compartment_id_in_subtree=True,
                                  access_level="ACCESSIBLE", lifecycle_state="ACTIVE")
            ids = list(dict.fromkeys(child.id for child in children if child.id and child.id != tenancy))
            if ids:
                return ids
            note = "No visible active child compartments were returned. A compartment can be selected explicitly."
            status = "unavailable"
        except Exception as exc:
            note = "Child compartment discovery returned " + _reason(exc) + ". Select an authorized compartment explicitly."
            status = "error"
        rows.append(_coverage(dict(base, region="GLOBAL", api_region=regions[0], scope_type="GLOBAL", scope=tenancy),
                              "accessible-compartments", "IAM.ListCompartments", note, status))
        return []

    fallback = None if options.get("compartments") else visible_children
    completed = set()
    for region_index, region in enumerate(regions, 1):
        if progress:
            location = f"Region {region_index}/{len(regions)} ({_progress_name(region)})"
            progress(f"{location} — discovering OCI services")
        region_config = dict(config, region=region)
        regional = dict(base, region=region, api_region=region, scope=region)
        try:
            client = oci.limits.LimitsClient(region_config, **credentials)
        except Exception as exc:
            rows.append(_coverage(regional, "client", "Limits", _reason(exc), "error"))
            continue
        try:
            catalog = {s.name for s in _all_pages(client.list_services, tenancy, **filters)}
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
            continue
        if not selected and catalog is not None:
            expected = set(WATCH) - catalog
            if "email" in catalog:
                expected.discard("email-delivery")
            for missing in sorted(expected):
                rows.append(_coverage(dict(regional, service=missing), "catalog", "Limits.ListServices",
                                      "This watch family was absent from the regional catalog."))
        for service_index, service in enumerate(services, 1):
            if progress:
                progress(f"{location} — service {service_index}/{len(services)} ({_progress_name(service)})")
            rows.extend(_service_observations(client, region_config, signer, dict(regional, service=service),
                                              compartments, filters, completed, fallback))

    # When a GLOBAL read fails in one region, another region may return better data.
    best = {}
    rank = {"error": 0, "unavailable": 1, "partial": 2, "measured": 3}
    for row in rows:
        key = tuple(row[k] for k in ("region", "scope", "service", "limit", "compartment", "kind"))
        if key not in best or rank[row["status"]] > rank[best[key]["status"]]:
            best[key] = row
    return list(best.values())
