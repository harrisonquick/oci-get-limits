"""Adapt service inventory and documented limits to scoped dashboard observations."""

import math

from inventory_parallel import InventoryExecutor
from limits_inventory import MANUAL_SERVICES, collect_manual, collector

# These legacy totals measure a different quantity from the named limit.
DESCRIPTIVE = {
    ("dns", "records-count"): "Total records across visible zones. A per-zone ceiling cannot be applied to this sum.",
    ("container-engine", "node-count"): "Configured pool capacity. The number of running nodes can differ.",
}
RATES = {("queue", "ingress-data-rate"), ("queue", "egress-data-rate")}
EXISTING_INVENTORIES = {("regions", "subscribed-region-count"), ("identity", "policies-count")}


def number(value):
    return value if type(value) in (int, float) and math.isfinite(value) and value >= 0 else None


def scope_label(scope):
    return scope.replace("_", " ").capitalize()


def functional_row(base, item):
    service, name = base["service"], item.name
    pair = (service, name)
    scope = collector.SEMANTIC_SCOPE_OVERRIDES.get(pair, item.scope_type)
    display = getattr(item, "functional_max", None)
    if display is None:  # Configured IAM fallbacks are not tenancy allocations.
        display = str(item.value)
    amount, _, unit = display.partition(" ")
    maximum = None if display == "Unlimited" else number(float(amount.replace(",", "")))
    raw_unit = collector.DOCUMENTED_USAGE_UNITS.get(pair)
    divisor = 1
    if raw_unit and maximum is not None:
        raw_maximum, _, divisor = collector.functional_usage_scale(display, raw_unit)
        maximum = raw_maximum / divisor if raw_maximum is not None else None
    default = collector.FUNCTIONAL_LIMIT_DEFAULTS.get(collector.functional_limit_setting(service, name))
    source = "Documented functional limit" if default == display else "Configured functional limit"
    region = "GLOBAL" if service == "identity" else base["api_region"]
    row = dict(base, limit=name, scope=scope, scope_type=scope, scope_label=scope_label(scope),
               region=region, kind="functional_limit", eligible=False, maximum=maximum,
               maximum_display=display, service_maximum=None, maximum_source=source,
               unit=unit or (raw_unit if raw_unit != "count" else None),
               source=source, reference=True, note="No comparable service usage measurement is available.")
    return row, divisor


def apply_usage(row, raw, *, complete, errors, divisor=1, measurement_scope=None):
    """A clean visible subset may prove a breach; an incomplete read never proves recovery."""
    pair = (row["service"], row["limit"])
    used = number(raw)
    if errors and used == 0:
        used = None
    if used is not None:
        used /= divisor
    source = f"{row['service']} service inventory"
    notes = []
    if pair in RATES:
        complete = False
        source = "OCI Queue Monitoring"
        notes.append("Highest observed one-minute average over the last 15 completed minutes. Some queues may have no metric stream.")
    if row["service"] == "identity":
        if row["limit"] in ("users-count", "groups-count", "dynamic-groups-count"):
            complete = False
            notes.append("The IAM identity list covers the default identity domain only.")
        elif row["limit"].endswith("-domains-count"):
            complete = False
            notes.append("The IAM domain list covers the tenancy root compartment.")
    if errors:
        notes.append("One or more requested inventory reads failed. Results are incomplete.")
    elif not complete:
        notes.append("Only resources visible in the scanned scope contribute to this observation.")
    if pair in DESCRIPTIVE:
        row.update(maximum=None, maximum_source=None)
        notes.append(DESCRIPTIVE[pair])
    if used is None:
        notes.append("No usable service measurement was returned.")
    measurement_scope = measurement_scope or row["scope_type"]
    if measurement_scope.startswith("PER_") and measurement_scope != "PER_TENANCY" and used is not None:
        notes.append("Highest observed usage for an individual resource or its setting.")
    if row.get("maximum_display") == "Unlimited":
        notes.append("This functional limit has no finite ceiling.")
    cap = row.get("maximum")
    if used is not None and cap is not None and complete and not errors:
        status = "measured"
    elif used is not None or errors:
        status = "partial"
    else:
        status = "unavailable"
    row.update(used=used, status=status, source=source, eligible=False,
               lower_bound=used is not None and used > 0 and cap is not None and not errors and not complete,
               note=" ".join(notes))
    if row["kind"] == "functional_limit":
        row["reference"] = cap is None or used is None
    return row


def inventory_demand(service, native, advertised, functional_names, confirmed_globals=()):
    """Select only measurements the dashboard can use for this region and compartment."""
    supported = collector.manual_metric_names(service)
    # Unadvertised measurements can still produce inventory-only rows. IAM's two
    # compatibility names only appear when used by a native row or configured cap.
    aliases = {collector.POLICY_STATEMENTS_HIERARCHY_FALLBACK, collector.POLICY_STATEMENTS_CHAIN_LIMIT}
    extra = (supported - advertised - aliases) | functional_names
    missing = set()
    missing_ad = set()
    measured_or_other_scope = set()
    for row in native:
        name, scope = row["limit"], row["scope_type"]
        if scope == "AD" and row.get("used") is None:
            missing_ad.add(name)
        else:
            measured_or_other_scope.add(name)
        if (row.get("used") is None and scope in ("REGION", "GLOBAL")
                and row["kind"] in ("inventory", "service_limit") and (service, name) not in EXISTING_INVENTORIES
                and (scope != "GLOBAL" or name not in confirmed_globals)):
            missing.add(name)
    # A regional total can provide context only if none of this name's ADs has
    # native usage. The region-wide collector cannot fill any individual AD row.
    regional_only = missing_ad - measured_or_other_scope if service not in ("identity", "regions") else set()
    needed = supported & (missing | ((extra | regional_only) - set(confirmed_globals)))
    return needed, regional_only


def supplement(native, base, config, signer, compartments, options, discover_compartments, advertised,
               progress=None, stage="", executor=None, confirmed_global=()):
    """Keep native observations authoritative and query the shared collectors at most once per scope."""
    service, tenancy = base["service"], base["tenancy"]
    if service not in MANUAL_SERVICES and service not in collector.FUNCTIONAL_LIMITS_BY_SERVICE:
        return native
    if base["subscription"]:
        return native + [dict(base, kind="coverage", limit="inventory-subscription", source="Service inventory",
                              note="Service inventory and functional limits cannot be filtered to a subscription.")]

    settings = {**collector.DEFAULT_SCRIPT_SETTINGS, **collector.FUNCTIONAL_LIMIT_DEFAULTS, **options["inventory_settings"]}
    extras = collector.synthetic_limit_values(service, settings, existing_limit_names=advertised)
    functional_names = {item.name for item in extras}
    functional_scopes = {name: scope for name, scope, _ in collector.FUNCTIONAL_LIMITS_BY_SERVICE.get(service, ())}
    explicit = bool(options.get("compartments"))
    scoped_native = {compartment: [] for compartment in compartments}
    for index, row in enumerate(native):
        if row["kind"] == "coverage":
            continue
        semantic = collector.SEMANTIC_SCOPE_OVERRIDES.get((service, row["limit"]))
        if semantic:
            row["scope_label"] = scope_label(semantic)
        if row["compartment"] in scoped_native:
            scoped_native[row["compartment"]].append((index, row))

    plan, regional_rollups = {}, {}
    for compartment, records in scoped_native.items():
        global_names = {name for svc, name, comp in confirmed_global if svc == service and comp == compartment}
        needed, regional_rollups[compartment] = inventory_demand(
            service, (row for _, row in records), advertised, functional_names, global_names)
        # IAM reads tenancy-wide endpoints. Explicit compartment filters must never widen the scan.
        allowed = service not in ("identity", "regions") or (compartment == tenancy and not explicit)
        if needed and allowed and (service != "regions" or not advertised):
            plan[compartment] = needed

    def read(item):
        compartment, needed = item
        targets, discovered = ([compartment], False) if explicit else discover_compartments()
        identity = None
        try:
            if executor is None and service in ("identity", "regions"):
                identity = collector.create_client(collector.oci.identity.IdentityClient, config, signer)
            usage, errors = collect_manual(config, identity, tenancy, targets, service, signer,
                                          needed=needed, executor=executor)
        except Exception as exc:
            usage, errors = {}, (type(exc).__name__,)
        return compartment, (usage, errors, discovered and options.get("complete_inventory") is True)

    measurements = {}
    if plan:
        total = sum(len(needed) for needed in plan.values())
        scopes = f" across {len(plan)} scopes" if len(plan) > 1 else ""
        inventory_stage = f"{stage} — reading service inventory ({total} measurements{scopes})"
        if progress:
            progress(inventory_stage)
        if executor is not None:
            executor.stage = inventory_stage
            measurements = dict(executor.map(read, plan.items(), label="inventory_scopes"))
        else:
            measurements = dict(map(read, plan.items()))
    elif progress and service in MANUAL_SERVICES:
        progress(f"{stage} — no supplemental inventory reads needed for the selected scope")

    output = list(native)
    for compartment, scoped_rows in scoped_native.items():
        scoped = dict(base, compartment=compartment)
        functional = [functional_row(scoped, item) for item in extras]
        regional_only = regional_rollups[compartment]
        usage, errors, complete = measurements.get(compartment, ({}, (), False))
        if errors:
            output.append(dict(scoped, kind="coverage", limit="service-inventory-read", status="error",
                               source=f"{service} service inventory", note="Inventory reads failed: " + ", ".join(errors) + "."))
        for index, row in scoped_rows:
            name = row["limit"]
            pair = (service, name)
            if name not in usage:
                continue
            if (row.get("used") is not None or row["kind"] not in ("inventory", "service_limit")
                    or row["scope_type"] not in ("REGION", "GLOBAL") or pair in EXISTING_INVENTORIES):
                continue
            scope = collector.SEMANTIC_SCOPE_OVERRIDES.get(pair, row["scope_type"])
            # A regional walk of resources can only establish a lower bound against a global limit.
            full = complete and (row["scope_type"] != "GLOBAL" or service == "identity")
            cap = row.get("maximum")
            if scope.startswith("PER_"):
                cap = row.get("service_maximum")
            inferred = dict(row, kind="inventory", eligible=False, maximum=cap, scope_type=scope,
                            scope_label=scope_label(scope), native_scope_type=row["scope_type"],
                            maximum_source="Limits.ListLimitValues" if cap is not None else None)
            if row["scope_type"] == "GLOBAL" and service not in ("identity", "regions"):
                inferred.update(region=base["api_region"], scope=base["api_region"],
                                scope_label="Regional contribution to global limit")
            if scope.startswith("PER_"):
                inferred["scope"] = scope
            if (row["kind"] == "service_limit" and cap is not None and pair not in DESCRIPTIVE and
                    inferred["scope"] == row["scope"] and inferred["region"] == row["region"] and scope == row["scope_type"]):
                inferred["tracks_service_limit"] = True
            output[index] = apply_usage(inferred, usage[name], complete=full, errors=errors)

        for row, divisor in functional:
            name = row["limit"]
            if name in usage or errors:
                # The upstream PER_TENANCY catalog includes rates/counts whose service inventory is regional.
                full = complete and (row["scope"] != "PER_TENANCY" or service == "identity")
                row = apply_usage(row, usage.get(name), complete=full, errors=errors, divisor=divisor)
            output.append(row)
        # A discovered inventory count can remain useful when OCI provides no matching ceiling.
        # Skip the private IAM compatibility alias and names already handled by native or functional rows.
        global_inventory = service in ("identity", "regions")
        known = (advertised - regional_only) | {r["limit"] for r, _ in functional} | {
            collector.POLICY_STATEMENTS_HIERARCHY_FALLBACK, collector.POLICY_STATEMENTS_CHAIN_LIMIT}
        for name in sorted(usage.keys() - known):
            if number(usage[name]) is None:
                continue
            scope = collector.SEMANTIC_SCOPE_OVERRIDES.get((service, name), "GLOBAL" if global_inventory else "REGION")
            location = tenancy if global_inventory else base["region"]
            row = dict(scoped, limit=name, kind="inventory", scope=scope if scope.startswith("PER_") else location,
                       region="GLOBAL" if global_inventory else base["region"], supplemental_only=True,
                       scope_type=scope, scope_label=scope_label(scope), eligible=False)
            if name in regional_only:
                raw_unit = collector.DOCUMENTED_USAGE_UNITS.get((service, name))
                row.update(scope=location, scope_type="REGION", scope_label="Regional inventory", unit=raw_unit)
            row = apply_usage(row, usage[name], complete=False, errors=errors,
                              measurement_scope=functional_scopes.get(name, scope) if name in regional_only else scope)
            if name in regional_only:
                if row["used"] is None:
                    continue
                row["note"] += " The service inventory has no availability-domain breakdown. Each AD ceiling is shown separately."
            output.append(row)
    return output
