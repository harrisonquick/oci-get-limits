"""Read OCI Container Registry inventory using the caller's existing identity."""

import math
from collections import deque
from concurrent.futures import CancelledError


def _artifacts_client(config, signer, region):
    import oci

    auth = {"signer": signer} if signer is not None else {}
    return oci.artifacts.ArtifactsClient({**config, "region": region}, **auth)


def _count(value):
    return value if type(value) is int and value >= 0 else None


def _visible_children(config, signer, region, check_cancelled):
    import oci

    auth = {"signer": signer} if signer is not None else {}
    tenancy = config["tenancy"]
    identity = oci.identity.IdentityClient({**config, "region": region}, **auth)

    def checked_page(*args, **kwargs):
        check_cancelled()
        return identity.list_compartments(*args, **kwargs)

    children = oci.pagination.list_call_get_all_results(
        checked_page if check_cancelled else identity.list_compartments, tenancy, access_level="ACCESSIBLE",
        compartment_id_in_subtree=True, lifecycle_state="ACTIVE").data
    return list(dict.fromkeys(child.id for child in children if child.id and child.id != tenancy))


def _inventory(client, compartment, tenancy, check_cancelled):
    """Read every page and retain the collection totals separately from its items."""
    repositories = {}
    counts, sizes, seen_pages = set(), set(), set()
    args = {"compartment_id": compartment, "compartment_id_in_subtree": compartment == tenancy}
    issue = None
    denied = False
    try:
        while True:
            if check_cancelled:
                check_cancelled()
            response = client.list_container_repositories(**args)
            collection = response.data
            counts.add(_count(collection.repository_count))
            sizes.add(_count(collection.layers_size_in_bytes))
            for repo in collection.items:
                if not repo.id:
                    issue = "The inventory contains a repository without an identifier."
                    continue
                repositories[repo.id] = repo
            page = response.next_page
            if not page:
                break
            if page in seen_pages:
                issue = "OCI repeated a pagination token. The inventory is incomplete."
                break
            seen_pages.add(page)
            args["page"] = page
    except CancelledError:
        raise
    except Exception as error:
        # SDK error messages can include request URLs and resource details.
        status = getattr(error, "status", None)
        denied = status in (401, 403, 404)
        label = f"HTTP {status}" if isinstance(status, int) else type(error).__name__
        issue = f"Repository listing failed ({label})."

    if counts != {len(repositories)} and issue is None:
        issue = "The collection count and distinct listed repositories could not be reconciled."
    # A collection-level total can be repeated on every page. Adding page or
    # repository sizes could count the same layers multiple times.
    size = next(iter(sizes)) if len(sizes) == 1 and issue is None else None
    return repositories, size, issue, denied


def _limit(settings, key):
    value = settings.get(key)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        raise ValueError(f"OCIR {key} must be a positive finite number.")
    if key != "storage_gb_limit" and int(value) != value:
        raise ValueError(f"OCIR {key} must be a whole number.")
    return value


def _row(base, limit, used, maximum, status, note):
    if maximum is None:
        if status == "measured":
            status = "unavailable"
        note = f"{note} No verified allowance is configured.".strip()
    return dict(base, limit=limit, used=used, maximum=maximum, status=status, note=note)


def collect_ocir(config, signer, regions, options, *, check_cancelled=None):
    """Return scoped observations. Options may be a dictionary or argparse namespace."""
    options = options if isinstance(options, dict) else vars(options)
    ocir = options.get("ocir") or {}
    tenancy = config["tenancy"]
    if options.get("subscription_id"):
        return [dict(service="ocir", limit="subscription-coverage", tenancy=tenancy, region=region,
                     scope=region, compartment=tenancy, subscription=options["subscription_id"],
                     kind="coverage", eligible=False, used=None, maximum=None, status="unavailable",
                     source="OCI Artifacts ListContainerRepositories",
                     note="Container Registry inventory cannot be filtered to the selected subscription.")
                for region in dict.fromkeys(regions)]
    compartments = list(dict.fromkeys(options.get("compartments") or [tenancy]))
    children, discovery_issue = None, None
    rows = []
    for region in dict.fromkeys(regions):
        if check_cancelled:
            check_cancelled()
        settings = {**ocir, **ocir.get("region_overrides", {}).get(region, {})}
        repo_limit = _limit(settings, "repository_limit")
        storage_limit = _limit(settings, "storage_gb_limit")
        image_limit = _limit(settings, "images_per_repository_limit")
        complete = settings.get("complete_regional_inventory", False)
        if type(complete) is not bool:
            raise ValueError("OCIR complete_regional_inventory must be a boolean.")
        client, init_error = None, None
        try:
            client = _artifacts_client(config, signer, region)
        except CancelledError:
            raise
        except Exception as error:
            init_error = f"Could not initialize the OCIR client ({type(error).__name__})."
        reported = set()
        pending = deque(compartments)
        while pending:
            compartment = pending.popleft()
            root = compartment == tenancy
            base = dict(service="ocir", region=region, scope="REGION" if root else compartment,
                        tenancy=tenancy, compartment=compartment, source="OCI Artifacts ListContainerRepositories",
                        eligible=False, kind="inventory")
            repos, size, issue, denied = (({}, None, init_error, False) if init_error
                                          else _inventory(client, compartment, tenancy, check_cancelled))
            note = issue or ""
            if issue:
                status = "partial" if repos else ("unavailable" if denied else "error")
            elif not (root and complete):
                status = "partial"
                note = "Visible inventory only. Full regional coverage has not been verified."
            else:
                status = "measured"
            if root and denied and not options.get("compartments"):
                if children is None:
                    try:
                        children = _visible_children(config, signer, region, check_cancelled)
                        if not children:
                            discovery_issue = "IAM returned no visible active child compartments."
                    except CancelledError:
                        raise
                    except Exception as exc:
                        children = []
                        discovery_issue = f"IAM could not enumerate accessible compartments ({type(exc).__name__})."
                pending.extend(children)
                if discovery_issue:
                    rows.append(dict(base, kind="coverage", limit="compartment-discovery", used=None,
                                     maximum=None, status="unavailable", source="IAM ListCompartments",
                                     note=discovery_issue))
                else:
                    note += " Visible child compartments are scanned separately."
            rows.append(_row(base, "repository-count", len(repos) if repos or not issue else None,
                             repo_limit, status, note))
            storage_status = "unavailable" if size is None and not issue else status
            storage_note = (note + " Collection layer storage in decimal GB.").strip()
            if size is None and not issue:
                storage_note += " OCI returned no consistent collection storage total."
            rows.append(_row(base, "storage-gb", size / 1_000_000_000 if size is not None else None,
                             storage_limit, storage_status, storage_note))
            for repo_id, repo in repos.items():
                if repo_id in reported:
                    continue
                reported.add(repo_id)
                repo_base = dict(base, scope=repo_id, scope_label=repo.display_name,
                                 compartment=repo.compartment_id)
                images = _count(repo.image_count)
                rows.append(_row(repo_base, "images-per-repository", images, image_limit,
                                 "measured" if images is not None else "unavailable",
                                 "Image count reported by the repository."))
    return rows
