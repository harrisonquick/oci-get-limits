# OCI Limit Monitor

Track OCI service-limit usage in a local dashboard, get alerts at thresholds you choose, and prepare increase requests for human approval. It scans the Limits catalog in your subscribed, ready regions and shows coverage gaps where OCI or your permissions prevent a measurement.

## Run the dashboard

From the checkout on macOS or Linux with Python 3.10+, try the offline demo and open the `dashboard.html` path it prints.

```sh
python3 pilot.py demo
```

For a first live dashboard, use the `DEFAULT` API-key profile in `~/.oci/config`. Install the SDK once, then run a quick scan of VCN and Container Registry in the profile’s region.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python pilot.py --profile DEFAULT scan --quick
```

Each scan runs once and prints the dashboard path when it finishes. Progress appears in the terminal during collection. Omit `--quick` for the full catalog across ready subscribed regions. Quick scans use a separate state directory by default.

On an OCI instance, use `--instance-principal` in place of `--profile DEFAULT`. Keep the dashboard and its SQLite database private. Use a separate `--state-dir DIR` for each scanning identity and access scope.

## Configure alerts

The defaults warn at **80%** and turn critical at **90%**. Copy [pilot.example.json](pilot.example.json) to `pilot.local.json` to set rules per service, limit, or region. For example, `"warn_remaining": 16` on the E5 core limit warns when 16 or fewer cores remain.

```sh
.venv/bin/python pilot.py --config pilot.local.json scan
```

Each scan records alert transitions in **Alert history**. For ongoing delivery, use an OCI Notifications topic with a confirmed subscription. Set `notifications.topic_id` to its OCID and `notifications.region` to its region. Give the scanning identity permission to publish to it and schedule the scan with cron.

For Container Registry (OCIR), the dashboard shows visible repositories, image counts, and storage. Percentage alerts need verified allowances. Set `ocir.complete_regional_inventory` to `true` only after confirming the identity can see all repositories in the region.

## Request an increase

1. Open an eligible limit and copy **Prepare for human review**. Enter the **new total** and a business reason. The command saves a local draft and prints its ID. A threshold rule can also prepare a draft automatically.
2. Use the same `--state-dir` shown in the copied command. An authorized user in the same commercial tenancy can review the draft with the command below. OCI receives the request only after the approver types `SUBMIT` followed by the draft ID.

```sh
.venv/bin/python pilot.py --state-dir DIR --profile APPROVER submit DRAFT_ID
```

To check the outcome, replace `submit` with `request-status`.

## Inventory and CSV

The inventory CLI also reports Queue and Streaming usage. For Queue, Streaming, Notifications, and Streaming with Apache Kafka, you can override functional limits in [limits-settings.conf](limits-settings.conf). Overrides affect the report only. The `FUNCTIONAL` column identifies these rows.

```sh
.venv/bin/python get-limits-service-usage.py --service queue --settings-file limits-settings.conf --csv limits.csv
```

For the full CLI reference, run `.venv/bin/python get-limits-service-usage.py --help`.
