# OCI Limit Monitor

Monitor service limits in a private dashboard, alert on thresholds, and prepare increase requests for human approval. The monitor combines the OCI Limits API with Michael Prestin’s service inventory collectors.

## Run the dashboard

On macOS or Linux with Python 3.10+, run the offline demo and open the printed dashboard path. The `pilot.py` filename is historical. Only the `demo` command generates synthetic observations.

```sh
python3 pilot.py demo
```

For a live scan of VCN and Container Registry in your profile’s region, install the SDK and use your `DEFAULT` API-key profile from `~/.oci/config`.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python pilot.py --profile DEFAULT scan --quick
```

Omit `--quick` to scan all ready subscribed regions. The terminal shows progress, then prints the dashboard path. Quick scans have separate state by default. Use `--state-dir DIR` per identity and scope. Keep the dashboard and SQLite database private. Instance principals can use `--instance-principal`.

The scanner uses the Limits API first, including a reported usage of zero. Michael’s collectors read the resources needed for missing usage or additional measurements.

By default one region runs at a time with up to four read workers. This command scans **four regions at once with four workers each** (up to 16 concurrent reads).

```sh
.venv/bin/python pilot.py --profile DEFAULT scan --parallel-regions 4 --workers 4
```

`--parallel-regions` (1–4) groups terminal output in scan order. When one region finishes, the next replays its progress from the start, including heartbeat updates and backoff notices, then continues live. A region that already finished replays its output followed by its summary. Each region reports observed HTTP 429s during Limits availability and supplemental service inventory reads. The final summary includes time to the first observed 429 across regions. To compare with one region at a time, run the same command with `--parallel-regions 1`. Both options can also be set in JSON as `parallel_regions` and `workers`.

After a 429, workers for the affected endpoint honor `Retry-After`, back off with jitter, and slow to one worker. Three throttled attempts or a requested wait over 60 seconds suspend reads to that endpoint for the region. Missing measurements appear under **Coverage gaps**. [OCI request throttling](https://docs.oracle.com/en-us/iaas/Content/API/Concepts/usingapi.htm#RequestThrottling)

## Configure alerts

Warnings start at **80%** and critical alerts at **90%**. Copy [pilot.example.json](pilot.example.json) to `pilot.local.json` to override thresholds by service, limit or region. For example, `"warn_remaining": 16` alerts when 16 or fewer E5 cores remain.

```sh
.venv/bin/python pilot.py --config pilot.local.json scan
```

For recurring delivery, schedule the scan with cron. Set `notifications.topic_id` and `notifications.region` for a topic with a confirmed subscription and grant the scanning identity permission to publish. Each completed region sends its threshold changes, even while an earlier region is still on screen. Tenancy-wide limits and inventory results that another region could supersede are evaluated at the end. The dashboard updates after the full scan. Pending messages are retried.

The dashboard hides documented fixed ceilings from the default inventory and alerts. Select **State → Fixed limits only** to inspect them, or **All states (include fixed)** to see every row. For example, a VCN can have one internet gateway; additional NAT gateways can be requested. To silence an adjustable limit your team prefers to leave alone, add a rule such as `{"service":"vcn","limit":"nat-gateway-count","enabled":false}`. [Oracle gateway limits](https://docs.oracle.com/en-us/iaas/Content/General/service-limits/default.htm#networking_limits)

Visible inventory can prove that a threshold has been crossed. For example, a visible stream with six days of retention uses at least 85.7% of a seven-day ceiling. Below-threshold partial readings and unknown usage appear under **Coverage gaps**. Enable `complete_inventory` only with verified full regional inventory visibility. OCIR has a separate `ocir.complete_regional_inventory` setting and needs verified allowances for percentage alerts.

For Batch Computing, the inherited inventory estimates for fleets per context and concurrent tasks per fleet use job pools as a proxy. Consult the measurement source when interpreting those two limits.

## Request an increase

1. Open a measured, eligible OCI limit and copy **Prepare for human review**. Enter the new total and business reason to create a local draft. Threshold rules can also prepare drafts.
2. An authorized approver in the same commercial tenancy runs the command below with the draft’s state directory, reviews the details, and types `SUBMIT` followed by the draft ID. Use `request-status` to check the outcome.

```sh
.venv/bin/python pilot.py --state-dir DIR --profile APPROVER submit DRAFT_ID
```

## Functional limits and CSV

Queue, Streaming, Notifications and Streaming with Apache Kafka have functional ceilings in [limits-settings.conf](limits-settings.conf). To override a dashboard comparison, copy that file and set `inventory_settings_file` to its path relative to your JSON. Use the same file with the inventory CLI.

```sh
.venv/bin/python get-limits-service-usage.py --service queue --settings-file limits-settings.conf --csv limits.csv
```
