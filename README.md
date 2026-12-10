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

The scanner visits one region at a time with up to **four concurrent availability reads**. Use `scan --workers 2` to reduce load or `scan --workers 1` for serial reads. You can also set `"workers": 2` in your JSON. An HTTP 429 pauses availability reads, triggers exponential backoff with jitter, and reduces concurrency to one for that region. The scanner respects `Retry-After`. Three attempts per read are allowed. Persistent throttling or a requested wait over 60 seconds suspends the region’s remaining native Limits calls and leaves coverage gaps. [OCI request throttling](https://docs.oracle.com/en-us/iaas/Content/API/Concepts/usingapi.htm#RequestThrottling)

## Configure alerts

Warnings start at **80%** and critical alerts at **90%**. Copy [pilot.example.json](pilot.example.json) to `pilot.local.json` to override thresholds by service, limit or region. For example, `"warn_remaining": 16` alerts when 16 or fewer E5 cores remain.

```sh
.venv/bin/python pilot.py --config pilot.local.json scan
```

Each scan records threshold transitions in **Alert history**. For recurring delivery, schedule the scan with cron. Set `notifications.topic_id` and `notifications.region` for an OCI Notifications topic with a confirmed subscription and give the scanning identity permission to publish.

Visible inventory can prove that a threshold has been crossed. For example, a visible stream with six days of retention uses at least 85.7% of a seven-day ceiling. Below-threshold partial readings and unknown usage appear under **Coverage gaps**. Enable `complete_inventory` only with verified full regional inventory visibility. OCIR has a separate `ocir.complete_regional_inventory` setting and needs verified allowances for percentage alerts.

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
