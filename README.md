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

By default one region runs at a time with up to four read workers. This command scans **up to eight regions at once with four workers each** (up to 32 concurrent reads). As soon as any region finishes, the next queued region can start.

```sh
.venv/bin/python pilot.py --profile DEFAULT scan --parallel-regions 8 --workers 4
```

`--parallel-regions` accepts 1–8. The terminal shows one region at a time in scan order. When it moves to the next region, it replays that region’s progress, including heartbeats and backoff notices, then continues live or prints the completed summary. Each region reports observed HTTP 429s during Limits availability and supplemental service inventory reads. The final summary includes time to the first observed 429 across regions. To compare with one region at a time, use `--parallel-regions 1`. Both options can also be set in JSON as `parallel_regions` and `workers`.

After a 429, workers for the affected endpoint honor `Retry-After`, back off with jitter, and slow to one worker. Three throttled attempts or a requested wait over 60 seconds suspend reads to that endpoint for the region. Missing measurements appear under **Coverage gaps**. [OCI request throttling](https://docs.oracle.com/en-us/iaas/Content/API/Concepts/usingapi.htm#RequestThrottling)

## Configure alerts

Warnings start at **80%** and critical alerts at **90%**. Copy [pilot.example.json](pilot.example.json) to `pilot.local.json` to override thresholds by service, limit or region. For example, `"warn_remaining": 16` alerts when 16 or fewer E5 cores remain. To silence a particular limit, add a rule such as `{"service":"vcn","limit":"nat-gateway-count","enabled":false}`.

Select **Increase request method → Submittable via pilot.py** to see measured limits eligible for a human-approved request through the scanner. **Manual increase available** shows documented alternatives, including additional NAT gateways per VCN. The selector applies to the inventory, summary counts and alert history. Fixed ceilings such as one internet gateway per VCN are hidden by default. Select **State → Fixed limits only** to inspect them. [Oracle NAT gateway guidance](https://docs.oracle.com/en-us/iaas/Content/Network/Tasks/NATgateway.htm) · [Oracle gateway limits](https://docs.oracle.com/en-us/iaas/Content/General/service-limits/default.htm#networking_limits)

Visible inventory can prove that a threshold has been crossed. For example, a visible stream with six days of retention uses at least 85.7% of a seven-day ceiling. Below-threshold partial readings and unknown usage appear under **Coverage gaps**. Enable `complete_inventory` only with verified full regional inventory visibility. OCIR has a separate `ocir.complete_regional_inventory` setting and needs verified allowances for percentage alerts.

For Batch Computing, the inherited inventory estimates for fleets per context and concurrent tasks per fleet use job pools as a proxy. Consult the measurement source when interpreting those two limits.

### Send alerts by email

One OCI Notifications topic can send subscribers a single digest of **Warning**, **Critical**, and **Recovered** changes across all scanned regions.

1. **Create or select a topic.** In the OCI Console, select the region that will host the topic. Open **Developer Services → Application Integration → Notifications**, select the destination compartment, and choose **Create topic** or open an existing one. Copy the **topic OCID** from its details page and note the region identifier (for example, `us-ashburn-1`). [Create a topic](https://docs.oracle.com/en-us/iaas/Content/Notification/Tasks/create-topic.htm)

2. **Subscribe the recipients.** On the topic’s **Subscriptions** tab, choose **Create subscription → Email** and enter the team’s email address or distribution list. Have a recipient click the confirmation link and verify that the subscription is **Active**. [Create an email subscription](https://docs.oracle.com/en-us/iaas/Content/Notification/Tasks/create-subscription-email.htm)

3. **Grant the scanner permission to publish.** Ask an IAM administrator to add the statement below in the topic’s compartment or a parent. Use the OCIDs of the scanning user’s IAM group and the topic’s compartment. For `--instance-principal`, replace `group id <scanner-group-ocid>` with `dynamic-group id <scanner-dynamic-group-ocid>`. This publish permission covers topics in the compartment’s scope and supplements the scanner’s existing read access. [Notifications IAM reference](https://docs.oracle.com/en-us/iaas/Content/Identity/Reference/notificationpolicyreference.htm)

   ```text
   Allow group id <scanner-group-ocid> to use ons-topics in compartment id <topic-compartment-ocid> where request.permission = 'ONS_TOPIC_PUBLISH'
   ```

4. **Set the destination in `pilot.local.json`.** Save this minimal configuration beside `pilot.py`, replacing the values with your topic OCID and its region. If you already have a config, add `notifications` as a top-level object alongside `rules` or `thresholds`. Git ignores `pilot.local.json`.

   ```json
   {
     "notifications": {
       "topic_id": "REPLACE_WITH_YOUR_TOPIC_OCID",
       "region": "us-ashburn-1",
       "delivery_mode": "per_scan",
       "requestable_only": false
     }
   }
   ```

   Set `requestable_only` to `true` for a digest containing only changes that qualify for submission through `pilot.py`. If every change is excluded, the scanner sends no email. The default (`false`) includes manual-request alerts and labels them. The dashboard selector only changes the local view.

5. **Run the live scan.** With `per_scan`, the scanner publishes one digest when a scan finishes and there are new or previously undelivered changes. An unchanged scan with nothing pending sends no email. Open **Alert history** in the dashboard for individual changes. To receive individual alerts as regions finish, set `delivery_mode` to `per_region` (the default when omitted).

   ```sh
   .venv/bin/python pilot.py --profile DEFAULT --config pilot.local.json scan
   ```

   For recurring checks, schedule this command with cron using absolute paths to the Python executable, script, and config.

To check delivery without waiting for a threshold change, you can send one test message with the OCI CLI using the scanner’s identity. Replace the topic OCID and region, then verify receipt at the subscribed address. For an instance principal, use `--auth instance_principal` in place of `--profile DEFAULT`. [Publish a message](https://docs.oracle.com/en-us/iaas/tools/oci-cli/latest/oci_cli_docs/cmdref/ons/message/publish.html)

```sh
oci ons message publish --profile DEFAULT --region us-ashburn-1 \
  --topic-id 'REPLACE_WITH_YOUR_TOPIC_OCID' --body 'OCI Limit Monitor delivery test'
```

## Request an increase

1. Open a measured, eligible OCI limit and copy **Prepare for human review**. Enter the new total and business reason to create a local draft. Threshold rules can also prepare drafts.
2. An authorized approver in the same commercial tenancy runs the command below with the draft’s state directory. The scanner rechecks the live limit and usage, checks for an open request, and prompts for any OCI questionnaire answers. Typing `SUBMIT` followed by the draft ID authorizes a real request through the **OCI Limits Increase API**. Use `request-status DRAFT_ID` to check Oracle’s decision.

```sh
.venv/bin/python pilot.py --state-dir DIR --profile APPROVER submit DRAFT_ID
```

## Functional limits and CSV

Queue, Streaming, Notifications and Streaming with Apache Kafka have functional ceilings in [limits-settings.conf](limits-settings.conf). To override a dashboard comparison, copy that file and set `inventory_settings_file` to its path relative to your JSON. Use the same file with the inventory CLI.

```sh
.venv/bin/python get-limits-service-usage.py --service queue --settings-file limits-settings.conf --csv limits.csv
```
