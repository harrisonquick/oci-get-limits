# OCI Limit Monitor

Monitor service limits in a private dashboard, alert on thresholds, and prepare increase requests for human approval. The monitor combines the OCI Limits API with Michael Prestin’s service inventory collectors.

## Run the dashboard

On macOS or Linux with Python 3.10+, run the offline demo and open the printed dashboard path. The `pilot.py` filename is historical. Only the `demo` command generates synthetic observations.

```sh
python3 pilot.py demo
```

For a live scan of VCN and Container Registry in your profile’s region, install the SDK and use your `DEFAULT` API-key profile from `~/.oci/config`.

Have your tenancy administrator assign the [IAM policies for the features you use](#iam-policies).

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

## IAM policies

`demo`, `dashboard`, and `draft` work with local files and need no OCI IAM grants. For live operations, replace each placeholder below with its OCID. Create tenancy-wide policies in the root compartment and compartment-scoped policies in that compartment or a parent. The scanner can use a user API-key profile or an instance principal. For `--instance-principal`, replace `group id <scanner-group-ocid>` with `dynamic-group id <scanner-dynamic-group-ocid>` in its policies.

### Read limits and usage

For a tenancy-wide scan, grant the scanning identity these read permissions. They cover the Limits API catalog and usage, discovery of subscribed regions, and discovery of compartments. [Limits IAM requirements](https://docs.oracle.com/en-us/iaas/Content/General/service-limits/overview.htm) · [Identity API permissions](https://docs.oracle.com/en-us/iaas/Content/Identity/policyreference/iampolicyreference.htm)

```text
Allow group id <scanner-group-ocid> to read resource-availability in tenancy
Allow group id <scanner-group-ocid> to inspect tenancies in tenancy
Allow group id <scanner-group-ocid> to inspect compartments in tenancy
```

For a **compartment-scoped scan**, replace the first statement with the two below and set `compartments` in `pilot.local.json` to the authorized compartment OCIDs. The catalog requires tenancy-level inspection. Grant usage reads for each approved scope. Some services report usage only at the tenancy level, so a scoped scan can show coverage gaps. [Limits IAM requirements](https://docs.oracle.com/en-us/iaas/Content/General/service-limits/overview.htm)

```text
Allow group id <scanner-group-ocid> to inspect resource-availability in tenancy
Allow group id <scanner-group-ocid> to read resource-availability in compartment id <workload-compartment-ocid>
```

<details>
<summary>Additional read permissions for service inventory, Container Registry and metrics</summary>

The scanner also calls service APIs when the Limits API lacks usage or when a collector tracks an additional limit. The standalone CSV inventory script uses the same service reads. For `scan --quick`, use the VCN and OCIR entries. For other scans, choose the entries for your configured services. Each entry is the middle of a separate statement, for example `Allow group id <scanner-group-ocid> to inspect repos in compartment id <workload-compartment-ocid>`. Use `in tenancy` for approved tenancy-wide coverage. With partial access, check **Coverage gaps** before interpreting usage as a total.

| Inventory or metric | Grant to the scanner |
| --- | --- |
| [Container Registry (OCIR)](https://docs.oracle.com/en-us/iaas/Content/Identity/Reference/registrypolicyreference.htm) | `inspect repos` to list repository summaries |
| [VCN and FastConnect](https://docs.oracle.com/en-us/iaas/Content/Identity/Reference/corepolicyreference.htm) | `read virtual-network-family`. For security rule counts, add the operation-specific grant below. For flow-log configuration counts, add `inspect log-groups`. [Logging IAM](https://docs.oracle.com/en-us/iaas/Content/Identity/policyreference/loggingpolicyreference.htm) |
| [Block Volume](https://docs.oracle.com/en-us/iaas/Content/Identity/Reference/corepolicyreference.htm) and [Load Balancer](https://docs.oracle.com/en-us/iaas/Content/Identity/Reference/lbpolicyreference.htm) | `inspect volume-groups` for volumes per group and `read load-balancers` for load balancer details |
| [DNS](https://docs.oracle.com/en-us/iaas/Content/Identity/Reference/dnspolicyreference.htm) | `inspect dns` for listings, plus `read dns-zones` and `read dns-records` for record counts |
| [Identity](https://docs.oracle.com/en-us/iaas/Content/Identity/policyreference/iampolicyreference.htm) | `inspect users`, `inspect groups`, `inspect dynamic-groups`, `inspect network-sources`, and `inspect domains` for tenancy identity counts. Use `inspect policies` in each scope where policy and statement counts are required. |
| [Notifications](https://docs.oracle.com/en-us/iaas/Content/Identity/policyreference/notificationpolicyreference.htm) and [Functions](https://docs.oracle.com/en-us/iaas/Content/Identity/policyreference/functionspolicyreference.htm) | `inspect ons-family` to count topics and subscriptions, and `read functions-family` for function configuration |
| [Batch Computing](https://docs.oracle.com/en-us/iaas/Content/oci-batch/iam-policy-example.htm), [Kubernetes Engine](https://docs.oracle.com/en-us/iaas/Content/Identity/Reference/contengpolicyreference.htm), [Resource Scheduler](https://docs.oracle.com/en-us/iaas/Content/resource-scheduler/tasks/listing-schedules.htm) | `inspect batch-computing-family`, `inspect cluster-family`, `inspect resource-schedule`, respectively |
| [Certificates](https://docs.oracle.com/en-us/iaas/Content/Identity/Reference/certificatespolicyreference.htm) and [Secret Management](https://docs.oracle.com/en-us/iaas/Content/Identity/Reference/keypolicyreference.htm) | `inspect certificate-authority-family` for certificate inventory and versions. Use `inspect secrets` and `inspect secret-versions` for secret metadata. |
| [Queue](https://docs.oracle.com/en-us/iaas/Content/queue/policy-reference.htm) and [Streaming](https://docs.oracle.com/en-us/iaas/Content/Identity/policyreference/streamingpolicyreference.htm) | `read queues` and `inspect queue-consumer-group` for Queue. Use `inspect stream-family` and `read streams` for stream counts and retention. |

The first statement below permits the scanner to list network security group rules. The other two grant Monitoring reads for Queue throughput and optional Email Delivery usage (`email.enabled`). Scope each to the compartments being measured. For tenancy-wide Email Delivery totals, use `in tenancy` with the same namespace condition. [Networking IAM](https://docs.oracle.com/en-us/iaas/Content/Identity/Reference/corepolicyreference.htm) · [Monitoring IAM](https://docs.oracle.com/en-us/iaas/Content/Identity/policyreference/monitoringpolicyreference.htm)

```text
Allow group id <scanner-group-ocid> to use network-security-groups in compartment id <workload-compartment-ocid> where request.permission = 'NETWORK_SECURITY_GROUP_LIST_SECURITY_RULES'
Allow group id <scanner-group-ocid> to read metrics in compartment id <workload-compartment-ocid> where target.metrics.namespace = 'oci_queue'
Allow group id <scanner-group-ocid> to read metrics in compartment id <workload-compartment-ocid> where target.metrics.namespace = 'oci_emaildelivery'
```

</details>

### Set up notifications and publish alerts

**One-time setup.** Give the person creating the topic and email subscription access in the topic compartment. These statements allow them to list and view topics and subscriptions, create the topic and subscription, and resend confirmation. The recipient confirms through the emailed link. For a topic in the tenancy root, use a root policy with `in tenancy` for setup and publishing. That scope also covers child compartments. [Notifications IAM operations](https://docs.oracle.com/en-us/iaas/Content/Identity/policyreference/notificationpolicyreference.htm)

```text
Allow group id <setup-group-ocid> to read ons-family in compartment id <topic-compartment-ocid>
Allow group id <setup-group-ocid> to manage ons-topics in compartment id <topic-compartment-ocid> where request.permission = 'ONS_TOPIC_CREATE'
Allow group id <setup-group-ocid> to use ons-topics in compartment id <topic-compartment-ocid> where any {request.operation = 'CreateSubscription', request.operation = 'GetSubscription', request.operation = 'ResendSubscriptionConfirmation'}
```

**Recurring scans.** To send alerts to an existing topic, add this publish grant to the scanner's read policies. It covers topics in the specified compartment. [Notifications IAM operations](https://docs.oracle.com/en-us/iaas/Content/Identity/policyreference/notificationpolicyreference.htm)

```text
Allow group id <scanner-group-ocid> to use ons-topics in compartment id <topic-compartment-ocid> where request.permission = 'ONS_TOPIC_PUBLISH'
```

### Review and submit increases

Use a separate human approver's user API-key profile in the observed commercial tenancy. The script creates requests in the tenancy root. The first two statements cover the live usage recheck and the request lookups used by `request-status` and `recover`. Add the third for interactive `submit`. The `where` clauses restrict these examples to the named API operations. They were derived from the scanner's calls and Oracle's IAM condition syntax. Validate them with the delegated profile in your tenancy. [OCI policy conditions](https://docs.oracle.com/en-us/iaas/Content/Identity/Concepts/policyadvancedfeatures.htm) · [Limits Increase API operations](https://docs.oracle.com/en-us/iaas/tools/python/latest/api/limits_increase/client/oci.limits_increase.LimitsIncreaseClient.html)

```text
Allow group id <approver-group-ocid> to read resource-availability in tenancy
Allow group id <approver-group-ocid> to read all-resources in tenancy where any {request.operation = 'ListLimitsIncreaseRequests', request.operation = 'GetLimitsIncreaseRequest'}
Allow group id <approver-group-ocid> to manage all-resources in tenancy where any {request.operation = 'ListLimitsIncreaseQuestions', request.operation = 'CreateLimitsIncreaseRequest'}
```

For a request tied to a subscription, Oracle also requires `Allow group id <approver-group-ocid> to read organizations-assigned-subscription in tenancy`. For the subscribed-region count, the live recheck can also require `inspect tenancies in tenancy`. [Oracle request prerequisites](https://docs.oracle.com/en-us/iaas/Content/General/service-limits/create-request.htm)

## Configure alerts

Warnings start at **80%** and critical alerts at **90%**. Copy [pilot.example.json](pilot.example.json) to `pilot.local.json` to override thresholds by service, limit or region. For example, `"warn_remaining": 16` alerts when 16 or fewer E5 cores remain. To silence a particular limit, add a rule such as `{"service":"vcn","limit":"nat-gateway-count","enabled":false}`.

Select **Increase request method → Submittable via pilot.py** to see measured limits eligible for a human-approved request through the scanner. **Manual increase available** shows documented alternatives, including additional NAT gateways per VCN. The selector applies to the inventory, summary counts and alert history. Fixed ceilings such as one internet gateway per VCN are hidden by default. Select **State → Fixed limits only** to inspect them. [Oracle NAT gateway guidance](https://docs.oracle.com/en-us/iaas/Content/Network/Tasks/NATgateway.htm) · [Oracle gateway limits](https://docs.oracle.com/en-us/iaas/Content/General/service-limits/default.htm#networking_limits)

Visible inventory can prove that a threshold has been crossed. For example, a visible stream with six days of retention uses at least 85.7% of a seven-day ceiling. Below-threshold partial readings and unknown usage appear under **Coverage gaps**. Enable `complete_inventory` only with verified full regional inventory visibility. OCIR has a separate `ocir.complete_regional_inventory` setting and needs verified allowances for percentage alerts.

For Batch Computing, the inherited inventory estimates for fleets per context and concurrent tasks per fleet use job pools as a proxy. Consult the measurement source when interpreting those two limits.

### Send alerts by email

One OCI Notifications topic can send subscribers a single digest of **Warning**, **Critical**, and **Recovered** changes across all scanned regions.

1. **Create or select a topic.** In the OCI Console, select the region that will host the topic. Open **Developer Services → Application Integration → Notifications**, select the destination compartment, and choose **Create topic** or open an existing one. Copy the **topic OCID** from its details page and note the region identifier (for example, `us-ashburn-1`). [Create a topic](https://docs.oracle.com/en-us/iaas/Content/Notification/Tasks/create-topic.htm)

2. **Subscribe the recipients.** On the topic’s **Subscriptions** tab, choose **Create subscription → Email** and enter the team’s email address or distribution list. Have a recipient click the confirmation link and verify that the subscription is **Active**. [Create an email subscription](https://docs.oracle.com/en-us/iaas/Content/Notification/Tasks/create-subscription-email.htm)

3. **Authorize delivery.** Ask your IAM administrator to apply the [recurring scan publish grant](#set-up-notifications-and-publish-alerts) for this topic’s compartment.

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
