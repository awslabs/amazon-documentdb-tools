# MongoDB Metrics Collector -- User Guide

Collects capacity metrics from a MongoDB deployment and produces a sizing package for migrating to Amazon DocumentDB. Works against MongoDB Atlas, self-managed MongoDB on Amazon EC2, and other self-managed MongoDB (on-premises, Kubernetes pods, other clouds).

**Current version:** 2.10.1 (see CHANGELOG.md)

Part of [amazon-documentdb-tools](https://github.com/awslabs/amazon-documentdb-tools). This is the measured counterpart to [`migration/sizing-tool`](../sizing-tool): `sizing-tool` is the quick self-service CSV and leaves the workload columns as placeholders for you to fill in by hand, while this tool measures them from a real metric window. Both use the same [`compression-review`](../../performance/compression-review) sampling.

This guide is organized by source. Read [Sources](#sources) first, then go to the section for your deployment:

- [Atlas](#atlas) -- MongoDB Atlas clusters
- [Self-managed MongoDB](#self-managed-mongodb) -- MongoDB on Amazon EC2
- [Self-managed MongoDB without a cloud API](#self-managed-mongodb-without-a-cloud-api---source-onp) -- on-premises, Kubernetes pods, other clouds

Each of those sections is self-contained: prerequisites, installation, how to run, flags, and output.

## Quick start by source

Recommended parameters for a sizing run. Run at peak hours, and send back the handoff zip the tool writes.

| Source | Command | Notes |
|---|---|---|
| MongoDB Atlas | `python3 metrics_collector.py --all --compat --cluster <atlas-cluster-name> --uri "<srv-uri>"` | Set `ATLAS_PUBLIC_KEY`, `ATLAS_PRIVATE_KEY`, `ATLAS_PROJECT_ID`. The default run (and `--all`) is 1-hour points over 14 days plus 1-minute points over 2 days. Check **Period observed** in the summary. |
| MongoDB on Amazon EC2 | `python3 metrics_collector.py --source ec2 --compat --samples 3 --uri "<mongos-or-replica-set-uri>" --cluster <label> --aws-region <region>` | Needs AWS credentials (CloudWatch + EC2 read) and `boto3`. CloudWatch gives 14 days; `--samples` widens only the `serverStatus` window. |
| Other self-managed MongoDB | `python3 metrics_collector.py --source onp --compat --samples 5 --uri "<mongos-or-member-uri>" --cluster <label>` | Add `--member-host-map` if member names do not resolve from the run host. No multi-day history: also export the metrics in [Metrics to export from your monitoring tool](#metrics-to-export-from-your-monitoring-tool). |

For every source:

- `--compat` needs MongoDB 5.0 or later.
- On a sharded cluster, point `--uri` at a mongos. Create the same user on each shard, or those shards get no per-node figures.
- Keep `--percentile` at its default (95) unless you have a reason to change it.

## Relation to other amazon-documentdb-tools

This tool calls other tools in this repository where they exist, rather than copying them:

| Tool | Called by this tool? | What to run separately |
|---|---|---|
| [`index-tool`](../../index-tool) | Yes, with `--compat` (`--dump-indexes`, then `--show-issues`; writes `index_compat.json` and `index_metadata/`) | Nothing |
| [`compat-tool`](../../compat-tool) | Yes, with `--compat`. `--source ec2` and `--source onp` run `compat.py --uri` on each member. `--source atlas` reads the operator counters from `serverStatus` on the primary (or the mongos) and passes them to `compat.py --file` | A source-code or log-file scan (`--directory`, `--file`) if you need one. On a sharded Atlas cluster the counters come from a mongos, so operators that run only on the shards may not appear |
| [`compression-review`](../../performance/compression-review) | Yes. Runs `compression-review.py` (`zstd-3-dict`, 1,000-document sample) once against `--uri` for the cost estimator CSV. If it fails, the run exits 2, names the step in the summary, and uses this tool's own 100-document Zstandard sample (see the `Compression_Ratio` column) | `compression-review` with other compressors or sample sizes |
| [`index-review`](../../performance/index-review) | No. The unused and redundant index analysis in `index_analysis.json` is this tool's own, read from the URI connection | `index-review` on each instance for per-instance index usage. Its per-collection insert, update and delete rates need an Amazon DocumentDB source: on MongoDB, `collStats` has no operation counts, so they read 0 unless you pass `--ops-file` (see the index-review README) |

The tool passes `--uri` to compat-tool, index-tool and compression-review on their command lines, so other users on the run host can see it in the process list. Use a read-only monitoring user (`clusterMonitor` + `readAnyDatabase`), run on a host only you use, and rotate that user's password after the run.

## Sources

The tool supports three source topologies via `--source`:

| Source | Use for | Auth needed | Metric source |
|---|---|---|---|
| **`atlas`** (default) | MongoDB Atlas clusters | Atlas API key + DB user | Atlas Admin API |
| **`ec2`** | Self-managed MongoDB on Amazon EC2 | DB user + AWS credentials (CloudWatch + EC2 read) | Amazon CloudWatch |
| **`onp`** | Any other self-managed MongoDB: on-premises, Kubernetes pods (for example Amazon EKS), other clouds | DB user only | The database itself (`serverStatus`, `hostInfo`) |

`--source` defaults to `atlas`, so existing Atlas invocations need no changes.

## Sharded Cluster Support

Applies to both sources.

Sharded clusters are supported via mongos-aggregated `collStats`. The tool connects to the mongos router (the standard SRV URI on Atlas) and iterates the `shards` sub-document returned per collection.

No special network configuration is required. The tool works from any network path, including public URI, AWS PrivateLink, and VPC peering. Direct-shard connections are not used, because MongoDB itself rejects `collStats` on a sharded collection when the client is connected directly to a shard.

Per-shard data captured:

- Document count, size, storage size, average object size
- Number of indexes, total index size
- WiredTiger cache pages/bytes read
- WiredTiger cursor stats (inserts, updates, removes, searches)
- `$indexStats` accesses per shard
- Live compression sampling (via mongos routing)
- Live index-key-type sampling (via mongos routing)

`collstats.json` carries `data_source: "mongos_aggregated"` for sharded clusters.

## What Gets Collected

### From Atlas Admin API (`--source atlas`)

Collected per node, for every process in the cluster:

- **CPU:** user, kernel, iowait, steal
- **Memory:** system used/free, resident (working set), virtual, swap used, page faults
- **Operations:** insert, query, update, delete, getmore, cmd per second
- **Disk I/O:** read/write IOPS, read/write latency, queue depth
- **Storage:** data size, storage size, index size
- **Connections:** current count
- **Query efficiency:** keys and documents scanned per returned, scan-and-order operations, read/write/command execution times
- **WiredTiger cache:** bytes read into and written from cache, dirty bytes, used bytes, cache fill ratio, read and write tickets available
- **Replication:** oplog rate, and replication lag on secondary members

Replication-lag metrics exist only on secondary processes, so they are requested only for those roles. A primary has no replication lag, and the Atlas API rejects the metric name outright rather than returning an empty series.

Collected once per project:

- **Atlas Stream Processing:** stream workspaces, and for each processor its state and the stages that send data out of it (`$iceberg` with its mode and catalog type, `$merge`, `$emit`, `$https`, `$externalFunction`). DocumentDB has no managed stream processing, so each processor with a sink is a pipeline to rebuild on AWS. Each processor also lists its sources (`$source` connection, database and collection, with the connection type and cluster name from the workspace's connections), and the summary counts the processors that read this project's cluster change streams: those stop at cutover. Listing workspaces works with `Project Read Only`; listing processors and connections needs `Project Stream Processing Manager` (with `Project Read Only` both return 401). With the minimum key the report says processors were **not checked** and the counts are `null`, never that there are none. Every Atlas run writes the block: when the workspace list is not readable it says `checked: false` with the HTTP status, and a project with no workspaces gets one "0 workspaces" line. Lists are read page by page; if a later page fails, the summary says the counts are a lower bound.

### From CloudWatch (`--source ec2`)

- **EC2:** CPU utilization, network in/out
- **EBS:** read/write IOPS, read/write bytes, latency, queue depth, throughput percentage

Collected at 5-minute granularity over 14 days for every discovered instance.

### From Direct MongoDB Connection (all sources)

Collected by connecting to the deployment and running database commands:

- **Per-collection operations:** insert, update, delete, search counts from WiredTiger cursor stats
- **Per-collection working set:** percentage of data actively accessed
- **Index analysis:** unused indexes (0 accesses) and redundant indexes (prefix subsets). The `_id_` index and unique, sparse and partial indexes are never reported as redundant
- **Compression sampling:** real Zstandard-3 with 100-document dictionary training, matching DocumentDB 8.0 behavior
- **Index key type sampling:** first-50 and last-50 documents per collection, sampled for actual key sizes (compound, hashed, multikey). Dotted paths into arrays of subdocuments are traversed; each `key_types` record carries `sampled` / `sampled_docs`, and `sampled: false` means `bson_type` and `avg_bytes` are defaults, not measurements
- **Cost Estimator CSV:** fields auto-populated, ready to upload to the DocumentDB Cost Estimator

When real Zstandard sampling is unavailable (the `zstandard` package is not installed, or the collection is empty), the tool falls back to a conservative **3.5:1** ratio. A real sampled ratio always takes precedence. The fallback is deliberately conservative: estimated size is data size divided by the ratio, so a higher ratio yields a smaller instance recommendation, and understating compression oversizes rather than undersizes.

### From Compat-Tool (`--compat`, all sources)

Runs the DocumentDB compatibility checkers against the deployment:

- **`compat-<version>.txt`** -- operators and API features unsupported in the DocumentDB version compat-tool checks by default (its latest supported release, e.g. `compat-8.0.3.txt`)
- **`index_compat.json`** -- index types DocumentDB does not support, with a coverage verdict
- **`index_metadata/`** -- the index dump, re-scannable later without a cluster connection

Requires MongoDB 5.0+. For older versions, run the checks separately against source code or log files.

---

## Atlas

### Prerequisites

1. **Atlas API key** with `Project Read Only` role (minimum). Add `Project Stream Processing Manager` to inventory Atlas Stream Processing processors (optional; see What Gets Collected)
2. **Atlas Project ID** (24-character hex string, from the Atlas UI URL)
3. **Atlas database user** with `clusterMonitor` + `readAnyDatabase`
4. **MongoDB connection URI** for the target cluster
5. **Python 3.9+**
6. **`git`** on PATH, required only when the script runs outside a clone of amazon-documentdb-tools: the tool then clones the repo to run compat-tool, index-tool and compression-review. The install steps below run it inside the clone, so no second clone is made. Install with `yum install git`, `apt install git`, or `brew install git`.
7. **Network access** -- the public IP of the machine running the tool must be on the Atlas Network Access list for the project

#### Why `clusterMonitor` + `readAnyDatabase`?

The tool runs `serverStatus`, `collStats`, and `$indexStats`, and it only reads. `readWriteAnyDatabase` alone is not sufficient, and the preflight fails fast with a clear error. Do not use `atlasAdmin`: it also grants write and admin access to every database.

### Installation

#### Step 1: Create an Atlas API key

1. Log in to [cloud.mongodb.com](https://cloud.mongodb.com)
2. Select your project from the top-left dropdown
3. Go to **Access Manager** (left sidebar) -> **API Keys**
4. Click **Create API Key**
5. Set the role to **Project Read Only**
6. Copy the **Public Key** and **Private Key**. The private key is shown only once.
7. Click **Add Access List Entry** and add your current public IP

#### Step 2: Find your Project ID

The Project ID is the 24-character hex string in the Atlas URL:

```
https://cloud.mongodb.com/v2/abcdef0123456789abcdef01#/clusters
                             ^^^^^^^^^^^^^^^^^^^^^^^^
                             This is your Project ID
```

Also available in **Project Settings** (gear icon, left sidebar).

#### Step 3: Create a database user for the run

Use a dedicated user, not an application user.

1. In Atlas: **Security** -> **Database Access** -> **Add New Database User**
2. Give the user `clusterMonitor` and `readAnyDatabase` on the `admin` database
3. Turn on **Restrict Access to Specific Clusters/Federated Database Instances** and select the target cluster
4. Turn on **Temporary User** and select a duration, for example 1 day
5. Save

#### Step 4: Get the MongoDB connection URI

1. In Atlas, click **Connect** on the cluster
2. Choose **Drivers**
3. Copy the connection string, of the form `mongodb+srv://user:pass@cluster.xxxxx.mongodb.net/`
4. Replace `<password>` with the database user's password
5. Percent-encode any special characters in the password (`@`, `:`, `/`, `?`)

#### Step 5: Install the tool

```bash
git clone https://github.com/awslabs/amazon-documentdb-tools.git
cd amazon-documentdb-tools/migration/metrics-collector
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

#### Step 6: Set environment variables

```bash
export ATLAS_PUBLIC_KEY="your-public-key"
export ATLAS_PRIVATE_KEY="your-private-key"
export ATLAS_PROJECT_ID="your-24-char-project-id"
```

### Preflight Checks

Five gates run before the long collection starts, so a misconfiguration fails in seconds rather than 30 minutes in:

| Gate | What it checks |
|------|----------------|
| [1/5] | Atlas API credentials work, and lists clusters in the project |
| [2/5] | `--cluster` exists in the project. Detects paused clusters and typos, and suggests corrections. |
| [3/5] | `--uri` reachable, auth works, database user role sufficient (probes `serverStatus`) |
| [4/5] | `--uri` connects to the same cluster as `--cluster`. Cross-checks SHARDED/REPLICASET topology. |
| [5/5] | If `--compat`, MongoDB version is 5.0 or later |

Every error includes the current public IP and remediation steps.

### Standard sizing run (recommended)

```bash
python3 metrics_collector.py --all \
  --cluster my-cluster-name \
  --uri "mongodb+srv://user:pass@cluster.xxxxx.mongodb.net/" \
  --compat
```

Collects 14 days of Atlas API metrics at 1-hour granularity and the last 2 days at 1-minute granularity, per-collection sizing analysis, unused and redundant index analysis (this tool's own logic; see [Relation to other amazon-documentdb-tools](#relation-to-other-amazon-documentdb-tools)), operator and index compatibility checks, and the Cost Estimator CSV.

### After the run

1. Delete the API key that you created in Step 1 in the organization: **Identity & Access** -> **Applications** -> **API Keys** -> delete. This needs the Organization Owner role. Without it, remove the key from the project and ask an owner to delete it.
2. Remove the run host IP from **Network Access** if you added it only for this run.
3. Delete the database user from Step 3. If you used an existing user instead, set its roles back to the list it had before the run. Change its password only after you tell its owners and update every client that uses it.
4. If you gave a user `atlasAdmin` for an earlier run of this tool, set its roles back to what it had before, or delete it if you created it only for that run.

### Debug / quick check

```bash
python3 metrics_collector.py --granularity PT1M --period P2D \
  --cluster my-cluster-name \
  --uri "mongodb+srv://user:pass@cluster.xxxxx.mongodb.net/"
```

Runs at 1-minute granularity over 48 hours. Takes roughly 5 minutes.

### Options

| Flag | Required | Description |
|------|----------|-------------|
| `--uri URI` | **Yes** | MongoDB connection string |
| `--cluster NAME` | **Yes** | Atlas cluster name |
| `--source atlas` | No | Default. See [Sources](#sources). |
| `--all` | No | Atlas only. Alias for the default run (1-hour points over 14 days plus 1-minute points over 2 days), kept so existing commands work. **Explicit `--granularity` and `--period` are ignored when `--all` is present.** |
| `--compat` | No | Run DocumentDB operator and index compatibility checks against compat-tool's default (latest) version (requires MongoDB 5.0+) |
| `--index-compat-from DIR` | No | Re-classify a stored index dump with no cluster connection |
| `--granularity` | No | Atlas only. `PT10S` (M40+ clusters only, see [retention](#data-retention-per-granularity)), `PT1M`, `PT5M`, `PT1H`, `P1D`. Without it and without `--period`, the run collects `PT1M` over `P2D` and `PT1H` over `P14D` |
| `--period` | No | Atlas only. ISO 8601 duration; the recommended period for `--granularity` from the table below. Accepts `P<n>Y`, `P<n>W`, `P<n>D`, `PT<n>H`, `PT<n>M`. Rejected at startup if unparseable. Warns if it exceeds retention. |
| `--percentile` | No | Sizing percentile: 90, 95 (default), or 99 |
| `--output` | No | Output directory (auto-generated if omitted) |

### Data Retention Per Granularity

Atlas retains monitoring data for different windows depending on granularity ([Metrics Data Retention](https://www.mongodb.com/docs/atlas/monitor-cluster-metrics/)):

| Granularity | Retention | Recommended `--period` |
|-------------|-----------|------------------------|
| `PT10S` | 8 hours (M40+ clusters only) | `PT8H` |
| `PT1M` | 48 hours | `P2D` |
| `PT5M` | 48 hours | `P2D` |
| `PT1H` | 63 days | `P14D` |
| `P1D` | forever | `P730D` |

Setting `--period` beyond retention prints a warning and proceeds. Atlas returns only the retained part of the window, so the report covers less time than `--period` asks for.

An hourly value hides the peaks inside the hour. For CPU, system memory used, swap used, and disk IOPS and latency, the tool takes the P95 and max from the Atlas `MAX_` measurement, at every granularity. The average stays the plain average. Opcounters, connections and cache have no `MAX_` measurement, and the tool does not read one for disk queue depth; the 2-day report has their 1-minute values.

### Output

Output is a folder per cluster, plus a zip for handoff:

```
metrics-collector-<timestamp>/
├── <cluster>/                              # full output tree (37 files typical)
│   ├── <cluster>-14d-sizing-summary.md
│   ├── <cluster>-14d-sizing-report.json
│   ├── <cluster>-2d-sizing-summary.md
│   ├── <cluster>-2d-sizing-report.json
│   ├── collstats.json
│   ├── index_analysis.json
│   ├── index_compat.json
│   ├── index_metadata/
│   ├── cost-estimator.csv
│   ├── compat-<version>.txt
│   ├── runtime.log
│   └── <node>_<batch>.json                 # raw Atlas API metrics
├── <cluster>.zip                           # 9-10x compressed, one-file handoff
├── processes.json                          # processes discovered across the project
└── stream_processing.json                  # Atlas Stream Processing workspaces and processor sinks
```

| File | Description |
|------|-------------|
| `<cluster>-14d-sizing-summary.md` | Human-readable sizing report with recommendations |
| `<cluster>-14d-sizing-report.json` | Machine-readable report, all metrics as structured JSON |
| `<cluster>-2d-sizing-summary.md`, `<cluster>-2d-sizing-report.json` | The same reports for the 1-minute window over the last 2 days (Atlas default run) |
| `collstats.json` | Per-collection metrics, working set, cursor stats, compression sampling; `cache_used_gb` + `cache_used_gb_source` (windowed WiredTiger cache from the Atlas metrics) |
| `index_analysis.json` | Unused and redundant index report |
| `index_compat.json` | Index types unsupported by DocumentDB, plus a coverage verdict |
| `index_metadata/` | Index dump in mongodump format, re-scannable via `--index-compat-from` |
| `cost-estimator.csv` | Ready to upload to the [DocumentDB Cost Estimator](https://aws.improving.com/documentdb/cost-estimator/) |
| `compat-<version>.txt` | Operator compatibility output (with `--compat`) |
| `runtime.log` | Full run log |
| `<node>_<batch>.json` | Raw Atlas API measurements per process and metric batch |
| `<cluster>.zip` | All of the above bundled, typically 200-500 KB |
| `stream_processing.json` | Project-level Atlas Stream Processing inventory; also merged into each sizing report as `stream_processing` and summarized in the sizing summary |

### Cost Estimator CSV columns

The header matches `migration/sizing-tool` byte for byte, because both tools feed
the same estimator and it matches columns by name. The two are interchangeable
inputs: `sizing-tool` writes defaults for the six workload columns and asks you to
edit them by hand, this tool measures them. Column names carry no units, so:

| Column | Unit | Source |
|--------|------|--------|
| `Average_Document_Size` | bytes | `collStats.avgObjSize` |
| `Index_Size` | GiB | `collStats.totalIndexSize / 1024**3` |
| `Index_Working_Set` | percent | share of the collection's indexes with non-zero `$indexStats` accesses |
| `Data_Working_Set` | percent | WiredTiger cache access patterns |
| `Inserts_Per_Day` / `Updates_Per_Day` / `Deletes_Per_Day` / `Reads_Per_Day` | operations per day | cursor stats, extrapolated from server uptime |
| `Compression_Ratio` | ratio, always >= 1 | projected zstd ratio from `compression-review`; per collection, it falls back to this tool's own 100-document zstd sample, then to 3.5. The run prints the count per source, and `runtime.log` names each collection that did not use `compression-review` |

`Compression_Ratio` is a projected **zstd** ratio, matching what DocumentDB 8.0
does. It is not WiredTiger's on-disk ratio; the two are not comparable and the
estimator rejects any value below 1.

---

## Self-managed MongoDB

For MongoDB running on Amazon EC2. The tool discovers the underlying EC2 instances from the replica set or sharded topology, then pulls 14 days of CloudWatch metrics alongside the MongoDB-side data.

### Prerequisites

1. **MongoDB URI** to any member of the replica set, or to the mongos for a sharded cluster. The database user needs `clusterMonitor` + `readAnyDatabase`.
2. **AWS credentials** in the standard credential chain (environment variables, profile, or IAM instance profile), with:

    ```json
    {
      "Effect": "Allow",
      "Action": [
        "cloudwatch:GetMetricData",
        "cloudwatch:GetMetricStatistics",
        "ec2:DescribeInstances",
        "ec2:DescribeVolumes",
        "ec2:DescribeNetworkInterfaces",
        "sts:GetCallerIdentity"
      ],
      "Resource": "*"
    }
    ```

3. **Network path** from the machine running the tool to the MongoDB nodes, resolving hostnames to private IPs. Run from a bastion inside the same VPC, or with equivalent DNS access.
4. **Python 3.9+** with `pymongo`, `requests`, `zstandard`, and `boto3`.
5. **`git`** on PATH, required only if using `--compat`.

### Installation

#### Step 1: Install the tool

```bash
git clone https://github.com/awslabs/amazon-documentdb-tools.git
cd amazon-documentdb-tools/migration/metrics-collector
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

#### Step 2: Install boto3

```bash
pip install boto3
```

No Atlas API key and no environment variables are needed for this source.

### Preflight Checks

Six gates run before the CloudWatch pull begins:

| Gate | What it checks |
|------|----------------|
| [1/6] | MongoDB URI reachable, auth valid, topology detected, `clusterMonitor` role present |
| [2/6] | Instance discovery via `rs.status()` (replica set) or `sh.status()` (sharded), resolving to private IPs |
| [3/6] | AWS credentials valid (`sts:GetCallerIdentity`) |
| [4/6] | IAM permissions: `ec2:DescribeInstances` and `cloudwatch:GetMetricData` |
| [5/6] | All discovered instances in the same AWS region (single-region scope) |
| [6/6] | If `--compat`, MongoDB version is 5.0 or later |

Any gate failure exits cleanly with actionable remediation text.

### Standard sizing run (recommended)

```bash
# Replica set
python3 metrics_collector.py --source ec2 --compat \
    --uri "mongodb://user:pass@node1:27017,node2:27017,node3:27017/?replicaSet=rs0&authSource=admin" \
    --cluster my-mongo-cluster \
    --aws-region us-east-1

# Sharded, URI points at the mongos
python3 metrics_collector.py --source ec2 --compat \
    --uri "mongodb://user:pass@mongos:27017/?authSource=admin" \
    --cluster my-mongo-cluster \
    --aws-region us-east-1
```

If `--aws-region` is omitted, the region is resolved from `AWS_REGION`, then `AWS_DEFAULT_REGION`, then boto3 session config, then EC2 IMDSv2, in that order.

### Debug / quick check

```bash
python3 metrics_collector.py --source ec2 \
    --uri "mongodb://user:pass@node1:27017/?authSource=admin" \
    --cluster my-mongo-cluster
```

### Options

Flags below are specific to, or behave differently under, `--source ec2`. Everything in the [Atlas Options table](#options) that is not Atlas-API-specific also applies.

| Flag | Required | Description |
|------|----------|-------------|
| `--source ec2` | **Yes** | Selects the self-managed MongoDB path |
| `--uri URI` | **Yes** | MongoDB connection string, any replica set member or the mongos |
| `--cluster NAME` | **Yes** | Label for the deployment, used for output naming |
| `--aws-region` | No | AWS region. Auto-detected if omitted, see above. **EC2 source only.** |
| `--samples N` | No | Number of **consecutive** 60-second `serverStatus` delta samples. Default 1. Samples run back-to-back with no gap between them, so this lengthens a single observation window rather than spreading samples over time. **EC2 source only.** |
| `--compat` | No | Run DocumentDB operator and index compatibility checks against compat-tool's default (latest) version |
| `--percentile` | No | Sizing percentile: 90, 95 (default), or 99 |
| `--output` | No | Output directory (auto-generated if omitted) |

`--granularity` and `--period` do not apply to this source. CloudWatch collection is fixed at 5-minute granularity over 14 days.

Multi-sample example, three samples of 60 seconds each:

```bash
python3 metrics_collector.py --source ec2 --samples 3 \
    --uri "..." --cluster my-mongo-cluster
```

### Output

Same files as the Atlas source (sizing report, sizing summary, `cost-estimator.csv`, `collstats.json`, index and compatibility reports, `operator_usage.json` with `--compat`, `runtime.log`, handoff zip), with these additions:

| File | Description |
|------|-------------|
| `ec2_instances.json` | AWS account, region, MongoDB topology, server version, and per-instance metadata (private IP, instance type, state, attached EBS volumes) |
| `cloudwatch.json` | 14 days of EC2 and EBS metrics at 5-minute granularity for every discovered instance |
| `mongo_sampling.json` | One or more 60-second `serverStatus` deltas: op rates, network throughput, connection counts, WiredTiger cache pressure, memory; `members` holds the same readings per replica-set member |
| `profiler_data.json` | Cross-references the MongoDB profiler, if enabled, against the DocumentDB unsupported-operator list |
| `collstats.json`, `index_analysis.json` | Per-collection stats (plus `cache_sampled_gb`: the max WiredTiger cache reading over the `--samples` span, labelled separately from the Atlas windowed figure) with unused-index detection and prefix-subset redundancy, via the same mongos-aware collector the Atlas source uses for sharded clusters |
| `compat-<version>.txt`, `index_compat.json` | Compatibility reports (with `--compat`) |

**How the EC2 sizing report differs from Atlas.** It is written by the same code, and records each section's source in `metric_sources` (printed at the top of the summary):

- CPU (`cpu.total_utilization_pct`, total instance CPU) and disk IOPS / latency / queue depth (summed over every attached EBS volume) come from CloudWatch over the full window.
- Operations, connections, memory and replication lag come from `serverStatus` on each member over the `--samples` span only. Raise `--samples` for variance; it does not give multi-day coverage.
- System memory, swap, cache percentiles, tickets, query targeting and oplog rate have no EC2 source and stay empty. The WiredTiger cache figure is `cache_sampled_gb` (max of the sampled readings), not a percentile.
- Each member is reached with a direct connection using the URI's credentials. A member that refuses the connection is listed in `unsampled_members` and reported from CloudWatch only (common on sharded clusters, where a user created through mongos does not exist on the shards; create the same user on each shard to sample them). On sharded clusters the mongos is reported as `SHARD_MONGOS` with cluster-wide operation rates, and the compatibility scan reads the mongos.

---

## Self-managed MongoDB without a cloud API (`--source onp`)

For MongoDB that is not on Atlas or Amazon EC2: on-premises hosts, Kubernetes pods (for example Amazon EKS), or another cloud. The tool reads only the database. It needs no AWS credentials and no cloud API.

### Prerequisites

1. **MongoDB URI** to any member of the replica set, or to the mongos for a sharded cluster. The database user needs `clusterMonitor` + `readAnyDatabase`.
2. **A direct path to each data-bearing member** for per-node figures (WiredTiger cache, CPU, memory). On a sharded cluster, a user created through mongos exists only on the config servers: create the same user on each shard, or those members are listed as not sampled.
3. **Python 3.9+** with the packages in `requirements.txt` (`boto3` is not needed).
4. **`git`** on PATH, required only if using `--compat`.

### Member names that do not resolve from your host

The tool learns member addresses from the cluster (`replSetGetStatus`, or `config.shards` through a mongos). On Kubernetes these are pod DNS names such as `db-shard0-0.db-headless.ns.svc.cluster.local:27017`, which resolve only inside the cluster. If you reach the cluster with `kubectl port-forward` from a bastion or laptop, forward each member and pass `--member-host-map`:

```bash
# one forward for the mongos and one per shard member (example: 2 shards x 3 members)
kubectl -n <ns> port-forward svc/<mongos-service> 27017:27017 &
kubectl -n <ns> port-forward pod/<shard0-pod-0> 27101:27017 &
# ... one line per member, ports 27102-27106

python3 metrics_collector.py --source onp --compat --samples 5 \
    --uri "mongodb://user:pass@127.0.0.1:27017/?authSource=admin" \
    --cluster my-cluster \
    --member-host-map @hostmap.json
```

`hostmap.json` maps each address the cluster reports to the address you reach it on:

```json
{
  "<shard0-pod-0>.<headless-service>.<ns>.svc.cluster.local:27017": "127.0.0.1:27101",
  "<shard0-pod-1>.<headless-service>.<ns>.svc.cluster.local:27017": "127.0.0.1:27102"
}
```

The flag also takes an inline list (`from=to,from=to`). A key is `host:port` or a bare host; a value is `host:port` or a bare host (keeps the port). Addresses with no entry are used as reported. Output files keep the cluster's own member names; `onp_members.json` records the address each one was reached on.

### Preflight Checks

| Gate | What it checks |
|------|----------------|
| [1/3] | MongoDB URI reachable, auth valid, topology detected, `clusterMonitor` role present |
| [2/3] | Direct connection to each data-bearing member (through `--member-host-map` if given). A member that fails is printed with its reason; the run continues with the members it reached |
| [3/3] | If `--compat`, MongoDB version is 5.0 or later |

### Options

Same as [`--source ec2`](#options-1), without `--aws-region`, plus:

| Flag | Required | Description |
|------|----------|-------------|
| `--source onp` | **Yes** | Selects this path |
| `--member-host-map MAP` | No | `from=to[,from=to...]` or `@file.json`. See above. **onp source only.** |
| `--samples N` | No | Consecutive 60-second `serverStatus` deltas. This is the whole observation window for CPU, operations and memory, so use 5 or more and run at peak hours |

### Output

Same files as `--source ec2`, except `ec2_instances.json` and `cloudwatch.json`. The sizing report and summary carry the observed window in their name (`<cluster>-<N>m-sizing-report.json`, N = `--samples` minutes) instead of `14d`. Added:

| File | Description |
|------|-------------|
| `onp_members.json` | Topology, server version, the host map, each member with the address it was reached on (or the error), and `hostInfo` per member (cores, memory size and limit, CPU architecture, OS) |

How the sizing report differs: CPU is `cpu.process_cores_used`, the cores the mongod process used between readings (`extra_info` user + system CPU time over wall time). It excludes other processes on the host or pod. There is no disk I/O section and no multi-day history; `metric_sources` at the top of the summary states this.

### Metrics to export from your monitoring tool

`--source onp` reads MongoDB directly, so it sees only the `--samples` window. For an instance sizing decision, also export 14 days of the metrics below from the monitoring tool you already run (for example Prometheus, Grafana, Datadog, Dynatrace, New Relic, Zabbix or MongoDB Ops Manager). Use 5-minute resolution or finer, one series per member (each shard primary and secondary).

| Metric | MongoDB source | Used for |
|--------|----------------|----------|
| CPU used by `mongod` (cores or %), and the CPU limit of the host or container | host or container metrics | vCPU of the instance |
| WiredTiger cache bytes in use, and the configured cache size | `serverStatus().wiredTiger.cache`: `bytes currently in the cache`, `maximum bytes configured` | memory of the instance (working set) |
| Operations per second by type | `serverStatus().opcounters`: insert, query, update, delete, getmore, command | throughput and peak hour |
| Disk read and write IOPS, throughput and latency | host or volume metrics | storage and I/O |
| Current connections | `serverStatus().connections.current` | connection limits of the instance |

Share the P95 and the maximum of each metric per member, or the raw series as CSV, together with the collector output.

## Next Steps After Running

1. **Review the sizing summary** (`*-sizing-summary.md`) for instance type and cluster type recommendations
2. **Review index analysis** (`index_analysis.json`) and drop unused and redundant indexes before migrating
3. **Review index compatibility** (`index_compat.json`) and plan replacements for any unsupported index types
4. **Upload the CSV** (`cost-estimator.csv`) to the [DocumentDB Cost Estimator](https://aws.improving.com/documentdb/cost-estimator/)
5. **Review operator compatibility** (`compat-<version>.txt`) and plan workarounds for unsupported operators

## Troubleshooting

**"Missing Atlas API credentials"** -- Verify `ATLAS_PUBLIC_KEY`, `ATLAS_PRIVATE_KEY`, and `ATLAS_PROJECT_ID` are exported.

**"HTTP 401 Unauthorized"** -- Verify the API keys. Atlas UI -> Project -> Access Manager -> API Keys.

**"HTTP 403 Forbidden, IP not on access list"** -- Add the current public IP to the API key's access list entries: Atlas UI -> Organization -> Access Manager -> API Keys -> edit key -> Access List.

**"Cluster '...' not found in project"** -- The tool suggests near-matches. Check for typos, or for a serverless cluster, which is not supported.

**"Cluster is currently PAUSED"** -- Resume in the Atlas UI (cluster page -> Resume) or via the API: `PATCH /clusters/{name}` with `{"paused": false}`. Resume takes 3 to 4 minutes.

**"DB user lacks required role"** -- Grant `clusterMonitor` + `readAnyDatabase` to the database user: Atlas UI -> Security -> Database Access -> edit user.

**"Unrecognized --period value"** -- The period must be one of `P<n>Y`, `P<n>W`, `P<n>D`, `PT<n>H`, `PT<n>M`, for example `P14D` or `PT12H`. This is rejected at startup rather than silently substituted.

**"AUTHENTICATION FAILED during \<phase\>"** -- Credentials rotated mid-run. Preflight validated them at the start, but a fresh MongoDB client later in the run failed. Common causes: Vault or AWS Secrets Manager auto-rotated the database user password, a manual password change during the run, or a short-lived credential TTL expiring. A TTL under 45 minutes is risky for a 30-minute run. Use a static database user for the collection window, or extend the TTL. Partial output is preserved at the specified path; re-run with fresh credentials to complete.

**"--cluster is SHARDED but --uri connects to a single replica set member"** -- Use the SRV connection string from Atlas UI -> cluster -> Connect. Do not set `directConnection=true`.

**"--period ... exceeds retention"** -- A warning, not an error. The run proceeds, but Atlas returns only the retained part of the window. Use the recommended `--period` for the granularity.

**Compression sampling shows `~3.5:1 (estimated conservative default)`** -- Real Zstandard sampling could not run on that collection. Verify `zstandard` is installed: `pip install zstandard`. Other causes are an empty collection or a sampling exception; check `runtime.log`.

**Per-collection ops/sec shows 0** -- The tool takes a 5-second snapshot to compute per-collection ops/sec. An idle cluster at that moment yields 0. Run during peak hours. The tool falls back to cumulative stats when the snapshot is idle.

**A metric batch logs "returned 404, falling back to individual metrics"** -- One metric name in that batch was rejected by the Atlas API, which rejects the whole batch rather than the single name. The tool retries each metric individually so the rest still collect. The run continues correctly, but makes one API call per metric in that batch instead of one for the batch.

**`replication.lag_sec` is absent on one node** -- Expected on the primary. Replication-lag metrics exist only on secondary members.

## Known Limitations

Originally documented at v2.0.0 and re-confirmed at v2.4.0.

- **Serverless Atlas clusters are not supported.** Serverless uses a different metrics API and a different pricing model (RPU/WPU).
- **Tested against MongoDB 7.0 and 8.0.** Versions 4.4, 5.0, and 6.0 should work but are less extensively validated.
- **Time-series collections** (5.0+) may produce partial output. Untested.
- **Views, capped collections, and GridFS** are untested.
- **Wildcard indexes** are captured in output but are not supported in DocumentDB. Flag them in the migration plan.
- **URI passwords with special characters** must be percent-encoded, per pymongo.
- **`--source ec2` is single-region.** All discovered instances must be in one AWS region.
- **`--source ec2` operations and memory figures cover the `--samples` window only**, not 14 days. See that section's Output notes.
- **`--source onp` has no host-metric history.** CPU, operations and memory cover the `--samples` window only, and disk I/O is not collected. CPU is the mongod process only (`serverStatus` `extra_info`, Linux).

## License

Apache License 2.0. See LICENSE and NOTICE.
