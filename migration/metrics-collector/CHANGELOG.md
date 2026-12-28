# Changelog

All notable changes to metrics_collector.py are documented here.

## [2.10.2] — 2026-12-28

### Fixed — application collections in the `admin` database (#267)

- The collector skipped `admin` together with `local` and `config`, so
  application collections kept in `admin` (allowed by `readWriteAnyDatabase`)
  were missing from collection lists, sizes, index counts, the profiler output
  and `cost-estimator.csv`, without any warning.
- Every path except Atlas (single node, mongos, `--source ec2`, `--source onp`)
  now skips `local` and `config` only, and reads `admin` without its `system.*`
  collections. Atlas per-database measurements for `admin` include its
  `system.*` collections.
- Index compat: index-tool still skips `admin`, so the compat step keeps the
  same guard. `index_compat.json` coverage lists the `admin` collections as
  `not_checked_admin_namespaces` and names them in its note; they no longer
  mark the dump incomplete.

## [2.10.1] — 2026-12-19

### Fixed — index compat scan on a cluster with no user collections

- On a cluster with no user collection, index-tool `--dump-indexes` exits 0
  and writes no namespace. The index compat step read this as a failed dump,
  so `--compat` runs ended "COMPLETED WITH PARTIAL SUCCESS" with exit code 2.
- When the dump exits 0 with no namespace, the step now sends one
  `listDatabases` (admin, config and local excluded). With no user database,
  it writes `index_compat.json` with 0 indexes and the step passes. With a
  user database, the step still fails as before. A non-zero exit of
  index-tool still fails the step.

## [2.10.0] — 2026-12-14

### Changed — Atlas windows that Atlas can fill (#253)

- Atlas keeps 1-minute and 5-minute metrics for 48 hours and 1-hour metrics
  for 63 days. The old `--all` window (5-minute points over 14 days) therefore
  returned about the last 2 days.
- The default run (and `--all`) now collects two windows: 1-hour points over
  14 days (report `<cluster>-14d-...`) and 1-minute points over 2 days
  (report `<cluster>-2d-...`). A run without `--all`, `--granularity` or
  `--period` is this default run. The per-process raw files hold the 14-day
  window; the 2-day window is in its report.
- For CPU, system memory used and swap used, the run also requests the Atlas
  `MAX_` measurement; the disk endpoint already returns `MAX_` for disk IOPS
  and latency. For these metrics P95 and max come from `MAX_`, so hourly
  values do not hide peaks; the average stays the plain average.
- `--all` still overrides `--granularity` and `--period`. With only
  `--granularity`, the period comes from the retention table; with only
  `--period`, the granularity is `PT1H`.
- The retention tables in the code and README use the Atlas values (10 s 8
  hours, 1 minute and 5 minutes 48 hours, 1 hour 63 days, 1 day forever, so
  `P1D` has no `--period` cap). The `--period` warning says that Atlas returns
  only the retained part of the window.
- The README and the runtime messages recommend
  `clusterMonitor` + `readAnyDatabase` for the Atlas database user instead of
  `atlasAdmin`. README Step 3 creates a dedicated temporary user restricted to
  the target cluster. An "After the run" step deletes the API key in the
  organization (Organization Owner) and that user, removes the run host IP
  from Network Access if it was added only for the run, and sets back the
  roles of a user that got `atlasAdmin` for an earlier run.
- The help text and README say that `--all`, `--granularity` and `--period`
  apply to `--source atlas` only.

### Removed

- The code comments and docstrings that 2.9.1 added or changed, and the
  comments above the retention tables. The reasoning stays in this changelog
  and in the 2.9.1 pull request.

## [2.9.1] — 2026-12-08

### Fixed — compression-review and the tool lookup

- The README install runs this script from inside its clone of
  amazon-documentdb-tools, but the tool lookup did not search that clone. So
  compression-review was not found on a first run (or on any run without
  `--compat`), and the cost estimator CSV used this tool's own 100-document
  zstd sample without saying so in any file. compat-tool and index-tool were
  found only after a second clone of the repo inside
  `migration/metrics-collector/`. The lookup now searches the enclosing repo
  first, so the clone you installed is the one that runs. It trusts that
  directory only when it is a git checkout with this script at
  `migration/metrics-collector/`.
- compression-review now runs as a subprocess with its own flags
  (`--sample-size 1000 --compressor zstd-3-dict --dictionary-sample-size 100
  --dictionary-size 4096`), the same way compat-tool and index-tool run, and
  clones the repo if it is absent. It was imported in-process before.
- A compression-review failure is now a failed step: the run exits 2 and the
  summary names it. The CSV still uses the fallback ratio, the run prints how
  many collections used each source, and `runtime.log` names each collection
  that did not use compression-review.
- `--source ec2` and `--source onp` now exit 2 when a step fails, and print
  the partial-success summary. `main()` returned before that summary on these
  sources, so a failed step still exited 0 (the README exit codes apply to
  every source).
- A compression-review timeout reports the time limit only; the command line,
  which carries the `--uri` password, is not in the message.
- README: the `--uri` passed to compat-tool, index-tool and compression-review
  is visible in the process list; the README now says so and recommends a
  read-only user. The index-review row no longer says the second run gives
  per-collection operation counts on MongoDB (they read 0 there).
- `requirements.txt` adds `lz4==4.4.5`: compression-review imports it at
  startup, so without it compression-review could not run from a collector
  install (before 2.9.1 this failure was also silent).

## [2.9.0] — 2026-12-01

### Added — Stream Processing sources

Each processor now lists its `$source` stages (connection, database,
collection) with the connection type and, for a Cluster connection, the
cluster name, read from the workspace's connections (this list needs
Project Stream Processing Manager, like the processors). The report counts the
processors that read this project's cluster change streams
(`change_stream_sources`) and the sources per connection type; the summary
prints both. A processor that reads a cluster's change stream stops at cutover
and must be repointed.

### Fixed — Stream Processing inventory

- A workspace list that is not readable (any status other than 200) dropped
  the block from every report, so "not checked" looked like "no workspaces".
  The block is now always written, with `checked: false` and the reason.
- A project with no workspaces printed no summary line. It now prints
  "Checked: 0 workspaces in this project".
- Lists were read once with `itemsPerPage=100`. They are now read page by
  page; a failed later page sets `truncated: true` and the summary says the
  counts are a lower bound.
- The workspace name is URL-encoded in the processors and connections paths.
- When no processor list is readable (the key lacks Project Stream Processing
  Manager; measured: 401 with Project Read Only), `iceberg_processors` and
  `change_stream_sources` are `null` instead of 0.
- The `$iceberg` `mode` default stays `cdc`, now with its source: the MongoDB
  `$iceberg` stage reference says the field is optional and "Defaults to cdc".

## [2.8.0] — 2026-12-01

### Added — Atlas Stream Processing inventory

Atlas Stream Processing can write change streams straight into Apache Iceberg
tables with the `$iceberg` stage. A workload that depends on it carries a
pipeline that DocumentDB has no managed equivalent for, and the sizing output
did not show it. The Atlas path now lists the project's stream workspaces and,
for each processor, the stages that send data out of it: `$iceberg` (with
`mode` and catalog type), `$merge`, `$emit`, `$https`, `$externalFunction`.
The result goes to `stream_processing.json`, into each sizing report as
`stream_processing`, and into the sizing summary as an "Atlas Stream
Processing" section when the project has workspaces.

Listing workspaces needs `Project Read Only`; listing processors needs
`Project Stream Processing Manager` (Atlas Admin API v2,
`getGroupStreamProcessors`). With the minimum key the processor list returns
403, which the report records as "not checked" rather than as zero
processors. A new `AtlasClient.get_status()` keeps the HTTP status for this,
because `get()` maps every failure to `None`.

## [2.7.0] — 2026-11-30

### Added — `--source onp` for self-managed MongoDB without a cloud API

The reserved `--source onp` value now runs. It covers MongoDB on
on-premises hosts, Kubernetes pods (for example Amazon EKS) and other clouds.
It reuses the `--source ec2` pipeline without the AWS steps: three preflight
gates (URI and role, direct reach of each member, `--compat` version), no
CloudWatch, and the same collStats, index, compression, compat and sizing
outputs. `onp_members.json` replaces `ec2_instances.json` and records
`hostInfo` per member.

The tool sees only the `--samples` window. The README section "Metrics to
export from your monitoring tool" lists the 14-day metrics per member to export
from the monitoring tool the cluster already uses, for instance sizing.

### Added — `--member-host-map` (onp only)

Member addresses come from the cluster itself. On Kubernetes they are pod DNS
names that resolve only inside the cluster, so a run through
`kubectl port-forward` could not reach the shard members. The flag rewrites
each reported address to the one the host can reach (`from=to,...` or
`@file.json`). Reports keep the cluster's own names. The compat scan now
takes a full `host:port` per member instead of assuming port 27017.

### Added — mongod process CPU from `serverStatus`

Each `serverStatus` reading now records `extra_info.user_time_us` and
`system_time_us` (Linux). The report adds `cpu.process_cores_used` (CPU time
delta over wall time) and the summary prints it as a separate row. This is
the only CPU figure for `--source onp`; on `--source ec2` it sits next to
the CloudWatch total.

## [2.6.0] — 2026-11-11

Fixes for three open issues, and the `--source ec2` path now produces the
same output files as the Atlas path. New fields are additive; one output file
is renamed (see #211).

### Fixed — Index key sampling now traverses arrays (#205, defect 1)

`_get_nested_value` descended only through dicts, so a dotted path into an
array of subdocuments (`tags.name`) matched nothing and the key-type record fell
back to `bson_type: "unknown"`, `avg_bytes: 32`, `is_array: false`. Multikey
indexes were then sized as one entry per document. The traversal now follows
MongoDB multikey semantics (fan out over array elements, flatten nested arrays,
honour positional components such as `a.0.b`), and type and size are measured
over the array elements rather than the first one only. Each `key_types` record
now carries `sampled` and `sampled_docs`; `sampled: false` marks a default.

### Added — Windowed cache figure in `collstats.json` (#205, defect 2)

On the Atlas path the `CACHE_USED_BYTES` percentile was written only to
`*-sizing-report.json`. `collstats.json` now also carries `cache_used_gb`
(decimal GB, max across data-bearing nodes of the report percentile) and
`cache_used_gb_source` (metric, statistic, window, per-node values, and the
count of nodes whose percentile sits at the series max, where the figure is a
lower bound).

### Added — `--source ec2` now writes the full output set (#205, defect 3)

The EC2 path stopped after collection and printed that the sizing report,
summary and Cost Estimator CSV were "not yet generated". It now writes the same
files as the Atlas path: `<cluster>-14d-sizing-report.json`,
`<cluster>-14d-sizing-summary.md`, `cost-estimator.csv`, and (with `--compat`)
`operator_usage.json`. `runtime.log` now sits in the cluster directory, so it is
included in the handoff zip, as on Atlas.

The report is built by the same writer as the Atlas one, from an adapter over
the EC2 sources, and records where each section came from (`source: "ec2"`,
`metric_sources`); the summary prints those sources at the top.

- **CloudWatch, full window, per instance:** total CPU (`cpu.total_utilization_pct`,
  a new field: CloudWatch has no user/kernel split, so it is not mapped onto
  `user_normalized`); read/write IOPS, latency and queue depth summed over all
  attached EBS volumes. EBS publishes 1-minute data points, so IOPS is the
  5-minute `Average` divided by 60.
- **serverStatus on each member, `--samples` window:** operations per second,
  connections, resident/virtual memory, replication lag. Each member is reached
  with a direct connection using the URI's credentials; a member that cannot be
  reached is listed in `unsampled_members` and still reported from CloudWatch.
- **dbStats:** data, storage and index size.
- **Sharded clusters:** the mongos is reported as a `SHARD_MONGOS` process with the
  cluster-wide operation rates, and each shard member as `SHARD_PRIMARY` /
  `SHARD_SECONDARY` when the URI's user also exists on the shards (users
  created through mongos are not replicated to them). Otherwise the members
  are `SHARD_MEMBER`, reported from CloudWatch, and listed in
  `unsampled_members`. Replication lag is read from each shard's primary.
- No EC2 source exists for system memory, swap, cache percentiles, tickets,
  query targeting or oplog rate; those fields stay empty rather than estimated.

`collstats.json` also carries `cache_sampled_gb` (max WiredTiger
`bytes currently in the cache` over the `--samples` span, with
`cache_sampled_gb_source`). It uses its own name, and the sampled figure is not
written into the report's `cache_used_bytes`, so it cannot be mistaken for the
Atlas windowed percentile. `mongo_sampling.json` gains a `members` list
(additive).

### Fixed — `--source ec2` compatibility scan on sharded clusters

The scan connected only to shard members, which reject a user created through
mongos, so on a typical sharded cluster every node failed authentication and
no operator was classified. It now also scans the mongos, takes the headline
counts from it (the routing view the Atlas path uses), and records per-node
failures in `operator_usage.json` `nodes_with_errors` and `per_node`.

### Fixed — mongos fallback states the cache loss it actually has (#205, defect 4)

The docstring said only `max_bytes_configured` was lost; the writer emits
`wt_server_caches: {}`. The docstring now matches, and the output carries
`wt_server_caches_unavailable` with the reason.

### Fixed — `_id_` index never reported as redundant (#210)

Prefix redundancy flagged `_id_` whenever another index started with `_id`.
The three copies of the redundancy check are now one function, which never
flags `_id_`, unique indexes (they enforce a constraint), or sparse and partial
indexes (they cover a different set of documents), and compares indexes only
within the same shard. Unique is now recorded on index records.

### Changed — Compatibility checks use compat-tool's default version (#211)

The operator scan passed `--version 8.0` to compat-tool. It now calls
compat-tool without `--version`, so it checks against the latest version that
compat-tool supports. The version is read from compat-tool's `--help` and used
only for labels. **The output file is renamed from `compat-8.0.txt` to
`compat-<version>.txt`** (for example `compat-8.0.3.txt`). `operator_usage.json`
`target_version` and the index compatibility heading carry the same value.
Printed guidance no longer pins `--version 8.0`.

## [2.5.3] — 2026-11-11

### Fixed — Profiler unsupported-operator list updated for DocumentDB 8.0.3

The EC2 profiler cross-reference (`_EC2_DOCDB_UNSUPPORTED_OPERATORS`) flagged
operators that DocumentDB already supports, so common operators such as `$lookup`,
`$expr`, and `$merge` were reported as unsupported. The list now holds only the
operators still unsupported in DocumentDB 8.0.3: `$where`, `$function`,
`$accumulator`, and `$documents`. Removed 14 operators supported since 8.0, three
supported since 8.0.2 (`$facet`, `$graphLookup`, `$bucketAuto`), and `$mapReduce`,
which is a command rather than a `$` operator and never matched the scan.

## [2.5.2] — 2026-11-11

### Fixed — Sizing report now shows the history actually observed (#209)

When a cluster had less history than the requested `--period`, the report and
summary still labeled the output with the requested period (for example
"Period: P14D" for about two days of data). The JSON report now carries an
`observed_window` object (`start`, `end`, `days`) computed from the datapoint
timestamps; `days` includes the last granularity step, so 7 daily points at
`P1D` count as 7 days. The markdown summary prints both the requested and the observed
period, and adds a warning when less than 90% of the requested span was returned.
`period` keeps its previous meaning (the requested value).

## [2.5.1] — 2026-11-10

### Fixed — Compression sampling dictionary size now matches DocumentDB

`_sample_compression_ratio` trained its zstd dictionary at 64KB
(`train_dictionary(65536, ...)`). DocumentDB uses a 4KB dictionary, and the
compression-review metadata already reported `dictionarySize: 4096`. The
oversized dictionary overstated the projected compression ratio. Training now
uses 4096 bytes. ([#223](https://github.com/awslabs/amazon-documentdb-tools/issues/223))

## [2.5.0] — 2026-09-30

Interoperability and correctness fixes on the Cost Estimator CSV, plus two
recorded-but-discarded measurements now surfaced. Raised from field use after
sizing two production Atlas clusters.

### Fixed — Cost Estimator CSV header now matches sizing-tool

The CSV could not be uploaded to the DocumentDB Cost Estimator: the estimator
matches columns by name, and all 14 headers differed from what it expects.

`migration/sizing-tool/sizing.py` already emits the accepted header, and the two
tools are interchangeable inputs to the same estimator — `sizing-tool` writes
defaults for the six workload columns and instructs the user to edit them by
hand, this tool measures them. They should therefore agree byte for byte, and now
do. Values, units, float formatting (`.4f`), working-set defaults (100 index / 10
data) and `SLNo` numbering already conformed; only the header strings changed.

Descriptive headings carrying units (`Total Index Size (GiB)`,
`Avg Doc Size (Bytes)`) are gone as a result. The units they documented now live
in a column-contract table in the README.

Also repointed the README at the same estimator URL `sizing-tool` uses. The two
tools previously named different calculators.

### Fixed — Compression_Ratio no longer emits WiredTiger's on-disk ratio

`Compression_Ratio` means "projected zstd ratio on DocumentDB". When
`compression-review` produced no value for a collection, the column fell back to
`collStats.size / collStats.storageSize`, which is WiredTiger's on-disk ratio. The
two answer different questions and are not comparable: measured side by side on
one production cluster, one collection read 5.05 on disk against a measured 8.6
zstd, another 4.30 against 2.19.

On small collections the fallback also collapses, because a few bytes of data
occupy a fixed minimum extent — 5 documents of 174 bytes against a 32 KiB
allocation yields 0.03, and enough of those round to `0.0000`. A ratio below 1
claims compression inflated the data, which the estimator rejects, so a single
such row blocked the entire upload. On the run that surfaced this, 888 of 1,190
rows were below 1 and 243 were exactly zero.

New preference order, every source a zstd measurement:

1. `compression-review`'s `projectedCompRatio`
2. this tool's own zstd sample, already recorded in `collstats.json` and
   previously unread at this point
3. `DEFAULT_ZSTD_RATIO`

Any value below 1 is rejected at each step rather than emitted.

On the run that surfaced this, the new order resolved 1,080 of 1,190 rows from the
zstd sample and 110 from the default, with no remaining value below 1. Note the
zstd sampler takes up to 100 documents, so on small collections the sample is
shallow — 777 of those 1,190 were sampled on fewer than 10 documents. That is
pre-existing sampler behaviour rather than a change here, and a shallow sample of
real documents is still a zstd measurement; small collections also contribute
little to total storage. No minimum-sample guard was added, because falling back
to a blanket default would discard more information than it protects.

### Added — index_analysis.json reports the deduplicated removable set

`unused_indexes` and `redundant_indexes` are overlapping sets, so summing them
double-counts every index that is both. On the two clusters that surfaced this the
overlap was 72 of 2,809 and 54 of 1,349, overstating reclaimable index space by
7.6% and 2.6%.

Three fields added to both the replica-set and sharded writers:
`removable_indexes` (the union), `removable_index_bytes`, and
`unused_and_redundant_overlap`. The existing counters are unchanged.

### Fixed — Atlas tier and region resolved from the payload shape actually returned

Pre-existing, and independent of the feature below. The preflight read the tier from
`replicationSpecs[0].regionConfigs[0].electableSpecs.instanceSize`, a path that does
not exist in the Atlas API version `HEADERS` pins (`2023-01-01`). Under that version
`replicationSpecs[0]` carries `regionsConfig` (a dict keyed by region) and the tier
lives in top-level `providerSettings.instanceSizeName`. The lookup therefore raised
and was swallowed by a bare `except: pass`, so every Atlas run printed:

    OK: Cluster 'x' found. Type: REPLICASET, Tier: ?, Region: ?, State: IDLE

Both shapes are now tried, newer first, so this survives a future `HEADERS` bump:

| API version | tier | region | node count |
|---|---|---|---|
| `2023-01-01` | `providerSettings.instanceSizeName` | `providerSettings.regionName` | `replicationSpecs[0].regionsConfig[<region>].electableNodes` |
| `2023-02-01`+ | `...regionConfigs[0].electableSpecs.instanceSize` | `...regionConfigs[0].regionName` | `...electableSpecs.nodeCount` |

The `except` now logs rather than passing silently, and an unresolved tier prints an
explicit warning instead of recording `?`. Which branch was taken is recorded as
`cluster_profile.payload_shape` so a future shape change is diagnosable from the
artifact alone.

Verified live against an M10 replica set: preflight went from `Tier: ?, Region: ?`
to `Tier: M10, Region: US_EAST_1`.

### Added — Atlas cluster shape recorded in the report

Instance size, cluster type, region, electable node count, MongoDB version, state
and backup flag were read from the Atlas Admin API during preflight, printed once
and discarded. They now appear as `cluster_profile` in the sizing report JSON and
as a header line in the sizing summary.

Instance size is what turns a measured connection count into a utilization figure,
since Atlas exposes no `CONNECTIONS_PERCENT` metric (`connections.utilization_pct`
was removed in 2.4.0 for that reason). It is also needed to size migration tooling
against the source cluster.

`--source ec2` already recorded per-node `instance_type` in `ec2_instances.json`;
this closes the equivalent gap on the Atlas path.

## [2.4.0] — 2026-09-14

Addresses the review on [awslabs/amazon-documentdb-tools#201](https://github.com/awslabs/amazon-documentdb-tools/pull/201).

### Renamed — atlas_metrics.py is now metrics_collector.py

The tool began Atlas-specific and gained a self-managed-MongoDB-on-EC2 source in
v2.1.0, so the Atlas-specific name no longer described it. The script, its
logger name, its MongoDB `appname` strings, its temp-directory prefix, and the
default output directory name (`metrics-collector-<timestamp>`) all follow.
Every flag is unchanged; only the script filename differs at the call site.

### Fixed — one documented compression-ratio default instead of four

Four fallback compression ratios disagreed with each other, and two of them sat
adjacent in the same rendered table. The Markdown sizing summary printed the
label `~3.5:1 (estimated conservative default)` and then divided by `5` on the
next line, so the figure shown was about 30% below what its own label implied.
The JSON report divided by `5` while the Cost Estimator CSV used `3.5`, so the
two artifacts disagreed for the same cluster.

Replaced with a single module-level `DEFAULT_ZSTD_RATIO = 3.5`, used at all five
sites. `3.5` was chosen rather than `5` because estimated size is data size
divided by the ratio, so a higher ratio produces a smaller instance
recommendation. Understating compression oversizes, which is the safe direction
for a sizing tool. This value is a fallback only; a real sampled ratio always
takes precedence.

### Fixed — one ISO 8601 period parser instead of two disjoint ones

`_period_days()` handled days, hours, minutes and weeks but not years.
`period_to_start()` handled days and years but not hours, minutes or weeks, and
silently substituted **30 days** for anything it could not parse. A run with
`--period PT12H` therefore asked the Atlas API for a 30-day window while the
retention guard evaluated half a day, and neither reported a problem.
`period_to_start()` also matched with an unanchored pattern, so `P14DFOO` parsed
as 14 days.

`period_to_start()` now delegates to `_period_days()`, which is the single
parser and handles `P<n>Y`, `P<n>W`, `P<n>D`, `PT<n>H` and `PT<n>M` with
anchored patterns. An unparseable period raises instead of defaulting, and
`main()` validates `--period` before any API call so the failure is a clean
usage error rather than a mid-collection traceback.

### Fixed — 11 report fields could never populate

`generate_report` requested 16 metric names that `PROCESS_METRIC_BATCHES` never
asked the Atlas API for. Five were disk metrics that resolved anyway, because
the separate `/disks` call deposits them in the same batches dictionary. The
other 11 always resolved to null, and two more (`cpu.steal`, `cpu.iowait`) were
hardcoded `None`. Confirmed against 14 previously delivered reports: `kernel`,
`iowait`, `steal`, `virtual` and `swap_used` were null in all 42 occurrences.

`wiredtiger.cache_fill_ratio_pct` is the most consequential of these. It is a
working-set signal and it had never carried a value on the Atlas path.

Every name was verified against the live Atlas Admin API before being added,
because Atlas rejects an unknown metric name with `HTTP 404
INVALID_METRIC_NAME` for the **entire batch** rather than omitting the one name.
Results:

| Requested name | Verdict | Action |
|---|---|---|
| `PROCESS_CPU_KERNEL` | valid | added to `cpu` |
| `SYSTEM_CPU_IOWAIT`, `SYSTEM_CPU_STEAL` | valid | added to `cpu`, replacing hardcoded `None` |
| `MEMORY_VIRTUAL`, `SWAP_USAGE_USED`, `EXTRA_INFO_PAGE_FAULTS` | valid | added to `memory` |
| `CACHE_FILL_RATIO`, `TICKETS_AVAILABLE_WRITE` | valid | added to `wiredtiger` |
| `QUERY_TARGETING_SCANNED_PER_RETURNED`, `QUERY_TARGETING_SCANNED_OBJECTS_PER_RETURNED` | valid | added to `query` |
| `TICKETS_AVAILABLE_READ` | wrong name, Atlas uses the plural `TICKETS_AVAILABLE_READS` | corrected, singular kept as a fallback variant |
| `OPLOG_SLAVE_LAG_MASTER_TIME` | valid, but **secondary members only** | new `SECONDARY_ONLY_METRIC_BATCHES`, requested by role |
| `CONNECTIONS_PERCENT` | does not exist in the Atlas API | report field `connections.utilization_pct` removed |

Collection goes from 25 metric names to 36, plus 3 requested only on
secondaries. The replication-lag family is role-gated because a primary exposes
136 measurement names and a secondary 139, and the three-name difference is
exactly `OPLOG_SLAVE_LAG_MASTER_TIME`, `OPLOG_REPLICATION_LAG_TIME` and
`OPLOG_MASTER_LAG_TIME_DIFF`. Requesting them against a primary would 404 the
whole `replication` batch and degrade `OPLOG_RATE_GB_PER_HOUR` to an individual
call on every run.

Validated end to end against a 3-node Atlas replica set: all 12 previously-null
fields populate on all 3 nodes, `replication.lag_sec` populates on the 2
secondaries and is correctly absent on the primary, and the control metric
`cpu.user_normalized` is unchanged.

### Documentation

- README restructured into two self-contained per-source sections, `## Atlas`
  and `## Self-managed MongoDB`, each with its own prerequisites, installation,
  preflight, run examples, options table and output description. Previously the
  Atlas path occupied seven top-level `Step N` headings and the EC2 source was
  appended at the end, so an EC2 reader passed roughly 290 lines of Atlas API
  key setup before reaching their own instructions.
- `--source`, `--aws-region` and `--samples` now appear in an options table
  rather than prose only, marked EC2-only.
- `--all` is documented as implicitly setting `--granularity PT5M --period P14D`
  and overriding explicit values for those two flags.
- `PT10S` carries its M40+ restriction in the options table, not only in the
  retention table.
- The `Known Limitations` heading no longer claims v2.0.0 while the document
  header says otherwise.
- Retitled `MongoDB Metrics Collector` and the stale `Current version: 2.1.0`
  corrected.

### Also

- Two stale `v2.1.0-dev` version strings removed, one of them in user-facing
  stdout on the `--source ec2` path ("Those shared outputs land in a subsequent
  v2.1.0-dev commit"). Found by the `--source ec2` smoke run at v2.4.0.

### Known issue, not addressed here

`cpu.user_normalized` is fed by `PROCESS_CPU_USER`, which is not normalized.
Atlas exposes `PROCESS_NORMALIZED_CPU_USER` separately. Delivered reports show
this field at values above 100 (`avg 322.74`, `p95 583.16` on one cluster),
which is only coherent as an un-normalized sum across cores. Renaming the field
or changing the metric behind it would make new reports non-comparable with
those already delivered, so it is left alone and recorded here.

## [2.3.1] — 2026-08-27

### Fixed — sizing summary crash on sharded clusters

`generate_report` aborted with `AttributeError: 'NoneType' object has no
attribute 'get'` when run against a sharded cluster (mongos topology), so no
`*-sizing-summary.md` was written and the `## Index Compatibility` section
(appended after the scan) never rendered. The JSON artifacts and the handoff
zip were still produced, and `_Step` isolation reported partial success
(exit 2), so the failure was easy to miss.

Root cause: `_generate_sizing_summary_md` reads node metrics with
`X.get(KEY, {})`, which returns the `{}` default only when KEY is absent. On a
sharded topology some processes (the mongos and config nodes) yield a metric
value that is present but `None` (from the internal `_s()` helper), so the `{}`
default never applied and the chained `.get()` on `None` raised. The first hit
was `ops.get("query", {}).get(pk, 0)`.

Fix: guard every unguarded-chained accessor with `(X.get(KEY) or {})` across the
operations, storage, sizing-hints, and connections sections, and coerce
`total_writes_pct` to a number. On replica-set input the guards are no-ops --
verified byte-identical rendering across four production replica-set reports.
Validated end to end against a sharded Atlas cluster (mongos): summary renders,
exit 0, Index Compatibility section appended.

## [2.3.0] — 2026-08-24

### Added — index compatibility scan via amazon-documentdb-tools index-tool

`--compat` now also runs an index compatibility scan. Previously the tool only
checked operator/API compatibility via `compat-tool/compat.py`; index
definitions were never checked against DocumentDB, so unsupported index types
were invisible in every run.

The scan is two delegated subprocess calls, in both the atlas and ec2 paths:

1. `index-tool --dump-indexes` — the tool decides what to dump and in what shape
2. `index-tool --show-issues` — the tool applies every compatibility rule

No classification logic is reimplemented here. A rule added upstream is picked
up with no change to this script. Reconstructing mongodump metadata from our own
derived fields was considered and rejected: it requires synthesizing markers
such as `textIndexVersion`, and a marker we invented cannot validate a rule
about that marker.

New artifacts per cluster:

- `index_compat.json` — flattened findings with scope (database / collection /
  index), issue type, and detail, plus the raw upstream report
- `index_metadata/` — the dump itself, in mongodump format. Durable ground
  truth: re-scannable later without re-contacting the customer
- `index_specs.json` — `list_indexes()` output verbatim, serialized with
  `bson.json_util` so BSON types inside `partialFilterExpression` survive as
  Extended JSON rather than being flattened by `str()`

New flag `--index-compat-from DIR` re-classifies a stored `index_metadata/`
directory with no cluster connection. Use it to re-evaluate past runs after
amazon-documentdb-tools adds a rule.

### Added — index findings rendered into the sizing summary

`*-sizing-summary.md` gains an `## Index Compatibility (DocumentDB 8.0)` section
listing the count by issue type and a per-finding table (scope, namespace, index,
issue, detail), capped at 50 rows with a pointer to the JSON beyond that.

This exists because the summary markdown is the artifact that actually gets
read. In one engagement `index_analysis.json` carried `{"_fts": "text"}` for
weeks and nobody saw it — collected, stored, and never surfaced.
Note the summary previously rendered no compatibility content at all, not even
operator compat; this is the first.

The section is appended after `_run_index_compat_scan` rather than emitted inside
`_generate_sizing_summary_md`, because the summary is written during
`generate_report`, which runs before the scan. Appending avoids reordering the
pipeline. It is idempotent (skips when the heading already exists) and no-ops
when no summary is present, which is the `--source ec2` case.

An incomplete-coverage verdict renders as a blockquote warning at the top of the
section, above the counts, naming the likely privilege cause and the roles that
fix it. A run missing a whole database reports 1 finding where the truth is 6,
so the count must never appear without that qualifier.

### Added — coverage guard on the index scan

MongoDB's `listDatabases` does not error for a user without cluster-wide
privilege. It returns only the databases that user is authorized on, and the
dump still exits 0. Measured 2026-08-24 on a lab replica set: a
`readWrite`-on-one-database user dumped 1 of 2 databases, missing 9 collections
carrying unsupported indexes, with no error and no non-zero exit.

Exit status therefore cannot establish coverage. `index_compat.json` now carries
a `coverage` block that cross-checks the dumped namespace set against the
namespaces `collStats` observed in the same run, and reports
`complete: true | false | null` with the count of anything missing. An
incomplete scan is logged at error level and flagged in the stdout banner. The
scan raises rather than writing a degraded report, because a reader cannot
distinguish "no unsupported indexes" from "we were unable to look".

### Fixed — compression sampling silently disabled outside the repo layout

`generate_sizing_csv` located `compression-review.py` at
`Path(__file__).parent.parent` only. For a script placed in a home directory —
the normal customer case — that resolves to `/home/amazon-documentdb-tools`,
which does not exist, so the run fell through to the per-collection collStats
ratio. That fallback underestimates DocumentDB Zstandard and oversizes the
target. The message was a single informational line in a long run.

Fixing the path exposed a second failure in the same code: `compression-review`
writes its CSV to the current working directory, so under SSM Send-Command,
cron, or a systemd unit it raised `PermissionError` and fell back again. The
call now runs inside a temporary directory, making the result independent of how
the tool was invoked.

Measured on Atlas `cluster-testing`: before, `compression-review.py not found`;
after, `Compression ratios for 14 collections`.

### Fixed — compat scan clone target not writable

The atlas `--compat` path cloned amazon-documentdb-tools to
`Path(__file__).parent.parent`, which is `/home` for a script in a home
directory. Clone failed with `Permission denied` and the whole compat step was
lost (recorded by `_Step`, exit 2). It now uses the shared resolver, which
clones into the script's own directory.

### Changed — one resolver for all amazon-documentdb-tools lookups

`_resolve_documentdb_tool(subpath, auto_clone=True)` replaces four separate
locate-or-clone blocks (atlas compat, ec2 compat, compression-review, and the
new index scan). It searches `script_dir.parent`, `script_dir`, and the working
directory, clones into `script_dir` when absent, and raises with remediation
steps instead of returning `None`. Net effect: ~70 lines of duplication removed,
and a clone-path change is now a one-line edit rather than a four-site edit.

### Validated

End-to-end on both sources, against a seeded matrix of
unsupported shapes (hashed, compound text with a scalar prefix, pure text as a
negative control, wildcard `$**`, 2dsphere, capped collection, partial filter
carrying an ObjectId, key direction `2`):

- Atlas `cluster-testing` (MongoDB 7.0.40, replica set): 7 findings, coverage
  14/14 complete
- EC2 self-hosted `rs0` (MongoDB 7.0.37, replica set): 6 findings, coverage
  14/14 complete
- `--index-compat-from` against the stored dump reproduced the live result
  exactly, including the coverage verdict
- Pure text index correctly not flagged; compound text index flagged with the
  offending scalar key named

Known gap, unchanged by this release: index-tool does not check key direction
values other than `1` / `-1`. A direction of `2` is legal in MongoDB and was
observed in customer data; whether DocumentDB accepts it is untested.

## [2.2.0] — 2026-07-30

### Changed — `--compat` auto-clones amazon-documentdb-tools when missing

The `--compat` code path in versions ≤ 2.1.0 called `input()` to prompt the
operator before cloning `amazon-documentdb-tools`. In non-interactive shells
(nohup, SSM Send-Command, background jobs, CI), `input()` raised `EOFError`
immediately with an essentially empty string, producing a useless runtime.log
entry: `ERROR compat scan (8.0):  (0.1s)`.

Real-world impact: observed on a customer cluster in July 2026, on the first
run of the tool from a fresh runner. The operator had no diagnostic
breadcrumb — just an empty error and a 0.1s elapsed time.

**Change:** the tool now auto-clones the repo when `--compat` is set and the
repo isn't already present locally. Design rationale:

- `--compat` is the operator's affirmative request for the compat scan.
- `amazon-documentdb-tools` is the official AWS-labs repo that implements the
  scan, not a random third-party dependency.
- A separate consent gesture ("Clone this repo?") was noise that broke
  silently in the exact scenario where it was supposed to help.

If `git clone` itself fails (git not on PATH, network unreachable, disk full),
the tool now emits a clear `RuntimeError`:

```
Automatic clone of amazon-documentdb-tools failed (git exit N): <stderr>
The compat scan requires this repo. To recover:
  1) Verify `git` is on PATH: `git --version`
  2) Verify network reachability to github.com
  3) Or pre-clone manually before re-running:
       git clone https://github.com/awslabs/amazon-documentdb-tools.git '<path>'
```

### Removed — interactive `input()` prompt in the `--compat` path

Never released via the tag pipeline; short-lived `--auto-clone-tools` flag from
the internal 2.1.1 iteration is also removed since auto-clone is now the
default. If you had a pipeline invocation that included `--auto-clone-tools`,
drop the flag — behavior is identical.

### Backwards compatibility

- **Runs where the repo is already cloned:** zero behavior change.
- **Runs without `--compat`:** zero behavior change.
- **Runs where the repo is missing and `--compat` is set:** used to prompt (in
  a TTY) or crash silently (headless); now auto-clones and proceeds.
- **The rare user who wanted to answer "no" to the prompt:** don't pass
  `--compat`. Or omit the flag and run compat.py manually.

## [2.1.0] — 2026-07-28

### Added — `--source ec2`: consolidated ec2_metrics.py into atlas_metrics.py

Single tool now handles two source topologies. Backwards-compatible: existing
Atlas invocations require no changes (default `--source atlas`).

```bash
# Atlas (existing behavior, unchanged)
python3 atlas_metrics.py --all --compat --uri "mongodb+srv://..." --cluster <name>

# Self-managed MongoDB on EC2 (new)
python3 atlas_metrics.py --source ec2 --compat \
    --uri "mongodb://user:pass@node1:27017,node2:27017,node3:27017/?replicaSet=rs0" \
    --cluster <name> --aws-region us-east-1
```

**What `--source ec2` does:**

- 6-gate preflight (MongoDB reachable + clusterMonitor role + AWS creds valid +
  ec2:DescribeInstances + cloudwatch:GetMetricData + region consistency +
  compat version check)
- Discovers EC2 instances hosting each MongoDB member via
  `rs.status()` / `sh.status()` → private IPs → `ec2:DescribeInstances`
- Pulls 14 days of CloudWatch metrics for EC2 (CPU, network) + EBS (IOPS,
  latency, queue depth) across all discovered instances
- 60-second `serverStatus` delta sampling on the primary
- Full `collStats + $indexStats` via the shared mongos-aware collector (v2.0.2
  fix reused — sharded EC2 clusters use mongos-aggregated collstats correctly)
- Optional `--compat` scan via amazon-documentdb-tools (per-node --file mode)
- Auto-zip handoff bundle

**IAM requirements for `--source ec2`:**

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

**Additional dependencies for `--source ec2`:** `boto3` (lazy-imported — Atlas
users don't need it installed).

**`--source onp` (on-premises):** stub added. Raises NotImplementedError with a
clear "planned for future release" message. Delivery gated on the first
customer engagement that needs it.

### Added — `--samples N` for `serverStatus` variance sampling

New optional argument (default `1`). Each sample is a 60-second `serverStatus`
delta. Use `--samples 3` or `--samples 5` for variance analysis on quiet
workloads. Same behavior as the same-named argument in the retired
`ec2_metrics.py`.

### Added — `--aws-region`

New optional argument. Only used when `--source ec2`. Auto-detected from
environment variables (`AWS_REGION`, `AWS_DEFAULT_REGION`), boto3 session
config, or EC2 IMDSv2 (in that order) if omitted. Required if none of those
sources can identify a region.

### Deprecated — standalone `ec2_metrics.py`

The standalone `ec2_metrics.py` script is now superseded by
`metrics_collector.py --source ec2`, and is retired. Use
`metrics_collector.py --source ec2` going forward.

Reason for consolidation: ~70% of the code was already shared logic (collstats,
compat scan, sizing summary MD, cost estimator CSV, auto-zip, compression
sampling, BSON key-type scan, prefix-subset index redundancy detection). The
v2.0.2 mongos-aggregated collstats fix and v2.0.3 step isolation had to be
double-maintained. Consolidation eliminates that maintenance debt. Verified
2026-07-27 across four topology axes: Atlas RS + Atlas sharded + EC2 RS +
EC2 sharded (2 shards x 3-node replica sets, plus config servers and a mongos).

### Fixed — namespace pre-discovery for the shared collstats collector

`_collect_collstats_via_uri()` early-exits on empty `namespaces` argument.
The atlas source path populates namespaces from the Atlas API metric response;
the ec2 source path had no equivalent discovery step, so the shared collector
was called with `namespaces=[]` and silently produced no output — missing
`collstats.json` + `index_analysis.json` from `--source ec2` runs.

**Fix:** the ec2 pipeline now runs
`client.list_database_names()` + `list_collection_names()` (filtering
`admin`/`local`/`config` + `system.*`) before calling the shared collector.
Caught during step 9 of the 2026-07-27 validation run. No change to the atlas
source path.

### Version scheme note

Additive change (default source unchanged, existing invocations unchanged),
hence minor bump v2.0.3 → v2.1.0. The rename to `assessment_metrics.py` — when
it happens, on `--source onp` shipping or after ~30 days of stable v2.1.x with
zero critical bug reports — will be the v3.0.0 (or fresh v1.0.0 under the new
name) cut.

## [2.0.3] — 2026-07-22

### Fixed — sizing-summary MD generation crashed on collections with empty `cursor_stats`

Reproducer: a run against a customer's sharded Atlas cluster produced a valid
`sizing-report.json` but no `sizing-summary.md`. The runtime log ended with:

```
14:59:57 INFO START generate_report 14d
14:59:57 ERROR ERROR generate_report 14d: Cannot specify ',' with 's'. (0.0s)
```

Root cause: in the "Per-Collection Workload" render (section 10 of the summary
MD), a fallback string was passed into a numeric format specifier.

The renderer takes the detailed cursor-column branch when
`any(c.get("cursor_stats") for c in colls)` is true — i.e. as soon as one
collection has populated cursor stats. It then iterates ALL collections. For
collections whose `cursor_stats` came back as an empty dict `{}` from the
Atlas sampling stage, `cur.get('insert_calls', '-')` returns the literal `'-'`,
which the adjacent `:,` thousands-separator format spec rejects with
`ValueError: Cannot specify ',' with 's'`. This aborts MD generation for the
entire cluster, even though the JSON report is fully written.

On the failing customer run, 4 of 739 collections had `cursor_stats: {}` —
enough to trigger, small enough to slip past casual testing on smaller
clusters. Empty `cursor_stats` typically appears on idle collections where
the Atlas sampling window returned no cursor telemetry.

**Fix:** small local helper `_n(x)` inside the render function that emits
`f"{x:,}"` for numeric input and `"-"` otherwise. This preserves the
"unsampled" signal (`-`) rather than collapsing to a misleading `0`, which
would be visually indistinguishable from a real zero-ops row.

Only affected the per-collection workload table (2 lines of formatting). No
change to JSON output, no change to any collection or sizing logic. All
existing runs re-render cleanly.

### Added — pipeline-level step isolation (defense in depth)

Before this release, a crash in the sizing-summary MD render also blocked
every downstream artifact — cost-estimator CSV, compat-8.0.txt,
operator_usage.json, and the auto-zip handoff bundle. In the customer report
above the entire run took ~2 hours (14-day P5M collection on a 3-node Atlas
cluster) and the cursor_stats crash at the very last mile wiped out 4 of the
5 output artifacts. The raw sizing-report.json was produced (it's written
before the MD render), but the customer received an unusable output folder.

Root cause: `main()` was a serial sequence of `with _Timer(...)` blocks. The
`_Timer` context manager logged exceptions but re-raised them, so a crash in
any step propagated up and skipped the rest.

**Fix:** added a `_Step` context manager (same shape as `_Timer` but
catches exceptions, records the failure, and returns `True` from `__exit__`
so downstream steps still run). Converted the four downstream artifact
steps to `_Step`:

- `generate_report` (writes sizing-summary.md AND writes the raw
  sizing-report.json — the JSON is written first, so even if the MD render
  crashes the JSON survives)
- `generate_sizing_csv` (writes cost-estimator.csv)
- `compat scan (8.0)` (writes compat-8.0.txt and operator_usage.json)
- `auto-zip output` (bundles the whole cluster directory)

Kept `_Timer` semantics (hard-fail on error) for `collect_metrics`. That
step is foundational — if the underlying data collection fails there is
nothing to work with, and downstream artifact generation would be
meaningless.

When any step fails, `main()` now prints a partial-success summary listing
which steps failed and their errors, and exits with code 2 so shell scripts
and CI can distinguish "completed cleanly" (exit 0) from "completed with
missing artifacts" (exit 2). Foundational failures still raise unhandled
and exit 1 with a Python traceback.

Net effect: a future bug of the same class as the cursor_stats crash — or
any downstream failure Atlas can throw at us (subprocess timeout, disk full
during zip, transient MongoDB connection drop during compat sampling) —
degrades the run to a partial-success output instead of an empty output.
The customer gets every artifact the tool can still produce, and the
partial-success summary tells them exactly what to rerun.

## [2.0.2] — 2026-07-21

### Fixed — compat scan behavior on PrivateLink and replica-set clusters

Previous versions delegated compatibility scanning to `compat.py --uri` from
amazon-documentdb-tools. That upstream tool has two limitations that surfaced
during customer engagements:

1. **`ensureDirect()` forces `directConnection=True`** on the pymongo client and
   pins the target to `parsedUri['nodelist'][0]` — the first host returned by
   the SRV resolution.
2. **On replica sets, `nodelist[0]` is non-deterministic** across resolutions. A
   scan could land on a secondary and report "No unsupported operators found"
   even when the primary's `serverStatus.metrics.aggStageCounters` showed
   dozens of unsupported ones. We reproduced this: scanning a secondary
   returned 7 basic operators with 0 unsupported; scanning the primary of the
   same cluster returned 22 operators with 5 correctly flagged.
3. **On clusters with load-balanced endpoints** (some Atlas PrivateLink setups,
   any `loadBalanced=true` URI), the forced `directConnection=True` gets
   rejected at the NLB with `[Errno 9] Bad file descriptor` — a socket-level
   EBADF from mid-handshake rejection — and the scan returns zero coverage.

Neither behavior can be fixed by changing how atlas_metrics calls `compat.py`.
Whatever URI you pass, compat.py rewrites it into a direct-connect URI targeting
the first resolved host.

**New approach in v2.0.2** — sidestep the compat.py `--uri` mode entirely:

1. Connect via pymongo using the customer URI (standard driver behavior, works
   in PrivateLink, sharded, and replica set topologies).
2. Discover the primary explicitly via `hello()` and sample `serverStatus` from
   the primary using `ReadPreference.PRIMARY` (guarantees deterministic
   coverage on replica sets).
3. Extract `metrics.aggStageCounters` and `metrics.operatorCounters` — the
   same source data compat.py reads.
4. Filter out zero-count entries (MongoDB pre-registers all known operators
   with count=0; keeping them would produce false-positive unsupported flags).
5. Dump the executed operator names to a temp file and delegate classification
   to `compat.py --file` — the offline mode that has no directConnect
   requirement.
6. Merge compat.py's supported/unsupported classification with the real runtime
   execution counts from serverStatus.

Result: compat scan works reliably regardless of network topology, samples the
primary deterministically, and produces the same unsupported-operator list
compat.py's `--uri` mode would produce on a healthy setup — with additional
impact data (execution counts and percentages) that neither mode surfaced
before.

### Added

- **`operator_usage.json`** — new structured, machine-readable artifact
  generated alongside `compat-8.0.txt`. Contains a `summary` block with
  `unsupported_execution_pct`, `unsupported_executions`, `total_executions`,
  and per-operator execution counts. Downstream sizing analysts can now answer
  "how much of the workload is impacted by unsupported operators?" directly
  from JSON instead of parsing text.
- **Topology metadata in output.** Both `compat-8.0.txt` and
  `operator_usage.json` now include `topology` (`replica_set` or `sharded`)
  and `sampled_from` (primary hostname or "mongos"). On sharded clusters, the
  `coverage_note` field explicitly documents that operators evaluated only
  shard-side may not surface via mongos sampling, and points to
  `compat.py --directory` as a complementary offline scan.
- **Impact-tiered output section in `compat-8.0.txt`** — the runtime execution
  count table now groups operators as `UNSUPPORTED IN DOCUMENTDB` (with total
  execution count and workload percentage) and `SUPPORTED IN DOCUMENTDB`, so
  a customer-facing reader sees migration risk at a glance without reading
  the full compat.py output.

### Notes for upgrade

- Downstream consumers that parse `compat-8.0.txt` will still find the
  compat.py classification section unchanged; the new "Runtime execution
  counts" section is additive.
- Consumers of the compat output can migrate to `operator_usage.json` for
  cleaner programmatic access; the text file is retained for human review.
- Sharded clusters now emit a coverage-caveat header in `compat-8.0.txt`.
  Sizing reports for sharded clusters should mention that a complementary
  offline scan via `compat.py --directory` against source code is advisable.
- No change to any other output artifact (sizing, collstats, index_analysis,
  cost-estimator CSV, per-node measurement JSONs, zip bundle).

## [2.0.0] — 2026-07-02

### Breaking changes

- **`--uri` and `--cluster` are now required.** Previously optional; the tool would try (and often fail) to auto-resolve. Running without both now returns a clear argparse error.
- **`--all` mode window changed from 30 days to 14 days.** Atlas retention at PT5M granularity is 14 days; days 15-30 were silently coarser rollups presented as PT5M buckets, biasing P95 estimates low. The 14-day window returns accurate data.
- **Output filename pattern changed** from `<cluster>-30d-sizing-summary.md` to `<cluster>-14d-sizing-summary.md` to match the accurate window.
- **`zstandard` is now a required dependency.** Previously optional with a 5:1 fallback ratio; the fallback was overly optimistic (real Atlas Snappy → DocDB Zstd is ~3-4:1). Missing zstandard now falls back to 3.5:1 with a prominent warning.

### Added

- **Mid-run authentication failure detection.** All 6 mid-run pymongo client opens (post-preflight) wrapped with `_check_auth_error()`. If credentials rotate during the ~30-min collection (Vault, AWS Secrets Manager auto-rotation, manual password change), the tool detects it, prints actionable guidance ("Use a static atlasAdmin user for the run window, or ensure TTL > 45 min"), preserves partial output, and exits with code 2. Prevents cryptic mid-run crashes with no context.
- **Per-cluster output zip.** At end of run, packages the `<cluster>/` output directory into `<output>/<cluster>.zip` (typical size 200-500 KB, ~10x compressed). One-file handoff for customers — email/upload the zip directly instead of tarring manually.
- **Preflight checks (5 gates, ~10s).** Validate credentials, cluster existence, DB user role (`serverStatus` probe), URI reachability, topology match, and MongoDB version (if `--compat`) BEFORE the 30-min collection. Prevents wasted runs.
- **Paused cluster detection.** Fails fast if the target cluster's `paused` field is true, with resume instructions.
- **DB user permission check.** Preflight probes `serverStatus` and reports the exact role gap (`atlasAdmin` or `clusterMonitor` + `readAnyDatabase`).
- **Typo suggestions.** Uses `difflib.get_close_matches` (cutoff=0.75) to suggest cluster names when `--cluster` is misspelled.
- **Period-vs-retention warning.** Warns when `--period` exceeds granularity retention (prevents the "silent rollup" bias).
- **Sharded cluster support via mongos-aggregated `collStats`.** Works universally from any network (public URI, PrivateLink, VPC Peering). No special customer network configuration required.
- **`__version__` constant** for programmatic version detection.

### Fixed

- Retention constants for `PT5M` corrected from "~30 days" to "~14 days" (was a documentation lie).
- Direct-shard code path removed — was silently broken because MongoDB rejects `collStats` on sharded collections when connected directly to a shard, regardless of network path.
- Python 3.9 f-string+backslash compatibility (pulled regex out of f-string context).

### Removed

- `--all` mode's two-window suggestion (was PT5M/P30D + PT1M/P2D). Now a single accurate window (PT5M/P14D).
- `lz4` dependency (was in requirements but never imported).

### Notes for upgrade

- Callers with scripted invocations that omitted `--uri` or `--cluster` will now fail. Update scripts to pass both explicitly.
- Output directory structure is unchanged except for the filename pattern (`14d` instead of `30d`).
- The Cost Estimator CSV format is backward compatible.

## [1.x] — before 2026-07-02

Historical versions. Not documented in this changelog.
