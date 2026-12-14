# Insurance Bublex: insurance data generator (Kafka, PostgreSQL, Oracle) with validation

Insurance Bublex is the name of the application and its web page. The container image, the Kubernetes objects and the
variables keep their names (`insurance-data-generator`, `insurance-datagen`), so nothing has to be redeployed for the name.

Generates fake insurance customers and policies (English and German locales, with deliberate data-quality defects),
writes them to **PostgreSQL**, **Kafka** (Avro + Schema Registry) and **Oracle**, and validates the whole pipeline
(brokers, Schema Registry, Connect/Debezium, Flink, governance). Ported from `ibmas-versicherungsdaten`.

```
                         ┌── CronJob (every minute, loops every 10 s) ─┐
 UI / API (2 replicas) ──┤                                             ├──► PostgreSQL ──Debezium──► insurance.bronze.*
                         └──────────── generator ──────────────────────┤                                  │
                                                                       ├──► Kafka (insurance.bronze.customers_direct, policies_direct)   Flink SQL
                                                                       └──► Oracle (optional)                  │
                                   insurance.silver.* ◄── merge/enrich ◄─────────────────────────────────────┘
                                   insurance.silver.violations, insurance.gold.customer_kpis, insurance.gold.income_by_segment, insurance.gold.customers_per_minute
```

## Demo and Expert view

The application opens on **Demo**. On the left everything to set: language, number of customers (four sizes or an exact number),
data quality (three presets, or the share of each of the four defects with a slider) and the targets (CSV files are always
written; PostgreSQL, Kafka with JSON or Avro, Oracle as switches; the gear of a target opens its address and login). On the right
the result: one button generates the dataset and sends it, the dark card shows the real numbers of the job (customers, clean,
with a defect, policies) with the downloads, five tiles show the customers per broken rule, and "Where the rows travel" shows
the way of the rows; parts that are not in use are grey. Each tile there shows two things apart, because a topic cannot tell
whose events it holds: the big number is what this run sends on (from the job and the send results: 2,000 inserts, 1,781 clean
rows per source), the line under it is measured (how much the table or topic really grew since the run started, for example
"change topic +4,022, 2,022 by others"). The others are the deletes of the table limit (`STREAM_MAX_CUSTOMERS`: every customer
removed is a delete event of Debezium) and the rounds of the scheduled stream. The page reads for up to a minute, until this
run has arrived: Flink writes its results at its checkpoints.

In Demo the rail shows Demo, Live stream, Analytics and Connections, and those pages show only what a presentation needs. The
switch **Demo / Expert** in the top bar brings back every page and every detail (Generate, Validate, History, Logs, Guide, the
scheduled stream, the repair card); opening one of those pages by a link switches to Expert by itself. The choice is kept in the
browser.

## Layout

| Path | Purpose |
|---|---|
| `app/` | FastAPI app (`api.py`), generator, sinks (`sinks/postgres|kafka|oracle.py`), `validation.py`, `cli.py` |
| `app/templates`, `app/static` | UI: Connections, Generate, Live stream, Validate pipeline, Streaming Analytics, History, Guide (plain HTML, CSS and JavaScript, no build step) |
| `openshift/datagen.yaml` | ConfigMap, ServiceAccount, PVC (RWX), Deployment (2 replicas), PDB, Service, Route, init Job, CronJob, optional Role and RoleBinding for the control of the scheduled stream |
| `openshift/connector.yaml` | Debezium connector `cfk-connect-insurance-postgres` + CDC topics |
| `openshift/flink-topics.yaml` | Direct Kafka input and canary topics; Flink SQL creates the typed outputs |
| `flink-sql/` | Silver and gold tables, merge (correct rows only), violations (rejected rows), policy enrichment, three gold aggregates from silver |
| `flink-sql/compute-pool.json` | Dedicated `insurance-sql-pool` in the `insurance-demo` CMF environment |
| `scripts/deploy.sh` | `STEP=secret|build|topics|app|connector|flink|all` |
| `scripts/flink-setup.sh` | Submits the statements to CMF (`--recreate`, `--reset-outputs` with it to delete the output topics and their schemas, `--kafka` to read the direct topics, `--infrastructure-only` for environment, catalog, database and pool) |
| `scripts/validate.sh` | Runs `python -m app.cli validate` inside a pod |
| `tests/` | pytest tests (`pytest`), no running service needed |

## Deploy on OpenShift

```bash
oc project confluent
datagen/insurance/scripts/deploy.sh            # secret, Docker Hub build and push, topics, app, connector, Flink
datagen/insurance/scripts/validate.sh          # end-to-end check
```

* **2 replicas**: Deployment with pod anti-affinity and a PodDisruptionBudget. Job state lives as files on a shared
  ReadWriteMany PVC (`datagen-output`), so any replica can serve any job. The storage class must support RWX.
* **Every 10 seconds**: a CronJob cannot run more often than once per minute. The CronJob
  `insurance-datagen-stream` therefore starts every minute and runs `stream --loop`, which generates a round every
  `STREAM_INTERVAL_SECONDS` (10) for `STREAM_DURATION_SECONDS` (50 in the manifest, 55 when the variable is not set), `concurrencyPolicy: Forbid`,
  `activeDeadlineSeconds: 58`. Each round inserts `STREAM_CUSTOMERS` new customers (+ policies) and applies
  `STREAM_UPDATES` updates so CDC shows `c` and `u` events. Sinks: `STREAM_SINKS` (default `postgres`).
* **Init Job** `insurance-datagen-init`: creates the roles (`datagen`, `debezium` with REPLICATION), the database `insurance` (own database in the shared PostgreSQL instance, retail uses `retail`), schema `insurance`,
  tables with `REPLICA IDENTITY FULL`, and the publication `dbz_insurance`.
* The container runs with an arbitrary UID (restricted-v2). Oracle uses python-oracledb thin mode, no Instant Client.

## Streaming Analytics

The page `#analytics` reads Kafka only (PostgreSQL may be off): events per second per topic (end offsets sampled every 5 s into a
ring buffer in the pod's memory, 24 h at most, plus a copy in the browser), silver and gold KPIs with the change since the last
refresh, customers per source system (latest value per key of `AGGREGATE_TOPIC`, which counts correct customers only), violations per rule (tail of
`GOVERNANCE_TOPIC`) and the newest records of a chosen topic. API: `GET /api/analytics/overview?minutes=`,
`GET /api/analytics/values?minutes=`, `GET /api/analytics/topic/{key}?limit=`. Kafka off or a missing topic answers `{available:false, reason}`.
A long-lived consumer per pod keeps the silver and gold topics as a materialised view in memory (started by the first viewer, stopped 10 min after the last) and `GET /api/analytics/stream` pushes the changes as Server-Sent Events; the GET endpoints read the same memory and remain the fallback.

## Configuration (environment, see `.env.example`)

`KAFKA_*`, `KAFKA_SCHEMA_REGISTRY_URL`, `POSTGRES_*` (+ `POSTGRES_ADMIN_*` for init), `ORACLE_*`, `CONNECT_URL`, `CMF_URL`,
the switches `POSTGRES_ENABLED`, `KAFKA_ENABLED`, `ORACLE_ENABLED` (default false) and `SCHEMA_REGISTRY_ENABLED`, `CONNECT_ENABLED`, `FLINK_ENABLED` (default true),
`CMF_ENVIRONMENT`, `OPENSHIFT_CONSOLE_URL` (optional, makes the pod name in the top bar a link to the console), topic names (`CDC_*`; `CURATED_*`, `GOVERNANCE_TOPIC` and `AGGREGATE_TOPIC` keep their old names and point to silver customers/policies, silver violations and gold customer_kpis; `GOLD_SEGMENT_TOPIC`, `GOLD_MINUTE_TOPIC`), `STREAM_*`, `REALISTIC_DATA`, `MCP_WRITE`.
Empty values count as unset.

`POSTGRES_JDBC_URL` and `ORACLE_JDBC_URL` are an optional second way to give the address (`jdbc:postgresql://host:5432/db?sslmode=require`,
`jdbc:oracle:thin:@//host:1521/service`). They are split into the single variables at start; if both are set, the URL wins.

### What is needed, and what is only looked at

| Service | Role | Needed |
| --- | --- | --- |
| PostgreSQL, Kafka, Oracle | targets, the generator writes here | each one only if you send to it |
| Schema Registry | holds the Avro schemas | for Avro; `KAFKA_MESSAGE_FORMAT=auto` (default) sends Avro when `KAFKA_SCHEMA_REGISTRY_URL` is set and the registry is switched on, and JSON otherwise. A send into a topic that holds the other format is refused (UI: "Send anyway") |
| Kafka Connect (`CONNECT_URL`), Flink via CMF (`CMF_URL`) | never written to | only read by "Validate pipeline" |

Schema Registry, Kafka Connect and Flink can be switched off without removing their address: `SCHEMA_REGISTRY_ENABLED`, `CONNECT_ENABLED`,
`FLINK_ENABLED` (all true by default). They also count as off while what they build on is off: Schema Registry and Flink while Kafka is
off, Kafka Connect (Debezium) while Kafka or PostgreSQL is off. A service that is off is not checked and not validated; its probe
answers with the state `disabled`. With the registry off and the format `auto`, messages are JSON. While `KAFKA_MESSAGE_FORMAT=avro`
the registry cannot be switched off (the page and `PUT /api/connections` refuse it with 422).

### Connections page: environment first, changeable in the UI

Every connection value comes from the environment. The Connections page shows the active value and its source and lets you
replace it (for example another JDBC URL), test it without saving, and reset it. A saved change is written to
`<OUTPUT_DIR>/connections.json` (mode 0600, on the shared volume) and is used by the UI and the API of every replica.
The CronJob and the init Job never read that file, so a test against another database does not redirect the continuous stream.
Every card has an on/off switch. It stores an override like any other setting, and a value equal to the one of the environment
removes the override. A card that is off is grey and says "Off", or "Off with Kafka" when the service it builds on is off;
`GET /api/connections` names these services per card in `needs` and `blocked_by`.
Secrets can be written but are never returned by the API. `ALLOW_UI_CONNECTIONS=false` makes the page read-only; use that when
the Route is reachable without login, because otherwise anybody who reaches the page can point the saved credentials at another host.

Each service is checked in four steps and the first failing one is named: variables set, address reachable (DNS and TCP),
login accepted, objects present (database, schema, tables, topics, subjects, connector, statements). Nothing is written.
For PostgreSQL the page can create what is missing (database, schema, tables, grants, publication); an existing role keeps its password.

Every card also lists what is there right now, read only: the two tables with their row counts, the publication and the
replication slot (PostgreSQL); the topics of the pipeline with partitions and replication factor (Kafka); the subjects with their
latest version (Schema Registry); every connector with its state and running tasks (Kafka Connect); every statement with its phase
(Flink through CMF). The same list is in `facts.items` of `GET /api/probe`.

### The pages

| Page | What it is for |
| --- | --- |
| Connections | State of every service, its settings in a dialog (click a card), what is registered or running there |
| Generate | Size, language and the share of each defect; example rows before anything is written; files; send to a target |
| Live stream | One round of new customers and updates, or a repeat every n seconds from the browser tab (1 to 3600 s) |
| Validate pipeline | The deep check, each check with a sentence on why it matters |
| History | Streaming rounds of the pod that answers (rounds started on the Live stream page; the CronJob runs in its own pods and is not listed), the datasets still on the volume, and the newest rows in PostgreSQL for a look by eye |
| Logs | The newest log lines of the pod, filter by level, text or request id, change the level while it runs |

**Generate is one shot, Live stream is continuous, and both use the same data settings.** Generate writes one dataset to files,
once; nothing reaches a target until Send is pressed in the row of a target, and every press sends that dataset again (each row
shows whether and when it was sent). Language, defect shares and the age range set on the Generate page are also used by every round
started on the Live stream page: the page sends them with the round (`locale`, `quality_rules`, `age_ranges` in
`POST /api/stream/run`). The form starts with the values of the environment (`STREAM_LOCALE`, `STREAM_MISSING_EMAILS`,
`STREAM_MALFORMED_EMAILS`, `STREAM_MISSING_MARITAL`, `STREAM_OUT_OF_RANGE_AGES`). The scheduled CronJob has no browser and keeps
those environment values; the Live stream page says so when the form differs from them.

A streaming round asks for a number of updates and makes exactly that many when the rows exist: half on policies, half on
customers. A round with 0 new customers and only updates is valid. While `STREAM_MAX_CUSTOMERS` is set, every round that writes
to PostgreSQL removes the oldest customers above that number (at most 5,000 per round), also when it was started in the UI.

Endpoints behind the History page: `GET /api/runs` (the last rounds of this pod from its memory, plus the totals; nothing is written to your database, the ring buffer keeps 2000 rounds per pod and the browser keeps a copy), `GET /api/jobs` (datasets on the volume and where
they were sent), `GET /api/rows?limit=&flagged=&changed=` (newest customers with their policy, read only).

### Apache Kafka, Confluent Platform, Confluent Cloud

The producer is the same for all three; address, security and CA differ. `KAFKA_FLAVOR` (`auto` by default: a `.confluent.cloud`
address means Cloud, a Schema Registry, Connect or CMF URL means Platform) only selects the checks and hints. Examples are in `.env.example` and in
the Guide inside the application.

| | Apache Kafka | Confluent Platform | Confluent Cloud |
| --- | --- | --- | --- |
| Kafka Connect | shown when you run a Connect cluster and set its REST URL | shown (connectors, tasks, states) | not shown: managed connectors are only reachable through the Cloud API with a Cloud API key |
| Flink SQL | not shown: open source Flink has no statements API | shown through CMF (statements and their phase) | not shown: regional Flink API with its own key, CMF does not exist there |

## Realistic data distribution (`REALISTIC_DATA`, default on)

With `REALISTIC_DATA=false` every value is flat random (age uniform 18-90, income uniform 40k-150k). With it on, the generator draws from real shapes:

| Part | Model | Source |
|---|---|---|
| Age | adult age mix 18-29 20 %, 30-39 18 %, 40-49 16 %, 50-59 15 %, 60-69 15 %, 70-79 10 %, 80+ 5 %, weighted towards buyer ages | US Census Bureau, population estimates 2024 (weights: **assumption**) |
| Marital status | per age band, e.g. 18-29 94 % single, 40-49 62 % married and 11 % divorced, 80+ 33 % widowed | Census CPS ASEC 2023, table A1 |
| Income | log-normal around the median personal income of the age and marital group (married about 67k, single 50k at 25-44, 65+ about 27-37k), peak in the 40s and 50s | Census CPS ASEC 2026, tables PINC-02 and HINC-02 |
| Premium | annual, rises 3:1 from age 21 to 64, by policy type and health | rating curve shape as in the US federal rule, base values **assumption** |
| Coverage | 2 to 6 times the income | **assumption** |
| Claims | Poisson, rises with age and poor health | **assumption** |
| Status | 70 % active, 8 % pending, 14 % expired, 8 % cancelled | **assumption** |

Germany uses the same shapes in euro (no German source was used). Only new records change: existing PostgreSQL rows and topics keep the old flat shape until the database is reset and Flink recreated. The four data quality defects are applied afterwards as before.

## Rows the Schema Registry really refuses (`STREAM_SCHEMA_BREAKERS`, default 0.5 %)

In a streaming round (Live stream page, CronJob, `POST /api/stream/run`, MCP `run_round`) on the direct Kafka path with Avro, that share of customers is sent with a text income (`"about 50k"`). A send from the Generate page (`/send/...`) plants none and delivers every row. The Avro serializer, using the schema from Schema Registry, refuses them: they never reach the topic, the round counts them as `blocked` (not as errors) and the flow picture shows a real burst at the wall. Set `0` to switch it off. It only applies when the `kafka` sink is on (`STREAM_SINKS=postgres,kafka`); on the Debezium path PostgreSQL has already enforced the column types, so the registry never sees a wrong type there.

## MCP server: let Claude read and run the demo (`/mcp`)

The app is also an MCP server (Model Context Protocol over HTTP, JSON-RPC at `POST /mcp`, no extra package). A client such as Claude Code can look at the pipeline and run it in plain words ("is silver filling?", "show the newest rejected rows", "run a round of 50 customers").

```bash
claude mcp add --scope user --transport http insurance https://<route>/mcp
```

| Tool | What it does | Writes? |
|---|---|---|
| `pipeline_overview` | live counts and rates of every topic, last N minutes | no |
| `analytics_values` | age, income, marital status and e-mail provider distributions of silver and failed | no |
| `topic_records` | newest records of one topic (`bronze_customers`, `silver_customers`, `silver_violations`, `gold_kpis`, ...) | no |
| `validate_setup` | the end to end validation, every check | no, except the round-trip test message (`canary=false` switches it off) |
| `list_runs` | newest streaming rounds of the pod that answers | no |
| `data_settings` | realistic data, defect shares, schema breaker share | no |
| `flink_statements`, `data_model` | what each statement reads, writes and checks; the layers and topics | no |
| `run_round` | one streaming round now | **yes** |

Every tool calls the matching REST route of the app in process, so it answers like the page does. `MCP_WRITE=false` removes `run_round`, the only tool that writes rows. There is **no login on the route**: fine for a lab cluster, put authentication in front of it (OpenShift OAuth proxy, route allow list) before exposing it elsewhere. `GET /mcp` lists the tools without a client.

## Debezium objects in PostgreSQL (`GET /api/cdc`)

`dbz_insurance` (publication) and `debezium_insurance` (replication slot) are internal CDC objects, not data tables: the publication lists the tables whose changes PostgreSQL announces, the slot is Debezium's bookmark in the write-ahead log. Click **Debezium** in the flow picture to see both as tables, with the tables in the publication and the WAL a slot holds back. Details and the risk of an unused slot: `docs/DATA-MODEL.md`.

## Governance and Flink SQL

Select `insurance-demo` in CMF to find the insurance statements. The setup creates `insurance-sql-pool` and `insurance-catalog` for that environment. The catalog points to the same Kafka brokers and Schema Registry used by retail. See [why the demo uses two pools](../../README.md#why-two-pools).

After the insurance generator and its Debezium connector are running, submit the insurance SQL:

```bash
STEP=flink bash datagen/insurance/scripts/deploy.sh
```

Rules: `missingmail`, `wrongmail`, `missingmarital`, `outofrangeage` (18..90). The generator flags records itself;
Flink recomputes the rules from the CDC data (`21-violations`); only rows that pass all four rules reach silver.
`flink-sql/20-customers-merge` keeps the latest state of every customer that passes the four rules (upsert, silver topic), `21-violations` writes the rejected ones, `22-policies-enriched`
joins policies with customers, and `23-gold-kpis`, `24-gold-segments`, `25-gold-minute` aggregate silver only. The current-state streams process PostgreSQL deletes; the violations topic remains an append-only history.
The PostgreSQL current-state statements use Flink 2.3 changelog conversion and Debezium's full before and after rows. Silver records use the source row's `updated_at` as `changed_at`.
Silver customers also carry `locale` (`en` or `de`, last column). An existing deployment keeps the old table until it is recreated:
run `scripts/flink-setup.sh --recreate --reset-outputs` (the new column does not exist before that). The first Avro send after the update registers the
schemas with `Locale` as version 2 of both subjects (BACKWARD compatible, optional with default null).

## Validation

`python -m app.cli validate` (also the **Validate pipeline** tab and `/api/validate`): Postgres (counts, integrity,
replication slot lag), Kafka (brokers, topics, ISR, canary produce/consume), Schema Registry (subjects, compatibility),
Connect (connector and task state), Flink (CMF statements), and reconciliation (Postgres vs CDC/silver/violations
topics, end-to-end freshness). Exit code 1 if any check fails or no check passes.

The round-trip message (canary) writes one small message to `KAFKA_CANARY_TOPIC` and reads it back with a new consumer group.
It proves producing, the listener address the brokers hand out, the access rules and fetching in one go, and it is the only
check that writes; `--no-canary`, `canary=false` or the switch on the page turns it off. Without `CONNECT_URL` a missing change
topic is reported as skipped, not as failed: a setup without Debezium is not a broken one.
`GET /api/validate/catalog` returns every check with its title and explanation without running anything.

## Fixed compared with the original code

Exact ages and `age_ranges` honoured; seeded generator; ASCII e-mail slugs; unique ids across runs (sequences instead
of random ids); Kafka producer idempotent with delivery checking and keyed messages; replication factor capped to the
broker count; Oracle `ORA-00904` in the sequence lookup; identifiers and topic names validated (no SQL injection);
UI without CDN dependencies and with correct button ids; job state shared between replicas.

### Watching the rows travel (Live stream)

After a round the page shows up to 14 of its new rows as bubbles that float from left to right through six steps: Generator,
PostgreSQL and Debezium (or directly), the Schema Registry wall, the Kafka topics, Flink SQL, then Silver and Violations, and
from Silver on to Gold. Inside the cards the bubbles drift freely over the whole height, behind the texts; at the Schema Registry
wall they all squeeze through the small door, spread again in the topics and in Flink, and take straight lanes to the results. Every bubble is a real row and opens it when clicked; the small bubble beside it is its policy, which is
joined to the customer in Flink. Light blue rows pass the four rules of `flink-sql/21-violations`, light red rows break one; the
page applies the rules to the real fields and does not read the `Governance` column for that.

- **Where the bubbles end:** correct rows line up in rows in Silver, every correct row sends one gold bubble on to Gold, where
  they stack as a pyramid, and rows that break a rule fall into the bin of Violations.
- **Flink box:** a bubble visits "1 join" (its policy merges into it) and "2 checks" (the square of a broken rule lights up: red
  e-mail missing, yellow e-mail malformed, purple marital status missing, blue age out of range). A click on one of the two steps
  explains only that step; a click elsewhere on the card shows all statements.
- **Numbers on every card:** a green value is measured (customers in PostgreSQL, events in the topics). The lines under it say how
  much it grew in the last round and since the page was loaded; "unchanged since page load" means it is still the first number read. A dashed chip and the numbers at Silver, Gold and Violations are counted in the page.
  They count every row of the round, not only the bubbles: the answer of a round carries the clean and defective rows and the
  hits per rule (`quality`).
- **Both sources feed Flink,** as the two merge statements do. A customer written to PostgreSQL and to Kafka arrives twice, once
  per source system.
- **Wrong type at the wall:** in a streaming round with Kafka in Avro, `STREAM_SCHEMA_BREAKERS` (0.5 %) of the customers are sent with the income as
  text ("about 50k") where the schema wants a number. The Avro serializer refuses them against the schema in Schema Registry;
  they are counted as blocked and never reach the topic. With a few rows per round that is rare, so the switch "Also try a row
  with the wrong shape" checks one damaged row against the real schema in every round. That demonstration row is never sent.
  A send from the Generate page never carries such rows.
- **Size:** the picture is one drawing that is scaled as a whole. Below a window width of about 1280 px it keeps its size and
  scrolls sideways inside its card.

Stations that are not in use (switched off, no address, or not answering) are greyed out and labelled, and no bubble travels
there: the rows of a round end where they really end. In the real Flink statements a defective customer does not
reach the silver topic; it only produces violation events. The Debezium logo is the project's own; Schema Registry has no logo of
its own, so it has a drawn symbol.

### Schema Registry: why, and which versions

A topic stores bytes; the Schema Registry holds the contract for them. The dialog of Kafka and Schema Registry explains this and
has a tab **Schema versions**: every subject with its versions, schema ids and fields, and what each version changed against the
one before (`GET /api/schemas`). Without a registered subject it shows the two schemas the application registers on its first
Avro send.

### Topics and tables are checked before anything is written

- **Topics.** The application creates its two topics itself before the first send (`KAFKA_AUTO_CREATE_TOPICS`, with
  `KAFKA_PARTITIONS`, `KAFKA_REPLICATION_FACTOR` and `KAFKA_MIN_ISR`). It does not rely on the broker setting
  `auto.create.topics.enable`. When a topic is missing, the connection check sends the create request with `validate_only`: the
  brokers say whether they would accept it (permission, replication factor, name) and create nothing. The broker setting is read
  and shown as a fact; on Confluent Cloud it cannot be read.
- **Tables.** The check reports a missing database, schema or table and offers to create them. Existing tables are compared with
  the columns this version writes, and the user needs INSERT and UPDATE on both tables.

### Logging

One line per event on stdout: time, level, event, the id of the request (`rid`) and key=value details.

| Variable | Meaning |
| --- | --- |
| `LOG_LEVEL` | `DEBUG`, `INFO` (default), `WARNING` or `ERROR`. `DEBUG=true` is the same as `LOG_LEVEL=DEBUG` |
| `LOG_FORMAT` | `text` (default) or `json`, one JSON object per line for a log collector |
| `LOG_BUFFER_LINES` | How many lines a pod keeps in memory for the Logs page (default 600) |

Every HTTP answer carries the header `X-Request-ID`; the same id is on every line of that request. An error the code did not
expect is logged with its traceback and answered with `500` and that id. A refused request (4xx) is logged with its reason.
Service states are logged when they change, generation jobs, sends, streaming rounds and validation runs when they end.
Passwords, keys and tokens are replaced by `***` before a line is written or kept, also inside URLs.
`GET /api/logs?level=&q=&rid=&after=&limit=` returns the kept lines, `PUT /api/logs/level` changes the level of the pod that
answers until it restarts.

### What the console shows (`oc logs`, `docker logs`)

The output is written for someone reading a pod log. It starts with one block: the release, the address to open, the pod, when it
started, every target with its address, and where files go. Then the state of every service is checked once and written, one line
each. After that a line appears only when something happens:

```
------------------------------------------------------------------------------
  Insurance Bublex, the insurance data generator
------------------------------------------------------------------------------
  Release          2.0.0 (3f2a91c, built 2026-12-10T12:00Z)
  Open             https://insurance-datagen-confluent.apps.example.com
  Listens on       http://0.0.0.0:8087
  Runs as          pod insurance-datagen-76f7d9b984-mgbdj in namespace confluent, Python 3.13.18, pid 1
  PostgreSQL       postgres.confluent.svc.cluster.local:5432/insurance, schema insurance
  Kafka            kafka.confluent.svc.cluster.local:9071, messages as avro
  ...
------------------------------------------------------------------------------
2026-12-10T12:03:51.315Z INFO    service_state service=postgres state=ready was=unknown target=... detail="PostgreSQL 18.1, ..."
2026-12-10T12:03:51.315Z INFO    services_checked ready=5 disabled=1 ms=1820
2026-12-10T12:09:02.118Z WARNING service_state service=kafka state=down was=ready target=... detail="..."
```

- **Shown at INFO:** the start block, the first state of every service and every change of it (checked every 300 seconds,
  `STATE_WATCH_SECONDS`, 0 switches the regular check off), every generation, send, streaming round and validation, every saved
  setting, and the line `stopped` with the uptime.
- **Not shown at INFO:** a line per HTTP request that worked, health checks, and the web server's own start and access lines. A
  refused request is a WARNING with the reason, an unexpected error an ERROR with its traceback and request id.
- `LOG_LEVEL=DEBUG` adds every request. `LOG_FORMAT=json` writes one JSON object per line and no block (the facts are in the
  event `started`).
- `PUBLIC_URL` is the address users open (for example the Route). Without it the block shows the address the server listens on;
  inside a pod it says that the page is reached through the Route or Service of the deployment.
- Schema Registry, Kafka Connect and Flink show their address, "not set", or "off" when the address is set but the service or what
  it builds on is switched off.
- The release is the git commit and build time that `scripts/deploy.sh` passes to the image build (`APP_RELEASE`, `APP_BUILT`).
  Without them the block says how old the newest application file is. `GET /healthz` returns the same release.

### Schemas: export, register, and a schema evolution demo

The tab "Schema versions" (Connections, Kafka / Schema Registry) has three tools.

- **Use these schemas in another registry:** Copy schema, Copy curl and Download .avsc for the customer and the policy schema. The
  same files and import commands are in [`schemas/`](schemas/README.md), for Confluent Platform, Confluent Cloud, Karapace and
  Apicurio (the last three commands are written from the documentation and were not run here).
- **Register missing schemas:** appears when a subject of the generator is not in the registry. It never changes a subject that
  exists. On the command line: `python -m app.cli schemas register`. An Avro send registers the subjects too; with JSON nothing is
  registered.
- **Try schema evolution:** start, add an optional field, try a breaking change, reset. It only works on the demo subject
  `insurance.demo.evolution-value`. The breaking change is tested with the registry's compatibility check and is never stored.

English and German data use the same Avro schema and the same field names. Only the values differ. Every message on the direct Kafka
topics carries the field `Locale` (`en` or `de`), the last, optional field of both schemas (the registry stores it as version 2 of
each subject; messages written before that have no value). In PostgreSQL the column `locale` says the same under the generator's own
names (`en_US`, `de`). Wherever a language is set (the `locale` of a request, `STREAM_LOCALE`, the form of the scheduled stream), `en`,
`en_US`, `de` and `de_DE` are all accepted: `en` and `en_US` are the same, and so are `de` and `de_DE`.

### Real numbers in the bubble view, and repairing defects

A green chip in "Watch the rows travel" is a measured number: customers in PostgreSQL and events in the direct, change, silver
and violations topics, with the change since the last round and since the page was opened. A topic holds events, not customers.
A defective customer is kept out of the silver topic and produces one violation event per broken
rule for every change event. Parts that are not in the setup keep the calculated picture, labelled "calculated here".

"Repair defects" counts defective customers per rule from the real columns (never from the Governance column). "Repair 10" and
"Repair all" fix the newest ones in one transaction: an e-mail built from the name, a marital status in the language of the row,
a date of birth for an age between 25 and 70. Every repaired customer is an update event for Debezium.
API: `GET /api/flow/counts`, `GET /api/defects`, `POST /api/repair`.

### Remembered settings, presets and scenarios

- The settings of Generate and Live stream are kept in this browser. "Reset to defaults" restores the environment values.
- Presets on Generate fill the four defect shares: Clean demo, Typical, Bad data day, As the scheduled stream.
- Scenario on Live stream, while repeating: Spike (2 minutes with 30 % missing and 15 % malformed e-mail) or Slow decay
  (3 minutes, falling back to the Generate settings). The "Data settings" row shows the shares of the next round and the time
  left. A manual round always uses the Generate settings.

### Charts on History

The card "Over time" has a period switch (15 min, 1 h, 6 h, 24 h). Left: new customers per bar, stacked into clean and the four
defects, and the share of defective customers. Right: rows written by streaming rounds and the round duration (median and
longest); a red dot marks a bar with a failed round. A customer with several defects is counted once, under the first matching
rule. End-to-end delay over time is not charted, because no stage stores a time per record.

### Controlling the scheduled stream (OpenShift only, optional)

When the page runs on OpenShift and its service account has the optional Role at the end of `openshift/datagen.yaml`, the Live
stream page shows whether the CronJob runs or is paused, its last five runs, a Pause / Resume button and a form for the
`STREAM_*` values in the ConfigMap. A saved change is used by the next CronJob run, within a minute; the web pods keep the values
they started with until they restart. Everywhere else (Docker, a laptop, a cluster without the Role) the page shows the plain
information card and one line saying why control is not offered. Applying the manifest again resets the `STREAM_*` values to the
ones in the file. This part was tested against a simulated Kubernetes API only.

### Checks that can now fail, and German values

- "Numbers across the stages" fails only when the stage in front runs and the stage behind stays silent: Debezium running with no
  events for rows of the last 24 hours, Flink running with an empty silver or violations topic, or a change stream more than
  5 minutes behind. A stopped part only warns here; what cannot be judged is skipped.
- The delay of the change stream is worded for both directions: a topic as new as or newer than the newest row change is "up to
  date".
- "Every policy has a customer" fails on a policy without a customer and warns when the foreign key is missing.
- German datasets carry Männlich / Weiblich and German job titles. Rows written before this change keep their old values.

## Tested and not tested

Tested locally: unit tests (350+, including characterization tests that pin the original Kafka and Oracle variables, schemas and
table names), PostgreSQL, Kafka JSON and Avro with Schema Registry (Apache Kafka in Docker), Oracle Free, Debezium CDC, `validate`,
governance SQL in Flink 2.3 batch mode. Tested on OpenShift with Confluent Platform (SASL_SSL, private CA): connection checks for
PostgreSQL, Kafka, Schema Registry, Connect and CMF, an Avro send and a PostgreSQL write from inside the cluster, and database
creation on a scratch database.

Tested for Insurance Bublex (December 2026): every page and dialog in a headless browser at 1600, 1280 and 1024 px (no horizontal
overflow, no cut-off text, no text below 11.5 px); locally generate, send to PostgreSQL and to Kafka as JSON and as Avro, streaming
rounds with the bubble view, validation, history, logs and schema versions; on OpenShift, with the new code in a scratch directory
of a running pod: the connection check of all services with their live lists, a PostgreSQL and an Avro send, a streaming round,
the validation (40 of 40 checks passed) and the schema versions of 25 subjects. The image was not rebuilt for this.

Known and not changed: the web page and the API have no login, so anyone who can reach the Route can use them (a stored password
is no longer sent to a changed address, see the connection settings).

Not tested: Confluent Cloud against a real cluster (only the configuration checks and the client configuration are covered by unit
tests), and the Oracle path after the Connections page was added (the Oracle sink code itself is unchanged).
The current streaming SQL requires live CMF verification. Existing insurance output topics created by legacy KafkaTopic manifests need compatible Schema Registry subjects or a planned migration before starting these statements.
