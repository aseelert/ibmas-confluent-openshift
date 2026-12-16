#!/usr/bin/env python3
"""Write the section "Your settings" into docs/requirements.md and README.md.

    python3 scripts/settings-doc.py            # write both files
    python3 scripts/settings-doc.py --check    # exit 1 when a file is out of date or a setting is not documented

One description for both files, so the web site and the README cannot say different things. The examples are the real
files (env/cluster.env.example, versions.env, the ConfigMap in datagen/insurance/openshift/datagen.yaml); the texts on what a
setting changes are below. The check fails when
  - a name in one of those files has no text here, or a text here has no name in the file,
  - a script reads a variable (${NAME:-default}) that is neither documented nor listed as internal.
Standard library only, like every script of this repository."""
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
START = "<!-- settings:start (written by scripts/settings-doc.py, do not edit by hand) -->"
END = "<!-- settings:end -->"
TARGETS = {"docs/requirements.md": "", "README.md": "docs/"}       # file -> prefix of links to the docs pages
GEN_SITE = "https://aseelert.github.io/ibmas-datagen-insurance/configuration/"

# ---- env/cluster.env: (name, required?, default, what it changes) --------------------------------------------------
CLUSTER = [
    ("KUBECONFIG", "one access mode", "not set",
     "Path to a kubeconfig file. `oc` uses it for every command. When that file is logged in to the cluster, nothing else is "
     "needed."),
    ("OCP_API", "with a token or password", "not set",
     "Address of the cluster API. The scripts log in there when `oc` is not logged in, or is logged in somewhere else. They "
     "stop when the active cluster is not this address, so nothing is installed into the wrong cluster."),
    ("OCP_TOKEN", "with `OCP_API`", "empty",
     "Login token from the web console (user menu, *Copy login command*). Preferred, used first. A token runs out, usually after 24 "
     "hours; then the scripts stop with \"oc is not logged in\" and you paste a new one."),
    ("OCP_USER", "without a token", "not set",
     "User for the login with a password, for example `kubeadmin`. `OCP_USERNAME` is read as the same setting."),
    ("OCP_PASSWORD", "with `OCP_USER`", "empty",
     "Password of that user. Read only while `OCP_TOKEN` is empty. Leave it out of the file and type it once per shell if "
     "you prefer: `read -rs OCP_PASSWORD; export OCP_PASSWORD`."),
    ("STACK_PASSWORD", "optional", "`confluent`",
     "The one password of every account the install creates: the Kafka users, Control Center, Kafka UI, the PostgreSQL "
     "roles and the truststore. It is read only when a Secret is created, so **set it before the first install**. On a "
     "running cluster a new value changes nothing (see [Passwords]({docs}PASSWORDS.md) to rotate)."),
    ("BASTION", "for the bastion", "not set",
     "SSH target `user@host`. `scripts/on-bastion.sh` copies the repository there and runs the script inside tmux, so a "
     "lost connection does not stop the install. `env/cluster.env` is not copied: on the bastion `oc` must be logged in."),
    ("BASTION_DIR", "optional", "`confluent-openshift`", "Folder in the home directory of the bastion that receives the copy."),
    ("SSHPASS", "optional", "empty",
     "SSH password for the bastion, used through `sshpass -e` (which must be installed). Without it SSH uses your key, "
     "which is the better way."),
]

# ---- versions.env --------------------------------------------------------------------------------------------------
VERSIONS = {
    "CFK_CHART": "Helm chart of **Confluent for Kubernetes**, the operator that creates Kafka, Schema Registry, Connect and "
                 "Control Center. A new value upgrades the operator at the next `STEP=operator bash scripts/install.sh`. It "
                 "must support the platform version in `manifests/` and your OpenShift version.",
    "FLINK_OP": "Helm chart of the **Confluent Flink Kubernetes Operator**, which starts the Flink clusters. It must match the "
                "`CMF` version.",
    "CMF": "Helm chart of **Confluent Manager for Apache Flink**, which runs the SQL statements. Changing it means an "
           "upgrade of CMF with its own steps.",
}

# ---- switches written in front of a command: (name, used by, default, what it changes) ------------------------------
SWITCHES = [
    ("STEP", "`scripts/install.sh`, `scripts/on-bastion.sh`", "`all`",
     "Run one part of the install instead of all: `operator`, `prep`, `platform`, `postgres`, `connect`, `cdc`, `kafkaui`, "
     "`flink`, `monitoring`, `routes`, `flinksql`. Every part can be run again. The generator has its own: "
     "`STEP=secret`, `topics`, `app`, `connector` or `flink` in front of `datagen/insurance/scripts/deploy.sh`."),
    ("SERIAL", "`scripts/cfctl create all`", "`0`",
     "`1` creates the parts one after the other instead of side by side. Slower, but the log reads top to bottom."),
    ("FORCE", "`scripts/cfctl delete`", "`0`",
     "`1` removes the finalizers of resources that hang while being deleted. The deletion then finishes, but anything those "
     "resources created outside the cluster is not cleaned up. Use it only when a delete is stuck."),
    ("TRIAL_DAYS", "`scripts/cfctl trial`, `rebuild-if-expired`", "`30`",
     "Length of the Confluent trial the countdown uses. When it is over, `cfctl rebuild-if-expired` builds everything new."),
    ("HEALTH_RESTART_WARN", "`scripts/cfctl health`", "`3`", "A pod with more restarts than this is reported as a warning."),
    ("HEALTH_LAG_MB", "`scripts/cfctl health`", "`100`",
     "Megabytes the Debezium replication slot may be behind before the check warns."),
    ("HEALTH_FRESH_WAIT", "`scripts/cfctl health`", "`60`",
     "Seconds the freshness check waits for new records in its topics."),
    ("HEALTH_FRESH_TOPICS", "`scripts/cfctl health`", "the retail topics",
     "The topics the freshness check watches, separated by spaces. Without it: `retail.bronze.orders` and `retail.silver.orders_flat`."),
    ("HEALTH_CMF_ENVS", "`scripts/cfctl health`", "all", "The Flink environments whose statements are checked."),
    ("FLINK_ENVIRONMENT", "`scripts/flink-sql.sh`", "`retail-demo`", "Flink environment a single SQL file is sent to."),
    ("FLINK_CATALOG", "`scripts/flink-sql.sh`", "`retail-catalog`", "Catalog that statement uses."),
    ("FLINK_DATABASE", "`scripts/flink-sql.sh`", "`retail`", "Database that statement uses."),
    ("NS", "`scripts/kafka-admin.sh`, `state-snapshot.sh`, `unstick-namespace.sh`", "`confluent`",
     "Namespace these three helpers look at. The install itself always uses `confluent`."),
    ("NO_COLOR", "every script", "not set", "Any value prints plain text without colours, for a log file."),
]
# read by the scripts, but set by another script or by a cfctl flag: nothing a user sets
INTERNAL = {
    "A1", "T", "TMPDIR", "PAR", "NO_CONFIRM", "TRIAL_FILE", "CFCTL_ROOT", "CMF_ALLOW_NOT_FOUND", "FLINK_WAIT_ONLY",
    "DRY_RUN", "ASSUME_YES", "CRDS",                                   # cfctl flags --dry-run, --yes, --crds
    "CFCTL_OCP_SERVER", "CFCTL_OCP_USER", "CFCTL_OCP_PASSWORD",       # cfctl flags --server, --user, --password-stdin
    "OCP_USERNAME",                                                   # alias of OCP_USER
}

# ---- the generator's ConfigMap: name -> (change it?, what it changes) -----------------------------------------------
FITS = "no, fits this install"
GENERATOR = {
    "POSTGRES_ENABLED": (FITS, "The generator writes customers and policies to PostgreSQL. With `false` this target is off and Debezium has nothing to read."),
    "POSTGRES_HOST": (FITS, "Service name of the PostgreSQL that `scripts/install.sh` creates."),
    "POSTGRES_PORT": (FITS, "Its port."),
    "POSTGRES_DB": (FITS, "Database the init Job creates for the insurance data."),
    "POSTGRES_USER": (FITS, "Role the generator writes with. Its password comes from the Secret `datagen-credentials`."),
    "POSTGRES_SCHEMA": (FITS, "Schema of the tables `customers` and `policies`. The Debezium connector reads this schema."),
    "POSTGRES_SSLMODE": ("only for a TLS database", "`disable` because the PostgreSQL pod speaks plain text inside the cluster. Use `require` with a database that has TLS."),
    "OPENSHIFT_CONSOLE_URL": ("optional", "Address of your OpenShift web console. With it the pod name in the top bar of the generator is a link to that pod. The example address leads nowhere; the generator works without it."),
    "KAFKA_ENABLED": (FITS, "The generator sends customers and policies straight to Kafka. With `false` only the path through PostgreSQL and Debezium is left."),
    "KAFKA_BOOTSTRAP_SERVERS": (FITS, "The internal listener of the Kafka brokers."),
    "KAFKA_SASL_CREDENTIALS_FILE": (FITS, "File with the Kafka login, mounted from the Secret `admin-kafka-cred`."),
    "KAFKA_SECURITY_PROTOCOL": (FITS, "`SASL_SSL`: the brokers want a login and TLS. Must match the listener."),
    "KAFKA_SSL_CA_LOCATION": (FITS, "Certificate authority of the brokers, mounted from the Secret `ca-pair-sslcerts`. Without it the TLS connection is refused."),
    "REQUESTS_CA_BUNDLE": (FITS, "The same certificate authority for the HTTPS calls to Schema Registry and Kafka Connect."),
    "KAFKA_MESSAGE_FORMAT": ("optional", "`avro` sends with a schema from Schema Registry, which checks the shape of every message. `json` sends without a check. The Flink statements of this demo read Avro."),
    "KAFKA_SCHEMA_REGISTRY_URL": (FITS, "Address of Schema Registry. Needed for `avro`."),
    "KAFKA_PARTITIONS": ("optional", "Partitions of a topic the generator creates. Existing topics keep theirs."),
    "KAFKA_REPLICATION_FACTOR": ("optional", "Copies of every partition for a topic the generator creates. Not more than the number of brokers (3)."),
    "KAFKA_MIN_ISR": ("optional", "How many copies must confirm a write. With `2` of 3 one broker may be down."),
    "CONNECT_URL": (FITS, "Address of Kafka Connect. The generator only reads the state of the Debezium connector there."),
    "CMF_URL": (FITS, "Address of Confluent Manager for Apache Flink. The generator only reads the state of the SQL statements."),
    "CMF_ENVIRONMENT": (FITS, "Flink environment whose statements it shows."),
    "ORACLE_ENABLED": ("optional", "`true` adds Oracle as a target. It also needs the `ORACLE_*` addresses and the passwords in the Secret `datagen-credentials`."),
    "STREAM_SINKS": ("optional", "Where the scheduled stream writes: `postgres`, `kafka`, `oracle`, separated by commas."),
    "STREAM_CUSTOMERS": ("optional", "New customers per round, each with one policy."),
    "STREAM_UPDATES": ("optional", "Existing rows changed per round in PostgreSQL. Each one is an update event of Debezium."),
    "STREAM_INTERVAL_SECONDS": ("optional", "Seconds between two rounds."),
    "STREAM_DURATION_SECONDS": ("optional", "How long one run of the CronJob keeps making rounds. It starts every minute, so stay below 60."),
    "STREAM_MAX_CUSTOMERS": ("optional", "PostgreSQL keeps the newest customers up to this number; older ones are deleted, and Debezium sends a delete event for each. `0` keeps all."),
    "STREAM_LOCALE": ("optional", "Language of names, cities and values: `en_US` or `de`."),
    "STREAM_MISSING_EMAILS": ("optional", "Share of new customers without an e-mail address, in percent."),
    "STREAM_MALFORMED_EMAILS": ("optional", "Share with a malformed e-mail address."),
    "STREAM_MISSING_MARITAL": ("optional", "Share without a marital status."),
    "STREAM_OUT_OF_RANGE_AGES": ("optional", "Share with an age outside 18 to 90."),
    "STREAM_SCHEMA_BREAKERS": ("optional", "Share of Kafka customers sent with a text where the schema wants a number. Schema Registry refuses them: that is the demonstration. Only when `STREAM_SINKS` holds `kafka`."),
    "MCP_WRITE": ("optional", "`true` lets an AI assistant connected to `/mcp` start a round. `false` makes that interface read only."),
    "REALISTIC_DATA": ("optional", "`true` gives age, income, premium and claims realistic shapes. `false` uses evenly spread random values."),
}


def cluster_example() -> tuple[str, list[str]]:
    text = (ROOT / "env/cluster.env.example").read_text().rstrip()
    return text, re.findall(r"^# export (\w+)=", text, re.M)


def versions() -> tuple[str, dict[str, str]]:
    text = (ROOT / "versions.env").read_text()
    values = dict(re.findall(r"^(\w+)=(\S+)", text, re.M))
    return "\n".join(f"{k}={v}" for k, v in values.items()), values       # the three lines; the comments are in the file


def configmap() -> tuple[str, dict[str, str]]:
    """The data block of the first ConfigMap in the generator's manifest, and its names with their values."""
    lines = (ROOT / "datagen/insurance/openshift/datagen.yaml").read_text().splitlines()
    start = next(i for i, ln in enumerate(lines) if ln.strip() == "data:")
    block = []
    for ln in lines[start + 1:]:
        if ln.startswith("---"):
            break
        block.append(ln)
    values = {}
    for ln in block:
        m = re.match(r"^  (\w+):\s*(.*?)\s*(?:#.*)?$", ln)
        if m:
            values[m.group(1)] = m.group(2).strip('"')
    # shown without the comments (the table below explains every line, the file keeps its comments)
    shown = [re.sub(r"\s+#.*$", "", ln[2:]) for ln in block if ln.startswith("  ") and not ln.lstrip().startswith("#")]
    return "\n".join(shown), values


def script_reads() -> set[str]:
    """Names the scripts read with a default (${NAME:-x}, ${NAME:=x}) or demand (${NAME:?x})."""
    names = set()
    for d in ("scripts", "datagen/insurance/scripts"):
        for f in (ROOT / d).rglob("*"):
            if f.is_file() and f.suffix in ("", ".sh") and f.name != "settings-doc.py":
                names |= set(re.findall(r"\$\{([A-Z][A-Z0-9_]*):[-=?]", f.read_text(errors="replace")))
    return names


def problems() -> list[str]:
    out = []
    _, names = cluster_example()
    doc = [c[0] for c in CLUSTER]
    out += [f"env/cluster.env.example has {n}, CLUSTER in scripts/settings-doc.py has no text for it" for n in names if n not in doc]
    out += [f"CLUSTER describes {n}, env/cluster.env.example does not list it" for n in doc if n not in names]
    _, vers = versions()
    out += [f"versions.env has {n} without a text in VERSIONS" for n in vers if n not in VERSIONS]
    out += [f"VERSIONS describes {n}, versions.env does not have it" for n in VERSIONS if n not in vers]
    _, cm = configmap()
    out += [f"the ConfigMap has {n} without a text in GENERATOR" for n in cm if n not in GENERATOR]
    out += [f"GENERATOR describes {n}, the ConfigMap does not have it" for n in GENERATOR if n not in cm]
    known = set(doc) | {s[0] for s in SWITCHES} | INTERNAL
    out += [f"a script reads {n}: describe it in SWITCHES or list it in INTERNAL" for n in sorted(script_reads() - known)]
    return out


def table(head: list[str], rows: list[list[str]]) -> str:
    return "\n".join(["| " + " | ".join(head) + " |", "|" + "---|" * len(head)] + ["| " + " | ".join(r) + " |" for r in rows])


def build(docs: str) -> str:
    example, _ = cluster_example()
    vtext, vers = versions()
    cmtext, cm = configmap()
    link = lambda t: t.replace("{docs}", docs)
    code = lambda v: f"`{v}`" if v else "empty"
    return link(f"""{START}
## Your settings

Everything you can change sits in three files and a few switches. **Only the first file needs your input**, and there only
one way to reach the cluster. Every other value has a default that works.

{table(["File", "What it holds", "Do you have to edit it?"], [
    ["`env/cluster.env`", "how the scripts reach your cluster, the lab password, the bastion", "**yes**: one access mode, unless `oc` is already logged in"],
    ["`versions.env`", "the versions of the three Helm charts", "no, only for an upgrade"],
    ["`datagen/insurance/openshift/datagen.yaml`", "the settings of the insurance data generator", "no, only to change the insurance demo"],
])}

### env/cluster.env: access and password

Copy the example once. Your copy is ignored by git, so a token or password in it is never committed.

```bash
cp env/cluster.env.example env/cluster.env
```

This is the whole file, with every setting the scripts know. A line that starts with `#` is switched off: remove the `#`
in front of `export` to use it.

```bash title="env/cluster.env.example"
{example}
```

{table(["Setting", "Required?", "Default", "What it changes"], [[f"`{n}`", need, default, text] for n, need, default, text in CLUSTER])}

How the scripts pick the access, in this order:

1. `oc` is already logged in to the right cluster: nothing is read (mode A, or mode B through `KUBECONFIG`).
2. `OCP_API` and `OCP_TOKEN` are set: login with the token.
3. `OCP_API`, `OCP_USER` and `OCP_PASSWORD` are set: login with the password.
4. None of these: the script stops with "oc is not logged in" and changes nothing.

The login does not check the certificate of the API (`--insecure-skip-tls-verify`), which is usual for a lab cluster with
its own certificate. If the file `secrets/credentials.env` exists, it is read first and may hold `OCP_USERNAME` and
`OCP_PASSWORD`; a value in `env/cluster.env` wins.

### versions.env: chart versions

Already filled in, with exact versions, so a rebuild gives the same result. Change a value only for an upgrade, and read
[Lifecycle and upgrade]({docs}UPGRADE.md) first: the three charts depend on each other.

```bash title="versions.env"
{vtext}
```

{table(["Setting", "Required?", "Now", "What it changes"], [[f"`{n}`", "yes, already set", code(vers[n]), text] for n, text in VERSIONS.items()])}

`scripts/cfctl versions` compares these values with what runs in the cluster. The image versions are not here: they are in
the files under `manifests/` and in `flink-sql/compute-pool.json`.

### Switches in front of a command

These are not in a file. Write one in front of a command and it counts for that run only:

```bash
STEP=platform bash scripts/install.sh
```

{table(["Switch", "Default", "What it changes"], [[f"`{n}`", default, f"Used by {by}. {text}"] for n, by, default, text in SWITCHES])}

`scripts/cfctl` has three flags of its own: `--dry-run` prints what it would do and changes nothing, `--yes` answers its
questions with yes, and `--crds` makes `delete all` also remove the cluster-wide definitions of the operators.

### The insurance generator: ConfigMap datagen-config

Needed only for the insurance demo, which `scripts/cfctl create all` installs too. **You do not have to change anything**:
the values fit the platform this repository installs. They are the `data` part of the ConfigMap `datagen-config` in
`datagen/insurance/openshift/datagen.yaml`, here without the comments the file has:

```yaml title="datagen/insurance/openshift/datagen.yaml (ConfigMap datagen-config)"
{cmtext}
```

{table(["Setting", "Change it?", "Value here", "What it changes"], [[f"`{n}`", GENERATOR[n][0], code(v), GENERATOR[n][1]] for n, v in cm.items()])}

After a change in the file, apply it and restart the pods:

```bash
STEP=app bash datagen/insurance/scripts/deploy.sh
```

Three things to know:

- **Passwords are not in this file.** They come from the Secrets `datagen-credentials` and `pg-credentials`, which the
  deploy script creates from `STACK_PASSWORD`.
- **The web page can change some values while it runs.** The `STREAM_*` values can be edited on the Live stream page,
  which writes them into this ConfigMap. Addresses saved on the Connections page are kept on the generator's volume and
  win over the ConfigMap until you press *Reset* there. `oc exec deploy/insurance-datagen -- python -m app.cli check-env`
  shows which values are in use and reports a misspelled name.
  The page has no login: add `ALLOW_UI_CONNECTIONS: "false"` to the ConfigMap to make it read only when the Route is
  reachable by people who should not change addresses.
- **The generator knows more settings** than this install sets (Oracle, Confluent Cloud, logging). All of them, with
  their defaults: [Configuration of the generator]({GEN_SITE}).
{END}""")


def apply(path: pathlib.Path, block: str) -> str:
    text = path.read_text()
    if START not in text or END not in text:
        raise SystemExit(f"{path}: the markers {START!r} and {END!r} are missing")
    return text[:text.index(START)] + block + text[text.index(END) + len(END):]


def main() -> int:
    check = "--check" in sys.argv
    bad = problems()
    for p in bad:
        print("settings-doc:", p, file=sys.stderr)
    for name, docs in TARGETS.items():
        path = ROOT / name
        new = apply(path, build(docs))
        if new != path.read_text():
            if check:
                print(f"settings-doc: {name} is out of date, run: python3 scripts/settings-doc.py", file=sys.stderr)
                bad.append(name)
            else:
                path.write_text(new)
                print("written:", name)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
