# /// script
# requires-python = ">=3.12,<3.14"
# dependencies = ["psycopg[binary]>=3.2,<4", "certifi", "boto3"]
# ///
"""Set up the BYOC cluster for the MED 2.0 demo (milestone 2).

Steps, in order (each one is safe to re-run):

  create     only with --create: create the BYOC cluster (resource group, network,
             cluster through the Control Plane API, then `rpk cloud byoc aws apply`)
             and select it in rpk. Takes 30-60 minutes and starts billing.
  preflight  rpk is logged in to Redpanda Cloud and the current profile is a BYOC
             cluster; .env points at the same cluster.
  iceberg    enable Iceberg with AWS Glue as the REST catalog (rpk cluster config set).
  rpsql      enable Redpanda SQL if it is off. After the iceberg step, so Redpanda Cloud
             links default_redpanda_catalog to the Glue catalog right away.
  user       create RP_SASL_USER (default med2-connect) with a random SCRAM password (Data Plane API).
  acls       let that user produce to the demo topics and read their schemas.
  schemas    register the Avro value schemas (<topic>-value) in Schema Registry.
  topics     create pix_ledger and med_events with Iceberg on (Data Plane API).
  sql        map each topic to a Redpanda SQL table in default_redpanda_catalog.
  sqlauth    create a Cloud service account (med2-demo-sql-<cluster_id>) with role
             med2-demo-sql (SQL: Manage) on this cluster only, and log in with it. The
             engine then uses its client credentials, which don't expire like rpk's token.

The passwords, the service account's client ID and secret, and the cluster endpoints are
written back to .env.

Teardown (--teardown) deletes the cluster the rpk profile selects, then what it leaves
behind, without the Cloud UI:
  1. the cluster (Control Plane API), waiting until only its agent is left;
  2. the demo's Iceberg tables in AWS Glue and their files in S3 (iceberg_delete=false,
     so Redpanda leaves them), then the Glue database if it is empty;
  3. the agent and VPC in your AWS account (`rpk cloud byoc aws destroy`);
  4. the cluster's network, unless another cluster uses it;
  5. the cluster's Redpanda SQL service account, and role med2-demo-sql if nothing else uses it;
  6. the resource group, only if it is CLUSTER_RESOURCE_GROUP (default med2-demo) and empty.
It asks for the cluster name first, and picks up where it stopped if run again.
--keep-cluster runs step 2 only.

  uv run scripts/byoc_setup.py --teardown --dry-run   # what would be deleted
  uv run scripts/byoc_setup.py --teardown             # asks for confirmation first

  uv run scripts/byoc_setup.py --create --dry-run    # what --create would do
  uv run scripts/byoc_setup.py --create              # new cluster, then every step

Tunables, set in .env only. Shell exports of .env keys that differ from .env are unset
at startup (with a warning naming them), so an old terminal can't point a new cluster
at an earlier cluster's settings:
  RETENTION_MS     default 3600000 (1 h): older rows can only come from Iceberg
  ICEBERG_LAG_MS   default 60000 (1 min): newer rows can only come from the topic
  AWS_GLUE_REGION  default: the cluster's region (Glue must be in the same region)
  iceberg_rest_catalog_base_location
                   default s3://redpanda-cloud-storage-<cluster_id>/iceberg
  ICEBERG_NAMESPACE  Glue database for the tables; default 'redpanda'. Can't be
                   changed once Iceberg is enabled.
  RPSQL_REPLICAS   Redpanda SQL compute nodes when the rpsql step enables it; default 1
  With --create:
  CLUSTER_NAME     default med2-demo
  CLUSTER_RESOURCE_GROUP  resource group name, created if missing; default med2-demo
  CLUSTER_REGION   default us-east-2
  CLUSTER_ZONES    comma-separated AWS zone IDs; default use2-az1
  CLUSTER_TIER     throughput tier; default tier-1-aws-v3-arm
  CLUSTER_CIDR     network CIDR block; default 10.0.0.0/20
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import secrets
import shutil
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import certifi
import psycopg

ROOT = Path(__file__).resolve().parent.parent
CONTROL_PLANE = "https://api.redpanda.com"
DEFAULT_SASL_USER = "med2-connect"  # when .env has no RP_SASL_USER
STEPS = ["iceberg", "rpsql", "user", "acls", "schemas", "topics", "sql", "sqlauth"]

# Topic base name -> Avro schema file and Iceberg partition spec.
TOPICS = {
    "pix_ledger": {"schema": "schemas/pix_ledger.avsc", "partition_spec": "(day(occurred_at))"},
    "med_events": {"schema": "schemas/med_events.avsc", "partition_spec": "(day(updated_at))"},
}

SASL_MECHANISMS = {
    "SCRAM-SHA-256": "SASL_MECHANISM_SCRAM_SHA_256",
    "SCRAM-SHA-512": "SASL_MECHANISM_SCRAM_SHA_512",
}

SSL_CTX = ssl.create_default_context(cafile=certifi.where())


# --------------------------------------------------------------------------- output

def step(msg: str) -> None:
    print(f"\n== {msg}")


def ok(msg: str) -> None:
    print(f"   ok    {msg}")


def plan(msg: str) -> None:
    print(f"   plan  {msg}")


def warn(msg: str) -> None:
    print(f"   warn  {msg}")


def die(msg: str) -> None:
    print(f"\nerror: {msg}", file=sys.stderr)
    sys.exit(1)


# --------------------------------------------------------------------------- helpers

def rpk(*args: str, timeout: int = 60) -> str:
    try:
        res = subprocess.run(["rpk", *args], capture_output=True, text=True, timeout=timeout)
    except FileNotFoundError:
        die("rpk is not installed or not on PATH")
    if res.returncode != 0:
        die(f"`rpk {' '.join(args)}` failed:\n{res.stderr.strip() or res.stdout.strip()}")
    return res.stdout.strip()


class ApiError(Exception):
    def __init__(self, status: int, body: str):
        self.status, self.body = status, body
        try:
            self.message = json.loads(body).get("message") or body
        except (ValueError, AttributeError):
            self.message = body
        super().__init__(f"HTTP {status}: {self.message}")


def http(method: str, url: str, token: str, body=None, content_type="application/json"):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Authorization", f"Bearer {token}")
    req.add_header("Accept", "application/json")
    if data is not None:
        req.add_header("Content-Type", content_type)
    try:
        with urllib.request.urlopen(req, context=SSL_CTX, timeout=30) as resp:
            raw = resp.read().decode()
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        raise ApiError(e.code, e.read().decode(errors="replace")) from None
    except urllib.error.URLError as e:
        die(f"{method} {url} failed: {e.reason}")


def jwt_expiry(token: str) -> float | None:
    try:
        payload = token.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        return float(json.loads(base64.urlsafe_b64decode(payload))["exp"])
    except (IndexError, KeyError, ValueError):
        return None


def read_env(path: Path) -> dict[str, str]:
    env: dict[str, str] = {}
    if not path.exists():
        return env
    for line in path.read_text().splitlines():
        m = re.match(r"^\s*([A-Za-z_][A-Za-z0-9_]*)=(.*)$", line)
        if m:
            env[m.group(1)] = m.group(2).strip().strip('"').strip("'")
    return env


def drop_shell_exports(env: dict[str, str]) -> None:
    """Unset, for this script and the rpk commands it runs, every shell export of a key that
    .env or .env.example knows about and whose value differs from .env. .env is the only
    source for those keys: an export left in an old terminal from an earlier cluster (say,
    its Iceberg base location) would otherwise point this cluster at the wrong place. The
    script can't unset them in the calling shell; the warning says how. Prints names only."""
    keys = set(env)
    example = ROOT / ".env.example"
    if example.exists():
        keys |= set(re.findall(r"(?m)^\s*#?\s*([A-Za-z_][A-Za-z0-9_]*)=", example.read_text()))
    keys -= {"TZ"}  # display only; the Makefile exports the laptop's zone when .env has none
    stale = sorted(k for k in keys if k in os.environ and os.environ[k] != env.get(k))
    for k in stale:
        del os.environ[k]
    if stale:
        warn(f"ignoring shell exports that differ from .env: {' '.join(stale)}. "
             f"To clear them in your shell, run: unset {' '.join(stale)}")


class EnvMismatch(Exception):
    """.env names a different cluster from the one rpk selects."""


def offer_fresh_env(env_path: Path, example: Path, dry: bool, why: str, kept: str) -> bool:
    """Offer to replace .env with a fresh copy of .env.example, so nothing from an earlier
    cluster (its endpoints, password, Iceberg base location, Glue region) carries over.
    Lists the keys that would be lost, by name only, and keeps a backup. A dry run only
    warns. The default, and the answer without a terminal, keeps .env; `kept` says what
    happens then. Returns True if .env was replaced."""
    if not example.exists():
        return False
    current, fresh = read_env(env_path), read_env(example)
    lost = sorted(k for k, v in current.items() if v and fresh.get(k) != v)
    if not lost:
        return False
    step("env")
    warn(why)
    warn(f"{env_path.name} has settings from earlier runs: {' '.join(lost)}")
    if dry:
        plan(f"without --dry-run, offer to replace {env_path.name} with a fresh copy of "
             f"{example.name} (keeping a backup)")
        return False
    if not sys.stdin.isatty():
        ok(f"not a terminal, so keeping {env_path.name}; {kept}")
        return False
    try:
        answer = input(f"   Replace {env_path.name} with a fresh copy of {example.name} "
                       "(a backup is kept)? [y/N] ")
    except EOFError:
        answer = ""
    if answer.strip().lower() not in ("y", "yes"):
        ok(f"keeping {env_path.name}; {kept}")
        return False
    backup = env_path.with_name(f"{env_path.name}.bak-{time.strftime('%Y%m%d-%H%M%S')}")
    shutil.copy2(env_path, backup)
    shutil.copyfile(example, env_path)
    ok(f"replaced {env_path.name} with {example.name}; the old one is in {backup.name}")
    return True


def load_env(env_path: Path) -> dict[str, str]:
    env = read_env(env_path)
    drop_shell_exports(env)
    return env


def write_env(path: Path, updates: dict[str, str]) -> None:
    """Set keys in .env in place: replace KEY=..., else uncomment '# KEY=...', else append."""
    lines = path.read_text().splitlines() if path.exists() else []
    for key, value in updates.items():
        new = f"{key}={value}"
        for pattern in (rf"^\s*{key}=", rf"^\s*#\s*{key}="):
            idx = next((i for i, l in enumerate(lines) if re.match(pattern, l)), None)
            if idx is not None:
                lines[idx] = new
                break
        else:
            lines.append(new)
    path.write_text("\n".join(lines) + "\n")
    path.chmod(0o600)


def host_of(addr: str) -> str:
    addr = addr.split(",")[0].strip()
    if "://" in addr:
        return urllib.parse.urlparse(addr).hostname or ""
    return addr.rsplit(":", 1)[0]


def sql_ident(topic: str) -> str:
    return re.sub(r"[^a-z0-9_]", "_", topic.lower())


# --------------------------------------------------------------------------- preflight

def preflight(env: dict[str, str], skip_checks: bool) -> dict:
    step("preflight")

    profile = rpk("profile", "current")
    printed = rpk("profile", "print")

    def field(name: str) -> str:
        m = re.search(rf"^\s*{name}:\s*(.*)$", printed, re.M)
        return m.group(1).strip().strip('"') if m else ""

    if field("from_cloud") != "true" or not field("cluster_id"):
        die(f"rpk profile '{profile}' is not a Redpanda Cloud cluster profile.\n"
            "Select the BYOC cluster with: rpk cloud cluster select")
    if field("cluster_type") != "TYPE_BYOC":
        die(f"rpk profile '{profile}' points at a {field('cluster_type') or 'non-BYOC'} cluster; "
            "Redpanda SQL needs BYOC. Select it with: rpk cloud cluster select")
    cluster_id = field("cluster_id")
    ok(f"rpk profile '{profile}' -> BYOC cluster {field('cluster_name')} ({cluster_id})")

    token = rpk("cloud", "auth", "token")
    exp = jwt_expiry(token)
    if exp is not None and exp < time.time() + 60:
        die("the Redpanda Cloud token from rpk has expired. Run: rpk cloud login")
    try:
        cluster = http("GET", f"{CONTROL_PLANE}/v1/clusters/{cluster_id}", token)["cluster"]
    except ApiError as e:
        if e.status in (401, 403):
            die(f"Redpanda Cloud rejected the rpk token ({e.message}). Run: rpk cloud login")
        die(f"could not read cluster {cluster_id}: {e}")
    mins = f", valid for {int((exp - time.time()) / 60)} min" if exp else ""
    ok(f"rpk is authenticated to Redpanda Cloud{mins}")

    if cluster.get("state") != "STATE_READY":
        die(f"cluster state is {cluster.get('state')}, not STATE_READY")

    info = {
        "token": token,
        "cluster_id": cluster_id,
        "name": cluster.get("name") or cluster_id,
        "region": cluster.get("region", ""),
        "created_at": cluster.get("created_at", ""),
        "dataplane": cluster["dataplane_api"]["url"].rstrip("/"),
        "brokers": ",".join(cluster["kafka_api"]["seed_brokers"]),
        "schema_registry": cluster["schema_registry"]["url"].rstrip("/"),
        "rpsql": (cluster.get("rpsql") or {}),
    }

    # .env must describe the same cluster, so we never write a password for cluster A
    # into a .env that the pipelines use for cluster B.
    if env.get("RP_BROKERS") and host_of(env["RP_BROKERS"]) != host_of(info["brokers"]):
        raise EnvMismatch(f".env RP_BROKERS ({env['RP_BROKERS']}) is not the seed broker of "
                          f"{info['name']}, the cluster rpk selects ({info['brokers']}).")
    if env.get("SR_URL") and host_of(env["SR_URL"]) != host_of(info["schema_registry"]):
        raise EnvMismatch(f".env SR_URL ({env['SR_URL']}) is not the Schema Registry of "
                          f"{info['name']}, the cluster rpk selects ({info['schema_registry']}).")
    ok(f"Data Plane API {info['dataplane']}")

    props = cluster_props(cluster)
    info["props"] = props
    problems = []
    prefix = env.get("TOPIC_PREFIX", "")
    if "." in prefix and not props.get("iceberg_topic_name_dot_replacement"):
        problems.append(f"TOPIC_PREFIX '{prefix}' has a dot and iceberg_topic_name_dot_replacement "
                        "is unset; AWS Glue table names can't contain dots (use e.g. 'dev_')")
    report_problems(problems, skip_checks)
    return info


def cluster_props(cluster: dict) -> dict:
    return (cluster.get("cluster_configuration") or {}).get("computed_properties") or {}


def report_problems(problems: list[str], skip_checks: bool) -> None:
    for p in problems:
        if skip_checks:
            warn(p)
        else:
            print(f"   FAIL  {p}")
    if problems and not skip_checks:
        die("the cluster is not ready for the demo (see FAIL lines). Fix it, "
            "or re-run with --skip-checks to continue anyway.")


def iceberg_ready(props: dict) -> list[str]:
    problems = []
    if str(props.get("iceberg_enabled")).lower() != "true":
        problems.append("Iceberg is not enabled on the cluster (iceberg_enabled=false); "
                        "run the iceberg step")
    elif props.get("iceberg_catalog_type") != "rest":
        problems.append(f"iceberg_catalog_type is '{props.get('iceberg_catalog_type')}'; "
                        "Redpanda SQL needs a REST catalog (AWS Glue)")
    return problems


# --------------------------------------------------------------------------- steps

# --------------------------------------------------------------------------- create

def wait_operation(token: str, op: dict, what: str, timeout_s: int = 90 * 60) -> dict:
    """Poll a Control Plane long-running operation until it completes."""
    deadline, last = time.time() + timeout_s, ""
    while True:
        op = http("GET", f"{CONTROL_PLANE}/v1/operations/{op['id']}", token)["operation"]
        state = op.get("state", "")
        if state == "STATE_COMPLETED":
            return op
        if state == "STATE_FAILED":
            die(f"{what} failed: {json.dumps(op.get('error') or op)[:500]}")
        if state != last:
            print(f"   ...   {what}: {state}")
            last = state
        if time.time() > deadline:
            die(f"{what} still {state} after {timeout_s // 60} min (operation {op['id']})")
        time.sleep(30)


def create_cluster(env: dict[str, str], dry: bool) -> None:
    """Create the BYOC cluster without the Cloud UI, then point rpk at it.

    Redpanda SQL is not enabled here: the rpsql step turns it on after the iceberg step,
    which is the order in which Redpanda Cloud links the SQL catalog to Glue at once.
    """
    step("create")
    get = lambda k, d: env.get(k) or d  # noqa: E731
    name = get("CLUSTER_NAME", "med2-demo")
    group = get("CLUSTER_RESOURCE_GROUP", "med2-demo")
    region = get("CLUSTER_REGION", "us-east-2")
    zones = [z.strip() for z in get("CLUSTER_ZONES", "use2-az1").split(",") if z.strip()]
    tier = get("CLUSTER_TIER", "tier-1-aws-v3-arm")
    cidr = get("CLUSTER_CIDR", "10.0.0.0/20")
    token = rpk("cloud", "auth", "token")
    exp = jwt_expiry(token)
    if exp is not None and exp < time.time() + 60:
        die("the Redpanda Cloud token from rpk has expired. Run: rpk cloud login")

    clusters = [c for c in http("GET", f"{CONTROL_PLANE}/v1/clusters?page_size=100", token).get("clusters", [])
                if c.get("name") == name]
    if clusters:
        c = clusters[0]
        if c.get("type") != "TYPE_BYOC":
            die(f"a {c.get('type')} cluster named {name} already exists; set CLUSTER_NAME")
        ok(f"cluster {name} ({c['id']}) already exists: {c.get('state')}")
        if dry:
            plan(f"rpk cloud cluster select {c['id']}")
            return
        if c.get("state") == "STATE_CREATING_AGENT":
            byoc_apply(c["id"])
        select_cluster(token, c["id"], name)
        return

    groups = http("GET", f"{CONTROL_PLANE}/v1/resource-groups?filter.name_contains={urllib.parse.quote(group)}",
                  token).get("resource_groups", [])
    rg = next((g for g in groups if g["name"] == group), None)
    nets = http("GET", f"{CONTROL_PLANE}/v1/networks?page_size=100", token).get("networks", [])
    net = next((n for n in nets if n.get("name") == name and n.get("region") == region
                and (not rg or n.get("resource_group_id") == rg["id"])), None)
    spec = (f"BYOC on AWS {region}, zones {', '.join(zones)}, tier {tier}, public, "
            f"resource group {group}, network {cidr}")
    if dry:
        plan(f"{'use' if rg else 'create'} resource group {group}")
        plan(f"{'use' if net else 'create'} network {name} ({cidr})")
        plan(f"create cluster {name}: {spec}")
        plan(f"rpk cloud byoc aws apply --redpanda-id=<new cluster id>   (uses your AWS credentials)")
        plan("wait until the cluster is ready (30-60 min), then rpk cloud cluster select <id>")
        return

    if not rg:
        rg = http("POST", f"{CONTROL_PLANE}/v1/resource-groups", token, {"resource_group": {"name": group}})["resource_group"]
        ok(f"created resource group {group}")
    else:
        ok(f"resource group {group} exists")
    if not net:
        op = http("POST", f"{CONTROL_PLANE}/v1/networks", token, {"network": {
            "name": name, "resource_group_id": rg["id"], "cloud_provider": "CLOUD_PROVIDER_AWS",
            "cluster_type": "TYPE_BYOC", "region": region, "cidr_block": cidr}})["operation"]
        net_id = op["metadata"]["network_id"]
        wait_operation(token, op, f"network {name}", timeout_s=20 * 60)
        ok(f"created network {name} ({net_id})")
    else:
        net_id = net["id"]
        ok(f"network {name} exists ({net_id})")

    op = http("POST", f"{CONTROL_PLANE}/v1/clusters", token, {"cluster": {
        "name": name, "type": "TYPE_BYOC", "cloud_provider": "CLOUD_PROVIDER_AWS",
        "connection_type": "CONNECTION_TYPE_PUBLIC", "region": region, "zones": zones,
        "throughput_tier": tier, "resource_group_id": rg["id"], "network_id": net_id}})["operation"]
    cluster_id = op["metadata"]["cluster_id"]
    ok(f"cluster {name} accepted ({cluster_id}): {spec}")
    byoc_apply(cluster_id)
    wait_operation(token, op, f"cluster {name}")
    ok(f"cluster {name} is ready")
    select_cluster(token, cluster_id, name)


def byoc_apply(cluster_id: str) -> None:
    """Provision the Redpanda agent in your AWS account; it then builds the rest."""
    print(f"   ...   rpk cloud byoc aws apply --redpanda-id={cluster_id} (uses your AWS credentials)")
    res = subprocess.run(["rpk", "cloud", "byoc", "aws", "apply", f"--redpanda-id={cluster_id}"],
                         timeout=60 * 60)
    if res.returncode != 0:
        die(f"rpk cloud byoc aws apply failed. Fix it (AWS credentials?), then re-run with --create: "
            "the script picks up the existing cluster")
    ok("Redpanda agent provisioned in AWS")


def select_cluster(token: str, cluster_id: str, name: str) -> None:
    rpk("cloud", "cluster", "select", cluster_id)
    ok(f"rpk profile now points at {name} ({cluster_id})")


def ensure_rpsql(info: dict, env: dict[str, str], dry: bool) -> None:
    """Turn Redpanda SQL on if it's off. Billed while enabled, even when idle."""
    step("rpsql")
    if info["rpsql"].get("enabled") and info["rpsql"].get("url"):
        ok(f"Redpanda SQL at {info['rpsql']['url']}")
        return
    replicas = int(env.get("RPSQL_REPLICAS") or 1)
    if dry:
        plan(f"enable Redpanda SQL with {replicas} node(s): PATCH /v1/clusters/{info['cluster_id']} rpsql.enabled")
        return
    token = info["token"]
    op = http("PATCH", f"{CONTROL_PLANE}/v1/clusters/{info['cluster_id']}?update_mask=rpsql.enabled,rpsql.replicas",
              token, {"rpsql": {"enabled": True, "replicas": replicas}})["operation"]
    wait_operation(token, op, "enabling Redpanda SQL", timeout_s=45 * 60)
    cluster = http("GET", f"{CONTROL_PLANE}/v1/clusters/{info['cluster_id']}", token)["cluster"]
    info["rpsql"] = cluster.get("rpsql") or {}
    if not info["rpsql"].get("url"):
        die("Redpanda SQL is enabled but has no endpoint yet; re-run in a few minutes")
    ok(f"Redpanda SQL enabled at {info['rpsql']['url']}")


def prop_str(value) -> str:
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, list):
        return json.dumps(value)
    return "" if value is None else str(value)


def ensure_iceberg(info: dict, env: dict[str, str], skip_checks: bool, dry: bool) -> bool:
    """Enable Iceberg with AWS Glue as the REST catalog. See
    https://docs.redpanda.com/cloud-data-platform/manage/iceberg/iceberg-topics-aws-glue/

    Returns True when changes are still pending (dry run), so later steps know."""
    step("iceberg")
    props, cluster_id = info["props"], info["cluster_id"]
    region = env.get("AWS_GLUE_REGION") or info["region"]
    bucket = f"redpanda-cloud-storage-{cluster_id}"
    base = (env.get("iceberg_rest_catalog_base_location") or f"s3://{bucket}/iceberg")
    namespace = env.get("ICEBERG_NAMESPACE")

    problems = []
    if region != info["region"]:
        problems.append(f"AWS_GLUE_REGION is {region} but the cluster is in {info['region']}; "
                        "the Glue Data Catalog must be in the cluster's account and region")
    if not base.startswith(f"s3://{bucket}/"):
        # Usually a leftover in .env from an earlier cluster: Iceberg would then write to
        # another cluster's bucket (or one that's gone) and no Glue table would ever appear.
        problems.append(f"Iceberg base location {base} is not in this cluster's bucket s3://{bucket}/ "
                        "(a leftover in .env from another cluster?); remove iceberg_rest_catalog_base_location "
                        "from .env to use the default")
    if info["created_at"] and info["created_at"] < "2026-03-01":
        warn("cluster created before March 2026: grant it Glue access first with "
             f"`rpk cloud byoc aws apply --redpanda-id={cluster_id}`")
    report_problems(problems, skip_checks)

    # Glue doesn't support Redpanda deleting Iceberg tables, so iceberg_delete=false.
    desired = {
        "iceberg_enabled": "true",
        "iceberg_delete": "false",
        "iceberg_catalog_type": "rest",
        "iceberg_rest_catalog_endpoint": f"https://glue.{region}.amazonaws.com/iceberg",
        "iceberg_rest_catalog_authentication_mode": "aws_sigv4",
        "iceberg_rest_catalog_credentials_source": "sts",
        "iceberg_rest_catalog_aws_region": region,
        "iceberg_rest_catalog_base_location": base,
    }
    enabled = prop_str(props.get("iceberg_enabled")) == "true"
    if namespace:
        ns_value = json.dumps([namespace])
        if not enabled:
            desired["iceberg_default_catalog_namespace"] = ns_value
        elif prop_str(props.get("iceberg_default_catalog_namespace")) != ns_value:
            warn(f"Iceberg is already enabled with namespace "
                 f"{prop_str(props.get('iceberg_default_catalog_namespace'))}; it can't change "
                 f"to {ns_value}")

    todo = {k: v for k, v in desired.items() if prop_str(props.get(k)) != v}
    if not todo:
        ok(f"Iceberg on, AWS Glue catalog in {region}, tables under {base}")
        return False
    args = [f"{k}={v}" for k, v in todo.items()]
    if dry:
        plan("rpk cluster config set \\\n         " + " \\\n         ".join(args))
        return True

    set_cluster_config(info, args, expect=desired)
    ok(f"Iceberg on, AWS Glue catalog in {region}, tables under {base}")
    return False


def set_cluster_config(info: dict, args: list[str], expect: dict[str, str]) -> None:
    """rpk cluster config set, then wait until the control plane reports `expect`."""
    print("   ...   rpk cluster config set (this can take several minutes)")
    rpk("cluster", "config", "set", *args, "--no-confirm", "--timeout", "15m", timeout=16 * 60)
    deadline = time.time() + 15 * 60
    while True:
        cluster = http("GET", f"{CONTROL_PLANE}/v1/clusters/{info['cluster_id']}",
                       info["token"])["cluster"]
        info["props"] = props = cluster_props(cluster)
        left = [k for k, v in expect.items() if prop_str(props.get(k)) != v]
        if not left:
            return
        if time.time() > deadline:
            die(f"cluster config still differs after 15 min: {', '.join(left)}")
        time.sleep(15)


def ensure_user(dp: str, token: str, env: dict[str, str], rotate: bool, dry: bool) -> str | None:
    """Returns the new password, or None if the existing one in .env is kept."""
    step("user")
    name = env["RP_SASL_USER"]  # main() defaults it
    mech_env = env.get("RP_SASL_MECHANISM", "SCRAM-SHA-256")
    mechanism = SASL_MECHANISMS.get(mech_env) or die(
        f"RP_SASL_MECHANISM must be one of {', '.join(SASL_MECHANISMS)}, not '{mech_env}'")

    q = urllib.parse.urlencode({"filter.name": name})
    users = http("GET", f"{dp}/v1/users?{q}", token).get("users", [])
    exists = any(u.get("name") == name for u in users)
    have_password = bool(env.get("RP_SASL_PASSWORD"))

    if exists and have_password and not rotate:
        ok(f"user {name} exists; keeping the password in .env (--rotate-password to replace it)")
        return None

    password = secrets.token_urlsafe(32)
    if dry:
        plan(f"{'reset the password of' if exists else 'create'} user {name} ({mech_env})")
        return None
    if exists:
        body = {"mechanism": mechanism, "password": password}
        try:
            http("PUT", f"{dp}/v1/users/{urllib.parse.quote(name)}", token, body)
        except ApiError as e:
            if e.status != 400:
                raise
            http("PUT", f"{dp}/v1/users/{urllib.parse.quote(name)}", token, {"user": body})
        ok(f"user {name} exists; set a new random password")
    else:
        http("POST", f"{dp}/v1/users", token,
             {"name": name, "password": password, "mechanism": mechanism})
        ok(f"created user {name} ({mech_env}) with a random password")
    return password


def ensure_acls(dp: str, token: str, user: str, topics: list[str], dry: bool) -> None:
    """Least privilege for the CDC pipelines (Kafka) plus reading the topics for debugging."""
    step("acls")
    principal = f"User:{user}"
    acls = []
    for t in topics:
        for op in ("WRITE", "READ", "DESCRIBE", "DESCRIBE_CONFIGS"):
            acls.append(("TOPIC", t, "LITERAL", op))
        for op in ("READ", "DESCRIBE"):  # schema_registry_encode reads <topic>-value
            acls.append(("SUBJECT", f"{t}-value", "LITERAL", op))
    # franz-go (Connect's redpanda output) uses the idempotent producer.
    for op in ("IDEMPOTENT_WRITE", "DESCRIBE"):
        acls.append(("CLUSTER", "kafka-cluster", "LITERAL", op))

    for rtype, rname, pattern, op in acls:
        label = f"{op.lower():<16} {rtype.lower()} {rname}"
        if dry:
            plan(f"allow {label}")
            continue
        http("POST", f"{dp}/v1/acls", token, {
            "principal": principal,
            "host": "*",
            "resource_type": f"RESOURCE_TYPE_{rtype}",
            "resource_name": rname,
            "resource_pattern_type": f"RESOURCE_PATTERN_TYPE_{pattern}",
            "operation": f"OPERATION_{op}",
            "permission_type": "PERMISSION_TYPE_ALLOW",
        })
        ok(f"allow {label}")


def ensure_schemas(sr: str, token: str, topics: dict[str, dict], dry: bool) -> None:
    step("schemas")
    for topic, spec in topics.items():
        subject = f"{topic}-value"
        schema = json.loads((ROOT / spec["schema"]).read_text())
        if dry:
            plan(f"register {spec['schema']} as {subject}")
            continue
        url = f"{sr}/subjects/{urllib.parse.quote(subject, safe='')}/versions"
        res = http("POST", url, token,
                   {"schema": json.dumps(schema), "schemaType": "AVRO"},
                   content_type="application/vnd.schemaregistry.v1+json")
        ok(f"{subject} -> schema id {res.get('id')}")


def ensure_topics(dp: str, token: str, topics: dict[str, dict], partitions: int,
                  replicas: int, retention_ms: str, lag_ms: str, dry: bool,
                  validate: bool = True) -> None:
    step("topics")
    existing = {t["name"]: t for t in http("GET", f"{dp}/v1/topics?page_size=-1", token)
                .get("topics", [])}
    for topic, spec in topics.items():
        configs = {
            "cleanup.policy": "delete",
            "retention.ms": retention_ms,
            "redpanda.iceberg.mode": "value_schema_id_prefix",
            "redpanda.iceberg.target.lag.ms": lag_ms,
            "redpanda.iceberg.partition.spec": spec["partition_spec"],
        }
        summary = (f"{topic}: {partitions} partitions x{replicas}, retention {retention_ms} ms, "
                   f"iceberg lag {lag_ms} ms, partitioned by {spec['partition_spec']}")
        if topic not in existing:
            if dry and not validate:
                plan(f"create {summary}")
                continue
            q = "?validate_only=true" if dry else ""
            res = http("POST", f"{dp}/v1/topics{q}", token, {
                "name": topic,
                "partition_count": partitions,
                "replication_factor": replicas,
                "configs": [{"name": k, "value": v} for k, v in configs.items()],
            })
            if dry:
                plan(f"create {summary} (validated by the API)")
            else:
                ok(f"created {summary} (got {res.get('partition_count')} partitions "
                   f"x{res.get('replication_factor')})")
            continue

        have = existing[topic]
        if have.get("partition_count") not in (None, partitions):
            warn(f"{topic} exists with {have.get('partition_count')} partitions (wanted "
                 f"{partitions}); not changing it")
        if dry:
            plan(f"{topic} exists; set its configs to {configs}")
            continue
        http("PATCH", f"{dp}/v1/topics/{urllib.parse.quote(topic, safe='')}/configurations",
             token, [{"name": k, "value": v, "operation": "CONFIG_ALTER_OPERATION_SET"}
                     for k, v in configs.items()])
        ok(f"{topic} exists; configs set ({summary.split(': ', 1)[1]})")


def sql_connect(rpsql_url: str, token: str) -> psycopg.Connection:
    host, _, port = rpsql_url.rpartition(":")
    return psycopg.connect(host=host, port=int(port or 5432), dbname="oxla", user="ignored",
                           password=token, options="auth_method=bearer", sslmode="require",
                           autocommit=True, connect_timeout=15)


def ensure_sql_tables(rpsql_url: str, token: str, topics: dict[str, dict], dry: bool) -> None:
    step("sql")
    statements = []
    for topic in topics:
        table = sql_ident(topic)
        # SCHEMA_ID decodes each record with the schema version that wrote it, so a later
        # schema change doesn't break older records (run REFRESH after registering it).
        statements.append((table, (
            f"CREATE TABLE IF NOT EXISTS default_redpanda_catalog=>{table} WITH (\n"
            f"  topic = '{topic}',\n"
            f"  schema_subject = '{topic}-value',\n"
            f"  schema_lookup_policy = 'SCHEMA_ID'\n"
            f")")))
    try:
        conn = sql_connect(rpsql_url, token)
    except psycopg.Error as e:
        die(f"could not connect to Redpanda SQL at {rpsql_url}: {e}")
    with conn:
        who = conn.execute("SELECT current_user").fetchone()[0]
        ok(f"connected to Redpanda SQL as {who}")
        if dry:
            for _, stmt in statements:
                plan(re.sub(r"\s*\n\s*", " ", stmt))
            return
        for table, stmt in statements:
            conn.execute(stmt)
            cur = conn.execute(f"SELECT * FROM default_redpanda_catalog=>{table} LIMIT 0")
            ok(f"default_redpanda_catalog=>{table} ({len(cur.description)} columns)")
        cur = conn.execute("DESCRIBE REDPANDA CATALOG default_redpanda_catalog")
        row = dict(zip([d.name for d in cur.description], cur.fetchone() or ()))
        if row.get("iceberg_catalog"):
            ok(f"default_redpanda_catalog reads history from Iceberg catalog {row['iceberg_catalog']}")
        else:
            warn("default_redpanda_catalog is not linked to an Iceberg catalog yet, so queries "
                 "see only what is still in the topics. Redpanda Cloud links it on its own, but "
                 "after Iceberg is enabled this may take a couple of minutes. Check with: "
                 "DESCRIBE REDPANDA CATALOG default_redpanda_catalog")


# --------------------------------------------------------------------------- sqlauth
#
# The engine and `make sql` log in to Redpanda SQL with a Cloud service account (client
# credentials), so a demo never stops because an `rpk cloud login` token expired. The
# account gets SQL_ROLE, bound to this cluster only. SQL: Manage, not SQL: Access: an
# Access user can't read a table until a Manage user GRANTs it, and the demo only reads.
# Roles and service accounts are organization-wide, and the organization is shared, so
# both carry the demo's name and teardown removes only those.

SQL_ROLE = "med2-demo-sql"
SQL_PERMISSIONS = ["dataplane_sql_manage", "dataplane_sql_access"]


def sql_service_account_name(cluster_id: str) -> str:
    return f"med2-demo-sql-{cluster_id}"


def find_service_account(token: str, name: str) -> dict | None:
    q = urllib.parse.urlencode({"filter.name": name})
    return next((a for a in list_all(token, f"/v1/service-accounts?{q}", "service_accounts")
                 if a.get("name") == name), None)


def cluster_binding(token: str, account_id: str, cluster_id: str) -> dict | None:
    q = urllib.parse.urlencode({"filter.role_name": SQL_ROLE,
                                "filter.scope.resource_type": "SCOPE_RESOURCE_TYPE_CLUSTER",
                                "filter.scope.resource_id": cluster_id})
    return next((b for b in list_all(token, f"/v1/role-bindings?{q}", "role_bindings")
                 if b.get("account_id") == account_id), None)


def ensure_sql_service_account(info: dict, env: dict[str, str], rotate: bool, dry: bool) -> dict[str, str]:
    """Returns the .env updates (RPSQL_CLIENT_ID / RPSQL_CLIENT_SECRET), empty if .env is kept."""
    step("sqlauth")
    token, cluster_id = info["token"], info["cluster_id"]
    name = sql_service_account_name(cluster_id)
    scope = {"resource_type": "SCOPE_RESOURCE_TYPE_CLUSTER", "resource_id": cluster_id}

    roles = list_all(token, "/v1/roles", "roles")
    role = next((r for r in roles if r.get("name") == SQL_ROLE), None)
    if role and not set(SQL_PERMISSIONS) <= set(role.get("permissions", [])):
        die(f"role {SQL_ROLE} exists without {', '.join(SQL_PERMISSIONS)}; fix it in Organization IAM > Roles")
    account = find_service_account(token, name)
    if dry:
        plan(f"create role {SQL_ROLE} ({', '.join(SQL_PERMISSIONS)})" if not role else f"role {SQL_ROLE} exists")
        plan(f"create service account {name}, bound to {SQL_ROLE} on this cluster" if not account
             else f"service account {name} exists; check its {SQL_ROLE} binding")
        plan("write RPSQL_CLIENT_ID and RPSQL_CLIENT_SECRET to .env, then log in to Redpanda SQL with them")
        return {}

    if not role:
        http("POST", f"{CONTROL_PLANE}/v1/roles", token, {"role": {
            "name": SQL_ROLE, "permissions": SQL_PERMISSIONS,
            "description": "MED 2.0 demo: Redpanda SQL access for the demo's service accounts"}})
        ok(f"created role {SQL_ROLE}")
    else:
        ok(f"role {SQL_ROLE} exists")

    updates: dict[str, str] = {}
    if not account:
        account = http("POST", f"{CONTROL_PLANE}/v1/service-accounts", token, {"service_account": {
            "name": name,
            "description": f"MED 2.0 demo: the recovery engine's Redpanda SQL login on {info['name']}",
            "role_bindings": [{"role_name": SQL_ROLE, "scope": scope}]}})["service_account"]
        updates = account.get("auth0_client_credentials") or {}
        ok(f"created service account {name}")
    else:
        creds = account.get("auth0_client_credentials") or {}
        keep = (env.get("RPSQL_CLIENT_ID") == creds.get("client_id") and env.get("RPSQL_CLIENT_SECRET")
                and not rotate)
        if keep:
            ok(f"service account {name} exists; keeping the secret in .env (--rotate-password to replace it)")
        else:
            account = http("GET", f"{CONTROL_PLANE}/v1/service-accounts/{account['id']}/rotate-secret",
                           token)["service_account"]
            updates = account.get("auth0_client_credentials") or {}
            ok(f"service account {name} exists; rotated its secret")

    if not cluster_binding(token, account["id"], cluster_id):
        http("POST", f"{CONTROL_PLANE}/v1/role-bindings", token, {"role_binding": {
            "account_id": account["id"], "role_name": SQL_ROLE, "scope": scope}})
        ok(f"bound {name} to {SQL_ROLE} on this cluster")
    else:
        ok(f"{name} has {SQL_ROLE} on this cluster")

    if updates and not (updates.get("client_id") and updates.get("client_secret")):
        die(f"Redpanda Cloud returned no client credentials for {name}")
    return {"RPSQL_CLIENT_ID": updates["client_id"], "RPSQL_CLIENT_SECRET": updates["client_secret"]} if updates else {}


def check_sql_login(rpsql_url: str, client_id: str, client_secret: str, table: str,
                    timeout_s: int = 180) -> None:
    """Log in with the client credentials and read one table. Redpanda Cloud provisions the
    SQL user on its next sync after the role binding, so the first tries can fail."""
    host, _, port = rpsql_url.rpartition(":")
    deadline, last = time.time() + timeout_s, None
    while time.time() < deadline:
        try:
            with psycopg.connect(host=host, port=int(port or 5432), dbname="oxla", user=client_id,
                                 password=client_secret, options="auth_method=client_secret",
                                 sslmode="require", autocommit=True, connect_timeout=15) as conn:
                who = conn.execute("SELECT current_user").fetchone()[0]
                conn.execute(f"SELECT * FROM default_redpanda_catalog=>{table} LIMIT 0")
                ok(f"logged in to Redpanda SQL as {who} and read {table}")
                return
        except psycopg.Error as e:
            last = str(e).strip().splitlines()[-1]
            print(f"   ...   waiting for Redpanda SQL to provision the service account ({last})")
            time.sleep(15)
    die(f"the service account could not log in to Redpanda SQL after {timeout_s} s: {last}")


def delete_sql_service_account(token: str, cluster_id: str) -> None:
    """Teardown: the cluster's service account, then SQL_ROLE once nothing is bound to it."""
    step("service account")
    name = sql_service_account_name(cluster_id)
    account = find_service_account(token, name)
    if account:
        if b := cluster_binding(token, account["id"], cluster_id):
            http("DELETE", f"{CONTROL_PLANE}/v1/role-bindings/{b['id']}", token)
        http("DELETE", f"{CONTROL_PLANE}/v1/service-accounts/{account['id']}", token)
        ok(f"deleted service account {name}")
    else:
        ok(f"no service account {name}")
    q = urllib.parse.urlencode({"filter.role_name": SQL_ROLE})
    role = next((r for r in list_all(token, "/v1/roles", "roles") if r.get("name") == SQL_ROLE), None)
    if not role:
        return
    if left := list_all(token, f"/v1/role-bindings?{q}", "role_bindings"):
        ok(f"keeping role {SQL_ROLE}: {len(left)} other binding(s) use it")
    else:
        http("DELETE", f"{CONTROL_PLANE}/v1/roles/{role['id']}", token)
        ok(f"deleted role {SQL_ROLE}")


# --------------------------------------------------------------------------- teardown
#
# Order, from https://docs.redpanda.com/cloud-data-platform/manage/api/cloud-byoc-controlplane-api/#delete-a-cluster
#   1. DELETE /v1/clusters/{id}; wait for STATE_DELETING_AGENT (the brokers are gone).
#   2. Glue tables and their S3 files (iceberg_delete=false, so Redpanda leaves them).
#   3. rpk cloud byoc aws destroy: the agent and the VPC in your AWS account.
#   4. Wait for the delete operation; DELETE /v1/networks/{id}.
#   5. DELETE /v1/resource-groups/{id}, only for the demo's own, empty resource group.


def list_all(token: str, path: str, key: str) -> list[dict]:
    items, page = [], ""
    while True:
        sep = "&" if "?" in path else "?"
        res = http("GET", f"{CONTROL_PLANE}{path}{sep}page_size=100" + (f"&page_token={page}" if page else ""), token)
        items += res.get(key, [])
        page = res.get("next_page_token", "")
        if not page:
            return items


def get_cluster(token: str, cluster_id: str) -> dict | None:
    """The cluster, or None once it's deleted (the API answers 404, or 403 for a deleted ID)."""
    try:
        return http("GET", f"{CONTROL_PLANE}/v1/clusters/{cluster_id}", token)["cluster"]
    except ApiError as e:
        if e.status in (403, 404) and not any(c["id"] == cluster_id for c in list_all(token, "/v1/clusters", "clusters")):
            return None
        raise


def find_demo_cluster(env: dict[str, str]) -> dict:
    """The cluster the rpk profile selects, with its network and resource group."""
    printed = rpk("profile", "print")

    def field(name: str) -> str:
        m = re.search(rf"^\s*{name}:\s*(.*)$", printed, re.M)
        return m.group(1).strip().strip('"') if m else ""

    cluster_id, name = field("cluster_id"), field("cluster_name")
    if field("from_cloud") != "true" or not cluster_id:
        die("the rpk profile doesn't select a Redpanda Cloud cluster; select the demo's with "
            "`rpk cloud cluster select`, or run with --keep-cluster to clean up Glue and S3 only")
    token = rpk("cloud", "auth", "token")
    exp = jwt_expiry(token)
    if exp is not None and exp < time.time() + 60:
        die("the Redpanda Cloud token from rpk has expired. Run: rpk cloud login")

    c = get_cluster(token, cluster_id)
    if c:
        if c.get("type") != "TYPE_BYOC":
            die(f"{c.get('name')} is a {c.get('type')} cluster, not BYOC; not deleting it")
        # Same guard as setup: never delete a cluster that .env doesn't point at.
        seed = ",".join((c.get("kafka_api") or {}).get("seed_brokers") or [])
        if env.get("RP_BROKERS") and seed and host_of(env["RP_BROKERS"]) != host_of(seed):
            die(f".env RP_BROKERS ({env['RP_BROKERS']}) is not the seed broker of {c.get('name')} "
                f"({seed}), the cluster rpk selects. Select the demo's cluster first.")
        name = c.get("name") or name

    nets = list_all(token, "/v1/networks", "networks")
    if c:
        net = next((n for n in nets if n["id"] == c.get("network_id")), None)
    else:
        # The cluster is gone (an earlier run stopped part way): --create names the network
        # after the cluster.
        net = next((n for n in nets if n.get("name") == name and n.get("cluster_type") == "TYPE_BYOC"), None)
    rg_id = (c or {}).get("resource_group_id") or (net or {}).get("resource_group_id")
    rg = None
    if rg_id:
        rg = next((g for g in list_all(token, "/v1/resource-groups", "resource_groups") if g["id"] == rg_id), None)
    others = [o["name"] for o in list_all(token, "/v1/clusters", "clusters")
              if net and o.get("network_id") == net["id"] and o["id"] != cluster_id]
    return {"token": token, "id": cluster_id, "name": name, "cluster": c, "network": net,
            "network_shared_with": others, "resource_group": rg}


class GlueCleanup:
    """The demo's Iceberg tables in AWS Glue and their files in S3.

    Only deletes files under the Iceberg base location, never the rest of the bucket (which also
    holds the cluster's tiered storage), and never Glue databases other than the demo's."""

    def __init__(self, env: dict[str, str], cluster_id: str, cluster: dict | None = None):
        import boto3
        from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
        self.ClientError, self.BotoCoreError = ClientError, BotoCoreError

        # While the cluster exists, its Iceberg config says what Redpanda actually used;
        # otherwise fall back to .env and the setup's defaults.
        props = cluster_props(cluster) if cluster else {}
        get = lambda k: env.get(k) or ""  # noqa: E731
        ns = props.get("iceberg_default_catalog_namespace")
        self.namespace = (ns[0] if isinstance(ns, list) and ns else "") or get("ICEBERG_NAMESPACE") or "redpanda"
        self.region = (props.get("iceberg_rest_catalog_aws_region") or get("AWS_GLUE_REGION")
                       or (cluster or {}).get("region") or get("CLUSTER_REGION") or "us-east-2")
        base = (props.get("iceberg_rest_catalog_base_location") or get("iceberg_rest_catalog_base_location")).rstrip("/")
        if not base:
            if not cluster_id:
                die("set iceberg_rest_catalog_base_location in .env (no cluster_id in the rpk profile)")
            base = f"s3://redpanda-cloud-storage-{cluster_id}/iceberg"
        m = re.match(r"^s3://([^/]+)/(.+)$", base)
        if not m:
            die(f"iceberg_rest_catalog_base_location must look like s3://<bucket>/<path>, not '{base}'")
        self.base, self.bucket = base, m.group(1)
        # Only ever delete files in this cluster's own bucket.
        self.files_ok = not cluster_id or self.bucket == f"redpanda-cloud-storage-{cluster_id}"
        if not self.files_ok:
            warn(f"the Iceberg base location {base} is not in this cluster's bucket "
                 f"(redpanda-cloud-storage-{cluster_id}); deleting Glue tables only, no S3 files")
        prefix = env.get("TOPIC_PREFIX", "")
        # Each topic's table, plus the dead-letter table for records Iceberg couldn't take.
        names = [f"{prefix}{t}" for t in TOPICS]
        self.names = names + [f"{n}~dlq" for n in names]
        try:
            self.account = boto3.client("sts", region_name=self.region).get_caller_identity()["Account"]
        except (NoCredentialsError, BotoCoreError, ClientError) as e:
            die(f"no usable AWS credentials ({e}). Set AWS_PROFILE or run: aws sso login")
        self.glue = boto3.client("glue", region_name=self.region)
        self.s3 = boto3.client("s3", region_name=self.region)
        self.drop_db = self.namespace != "redpanda"   # 'redpanda' is the shared default; never delete it

    def _keys(self, location: str) -> list[str]:
        keys = []
        pages = self.s3.get_paginator("list_objects_v2").paginate(
            Bucket=self.bucket, Prefix=location.removeprefix(f"s3://{self.bucket}/") + "/")
        try:
            for page in pages:
                keys += [o["Key"] for o in page.get("Contents", [])]
        except self.ClientError as e:
            if e.response["Error"]["Code"] != "NoSuchBucket":
                raise
        return keys

    def tables(self) -> list[tuple[str, str, list[str]]]:
        found = []
        try:
            for name in self.names:
                try:
                    table = self.glue.get_table(DatabaseName=self.namespace, Name=name)["Table"]
                except self.glue.exceptions.EntityNotFoundException:
                    continue
                location = ((table.get("StorageDescriptor") or {}).get("Location") or "").rstrip("/")
                if location.startswith(self.base + "/") and self.files_ok:
                    found.append((name, location, self._keys(location)))
                elif not self.files_ok:
                    found.append((name, location, []))
                else:
                    warn(f"{self.namespace}.{name} is at '{location}', outside {self.base}/; "
                         "deleting the Glue table only, not its files")
                    found.append((name, location, []))
        except (self.BotoCoreError, self.ClientError) as e:
            die(f"AWS call failed: {e}")
        return found

    def plan(self) -> None:
        ok(f"AWS account {self.account}, Glue database {self.namespace} in {self.region}, files under {self.base}/")
        found = self.tables()
        if not found:
            plan(f"no demo tables in Glue database {self.namespace} yet")
        for name, location, keys in found:
            plan(f"delete Glue table {self.namespace}.{name} and its {len(keys)} files under {location}/")
        if self.drop_db:
            plan(f"then delete Glue database {self.namespace} if it is empty")

    def delete(self) -> None:
        step("glue")
        try:
            for name, location, keys in self.tables():
                self.glue.delete_table(DatabaseName=self.namespace, Name=name)
                for i in range(0, len(keys), 1000):
                    res = self.s3.delete_objects(Bucket=self.bucket, Delete={
                        "Objects": [{"Key": k} for k in keys[i:i + 1000]], "Quiet": True})
                    if res.get("Errors"):
                        die(f"S3 refused to delete {len(res['Errors'])} files under {location}/: {res['Errors'][0]}")
                ok(f"deleted Glue table {self.namespace}.{name} and {len(keys)} files")
            if self.drop_db:
                try:
                    left = self.glue.get_tables(DatabaseName=self.namespace, MaxResults=1).get("TableList", [])
                except self.glue.exceptions.EntityNotFoundException:
                    ok(f"no Glue database {self.namespace}")
                    return
                if left:
                    warn(f"Glue database {self.namespace} still has other tables; keeping it")
                else:
                    self.glue.delete_database(Name=self.namespace)
                    ok(f"deleted Glue database {self.namespace}")
        except (self.BotoCoreError, self.ClientError) as e:
            die(f"AWS call failed: {e}")


def demo_resource_group(env: dict[str, str]) -> str:
    return env.get("CLUSTER_RESOURCE_GROUP") or "med2-demo"


def teardown(args, env: dict[str, str]) -> None:
    """After the demo: delete the BYOC cluster and everything the demo left in AWS."""
    target = None if args.keep_cluster else find_demo_cluster(env)
    cluster_id = target["id"] if target else (re.search(r"^\s*cluster_id:\s*(\S+)", rpk("profile", "print"), re.M) or [None, ""])[1]
    glue = GlueCleanup(env, cluster_id, target["cluster"] if target else None)

    step("plan")
    if target:
        c, net, rg = target["cluster"], target["network"], target["resource_group"]
        if c:
            ok(f"cluster {target['name']} ({target['id']}): {c.get('state')}, {c.get('region')}, "
               f"resource group {rg['name'] if rg else '?'}")
            plan(f"delete cluster {target['name']} (Control Plane API); billing for it stops")
        else:
            ok(f"cluster {target['name']} ({target['id']}) is already deleted")
        glue.plan()
        plan(f"delete service account {sql_service_account_name(target['id'])} if it exists, "
             f"and role {SQL_ROLE} if nothing else uses it")
        if c:
            plan(f"rpk cloud byoc aws destroy --redpanda-id={target['id']}   "
                 "(the agent and VPC in your AWS account; uses your AWS credentials)")
        if net and target["network_shared_with"]:
            warn(f"network {net['name']} is also used by {', '.join(target['network_shared_with'])}; keeping it")
        elif net:
            plan(f"delete network {net['name']} ({net['id']}, {net.get('cidr_block')})")
        if rg and rg["name"] == demo_resource_group(env):
            plan(f"delete resource group {rg['name']} if nothing else is in it")
        elif rg:
            ok(f"keeping resource group {rg['name']}: not the demo's own ({demo_resource_group(env)})")
    else:
        glue.plan()

    if args.dry_run:
        print("\nDry run: nothing deleted.")
        return
    confirm_word = target["name"] if target and target["cluster"] else glue.namespace
    if not args.yes:
        what = f"the cluster name ({confirm_word})" if target and target["cluster"] else f"the Glue database name ({confirm_word})"
        try:
            answer = input(f"\nThis can't be undone. Type {what} to continue: ")
        except EOFError:
            answer = ""
        if answer.strip() != confirm_word:
            die("cancelled; nothing was deleted (use --yes to skip this prompt)")

    if not target:
        glue.delete()
        print("\nTeardown done.")
        return

    token, cid = target["token"], target["id"]
    try:
        op = None
        c = target["cluster"]
        if c:
            step("cluster")
            if c.get("state") in ("STATE_DELETING", "STATE_DELETING_AGENT"):
                ok(f"cluster {target['name']} is already being deleted ({c.get('state')})")
            else:
                op = http("DELETE", f"{CONTROL_PLANE}/v1/clusters/{cid}", token).get("operation")
                ok(f"deleting cluster {target['name']}")
            c = wait_cluster_state(token, cid, "STATE_DELETING_AGENT")

        glue.delete()

        if c:
            step("agent")
            print(f"   ...   rpk cloud byoc aws destroy --redpanda-id={cid} (uses your AWS credentials)")
            res = subprocess.run(["rpk", "cloud", "byoc", "aws", "destroy", f"--redpanda-id={cid}"], timeout=60 * 60)
            if res.returncode != 0:
                die("rpk cloud byoc aws destroy failed. Fix it (AWS credentials?), then run the teardown "
                    "again: it picks up where it stopped")
            ok("Redpanda agent and VPC destroyed")
            if op:
                wait_operation(token, op, f"deleting cluster {target['name']}", timeout_s=60 * 60)
            wait_cluster_state(token, cid, None)
            ok(f"cluster {target['name']} deleted")

        net = target["network"]
        if net and not target["network_shared_with"]:
            step("network")
            try:
                nop = http("DELETE", f"{CONTROL_PLANE}/v1/networks/{net['id']}", token).get("operation")
                if nop:
                    wait_operation(token, nop, f"deleting network {net['name']}", timeout_s=30 * 60)
                ok(f"deleted network {net['name']}")
            except ApiError as e:
                if e.status != 404:
                    raise
                ok(f"network {net['name']} is already deleted")

        delete_sql_service_account(token, cid)

        rg = target["resource_group"]
        if rg and rg["name"] == demo_resource_group(env):
            step("resource group")
            in_use = ([x["name"] for x in list_all(token, "/v1/clusters", "clusters") if x.get("resource_group_id") == rg["id"]]
                      + [x["name"] for x in list_all(token, "/v1/networks", "networks") if x.get("resource_group_id") == rg["id"]])
            if in_use:
                warn(f"resource group {rg['name']} still holds {', '.join(in_use)}; keeping it")
            else:
                http("DELETE", f"{CONTROL_PLANE}/v1/resource-groups/{rg['id']}", token)
                ok(f"deleted resource group {rg['name']}")
    except ApiError as e:
        die(str(e))

    print("\nTeardown done. .env still holds the deleted cluster's endpoints, password and SQL client secret; "
          "`make byoc-create` replaces them. Stop the local stack with: make down")


def wait_cluster_state(token: str, cluster_id: str, state: str | None, timeout_s: int = 60 * 60) -> dict | None:
    """Poll the cluster until it reaches `state`, or until it's gone when `state` is None."""
    deadline, last = time.time() + timeout_s, ""
    while True:
        c = get_cluster(token, cluster_id)
        now = c.get("state") if c else "deleted"
        if c is None or now == state:
            return c
        if now != last:
            print(f"   ...   cluster: {now}")
            last = now
        if time.time() > deadline:
            die(f"cluster still {now} after {timeout_s // 60} min")
        time.sleep(20)


# --------------------------------------------------------------------------- main

def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--env-file", default=str(ROOT / ".env"))
    ap.add_argument("--steps", default=",".join(STEPS),
                    help=f"comma-separated subset of: {','.join(STEPS)}")
    ap.add_argument("--partitions", type=int, default=3)
    ap.add_argument("--replicas", type=int, default=3)
    ap.add_argument("--rotate-password", action="store_true",
                    help="give RP_SASL_USER a new password and the SQL service account a new "
                         "secret, even if .env already has them")
    ap.add_argument("--skip-checks", action="store_true",
                    help="continue when Iceberg/Glue/Redpanda SQL/topic-name checks fail")
    ap.add_argument("--dry-run", action="store_true", help="preflight and print the plan only")
    ap.add_argument("--teardown", action="store_true",
                    help="delete the BYOC cluster, its Glue tables and S3 files, network and resource group")
    ap.add_argument("--keep-cluster", action="store_true",
                    help="with --teardown: only delete the Glue tables and their S3 files")
    ap.add_argument("--yes", action="store_true", help="with --teardown: don't ask to confirm")
    ap.add_argument("--create", action="store_true",
                    help="create the BYOC cluster first (30-60 min, billable), then run the steps")
    args = ap.parse_args()
    sys.stdout.reconfigure(line_buffering=True)

    steps = [s.strip() for s in args.steps.split(",") if s.strip()]
    if bad := [s for s in steps if s not in STEPS]:
        die(f"unknown step(s): {', '.join(bad)}")

    env_path = Path(args.env_file)
    example = ROOT / ".env.example"
    if not env_path.exists():
        if not (args.create and example.exists()):
            die(f"{env_path} not found. Copy .env.example to .env.")
        if not args.dry_run:
            shutil.copyfile(example, env_path)
            ok(f"created {env_path.name} from {example.name}")
    elif args.create:
        offer_fresh_env(env_path, example, args.dry_run,
                        why="--create makes a new cluster, so settings in .env may belong to an earlier one",
                        kept="the cluster endpoints and password in it will be replaced")
    env = load_env(env_path)
    if args.teardown:
        teardown(args, env)
        return
    # Settled before anything else, so a long --create never ends on a missing name.
    env["RP_SASL_USER"] = env.get("RP_SASL_USER") or DEFAULT_SASL_USER
    if args.create:
        create_cluster(env, args.dry_run)
        # The endpoints and password in .env belong to the old cluster, if any.
        for k in ("RP_BROKERS", "SR_URL", "RPSQL_URL", "RP_SASL_PASSWORD", "SR_PASSWORD"):
            env.pop(k, None)
        if args.dry_run:
            print("\nDry run: nothing changed. After --create, the other steps run on the new cluster; "
                  "see their plan with --dry-run (without --create) once it exists.")
            return

    try:
        info = preflight(env, args.skip_checks)
    except EnvMismatch as e:
        # Either .env is from an earlier cluster, or rpk selects the wrong one. Only the
        # first is fixed by a fresh .env, so the default stops and says how to check.
        fix = "Select the demo's cluster with `rpk cloud cluster select`, or fix .env."
        if not offer_fresh_env(env_path, example, args.dry_run,
                               why=f"{e} Either .env is from an earlier cluster, or rpk selects "
                                   "the wrong one (check with `rpk cloud cluster select`).",
                               kept="stopping"):
            die(f"{e} {fix}")
        env = load_env(env_path)
        env["RP_SASL_USER"] = env.get("RP_SASL_USER") or DEFAULT_SASL_USER
        info = preflight(env, args.skip_checks)
    dp, token = info["dataplane"], info["token"]
    retention_ms = env.get("RETENTION_MS") or "3600000"
    lag_ms = env.get("ICEBERG_LAG_MS") or "60000"
    prefix = env.get("TOPIC_PREFIX", "")
    topics = {f"{prefix}{name}": spec for name, spec in TOPICS.items()}
    user = env["RP_SASL_USER"]

    # Endpoints first, so .env is right even if a later step fails.
    env_updates = {
        "RP_BROKERS": info["brokers"],
        "RP_TLS": "true",
        "RP_SASL_MECHANISM": env.get("RP_SASL_MECHANISM") or "SCRAM-SHA-256",
        "RP_SASL_USER": user,
        "SR_URL": info["schema_registry"],
        "SR_BASIC_AUTH": "true",
        "SR_USER": user,
    }
    if not args.dry_run:
        write_env(env_path, env_updates)
        ok(f"updated {env_path.name}: {', '.join(sorted(env_updates))}")
    try:
        iceberg_pending = False
        if "iceberg" in steps:
            iceberg_pending = ensure_iceberg(info, env, args.skip_checks, args.dry_run)
        if "rpsql" in steps:
            ensure_rpsql(info, env, args.dry_run)
        if info["rpsql"].get("url"):
            env_updates["RPSQL_URL"] = info["rpsql"]["url"]
        if not iceberg_pending and ({"topics", "sql"} & set(steps)):
            if problems := iceberg_ready(info["props"]):
                step("iceberg check")
                report_problems(problems, args.skip_checks)

        if "user" in steps:
            password = ensure_user(dp, token, env, args.rotate_password, args.dry_run)
            if password:
                env_updates["RP_SASL_PASSWORD"] = password
                env_updates["SR_PASSWORD"] = password
            elif env.get("RP_SASL_PASSWORD") and not env.get("SR_PASSWORD"):
                env_updates["SR_PASSWORD"] = env["RP_SASL_PASSWORD"]
        if not args.dry_run:
            write_env(env_path, env_updates)
            ok(f"updated {env_path.name}: {', '.join(sorted(env_updates))}")

        if "acls" in steps:
            ensure_acls(dp, token, user, list(topics), args.dry_run)
        if "schemas" in steps:
            ensure_schemas(info["schema_registry"], token, topics, args.dry_run)
        if "topics" in steps:
            ensure_topics(dp, token, topics, args.partitions, args.replicas,
                          retention_ms, lag_ms, args.dry_run, validate=not iceberg_pending)
        if "sql" in steps:
            if not info["rpsql"].get("url"):
                die("Redpanda SQL has no endpoint on this cluster; skip with --steps")
            ensure_sql_tables(info["rpsql"]["url"], token, topics, args.dry_run)
        if "sqlauth" in steps:
            if not info["rpsql"].get("url"):
                die("Redpanda SQL has no endpoint on this cluster; skip with --steps")
            creds = ensure_sql_service_account(info, env, args.rotate_password, args.dry_run)
            if creds:
                write_env(env_path, creds)
                ok(f"updated {env_path.name}: {', '.join(sorted(creds))}")
                env.update(creds)
            if not args.dry_run:
                check_sql_login(info["rpsql"]["url"], env["RPSQL_CLIENT_ID"], env["RPSQL_CLIENT_SECRET"],
                                sql_ident(f"{prefix}pix_ledger"))
    except ApiError as e:
        die(str(e))

    print("\nDry run: nothing changed." if args.dry_run else
          "\nDone. Restart the pipelines to use the cluster: make up")


if __name__ == "__main__":
    main()
