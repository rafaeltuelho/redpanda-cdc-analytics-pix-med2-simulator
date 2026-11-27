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
  user       create RP_SASL_USER with a random SCRAM password (Data Plane API).
  acls       let that user produce to the demo topics and read their schemas.
  schemas    register the Avro value schemas (<topic>-value) in Schema Registry.
  topics     create pix_ledger and med_events with Iceberg on (Data Plane API).
  sql        map each topic to a Redpanda SQL table in default_redpanda_catalog.

The password and the cluster endpoints are written back to .env.

Teardown (--teardown), after you delete the cluster: Redpanda leaves the Iceberg
tables behind (iceberg_delete=false), so this deletes the demo's tables in AWS Glue
and their files in S3, then the Glue database if it is empty. It uses only your AWS
credentials and .env, not the cluster.

  uv run scripts/byoc_setup.py --teardown --dry-run   # what would be deleted
  uv run scripts/byoc_setup.py --teardown             # asks for confirmation first

  uv run scripts/byoc_setup.py --create --dry-run    # what --create would do
  uv run scripts/byoc_setup.py --create              # new cluster, then every step

Tunables (environment or .env; the shell wins):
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
STEPS = ["iceberg", "rpsql", "user", "acls", "schemas", "topics", "sql"]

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
        die(f".env RP_BROKERS ({env['RP_BROKERS']}) is not this cluster's "
            f"seed broker ({info['brokers']}). Fix .env or select the other rpk profile.")
    if env.get("SR_URL") and host_of(env["SR_URL"]) != host_of(info["schema_registry"]):
        die(f".env SR_URL ({env['SR_URL']}) is not this cluster's "
            f"Schema Registry ({info['schema_registry']}).")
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
    get = lambda k, d: os.environ.get(k) or env.get(k) or d  # noqa: E731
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
    replicas = int(os.environ.get("RPSQL_REPLICAS") or env.get("RPSQL_REPLICAS") or 1)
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
    region = os.environ.get("AWS_GLUE_REGION") or env.get("AWS_GLUE_REGION") or info["region"]
    bucket = f"redpanda-cloud-storage-{cluster_id}"
    base = (os.environ.get("iceberg_rest_catalog_base_location")
            or env.get("iceberg_rest_catalog_base_location") or f"s3://{bucket}/iceberg")
    namespace = os.environ.get("ICEBERG_NAMESPACE") or env.get("ICEBERG_NAMESPACE")

    problems = []
    if region != info["region"]:
        problems.append(f"AWS_GLUE_REGION is {region} but the cluster is in {info['region']}; "
                        "the Glue Data Catalog must be in the cluster's account and region")
    if not base.startswith(f"s3://{bucket}/"):
        warn(f"base location {base} is not in the cluster's bucket s3://{bucket}/")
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
    name = env.get("RP_SASL_USER") or die("RP_SASL_USER is not set in .env")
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


# --------------------------------------------------------------------------- teardown

def teardown(args, env: dict[str, str]) -> None:
    """Delete the demo's Iceberg tables in AWS Glue and their files in S3.

    Run it after deleting the cluster (or at least the topics): while a topic exists,
    Redpanda would create its table again. Works from .env alone, so the cluster can be gone.
    Only deletes files under the Iceberg base location, never the rest of the bucket."""
    import boto3
    from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError

    step("glue")
    prefix = env.get("TOPIC_PREFIX", "")
    namespace = env.get("ICEBERG_NAMESPACE") or "redpanda"
    region = env.get("AWS_GLUE_REGION") or die("AWS_GLUE_REGION is not set in .env")
    base = env.get("iceberg_rest_catalog_base_location", "").rstrip("/")
    if not base:
        cluster_id = re.search(r"^\s*cluster_id:\s*(\S+)", rpk("profile", "print"), re.M)
        if not cluster_id:
            die("set iceberg_rest_catalog_base_location in .env (no cluster_id in the rpk profile)")
        base = f"s3://redpanda-cloud-storage-{cluster_id.group(1)}/iceberg"
    m = re.match(r"^s3://([^/]+)/(.+)$", base)
    if not m:
        die(f"iceberg_rest_catalog_base_location must look like s3://<bucket>/<path>, not '{base}'")
    bucket = m.group(1)

    # Each topic's table, plus the dead-letter table for records Iceberg couldn't take.
    names = [f"{prefix}{t}" for t in TOPICS]
    names += [f"{n}~dlq" for n in names]

    try:
        account = boto3.client("sts", region_name=region).get_caller_identity()["Account"]
    except (NoCredentialsError, BotoCoreError, ClientError) as e:
        die(f"no usable AWS credentials ({e}). Set AWS_PROFILE or run: aws sso login")
    glue = boto3.client("glue", region_name=region)
    s3 = boto3.client("s3", region_name=region)
    ok(f"AWS account {account}, Glue database {namespace} in {region}, files under {base}/")

    def s3_keys(location: str) -> list[str]:
        keys = []
        pages = s3.get_paginator("list_objects_v2").paginate(
            Bucket=bucket, Prefix=location.removeprefix(f"s3://{bucket}/") + "/")
        try:
            for page in pages:
                keys += [o["Key"] for o in page.get("Contents", [])]
        except ClientError as e:
            if e.response["Error"]["Code"] != "NoSuchBucket":
                raise
            warn(f"bucket {bucket} is gone (deleted with the cluster); no files to delete")
        return keys

    try:
        found = []
        for name in names:
            try:
                table = glue.get_table(DatabaseName=namespace, Name=name)["Table"]
            except glue.exceptions.EntityNotFoundException:
                continue
            location = ((table.get("StorageDescriptor") or {}).get("Location") or "").rstrip("/")
            if location.startswith(base + "/"):
                found.append((name, location, s3_keys(location)))
            else:
                warn(f"{namespace}.{name} is at '{location}', outside {base}/; "
                     "deleting the Glue table only, not its files")
                found.append((name, location, []))
        if not found:
            ok(f"no demo tables in Glue database {namespace}")
        for name, location, keys in found:
            plan(f"delete Glue table {namespace}.{name} and {len(keys)} files under {location}/")
        drop_db = namespace != "redpanda"  # 'redpanda' is the shared default; never delete it
        if drop_db:
            plan(f"then delete Glue database {namespace} if it is empty")
        if args.dry_run:
            print("\nDry run: nothing deleted.")
            return
        if not found and not drop_db:
            return
        if not args.yes:
            try:
                answer = input(f"\nType the Glue database name ({namespace}) to delete these: ")
            except EOFError:
                answer = ""
            if answer.strip() != namespace:
                die("cancelled; nothing was deleted (use --yes to skip this prompt)")

        for name, location, keys in found:
            glue.delete_table(DatabaseName=namespace, Name=name)
            for i in range(0, len(keys), 1000):
                res = s3.delete_objects(Bucket=bucket, Delete={
                    "Objects": [{"Key": k} for k in keys[i:i + 1000]], "Quiet": True})
                if res.get("Errors"):
                    die(f"S3 refused to delete {len(res['Errors'])} files under {location}/: "
                        f"{res['Errors'][0]}")
            ok(f"deleted Glue table {namespace}.{name} and {len(keys)} files")

        if drop_db:
            try:
                left = glue.get_tables(DatabaseName=namespace, MaxResults=1).get("TableList", [])
            except glue.exceptions.EntityNotFoundException:
                ok(f"no Glue database {namespace}")
            else:
                if left:
                    warn(f"Glue database {namespace} still has other tables; keeping it")
                else:
                    glue.delete_database(Name=namespace)
                    ok(f"deleted Glue database {namespace}")
    except (BotoCoreError, ClientError) as e:
        die(f"AWS call failed: {e}")
    print("\nTeardown done.")


# --------------------------------------------------------------------------- main

def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--env-file", default=str(ROOT / ".env"))
    ap.add_argument("--steps", default=",".join(STEPS),
                    help=f"comma-separated subset of: {','.join(STEPS)}")
    ap.add_argument("--partitions", type=int, default=3)
    ap.add_argument("--replicas", type=int, default=3)
    ap.add_argument("--rotate-password", action="store_true",
                    help="give RP_SASL_USER a new password even if .env already has one")
    ap.add_argument("--skip-checks", action="store_true",
                    help="continue when Iceberg/Glue/Redpanda SQL/topic-name checks fail")
    ap.add_argument("--dry-run", action="store_true", help="preflight and print the plan only")
    ap.add_argument("--teardown", action="store_true",
                    help="after deleting the cluster: delete the demo's Glue tables and S3 files")
    ap.add_argument("--yes", action="store_true", help="with --teardown: don't ask to confirm")
    ap.add_argument("--create", action="store_true",
                    help="create the BYOC cluster first (30-60 min, billable), then run the steps")
    args = ap.parse_args()
    sys.stdout.reconfigure(line_buffering=True)

    steps = [s.strip() for s in args.steps.split(",") if s.strip()]
    if bad := [s for s in steps if s not in STEPS]:
        die(f"unknown step(s): {', '.join(bad)}")

    env_path = Path(args.env_file)
    if not env_path.exists():
        die(f"{env_path} not found. Copy .env.example to .env and set RP_SASL_USER and TOPIC_PREFIX.")
    env = read_env(env_path)
    if args.teardown:
        teardown(args, env)
        return
    # The two tunables may come from the shell or .env; the shell wins.
    retention_ms = os.environ.get("RETENTION_MS") or env.get("RETENTION_MS") or "3600000"
    lag_ms = os.environ.get("ICEBERG_LAG_MS") or env.get("ICEBERG_LAG_MS") or "60000"

    if args.create:
        create_cluster(env, args.dry_run)
        # The endpoints and password in .env belong to the old cluster, if any.
        for k in ("RP_BROKERS", "SR_URL", "RPSQL_URL", "RP_SASL_PASSWORD", "SR_PASSWORD"):
            env.pop(k, None)
        if args.dry_run:
            print("\nDry run: nothing changed. After --create, the other steps run on the new cluster; "
                  "see their plan with --dry-run (without --create) once it exists.")
            return

    info = preflight(env, args.skip_checks)
    dp, token = info["dataplane"], info["token"]
    prefix = env.get("TOPIC_PREFIX", "")
    topics = {f"{prefix}{name}": spec for name, spec in TOPICS.items()}
    user = env.get("RP_SASL_USER", "")

    # Endpoints first, so .env is right even if a later step fails.
    env_updates = {
        "RP_BROKERS": info["brokers"],
        "RP_TLS": "true",
        "RP_SASL_MECHANISM": env.get("RP_SASL_MECHANISM") or "SCRAM-SHA-256",
        "SR_URL": info["schema_registry"],
        "SR_BASIC_AUTH": "true",
        "SR_USER": user,
    }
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
    except ApiError as e:
        die(str(e))

    print("\nDry run: nothing changed." if args.dry_run else
          "\nDone. Restart the pipelines to use the cluster: make up")


if __name__ == "__main__":
    main()
