#!/usr/bin/env bash
# Checks run by `make up` before it starts the stack. Prints variable names and broker
# hostnames, never values from .env. Skip with SKIP_PREFLIGHT=1.
#
# 1. No connection settings exported in the shell that disagree with .env. Compose prefers
#    shell variables over .env, so a stale export points the pipelines at the wrong cluster.
# 2. On BYOC (.env sets RP_BROKERS), the keys the pipelines and the Makefile need are set.
# 3. The banks' Postgres was last streamed to the same target. Its replication slots have
#    already sent the existing rows to that target, so a new target needs `make reset` first.
set -euo pipefail

ENV_FILE=.env
MARKER=.stack-target
KEYS="RP_BROKERS RP_TLS RP_SASL_MECHANISM RP_SASL_USER RP_SASL_PASSWORD RP_ADMIN_API
      SR_URL SR_BASIC_AUTH SR_USER SR_PASSWORD TOPIC_PREFIX SLOT_PREFIX TOPIC_RETENTION_MS
      RPSQL_URL CDC_LOG LOG_LEVEL"

[ "${SKIP_PREFLIGHT:-}" = 1 ] && exit 0

env_val() { [ -f "$ENV_FILE" ] && sed -n "s/^$1=//p" "$ENV_FILE" | tail -1 || true; }
failed=0
fail() { echo "preflight: $*" >&2; failed=1; }

# 1. Shell exports that override .env
stale=""
for k in $KEYS; do
  if [ -n "${!k+set}" ] && [ "${!k}" != "$(env_val "$k")" ]; then stale="$stale $k"; fi
done
if [ -n "$stale" ]; then
  fail "these are exported in your shell with values that differ from .env, and compose would use them:"
  echo "   $stale" >&2
  echo "   Open a new terminal, or run: unset$stale" >&2
fi

# 2. Keys BYOC needs
brokers="$(env_val RP_BROKERS)"
if [ -n "$brokers" ]; then
  missing=""
  for k in RP_SASL_USER RP_SASL_PASSWORD RP_SASL_MECHANISM SR_URL TOPIC_PREFIX; do
    [ -n "$(env_val "$k")" ] || missing="$missing $k"
  done
  [ -z "$missing" ] || fail "RP_BROKERS is set, but .env is missing:$missing (see .env.example; make byoc-setup fills most of them)"
fi

# 3. Same target as the data already in Postgres
target="${brokers:-local}"
target="${target%%,*}"
if [ -f "$MARKER" ] && [ "$(cat "$MARKER")" != "$target" ]; then
  fail "the banks' Postgres was streamed to $(cat "$MARKER"), and .env now points at $target."
  echo "   Its replication slots already sent the existing rows there. Run 'make reset' first" >&2
  echo "   (it deletes the local bank data), then 'make up' and 'make data'." >&2
fi

if [ "$failed" = 1 ]; then
  echo "preflight: fix the above, or run with SKIP_PREFLIGHT=1 to start anyway." >&2
  exit 1
fi
echo "$target" > "$MARKER"
