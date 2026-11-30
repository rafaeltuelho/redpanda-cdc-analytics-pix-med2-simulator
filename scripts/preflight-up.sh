#!/usr/bin/env bash
# Checks run by `make up` before it starts the stack. Prints variable names and broker
# hostnames, never values from .env. Skip with SKIP_PREFLIGHT=1.
#
# 1. No connection settings exported in the shell that disagree with .env. Compose prefers
#    shell variables over .env, so a stale export points the pipelines at the wrong cluster.
# 2. On BYOC (.env sets RP_BROKERS), the keys the pipelines and the Makefile need are set.
# 3. The banks' Postgres was last streamed to the same target. Its replication slots have
#    already sent the existing rows to that target, so a new target needs `make reset` first.
# 4. No orphan volumes from an earlier stack; if there are, offer to delete them (checked
#    before 3, since deleting them makes 3 moot).
set -euo pipefail

ENV_FILE=.env
MARKER=.stack-target
PROJECT="${PREFLIGHT_PROJECT:-med2}"  # the compose project name (`name:` in docker-compose.yml)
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
  for k in RP_SASL_PASSWORD RP_SASL_MECHANISM SR_URL; do
    [ -n "$(env_val "$k")" ] || missing="$missing $k"
  done
  [ -z "$missing" ] || fail "RP_BROKERS is set, but .env is missing:$missing (see .env.example; make byoc-setup fills most of them)"
fi

target="${brokers:-local}"
target="${target%%,*}"

# Don't ask about volumes when the run is going to fail anyway.
if [ "$failed" = 1 ]; then
  echo "preflight: fix the above, or run with SKIP_PREFLIGHT=1 to start anyway." >&2
  exit 1
fi

# 4. Orphan volumes: the stack's volumes exist but none of its containers do (after `make down`,
#    or a stack from an earlier session). New containers would reuse them, with the old bank
#    data and replication slots. Offer to delete them; the default keeps them.
engine="$(command -v podman || command -v docker || true)"
if [ -n "$engine" ]; then
  label="label=com.docker.compose.project=$PROJECT"
  vols="$("$engine" volume ls -q --filter "$label" 2>/dev/null | tr '\n' ' ')"
  ctrs="$("$engine" ps -aq --filter "$label" 2>/dev/null)"
  if [ -n "${vols// }" ] && [ -z "$ctrs" ]; then
    echo "preflight: found volumes from an earlier $PROJECT stack, with no containers using them:" >&2
    for v in $vols; do
      echo "   $v (created $("$engine" volume inspect -f '{{.CreatedAt}}' "$v" 2>/dev/null | cut -c1-16))" >&2
    done
    if [ -f "$MARKER" ]; then
      if [ "$(cat "$MARKER")" = "$target" ]; then
        echo "   Their bank data was streamed to $target, the same target as now." >&2
      else
        echo "   Their bank data was streamed to $(cat "$MARKER"), not to $target." >&2
      fi
    else
      echo "   No record of where their bank data was streamed." >&2
    fi
    if [ -t 0 ]; then
      printf "   Delete them and start from empty databases? [y/N] " >&2
      read -r answer || answer=""
      case "$answer" in
        y|Y|yes|YES)
          # shellcheck disable=SC2086
          "$engine" volume rm $vols >/dev/null
          rm -f "$MARKER"
          echo "preflight: deleted$(printf ' %s' $vols). Run 'make data' after 'make up'." >&2
          ;;
        *) echo "preflight: keeping them." >&2 ;;
      esac
    else
      echo "   Not a terminal, so keeping them. Run 'make reset' to delete them." >&2
    fi
  fi
fi

# 3. Same target as the data already in Postgres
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
