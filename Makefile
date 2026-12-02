# MED 2.0 demo entry points.
#
# If .env sets RP_BROKERS, the pipelines write to the BYOC cluster and the local Redpanda
# and Console (compose profile "local") don't start. Otherwise everything runs locally.
COMPOSE ?= docker-compose
SIM      = cd simulator && uv run med2sim.py
ENV_VAL  = $(shell sed -n 's/^$(1)=//p' .env 2>/dev/null | tail -1)
BYOC    := $(if $(call ENV_VAL,RP_BROKERS),1,)
PREFIX  := $(call ENV_VAL,TOPIC_PREFIX)

# Containers show times in .env's TZ, else the shell's, else the laptop's zone, else UTC.
HOST_TZ := $(shell readlink /etc/localtime 2>/dev/null | sed -n 's|.*/zoneinfo/||p')
export TZ := $(or $(call ENV_VAL,TZ),$(TZ),$(HOST_TZ),UTC)

ifeq ($(BYOC),1)
# rpk takes the BYOC connection from RPK_* variables, read from .env when the recipe runs,
# so the password never appears on a command line.
RPK = set -a && . ./.env && set +a && RPK_BROKERS="$$RP_BROKERS" RPK_TLS_ENABLED=true \
      RPK_SASL_MECHANISM="$$RP_SASL_MECHANISM" RPK_USER="$${RP_SASL_USER:-med2-connect}" RPK_PASS="$$RP_SASL_PASSWORD" \
      RPK_REGISTRY_HOSTS="$${SR_URL\#https://}" RPK_REGISTRY_TLS_ENABLED=true rpk
else
COMPOSE += --profile local
RPK = rpk -X brokers=localhost:19092 -X registry.hosts=localhost:18081
endif

.PHONY: up down reset ps logs seed backfill data traffic scam report status topics peek-ledger peek-med recover api ui ui-dev sql pg byoc-plan byoc-setup byoc-create-plan byoc-create byoc-teardown-plan byoc-teardown

up:            ## start Postgres and the three CDC pipelines (plus local Redpanda and Console unless BYOC)
	@scripts/preflight-up.sh
ifeq ($(BYOC),1)
	@echo "BYOC: pipelines write to $(call ENV_VAL,RP_BROKERS); local Redpanda and Console stay off"
	@$(COMPOSE) --profile local stop redpanda console >/dev/null 2>&1 || true
endif
	$(COMPOSE) up -d

down:          ## stop everything, keep data
	$(COMPOSE) --profile local down

reset:         ## stop everything and delete all local data (databases, local topics, slots)
	$(COMPOSE) --profile local down -v
	rm -f .stack-target

ps:
	$(COMPOSE) --profile local ps

logs:          ## follow the CDC pipeline logs
	$(COMPOSE) logs -f connect-aurora connect-vento connect-cerrado

seed:          ## create accounts in the three banks
	$(SIM) seed

backfill:      ## write 90 days of backdated history plus the planted mule patterns
	$(SIM) backfill

data: seed backfill

traffic:       ## live background Pix traffic (Ctrl+C to stop)
	$(SIM) traffic

scam:          ## play the scripted scam chain (ARGS="--speed 50 --leg-delay 0.1")
	$(SIM) scam $(ARGS)

report:        ## victim reports the scam: opens a funds recovery at Banco Aurora
	$(SIM) report

status:        ## rows per bank and replication-slot lag
	$(SIM) status

recover:       ## Milestone 3: run every MED 2.0 stage on the newest OPEN recovery (ARGS="--reject CER-001982", ARGS=--sql)
	cd app && uv run med2 run $(ARGS)

api:           ## Milestone 3: the recovery engine's HTTP API on http://localhost:8000 (also serves the console once built)
	cd app && uv run med2 serve $(ARGS)

ui:            ## Milestone 4: build the web console and serve it with the API on http://localhost:8000
	@[ -d ui/node_modules ] || (cd ui && npm ci --no-fund --no-audit)
	cd ui && npm run build
	cd app && uv run med2 serve $(ARGS)

ui-dev:        ## Milestone 4: console dev server on http://localhost:5173 with hot reload (needs `make api` running)
	@[ -d ui/node_modules ] || (cd ui && npm ci --no-fund --no-audit)
	cd ui && npm run dev

sql:           ## psql on Redpanda SQL (BYOC) inside the Postgres container: the SQL service account if .env has it, else the rpk token
ifneq ($(call ENV_VAL,RPSQL_CLIENT_ID),)
	@$(COMPOSE) exec -e PGPASSWORD="$(call ENV_VAL,RPSQL_CLIENT_SECRET)" postgres psql \
	  "host=$(firstword $(subst :, ,$(call ENV_VAL,RPSQL_URL))) port=5432 dbname=oxla user=$(call ENV_VAL,RPSQL_CLIENT_ID) options='auth_method=client_secret' sslmode=require"
else
	@$(COMPOSE) exec -e PGPASSWORD="$$(rpk cloud auth token)" postgres psql \
	  "host=$(firstword $(subst :, ,$(call ENV_VAL,RPSQL_URL))) port=5432 dbname=oxla user=ignored options='auth_method=bearer' sslmode=require"
endif

pg:            ## psql on one bank's Postgres: make pg BANK=vento (aurora, vento, cerrado)
	@$(COMPOSE) exec postgres psql -U med -d $(or $(BANK),aurora)

topics:        ## records per topic (local or BYOC)
	@for t in $(PREFIX)pix_ledger $(PREFIX)med_events; do \
	  printf '%-16s %s records\n' $$t "$$($(RPK) topic describe $$t -p | awk 'NR>1{s+=$$NF} END{print s}')"; done

peek-ledger:   ## last 5 pix_ledger records, decoded with Schema Registry
	@$(RPK) topic consume $(PREFIX)pix_ledger -o -5 -n 5 --use-schema-registry=value -f '%v\n'

peek-med:      ## all med_events records, decoded
	@$(RPK) topic consume $(PREFIX)med_events -o start --use-schema-registry=value -f '%v\n' -n "$$($(RPK) topic describe $(PREFIX)med_events -p | awk 'NR>1{s+=$$NF} END{print s}')"

byoc-plan:     ## BYOC (milestone 2): preflight checks and the setup plan, changes nothing
	uv run scripts/byoc_setup.py --dry-run $(ARGS)

byoc-setup:    ## BYOC (milestone 2): Iceberg + Glue, Redpanda SQL, SASL user + ACLs, schemas, Iceberg topics, SQL tables, Redpanda SQL service account
	uv run scripts/byoc_setup.py $(ARGS)

byoc-create-plan: ## what byoc-create would create, changes nothing
	uv run scripts/byoc_setup.py --create --dry-run $(ARGS)

byoc-create:   ## create the BYOC cluster (30-60 min, starts billing), then run every byoc-setup step
	uv run scripts/byoc_setup.py --create $(ARGS)

byoc-teardown-plan: ## what byoc-teardown would delete, changes nothing
	uv run scripts/byoc_setup.py --teardown --dry-run $(ARGS)

byoc-teardown: ## delete the BYOC cluster, its Glue tables + S3 files, agent, network and demo resource group (ARGS=--keep-cluster: Glue/S3 only)
	uv run scripts/byoc_setup.py --teardown $(ARGS)
