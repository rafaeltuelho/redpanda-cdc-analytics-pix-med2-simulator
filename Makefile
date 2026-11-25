# MED 2.0 demo: local dev entry points (M1).
COMPOSE ?= docker-compose
RPK     ?= rpk -X brokers=localhost:19092 -X registry.hosts=localhost:18081
SIM      = cd simulator && uv run med2sim.py

.PHONY: up down reset ps logs seed backfill data traffic scam report status topics peek-ledger peek-med byoc-plan byoc-setup byoc-teardown-plan byoc-teardown

up:            ## start Postgres, Redpanda, Console and the three CDC pipelines
	$(COMPOSE) up -d

down:          ## stop everything, keep data
	$(COMPOSE) down

reset:         ## stop everything and delete all data (databases, topics, slots)
	$(COMPOSE) down -v

ps:
	$(COMPOSE) ps

logs:          ## follow the CDC pipeline logs
	$(COMPOSE) logs -f connect-aurora connect-vento connect-cerrado

seed:          ## create accounts in the three banks
	$(SIM) seed

backfill:      ## write 90 days of backdated history plus the planted mule patterns
	$(SIM) backfill

data: seed backfill

traffic:       ## live background Pix traffic (Ctrl+C to stop)
	$(SIM) traffic

scam:          ## play the scripted scam chain
	$(SIM) scam

report:        ## victim reports the scam: opens a funds recovery at Banco Aurora
	$(SIM) report

status:        ## rows per bank and replication-slot lag
	$(SIM) status

topics:        ## records per topic
	@for t in pix_ledger med_events; do \
	  printf '%-12s %s records\n' $$t "$$($(RPK) topic describe $$t -p | awk 'NR>1{s+=$$6} END{print s}')"; done

peek-ledger:   ## last 5 pix_ledger records, decoded with Schema Registry
	$(RPK) topic consume pix_ledger -o -5 -n 5 --use-schema-registry=value -f '%v\n'

peek-med:      ## all med_events records, decoded
	$(RPK) topic consume med_events -o start --use-schema-registry=value -f '%v\n' -n "$$($(RPK) topic describe med_events -p | awk 'NR>1{s+=$$6} END{print s}')"

byoc-plan:     ## BYOC (M2): preflight checks and the setup plan, changes nothing
	uv run scripts/byoc_setup.py --dry-run $(ARGS)

byoc-setup:    ## BYOC (M2): Iceberg + Glue, SASL user + ACLs, schemas, Iceberg topics, SQL tables
	uv run scripts/byoc_setup.py $(ARGS)

byoc-teardown-plan: ## after deleting the cluster: list the Glue tables and S3 files teardown would delete
	uv run scripts/byoc_setup.py --teardown --dry-run $(ARGS)

byoc-teardown: ## after deleting the cluster: delete the demo's Glue tables and their S3 files
	uv run scripts/byoc_setup.py --teardown $(ARGS)
