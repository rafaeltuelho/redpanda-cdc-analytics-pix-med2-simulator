# MED 2.0 demo: local dev entry points (M1).
COMPOSE ?= docker-compose
RPK     ?= rpk -X brokers=localhost:19092 -X registry.hosts=localhost:18081
SIM      = cd simulator && uv run med2sim.py

.PHONY: up down reset ps logs seed backfill data traffic scam report status topics peek-ledger peek-med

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
