.PHONY: up down reset logs verify psql sample

up:        ## build and start everything
	docker compose up -d --build

down:      ## stop containers, keep data
	docker compose down

reset:     ## stop and delete all data, checkpoints and topics
	docker compose down -v

logs:      ## follow the Spark job and producer logs
	docker compose logs -f spark producer

verify:    ## row counts and data-quality checks
	bash scripts/verify.sh

psql:      ## open a SQL shell on the warehouse
	docker compose exec postgres psql -U pipeline -d shop

sample:    ## print 5 sample events without Kafka
	python3 producer/producer.py --dry-run 5
