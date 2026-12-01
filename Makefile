.PHONY: up down logs test lint bench-throughput bench-outage bench-crash bench-traces

up:            ## start the whole stack (Grafana on :3000, gateway on :8080)
	docker compose up -d --build

down:          ## stop the stack and delete its data
	docker compose down -v

logs:
	docker compose logs -f gateway sink sampler simulator

test:
	pytest -q

lint:
	ruff check . && ruff format --check .

bench-throughput:
	bench/throughput.sh

bench-outage:
	bench/outage.sh

bench-crash:
	bench/crash.sh

bench-traces:
	bench/traces.sh
