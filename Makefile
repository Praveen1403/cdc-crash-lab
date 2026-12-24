TOOL ?= debezium-server
FAULT ?= none
SEED ?= 1
RESULTS ?= results.csv
COMPOSE = docker compose --profile $(TOOL)

.PHONY: up down run check-checker matrix test
up:
	$(COMPOSE) up -d --wait
down:
	docker compose --profile '*' down -v --remove-orphans
run:
	uv run python -m lab.run --tool $(TOOL) --fault $(FAULT) --seed $(SEED) --results $(RESULTS)
matrix:
	uv run python -m lab.matrix
check-checker:
	uv run python -m lab.check_checker --tool $(TOOL) --seed $(SEED)
test:
	uv run python -m unittest discover -s tests -v
