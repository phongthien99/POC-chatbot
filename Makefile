.PHONY: setup up down logs

setup:
	cp -n .env.example .env || true
	go mod tidy

up:
	docker compose up --build

down:
	docker compose down -v

logs:
	docker compose logs -f
