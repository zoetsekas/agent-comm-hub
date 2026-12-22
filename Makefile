.PHONY: help install test run docker-up docker-down docker-logs clean

PYTHON ?= python
VENV_PY ?= .venv/Scripts/python.exe
PORT ?= 8765

help:
	@echo "Agent Communication Hub — Available targets:"
	@echo "  make install      Create .venv and install package + dev dependencies"
	@echo "  make test         Run full pytest suite"
	@echo "  make run          Run local uvicorn server on port $(PORT)"
	@echo "  make docker-up    Build and start Docker container on port $(PORT)"
	@echo "  make docker-down  Stop and remove Docker container"
	@echo "  make docker-logs  Tail Docker container logs"
	@echo "  make clean        Remove build/cache artifacts"

install:
	uv venv --python 3.13 .venv
	uv pip install --python $(VENV_PY) -e ".[dev]"

test:
	$(VENV_PY) -m pytest -v

run:
	$(VENV_PY) -m uvicorn agent_hub.main:create_app --factory --host 0.0.0.0 --port $(PORT) --reload

docker-up:
	HUB_HOST_PORT=$(PORT) docker compose up -d --build

docker-down:
	docker compose down

docker-logs:
	docker logs -f agent-comm-hub

clean:
	rm -rf .pytest_cache build dist *.egg-info
