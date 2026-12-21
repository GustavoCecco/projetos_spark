PYTHON ?= python
RUFF ?= ruff
PYTEST ?= pytest
TF_DIR ?= terraform

.PHONY: help install lint format test tf-fmt tf-validate tf-plan up down

help:
	@echo "Comandos disponiveis:"
	@echo "  make install      - Instala o projeto e dependencias de desenvolvimento"
	@echo "  make lint         - Executa verificacao de lint e formatacao com ruff"
	@echo "  make format       - Aplica formatacao automatica com ruff"
	@echo "  make test         - Executa a suite de testes com pytest"
	@echo "  make tf-fmt       - Verifica formatacao dos arquivos Terraform"
	@echo "  make tf-validate  - Valida configuracao Terraform"
	@echo "  make tf-plan      - Gera plano de execucao do Terraform"
	@echo "  make up           - Sobe os servicos locais via Docker Compose"
	@echo "  make down         - Encerra os servicos locais via Docker Compose"

install:
	$(PYTHON) -m pip install --upgrade pip
	$(PYTHON) -m pip install -e ".[dev]"

lint:
	$(RUFF) check .
	$(RUFF) format --check .

format:
	$(RUFF) format .
	$(RUFF) check --fix .

test:
	$(PYTEST)

tf-fmt:
	terraform -chdir=$(TF_DIR) fmt -check -recursive

tf-validate:
	terraform -chdir=$(TF_DIR) validate

tf-plan:
	terraform -chdir=$(TF_DIR) plan

up:
	docker compose up -d

down:
	docker compose down
