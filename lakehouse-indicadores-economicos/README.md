# Lakehouse de Indicadores Econômicos e Câmbio

Pipeline de Engenharia de Dados *end-to-end* em **Arquitetura Medalhão (Landing → Bronze → Silver → Gold)** para ingestão, validação de qualidade, modelagem dimensional e disponibilização analítica de indicadores macroeconômicos brasileiros (**Banco Central — API SGS**) e cotações de câmbio/cripto (**AwesomeAPI**).

O projeto aplica práticas voltadas para ambientes produtivos:
- **Processamento distribuído:** PySpark + Delta Lake no Databricks (Serverless / Free Edition).
- **Infraestrutura como Código (IaC):** Terraform provisionando schemas, Volumes no Unity Catalog e Jobs Serverless no Databricks.
- **Orquestração:** Apache Airflow em Docker (extração desacoplada + disparo e monitoramento dos jobs no Databricks).
- **Qualidade e Confiabilidade:** Idempotência (`MERGE INTO`), tipagem financeira segura (`DecimalType(18, 6)`), quarentena de registros inválidos (*Dead Letter Table*), testes automatizados com `pytest`, lint com `ruff` e CI no GitHub Actions.

---

## Arquitetura do Pipeline

```mermaid
flowchart LR
    subgraph APIs["Fontes Externas"]
        BCB["BCB SGS API<br/>(PTAX, Selic, IPCA)"]
        AWE["AwesomeAPI<br/>(USD, EUR, BTC)"]
    end

    subgraph Orchestration["Orquestração & Extração (Docker Local)"]
        AF["Apache Airflow<br/>(TaskFlow API + databricks-sdk)"]
    end

    subgraph Databricks["Databricks Unity Catalog (Serverless)"]
        direction LR
        L["Landing<br/>Volume raw_files (JSON)"]
        B["Bronze<br/>Delta Raw + Auditoria"]
        S["Silver<br/>Decimal(18,6) + MERGE<br/>+ Quarentena"]
        G["Gold<br/>Star Schema<br/>Forward Fill, MM 7d/30d, Spread"]
        L --> B --> S --> G
    end

    TF["Terraform (IaC)<br/>Schemas, Volume & Jobs"] -.-> Databricks
    BCB --> AF
    AWE --> AF
    AF -->|"Upload JSON"| L
    AF -.->|"Trigger Job"| B
```

### Decisões Técnicas Principais
- **Separação Ingestão (Airflow) vs. Processamento (Databricks Serverless):** evita limitações de *egress* em ambientes Serverless gratuitos e reflete o padrão corporativo de desacoplamento entre extração de APIs externas e processamento analítico distribuído.
- **Precisão Financeira (`DecimalType(18, 6)`):** valores monetários e taxas nunca utilizam `FloatType`/`DoubleType`, prevenindo erros de ponto flutuante em cálculos de variação e spread.
- **Transformações PySpark Puras (`src/transformations/`):** funções desacopladas de `dbutils` e de chamadas de rede, permitindo suíte de testes unitários rápida em `SparkSession` local.
- **Segurança & IaC:** nenhuma credencial hardcoded; autenticação via variáveis de ambiente (`.env` fora do Git e `TF_VAR_*` para Terraform). No Databricks Free Edition com *Default Storage*, o catálogo é criado via UI e o Terraform gerencia de forma declarativa os schemas Medalhão, o Volume gerenciado `raw_files` e os Databricks Jobs Serverless.

---

## Progresso do Projeto

- [x] **Fase 1 — Fundação do Projeto e Ambiente de Desenvolvimento** (`pyproject.toml`, `ruff`, `pytest`, fixture `SparkSession` local e `Makefile`)
- [x] **Fase 2 — Infraestrutura como Código no Databricks (Terraform)** (schemas `landing`, `bronze`, `silver`, `gold` e Volume gerenciado `raw_files` no Unity Catalog)
- [x] **Fase 3 — Ingestão Resiliente e Upload para o Databricks Volume** (`bcb_client.py`, `awesomeapi_client.py`, `uploader.py` com retry/backoff, fatiamento > 5 anos, `--dry-run` e 24 testes unitários com mocks)
- [x] **Fase 4 — Transformações PySpark (Bronze → Silver → Gold) + Jobs no Terraform** (camadas Medalhão puras em PySpark, quarentena de Data Quality, `MERGE INTO`, Star Schema Gold com *forward fill*/MM/spread, Job Serverless multi-task via Terraform e 35 testes verdes)
- [ ] **Fase 5 — Orquestração com Apache Airflow em Docker**
- [ ] **Fase 6 — CI/CD, Observabilidade e Documentação Final**

---

## Estrutura do Repositório

```text
lakehouse-indicadores-economicos/
├── .github/workflows/          # Pipeline CI (Fase 6)
├── airflow/
│   ├── dags/                   # DAGs Airflow (Fase 5)
│   └── plugins/
├── docs/
│   └── images/                 # Evidências visuais das fases
├── src/
│   ├── ingestion/
│   │   ├── bcb_client.py       # Cliente resiliente BCB SGS (retry + fatiamento 5 anos)
│   │   ├── awesomeapi_client.py # Cliente resiliente AwesomeAPI (backoff exponencial)
│   │   └── uploader.py         # Upload idempotente para Volume Unity Catalog + CLI/dry-run
│   ├── transformations/
│   │   ├── bronze.py           # Schemas explícitos JSON + metadados técnicos Bronze
│   │   ├── quality.py          # Motor de regras de qualidade + Dead Letter Table
│   │   ├── silver.py           # Decimal(18, 6), deduplicação e Delta MERGE INTO
│   │   └── gold.py             # Star Schema, forward fill, D-1, MM 7d/30d e spread
│   └── jobs/
│       ├── run_bronze.py       # Entrypoint Databricks Job Serverless (Bronze)
│       ├── run_silver.py       # Entrypoint Databricks Job Serverless (Silver + Quarentena)
│       └── run_gold.py         # Entrypoint Databricks Job Serverless (Gold)
├── terraform/
│   ├── main.tf                 # Provider databricks/databricks
│   ├── variables.tf            # Parametrização (catalog_name, project_prefix, environment)
│   ├── unity_catalog.tf        # Schemas Medalhão e Volume raw_files
│   ├── jobs.tf                 # Upload de scripts no Workspace + Job Serverless multi-task
│   └── outputs.tf              # Outputs do catálogo, schemas, Volume e Job ID/URL
├── tests/
│   ├── conftest.py             # Fixture SparkSession local (UTC, Windows/Linux)
│   ├── test_ingestion.py       # Testes unitários dos clientes HTTP e Uploader (mocks)
│   ├── test_silver_transformations.py # Testes PySpark Bronze, Quality e Silver
│   ├── test_gold_transformations.py   # Testes PySpark Gold (calendário, forward fill, spread)
│   └── test_spark_smoke.py     # Teste smoke PySpark + DecimalType(18, 6)
├── .env.example
├── .gitignore
├── Makefile
├── pyproject.toml
├── SPEC.md
└── README.md
```

---

## Como Executar Localmente (Fases 1 a 4)

### Pré-requisitos
- Python `3.11+` e Java `17` (`JAVA_HOME` configurado para o PySpark local)
- Terraform `>= 1.6`
- Workspace Databricks (Free Edition ou superior) com Unity Catalog habilitado

### 1. Setup do ambiente Python e validação local (Fase 1)

```powershell
# Criar e ativar o ambiente virtual
python -m venv .venv
.\.venv\Scripts\Activate.ps1

# Instalar o projeto e dependências de desenvolvimento
pip install -e ".[dev]"

# Executar lint, verificação de formatação e teste smoke do PySpark local
ruff check .
ruff format --check .
pytest
```

### 2. Provisionamento do Unity Catalog com Terraform (Fase 2)

1. Copie `.env.example` para `.env` e preencha `DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `DATABRICKS_CATALOG` e `TF_VAR_catalog_name`.
2. *(Opcional — Databricks Free Edition com Default Storage)*: caso utilize um catálogo dedicado (como `economic_lakehouse`), crie-o previamente no **Catalog Explorer** marcando **Use default storage**. Para usar o catálogo padrão `workspace`, não é necessário criar catálogo adicional.
3. Inicialize, valide e aplique o Terraform carregando as variáveis do `.env`:

```powershell
# Carregar variáveis DATABRICKS_* e TF_VAR_* do .env na sessão PowerShell
Get-Content .env | ForEach-Object {
    $line = $_.Trim()
    if ($line -and -not $line.StartsWith('#') -and $line.Contains('=')) {
        $idx = $line.IndexOf('=')
        $k = $line.Substring(0, $idx).Trim()
        $v = $line.Substring($idx + 1).Trim().Trim('"').Trim("'")
        if ($k -match '^(DATABRICKS_|TF_VAR_)') {
            [Environment]::SetEnvironmentVariable($k, $v, 'Process')
        }
    }
}

terraform -chdir=terraform init
terraform -chdir=terraform fmt -check -recursive
terraform -chdir=terraform validate
terraform -chdir=terraform plan
terraform -chdir=terraform apply
```

### 3. Ingestão das APIs e Upload para o Volume Landing (Fase 3)

Com o `.venv` ativo e as variáveis do `.env` carregadas na sessão:

```powershell
# Teste local sem enviar ao Databricks (salva em data/landing/...)
python -m src.ingestion.uploader --days 30 --dry-run

# Extração real dos últimos 30 dias e upload idempotente para o Volume Unity Catalog
python -m src.ingestion.uploader --days 30

# Exemplo de backfill histórico (fatiamento automático em blocos de até 5 anos no BCB)
python -m src.ingestion.uploader --start-date 2020-01-01 --end-date 2025-12-31 --sources bcb
```

### 4. Deploy dos Scripts e Execução do Job Serverless Medalhão (Fase 4)

```powershell
# Reaplicar o Terraform para publicar os scripts Python no Workspace e criar o Job Serverless
terraform -chdir=terraform apply

# Obter o ID e URL do Job provisionado (salve o medallion_job_id em DATABRICKS_JOB_ID no .env)
terraform -chdir=terraform output medallion_job_id
terraform -chdir=terraform output medallion_job_url
```

Na UI do Databricks (**Jobs & Pipelines** → `indicadores_economicos_medallion_dev`), execute **Run now with different parameters** informando `catalog` e `execution_date` (ou use o default `{{job.start_time.iso_date}}`). As 9 tabelas Delta serão populadas automaticamente:
- **Bronze:** `bronze.bcb_sgs_raw`, `bronze.awesomeapi_cotacoes_raw`
- **Silver:** `silver.indicadores_bcb`, `silver.cotacoes_mercado`, `silver.quarantine_registros`
- **Gold:** `gold.dim_calendario`, `gold.dim_indicadores`, `gold.fato_indicadores_diarios`, `gold.fato_spread_dolar_diario`

---

## Evidências de Execução

### Fase 2 — Provisionamento do Unity Catalog via Terraform

Aplicação declarativa dos 4 schemas da arquitetura Medalhão (`landing`, `bronze`, `silver`, `gold`) e do Volume gerenciado `raw_files` no catálogo `economic_lakehouse`:

![Terraform Apply — Provisionamento Unity Catalog](docs/images/fase2_terraform_apply.png)

Estrutura provisionada e verificada no **Databricks Catalog Explorer** (`economic_lakehouse`):

![Databricks Unity Catalog — Schemas Medalhão](docs/images/fase2_unity_catalog_schemas.png)

### Fase 3 — Ingestão Resiliente e Upload para o Unity Catalog Volume

Execução local da CLI (`python -m src.ingestion.uploader --days 30`) extraindo as séries do BCB SGS (`1`, `11`, `433`) e os pares da AwesomeAPI (`USD-BRL`, `EUR-BRL`, `BTC-BRL`) com upload idempotente (`overwrite=True`) para o Volume `raw_files`:

![CLI de Ingestão — Logs estruturados e upload para Volume](docs/images/fase3_cli_ingestao.png)

Estrutura de pastas gravadas no Volume `/Volumes/economic_lakehouse/landing/raw_files`:

![Databricks Volume raw_files — Pastas bcb e awesomeapi](docs/images/fase3_volume_raw_files.png)

Particionamento por entidade dentro de `awesomeapi/`:

![Databricks Volume raw_files — Entidades AwesomeAPI](docs/images/fase3_volume_awesomeapi.jpg)

Pré-visualização do `payload.json` bruto preservado fielmente no Volume (note que o primeiro registro contém metadados `code`/`codein`/`name` e os demais trazem apenas os campos numéricos/timestamp, tratados na camada Silver):

![Pré-visualização de payload.json no Volume Landing](docs/images/fase3_payload_json_preview.jpg)

### Fase 4 — Transformações PySpark (Bronze → Silver → Gold) e Job Serverless

Execução completa do Job Serverless multi-task `indicadores_economicos_medallion_dev` (`bronze → silver → gold`, 1m29s, 100% `Succeeded` em compute Serverless):

![Databricks Job Serverless — Execução Bronze -> Silver -> Gold](docs/images/fase4_databricks_job_run.png)

Catálogo `economic_lakehouse` populado no Unity Catalog com todas as 9 tabelas Delta (`bronze`, `silver` incluindo `quarantine_registros`, e `gold`) e tipagem financeira `decimal(18, 6)` verificada em `gold.fato_indicadores_diarios`:

![Unity Catalog — Tabelas Medalhão e Schema Decimal(18, 6)](docs/images/fase4_unity_catalog_medallion.png)

Consulta analítica em `gold.fato_indicadores_diarios` (`BCB_PTAX_USD`) comprovando o *forward fill* nos fins de semana (`is_valor_propagado = true`, `variacao_d1_pct = 0.000000`), média móvel 7d e volatilidade 30d:

![SQL Editor — Gold Fato Indicadores Diários (PTAX)](docs/images/fase4_gold_fato_indicadores.png)

Consulta analítica em `gold.fato_spread_dolar_diario` comparando Dólar PTAX (BCB) vs. Dólar Comercial (AwesomeAPI) com spread absoluto, spread percentual e flags individuais de propagação:

![SQL Editor — Gold Fato Spread Dólar Diário](docs/images/fase4_gold_spread_dolar.png)

Linhagem automática de dados (*Data Lineage*) no Unity Catalog para `gold.fato_spread_dolar_diario` rastreando as tabelas Silver e o Job Serverless provisionado via Terraform:

![Unity Catalog — Data Lineage da camada Gold](docs/images/fase4_unity_catalog_lineage.png)

> *Evidências das Fases 5 e 6 (DAG do Apache Airflow em Docker, reexecução idempotente e CI verde no GitHub Actions) serão adicionadas conforme as próximas fases forem concluídas.*
