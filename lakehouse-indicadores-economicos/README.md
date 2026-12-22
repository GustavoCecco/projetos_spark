# Lakehouse de Indicadores Econômicos e Câmbio

Pipeline de Engenharia de Dados *end-to-end* em **Arquitetura Medalhão (Landing → Bronze → Silver → Gold)** para ingestão, validação de qualidade, modelagem dimensional (*Star Schema*) e disponibilização analítica de indicadores macroeconômicos brasileiros (**Banco Central — API SGS**) e cotações de câmbio e cripto (**AwesomeAPI**).

O projeto foi construído com práticas de ambiente produtivo:
- **Processamento distribuído:** PySpark + Delta Lake no **Databricks Serverless** (Unity Catalog / Free Edition).
- **Orquestração:** **Apache Airflow 2.10** (TaskFlow API + `LocalExecutor` + Postgres) em contêineres Docker locais.
- **Infraestrutura como Código (IaC):** **Terraform** provisionando schemas, Volume gerenciado no Unity Catalog, upload versionado por `md5` dos scripts Python e o Job Serverless multi-task (`bronze → silver → gold`).
- **Qualidade, Confiabilidade e Observabilidade:** Idempotência ponta a ponta, tipagem financeira segura (`DecimalType(18, 6)`), quarentena de dados inválidos (*Dead Letter Table*), logs JSON estruturados por camada (`JOB_SUMMARY`), testes unitários com `pytest` (35 testes) e lint/formatação com `ruff`.

---

## Contexto de Negócio

Equipes financeiras, tesouraria e áreas analíticas frequentemente precisam consolidar indicadores de fontes distintas que operam em calendários e frequências incompatíveis:
- O **Banco Central (API SGS)** publica **Dólar PTAX (série 1)** e **Taxa Selic (série 11)** apenas em dias úteis, e o **IPCA (série 433)** em frequência mensal (aceitando valores negativos em meses de deflação).
- A **AwesomeAPI** publica **Dólar Comercial (`USD-BRL`)**, **Euro (`EUR-BRL`)** e **Bitcoin (`BTC-BRL`)** em timestamps Unix epoch, inclusive em dias em que o BCB não opera (ex.: Bitcoin e aberturas de mercado nos fins de semana).

Este Lakehouse unifica essas séries em um **calendário contínuo diário** na camada Gold, aplicando *forward fill* explícito (com flag auditável `is_valor_propagado`), cálculo de **variação D-1 (%)**, **médias móveis de 7d e 30d**, **volatilidade móvel de 30d** e o **spread diário entre Dólar Comercial e Dólar PTAX**.

---

## Arquitetura do Pipeline

```mermaid
flowchart LR
    subgraph APIs["Fontes Externas"]
        BCB["BCB SGS API<br/>(PTAX 1, Selic 11, IPCA 433)"]
        AWE["AwesomeAPI<br/>(USD-BRL, EUR-BRL, BTC-BRL)"]
    end

    subgraph Orchestration["Orquestração & Extração (Docker Local)"]
        AF["Apache Airflow 2.10<br/>(TaskFlow API + LocalExecutor)<br/>BCB || AwesomeAPI → Trigger → Validação SQL"]
    end

    subgraph Databricks["Databricks Unity Catalog (Serverless)"]
        direction LR
        L["Landing<br/>Volume raw_files<br/>(JSON bruto por dt)"]
        B["Bronze<br/>Delta Raw + Auditoria<br/>(replaceWhere por dt)"]
        S["Silver<br/>Decimal(18,6) + MERGE<br/>+ Quarentena"]
        G["Gold<br/>Star Schema + MERGE<br/>Forward Fill, MM 7d/30d, Spread"]
        L --> B --> S --> G
    end

    TF["Terraform (IaC)<br/>Schemas, Volume,<br/>Scripts & Job Serverless"] -.-> Databricks
    BCB --> AF
    AWE --> AF
    AF -->|"Upload JSON (overwrite=True)"| L
    AF -.->|"Trigger & Wait Job"| B
    G -.->|"SQL Statement Execution<br/>(Validação de frescor)"| AF
```

---

## Modelagem de Dados (Arquitetura Medalhão)

Catálogo parametrizável via variável de ambiente (`DATABRICKS_CATALOG` / `TF_VAR_catalog_name`; padrão `workspace`, utilizado como `economic_lakehouse` nas evidências).

| Camada | Objeto no Unity Catalog | Chave / Partição | Descrição |
| :--- | :--- | :--- | :--- |
| **Landing** | `/Volumes/{catalog}/landing/raw_files/{fonte}/{entidade}/dt={YYYY-MM-DD}/payload.json` | Determinístico por `dt` | Payloads JSON brutos exatamente como retornados pelas APIs |
| **Bronze** | `{catalog}.bronze.bcb_sgs_raw` | Particionada por `_execution_date` | Dados brutos BCB + `_ingested_at`, `_execution_date`, `_source_system`, `_source_file` |
| **Bronze** | `{catalog}.bronze.awesomeapi_cotacoes_raw` | Particionada por `_execution_date` | Dados brutos AwesomeAPI + 4 colunas técnicas de auditoria |
| **Silver** | `{catalog}.silver.indicadores_bcb` | `(codigo_serie, data_referencia)` | Tipagem `Decimal(18, 6)`, parse seguro `dd/MM/yyyy`, deduplicação e `MERGE INTO` |
| **Silver** | `{catalog}.silver.cotacoes_mercado` | `(par_moeda, data_referencia)` | Tipagem `Decimal(18, 6)` em `bid`/`ask`/`high`/`low`, epoch → UTC timestamp, `MERGE INTO` |
| **Silver** | `{catalog}.silver.quarantine_registros` | Particionada por `_execution_date` | *Dead Letter Table*: `tabela_origem`, `payload_bruto` (JSON), `motivo_rejeicao`, `_quarantined_at` |
| **Gold** | `{catalog}.gold.dim_calendario` | `data_referencia` | Calendário contínuo sem lacunas (`ano`, `mes`, `dia`, `dia_semana`, `is_fim_de_semana`, `ano_mes`) |
| **Gold** | `{catalog}.gold.dim_indicadores` | `id_indicador` | Catálogo das 6 métricas (`codigo_origem`, `nome`, `categoria`, `frequencia`, `unidade_medida`, `fonte`) |
| **Gold** | `{catalog}.gold.fato_indicadores_diarios` | `(data_referencia, id_indicador)` | Série contínua com *forward fill* (`is_valor_propagado`), `variacao_d1_pct`, `media_movel_7d`, `media_movel_30d` e `volatilidade_30d` |
| **Gold** | `{catalog}.gold.fato_spread_dolar_diario` | `data_referencia` | Comparativo diário Dólar Comercial vs. Dólar PTAX (`spread_absoluto`, `spread_percentual` e flags de propagação) |

---

## Decisões Técnicas e Trade-offs

1. **Por que Delta Lake no Unity Catalog?**
   Garante transações ACID, atualizações idempotentes via `MERGE INTO` e sobrescrita seletiva de partições (`replaceWhere`), além de oferecer **Data Lineage** automático entre tabelas e jobs no Unity Catalog sem configuração adicional.
2. **Por que `DecimalType(18, 6)` em vez de `FloatType`/`DoubleType`?**
   Representações binárias de ponto flutuante introduzem erros de arredondamento em operações financeiras (variação percentual, médias móveis e spread). Todas as colunas monetárias e taxas na Silver e Gold usam estritamente `DecimalType(18, 6)`, validado automaticamente em testes unitários.
3. **Por que extração no Airflow local + processamento no Databricks Serverless?**
   Desacopla responsabilidades (padrão corporativo de ingestão vs. processamento distribuído), evita restrições de saída de rede (*egress*) comuns em ambientes Databricks Serverless gratuitos e elimina o custo de provisionar clusters clássicos pagos.
4. **Por que separar transformações puras (`src/transformations/`) dos entrypoints (`src/jobs/`)?**
   As funções em `src/transformations/` recebem e retornam `DataFrame`s PySpark puros sem depender de `dbutils` nem de rede. Isso permite executar 35 testes unitários localmente em menos de 1 minuto (incluindo testes de casos de borda como modo ANSI, IPCA negativo/deflação, quarentena, deduplicação e *forward fill*).
5. **Por que separar Terraform (IaC) do código de aplicação?**
   O Terraform declara e versiona toda a fundação (schemas, Volume gerenciado, upload dos scripts com detecção de alteração via `md5` e o Job Serverless multi-task), garantindo reprodutibilidade com zero drift (`No changes`). No Databricks Free Edition com *Default Storage*, o catálogo dedicado (`economic_lakehouse`) é criado pela UI e o Terraform gerencia declarativamente tudo o que vive dentro dele (com suporte opcional a `create_catalog = true` + `catalog_storage_root` para nuvens corporativas).
6. **Como a idempotência é garantida de ponta a ponta?**
   - **Landing:** upload com caminho determinístico `dt={YYYY-MM-DD}/payload.json` e `overwrite=True`.
   - **Bronze & Quarentena:** sobrescrita cirúrgica apenas da partição do dia via `replaceWhere = "_execution_date = '...'"`.
   - **Silver & Gold:** `MERGE INTO` por chave natural. Reexecutar a mesma data lógica `ds` mantém exatamente as mesmas contagens de linhas (comprovado nas evidências da Fase 5).

---

## Observabilidade e Qualidade de Dados

- **Data Quality & Quarentena (`src/transformations/quality.py`):** registros corrompidos (datas impossíveis, strings não numéricas, PTAX/Selic/cotações `<= 0`, `low > high`, séries desconhecidas) não derrubam o pipeline — inclusive sob modo ANSI do Databricks Serverless (`try_cast`) — e são roteados para `silver.quarantine_registros` com `payload_bruto` em JSON e `motivo_rejeicao`.
- **Logs estruturados por camada (`JOB_SUMMARY`):** os scripts `run_bronze.py`, `run_silver.py` e `run_gold.py` emitem um payload JSON padronizado contendo `layer`, `catalog`, `execution_date`, `duration_seconds`, `rows_read`, `rows_upserted` e `rows_quarantined` (incluindo `rate_pct`).
- **Orquestração observável no Airflow:** `on_failure_callback` com logging estruturado de contexto (`dag_id`, `task_id`, `run_id`, `logical_date`, exceção) e task final `validate_gold_freshness` que consulta via SQL Warehouse as contagens e datas máximas de todas as tabelas Silver e Gold, publicando o relatório no XCom.

---

## Estrutura do Repositório

```text
lakehouse-indicadores-economicos/
├── airflow/
│   ├── dags/
│   │   └── dag_indicadores_economicos.py # DAG TaskFlow (extração paralela → Databricks → validação SQL)
│   ├── plugins/
│   └── Dockerfile                        # Airflow 2.10.5 fixado + databricks-sdk + provider Databricks
├── docs/
│   └── images/                           # 15 evidências visuais das execuções (Fases 2 a 5)
├── src/
│   ├── ingestion/
│   │   ├── bcb_client.py                 # Cliente resiliente BCB SGS (retry/backoff + fatiamento 5 anos)
│   │   ├── awesomeapi_client.py          # Cliente resiliente AwesomeAPI (backoff exponencial + rate limit)
│   │   └── uploader.py                   # Upload idempotente para Unity Catalog Volume + CLI + --dry-run
│   ├── transformations/                  # Lógica PySpark pura (desacoplada de dbutils para pytest)
│   │   ├── bronze.py                     # Schemas explícitos JSON + metadados técnicos Bronze
│   │   ├── quality.py                    # Motor de regras de qualidade + Dead Letter Table
│   │   ├── silver.py                     # Decimal(18, 6), deduplicação e Delta MERGE INTO
│   │   └── gold.py                       # Star Schema, forward fill, D-1, MM 7d/30d, volatilidade e spread
│   └── jobs/                             # Entrypoints executados pelo Databricks Job Serverless
│       ├── run_bronze.py
│       ├── run_silver.py
│       └── run_gold.py
├── terraform/
│   ├── main.tf                           # Provider databricks/databricks (auth via env vars)
│   ├── variables.tf                      # catalog_name, project_prefix, environment, create_catalog
│   ├── unity_catalog.tf                  # Schemas Medalhão e Volume gerenciado raw_files
│   ├── jobs.tf                           # Upload de scripts (md5) + Job Serverless multi-task
│   └── outputs.tf                        # Catálogo, schemas, Volume path, Job ID e Job URL
├── tests/
│   ├── conftest.py                       # Fixture SparkSession local (UTC, compatível Windows/Linux)
│   ├── test_ingestion.py                 # 24 testes unitários HTTP/Uploader com mocks
│   ├── test_silver_transformations.py    # Testes PySpark Bronze, Quality/Quarentena e Silver
│   ├── test_gold_transformations.py      # Testes PySpark Gold (calendário, forward fill, MM e spread)
│   └── test_spark_smoke.py               # Teste smoke SparkSession + DecimalType(18, 6)
├── docker-compose.yml                    # Postgres 15 + Airflow (init, webserver, scheduler LocalExecutor)
├── pyproject.toml                        # Dependências, regras ruff (incl. T20 sem print) e pytest
├── Makefile                              # Atalhos: install, lint, format, test, tf-fmt, tf-validate, tf-plan, up, down
├── .env.example                          # Template de variáveis de ambiente sem segredos
├── .gitignore
├── SPEC.md
└── README.md
```

---

## Como Reproduzir o Projeto Localmente

### Pré-requisitos
- **Python `3.11+`** e **Java `17`** (`JAVA_HOME` configurado para o PySpark local)
- **Terraform `>= 1.6`**
- **Docker Desktop** (com `docker compose`)
- **Workspace Databricks** (Free Edition ou superior) com Unity Catalog habilitado e Personal Access Token (PAT)

### 1. Configurar variáveis de ambiente

Copie `.env.example` para `.env` e preencha suas credenciais do Databricks (o `.env` é ignorado pelo `.gitignore`):

```powershell
Copy-Item .env.example .env
```

Campos principais no `.env`:
- `DATABRICKS_HOST`: URL do seu workspace (`https://dbc-xxxx.cloud.databricks.com`)
- `DATABRICKS_TOKEN`: seu Personal Access Token
- `DATABRICKS_CATALOG` e `TF_VAR_catalog_name`: `"workspace"` (padrão) ou um catálogo dedicado criado previamente na UI com *Default Storage* (ex.: `"economic_lakehouse"`)
- `DATABRICKS_JOB_ID`: preenchido após o passo 3 com o output `medallion_job_id` do Terraform

### 2. Instalar dependências e rodar validações locais (`ruff` + `pytest`)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"

ruff check .
ruff format --check .
pytest
```

### 3. Provisionar Unity Catalog, scripts e Job Serverless via Terraform

Carregue as variáveis do `.env` na sessão do PowerShell e aplique o Terraform:

```powershell
Get-Content .env | ForEach-Object {
    $line = $_.Trim()
    if ($line -and -not $line.StartsWith('#') -and $line.Contains('=')) {
        $idx = $line.IndexOf('=')
        $k = $line.Substring(0, $idx).Trim()
        $v = $line.Substring($idx + 1).Trim().Trim('"').Trim("'")
        if ($k -match '^(DATABRICKS_|TF_VAR_|LOG_LEVEL)') {
            [Environment]::SetEnvironmentVariable($k, $v, 'Process')
        }
    }
}

terraform -chdir=terraform init
terraform -chdir=terraform fmt -check -recursive
terraform -chdir=terraform validate
terraform -chdir=terraform plan
terraform -chdir=terraform apply

# Anote o Job ID retornado e salve em DATABRICKS_JOB_ID no .env
terraform -chdir=terraform output medallion_job_id
```

### 4. Testar ingestão manual via CLI *(opcional)*

```powershell
# Modo dry-run local (salva em data/landing/ sem enviar ao Databricks)
python -m src.ingestion.uploader --days 30 --dry-run

# Extração real dos últimos 30 dias + upload idempotente ao Volume Landing
python -m src.ingestion.uploader --days 30

# Exemplo de backfill histórico no BCB (fatiamento automático em blocos de até 5 anos)
python -m src.ingestion.uploader --start-date 2020-01-01 --end-date 2025-12-31 --sources bcb
```

### 5. Subir o Apache Airflow e executar o pipeline ponta a ponta

```powershell
# Subir Postgres + Airflow (Webserver na porta 8080 e Scheduler com LocalExecutor)
docker compose up -d --build

# Conferir saúde dos serviços e zero erros de importação
docker compose ps
docker compose exec airflow-scheduler airflow dags list-import-errors
```

1. Acesse **`http://localhost:8080`** (login padrão: `airflow` / `airflow_local_dev`, configurável no `.env`).
2. Ative a DAG **`dag_indicadores_economicos`** e clique em **Trigger DAG** (ou **Trigger DAG w/ config** para backfill com `start_date`, `end_date` ou `days`).
3. Para encerrar os contêineres ao terminar: `docker compose down`.

### 6. Consultas SQL de exemplo na camada Gold (Databricks SQL Editor)

```sql
-- Spread diário entre Dólar Comercial (AwesomeAPI) e Dólar PTAX (BCB)
SELECT *
FROM economic_lakehouse.gold.fato_spread_dolar_diario
ORDER BY data_referencia DESC
LIMIT 15;

-- Série contínua do Dólar PTAX com forward fill, variação D-1, média móvel e volatilidade
SELECT
    data_referencia,
    id_indicador,
    valor,
    is_valor_propagado,
    variacao_d1_pct,
    media_movel_7d,
    media_movel_30d,
    volatilidade_30d
FROM economic_lakehouse.gold.fato_indicadores_diarios
WHERE id_indicador = 'BCB_PTAX_USD'
ORDER BY data_referencia DESC
LIMIT 15;
```

---

## Evidências de Execução

### 1. Infraestrutura como Código no Unity Catalog (Terraform)

Provisionamento declarativo dos 4 schemas da arquitetura Medalhão (`landing`, `bronze`, `silver`, `gold`) e do Volume gerenciado `raw_files`:

![Terraform Apply — Provisionamento Unity Catalog](docs/images/fase2_terraform_apply.png)

Estrutura validada no **Databricks Catalog Explorer** (`economic_lakehouse`):

![Databricks Unity Catalog — Schemas Medalhão](docs/images/fase2_unity_catalog_schemas.png)

### 2. Ingestão Resiliente e Landing Volume

Execução da CLI extraindo as séries do BCB SGS (`1`, `11`, `433`) e os pares da AwesomeAPI (`USD-BRL`, `EUR-BRL`, `BTC-BRL`) com upload idempotente (`overwrite=True`):

![CLI de Ingestão — Logs estruturados e upload para Volume](docs/images/fase3_cli_ingestao.png)

Pastas e partições geradas em `/Volumes/economic_lakehouse/landing/raw_files`:

![Databricks Volume raw_files — Pastas bcb e awesomeapi](docs/images/fase3_volume_raw_files.png)

![Databricks Volume raw_files — Entidades AwesomeAPI](docs/images/fase3_volume_awesomeapi.jpg)

Payload JSON bruto preservado na Landing:

![Pré-visualização de payload.json no Volume Landing](docs/images/fase3_payload_json_preview.jpg)

### 3. Processamento PySpark Medalhão e Job Serverless no Databricks

Execução completa do Job Serverless multi-task `indicadores_economicos_medallion_dev` (`bronze → silver → gold`, 100% `Succeeded` em compute Serverless):

![Databricks Job Serverless — Execução Bronze -> Silver -> Gold](docs/images/fase4_databricks_job_run.png)

Todas as 9 tabelas Delta populadas no Unity Catalog com tipagem financeira `decimal(18, 6)` verificada:

![Unity Catalog — Tabelas Medalhão e Schema Decimal(18, 6)](docs/images/fase4_unity_catalog_medallion.png)

Resultados analíticos da camada Gold (`fato_indicadores_diarios` com *forward fill* nos fins de semana e `fato_spread_dolar_diario`):

![SQL Editor — Gold Fato Indicadores Diários (PTAX)](docs/images/fase4_gold_fato_indicadores.png)

![SQL Editor — Gold Fato Spread Dólar Diário](docs/images/fase4_gold_spread_dolar.png)

Linhagem automática de dados (*Data Lineage*) no Unity Catalog rastreando Silver e o Job Serverless:

![Unity Catalog — Data Lineage da camada Gold](docs/images/fase4_unity_catalog_lineage.png)

### 4. Orquestração com Apache Airflow em Docker e Prova de Idempotência

Grafo da DAG `dag_indicadores_economicos` no Airflow (extração paralela BCB + AwesomeAPI → Databricks Job Serverless → validação SQL de frescor):

![Airflow UI — Graph View da DAG](docs/images/fase5_airflow_dag_graph.png)

Duas execuções bem-sucedidas para a mesma data lógica `ds = 2026-12-21` (`scheduled` e reexecução manual `manual__idempotency_2026_12_21`), comprovando idempotência ponta a ponta:

![Airflow UI — List Dag Runs (Prova de Idempotência)](docs/images/fase5_airflow_idempotency_runs.png)

Relatório estruturado no XCom da task `validate_gold_freshness` comprovando contagens e frescor idênticos nas camadas Silver e Gold (`silver.indicadores_bcb: 43`, `silver.cotacoes_mercado: 93`, `silver.quarantine_registros: 0`, `gold.dim_calendario: 52`, `gold.fato_indicadores_diarios: 221`, `gold.fato_spread_dolar_diario: 30`):

![Airflow UI — XCom validate_gold_freshness (Resumo)](docs/images/fase5_airflow_xcom_summary.png)

![Airflow UI — XCom validate_gold_freshness (Contagens Silver e Gold)](docs/images/fase5_airflow_xcom_tables.png)
