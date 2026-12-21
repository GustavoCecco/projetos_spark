# ERP & Supply Chain Data Lakehouse (365-Day Logistics)

Projeto de portfólio de **Engenharia de Dados** que simula, dia a dia, a operação de um ERP de supply chain e a transforma em um **Lakehouse Medallion (Bronze → Silver → Gold)** com PySpark + Delta Lake, orquestrado pelo Apache Airflow e executável em **dois modos**:

| Modo | Onde roda o processamento | Para quê |
|---|---|---|
| `local` | Docker Compose (Postgres ERP + Airflow + PySpark/Delta local) | Desenvolvimento, testes e CI sem custo |
| `databricks` | Airflow local envia os lotes diários para um **Unity Catalog Volume** e dispara **Jobs Serverless** no Databricks Free Edition | Demonstração "cloud" com tabelas UC e dashboard Databricks SQL |

> [!NOTE]
> **Status atual: Projeto completo (Phases 1–5 concluídas)** — pipeline end-to-end em modo `local` (Docker + Airflow + PySpark/Delta + CI) e modo `databricks` (Unity Catalog Volumes, Serverless Workflow Job e Dashboard Databricks SQL). Especificação completa em [SPEC.MD](SPEC.MD).

---

## 1. Problema de negócio

Uma empresa importa 120 SKUs de 12 fornecedores (China, Alemanha, Japão, EUA…) para um centro de distribuição em Istambul e vende por 4 canais. O projeto responde:

- **Quais fornecedores entregam no prazo e completo (OTIF)?** E quanto eventos/clima encarecem as compras (sobretaxas)?
- **Onde está o risco de estoque?** Dias de ruptura, giro, custo de armazenagem, segmentado por categoria e **classe ABC**.
- **Os dados são confiáveis?** Observabilidade de qualidade: registros processados vs. em quarentena e regras que mais falham.

## 2. Arquitetura

```mermaid
flowchart LR
    subgraph SRC["Fontes simuladas (replay diário)"]
        CSV["Kaggle CSVs<br/>data/raw_kaggle"] --> REPLAY["load_daily_erp.py<br/>--ref-date --inject-anomalies"]
        REPLAY --> PG[("PostgreSQL 16<br/>erp_db")]
        CSV --> WMS["Export WMS/eventos<br/>data/landing/wms/ref_date=..."]
    end

    subgraph AF["Apache Airflow (Docker, LocalExecutor)"]
        EXT["extract_to_landing.py<br/>watermark updated_at"]
    end

    PG --> EXT
    WMS --> EXT
    EXT --> LAND["Landing Parquet<br/>ref_date=YYYY-MM-DD"]

    subgraph LH["Lakehouse Delta (local ou Databricks UC)"]
        BR["Bronze<br/>raw + audit, replaceWhere"] --> SV["Silver<br/>dedup, DQ + quarentena,<br/>PII hash, SCD2"]
        SV --> GD["Gold<br/>star schema + marts"]
    end

    LAND --> BR
    GD --> DASH["Databricks SQL<br/>Dashboard"]
```

Detalhes completos de camadas, regras de qualidade, SCD2 e DAG: [SPEC.MD](SPEC.MD).

## 3. Stack

| Camada | Tecnologia |
|---|---|
| Linguagem | Python 3.11 |
| Processamento | PySpark 3.5.3 + Delta Lake 3.2.1 (**somente DataFrame API / Spark SQL**, compatível com Spark Connect/Serverless) |
| Orquestração | Apache Airflow 2.10.5 + `apache-airflow-providers-databricks` |
| Fonte transacional | PostgreSQL 16 (Docker) |
| Cloud | Databricks Free Edition (Serverless, Unity Catalog, Jobs, SQL Warehouse 2X-Small) |
| Qualidade/Testes | Motor DQ próprio (padrão quarentena), `pytest`, `chispa`, `ruff` |
| CI/CD | GitHub Actions |

## 4. Dados

Base: dataset sintético Kaggle [`umuttuygurr/supply-chain-v2`](https://www.kaggle.com/datasets/umuttuygurr/supply-chain-v2) (365 dias de 2025, 13 CSVs relacionais).

| Origem simulada | Tabelas | Como chega ao lakehouse |
|---|---|---|
| **ERP (Postgres `erp_db`, schema `erp`)** | `products`, `suppliers`, `product_suppliers`, `supply_routes`, `customers`, `sales_channels`, `purchasing`, `sales` | Extração incremental por watermark (`updated_at`) |
| **WMS / externos (arquivos)** | `daily_stock`, `weather_clean`, `special_events`, `calendar` | File drop particionado por `ref_date` |
| **Referência analítica** | `abc_segment` | Arquivo de referência, enriquece o Gold |

### Achados da inspeção (Phase 1)

Antes de escrever qualquer schema, os CSVs foram perfilados por [`inspect_kaggle_schema.py`](src/replay/inspect_kaggle_schema.py). Relatório completo: [docs/data_inspection/kaggle_schema_report.md](docs/data_inspection/kaggle_schema_report.md).

- 🐞 **`WEATHER_CLEAN.csv` corrompido**: o conteúdo inteiro de `ABC_SEGMENT` está colado a partir da linha 3287 → corrigido na carga.
- 💲 **Não existem colunas de sobretaxa** → calculada como `unit_cost − base_cost` (point-in-time SCD2).
- 📅 Há POs de backlog em 2024-12-17 e recebimentos até 2026-01-30 → janela de replay `2024-12-17..2026-01-30`.
- ✅ Zero órfãos em todas as FKs; 1 fornecedor primário por produto.

Todas as decisões estão registradas no [Decision Log do SPEC](SPEC.MD#8-decision-log-phase-1-data-inspection-findings).

## 5. Status do projeto

| Fase | Escopo | Status |
|---|---|---|
| 1 | Fundação (pyproject, Docker Compose, Makefile, `.env`) + inspeção dos CSVs + DDL do ERP | ✅ Concluída |
| 2 | Replay diário do ERP (com caos), extração para landing, upload para UC Volume | ✅ Concluída |
| 3 | Bronze/Silver/Gold em PySpark + motor de DQ + SCD2 (local) | ✅ Concluída |
| 4 | Testes (pytest/chispa), CI GitHub Actions, DAG Airflow completa | ✅ Concluída |
| 5 | Integração Databricks (Job Serverless, dashboard) + documentação final | ✅ Concluída |

## 6. Estrutura do repositório

```text
erp-supply-chain-lakehouse/
├── SPEC.MD                         # Especificação + decision log
├── README.md
├── pyproject.toml                  # Dependências + config ruff/pytest
├── .env.example                    # Template de variáveis (copiar para .env)
├── Makefile                        # Atalhos (opcional, ver seção 11)
├── docker/
│   ├── docker-compose.yml          # erp-postgres, airflow-postgres, airflow-*
│   └── Dockerfile.airflow          # Airflow + Java 17 + PySpark + Delta
├── airflow/dags/
│   └── erp_supply_chain_lakehouse_dag.py  # ✅ DAG com 5 TaskGroups (dual-mode)
├── tests/
│   ├── conftest.py                        # ✅ Fixture PySpark + Delta Lake local
│   ├── test_dq_rules.py                   # ✅ Testes do motor DQ, quarentena e D2
│   ├── test_silver_scd2.py                # ✅ Testes de dedup, PII hash e SCD2 Merge
│   └── test_gold_marts.py                 # ✅ Testes de fatos point-in-time e marts
├── data/
│   └── raw_kaggle/                 # CSVs do Kaggle (gitignored)
├── docs/
│   ├── data_inspection/            # Relatórios gerados pela inspeção
│   └── images/                     # Screenshots do projeto (Databricks, CLI, Airflow)
└── src/
    ├── config/
    │   └── settings.py               # ✅ Config centralizada (local | databricks)
    ├── replay/
    │   ├── inspect_kaggle_schema.py  # ✅ Profiling dos CSVs
    │   ├── init_erp_schema.sql       # ✅ DDL do ERP (roda no 1º start do Postgres)
    │   └── load_daily_erp.py         # ✅ Replay diário ERP + caos + export WMS
    ├── ingestion/
    │   ├── extract_to_landing.py     # ✅ Extração incremental por watermark -> Parquet
    │   └── upload_to_databricks.py   # ✅ Upload de Parquet para UC Volume
    ├── jobs/
    │   ├── common/
    │   │   ├── spark_session.py      # ✅ SparkSession dual-mode (Local Delta vs Databricks)
    │   │   ├── io_utils.py           # ✅ Read/Write/Merge Delta unificado (sem RDD)
    │   │   └── dq_rules.py           # ✅ Motor declarativo de DQ + Quarentena
    │   ├── bronze_ingestion.py       # ✅ Landing -> Bronze Delta (replaceWhere)
    │   ├── silver_transform.py       # ✅ Dedup, PII hash, DQ Quarentena, SCD2 Merge
    │   ├── gold_modeling.py          # ✅ Star Schema + 3 Business Marts
    │   └── dq_audit_summary.py       # ✅ Auditoria diária de DQ para o Airflow
    └── databricks/
        ├── setup_unity_catalog.sql   # ✅ Catalog, schemas e Volume
        ├── check_connection.py       # ✅ Smoke test da conta Databricks
        ├── run_medallion_task.py     # ✅ Entrypoint Serverless zero-deps (Git source)
        ├── job_definition.json       # ✅ Spec do Serverless Workflow (4 tasks)
        ├── deploy_job.py             # ✅ Deploy idempotente do Job via SDK
        └── dashboard_queries.sql     # ✅ 7 queries prontas para o AI/BI Dashboard
```

---

## 7. Como executar (modo local)

Os comandos abaixo são para **PowerShell no Windows**, a partir da raiz do projeto. O equivalente com `make` está na [seção 11](#11-sobre-o-makefile).

### 7.1 Pré-requisitos

- [Python 3.11](https://www.python.org/downloads/)
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) **em execução** (≈ 4 GB de RAM livres para os containers)
- Git
- Conta no Kaggle (para baixar o dataset)

### 7.2 Passo a passo

**1. Baixe o dataset** e extraia os 13 CSVs em `data/raw_kaggle/`:

```powershell
Expand-Archive -Path data\raw_kaggle\archive.zip -DestinationPath data\raw_kaggle -Force
Get-ChildItem data\raw_kaggle\*.csv | Measure-Object   # deve mostrar Count = 13
```

**2. Crie o ambiente virtual e instale as dependências:**

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -e ".[dev]"
```

> Se o PowerShell bloquear o `Activate.ps1`, rode uma vez: `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`.

**3. Rode a inspeção dos CSVs** (gera `docs/data_inspection/kaggle_schema_report.{md,json}`):

```powershell
python src/replay/inspect_kaggle_schema.py --quiet
```

Saída esperada: 13 arquivos perfilados e **1 aviso estrutural** (o `WEATHER_CLEAN.csv` corrompido, que já é tratado por design).

**4. Configure o `.env`:**

```powershell
Copy-Item .env.example .env
# Gere uma Fernet key para o Airflow e cole em AIRFLOW_FERNET_KEY no .env:
python -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
```

**5. Suba a stack Docker** (o primeiro build leva alguns minutos: baixa Airflow, Java e Spark):

```powershell
docker compose -f docker/docker-compose.yml --env-file .env up -d --build
docker compose -f docker/docker-compose.yml --env-file .env ps
```

Aguarde `airflow-init` terminar (`exited (0)`) e os demais ficarem `healthy`.

**6. Valide:**

| O quê | Como | Esperado |
|---|---|---|
| Airflow UI | http://localhost:8080 (usuário/senha `airflow` / `airflow`) | UI abre; ainda sem DAGs (Phase 4) |
| ERP Postgres | `docker compose -f docker/docker-compose.yml --env-file .env exec erp-postgres psql -U erp_user -d erp_db -c "\dt erp.*"` | 8 tabelas no schema `erp` (vazias até a Phase 2) |
| Spark no container | `docker compose -f docker/docker-compose.yml --env-file .env exec airflow-scheduler python -c "import pyspark, delta; print(pyspark.__version__)"` | `3.5.3` |

Ferramentas no host (DBeaver, pgAdmin) conectam no ERP em `localhost:5433`, banco `erp_db`, usuário `erp_user`.

**7. Parar / resetar:**

```powershell
docker compose -f docker/docker-compose.yml --env-file .env down      # para, mantém os dados
docker compose -f docker/docker-compose.yml --env-file .env down -v   # apaga volumes (re-executa o DDL no próximo up)
```

### 7.3 Executar o replay diário e a ingestão para Landing (Phase 2)

Com o Docker no ar e o `.venv` ativado, simule um ou mais dias operacionais:

```powershell
# Dia 1: popula mestres (idempotente) + transações de 2025-01-03 + drops WMS/referência
python -m src.replay.load_daily_erp --ref-date 2025-01-03
python -m src.ingestion.extract_to_landing --ref-date 2025-01-03

# Dia 2 com caos controlado (duplicatas de PO, defeitos de DQ e alterações SCD2)
python -m src.replay.load_daily_erp --ref-date 2025-01-04 --inject-anomalies
python -m src.ingestion.extract_to_landing --ref-date 2025-01-04

# Opcional: envia os 13 Parquets do dia para o Unity Catalog Volume no Databricks
python -m src.ingestion.upload_to_databricks --ref-date 2025-01-04
```

O que validar após rodar:
- **Watermarks salvos:** `data/lakehouse/landing/_watermarks.json` registra o último `updated_at` extraído por tabela ERP (nos dias seguintes, tabelas mestre sem alteração retornam `0` linhas; alterações de preço/custo ou status retornam apenas os registros modificados).
- **Parquets particionados localmente:** `data/lakehouse/landing/<source>/<entity>/ref_date=YYYY-MM-DD/data.parquet` (`erp`, `wms` e `reference`).
- **Correção do `WEATHER_CLEAN.csv`:** o log exibe o aviso da Decisão D2 confirmando o descarte dinâmico das 267 linhas corrompidas.
- **No Databricks:** os mesmos 13 Parquets aparecem em `/Volumes/<catalog>/landing/raw_files/<source>/<entity>/ref_date=YYYY-MM-DD/`.

### 7.4 Executar as camadas Medallion em PySpark + Delta Lake (Phase 3)

Os jobs PySpark rodam diretamente dentro do container `airflow-scheduler` (que já inclui Java 17, PySpark 3.5.3 e Delta Lake 3.2.1):

```powershell
# Bronze -> Silver (DQ + Quarentena + SCD2) -> Gold (Star Schema + Marts)
docker compose -f docker/docker-compose.yml --env-file .env exec -T airflow-scheduler python -m src.jobs.bronze_ingestion --ref-date 2025-01-03
docker compose -f docker/docker-compose.yml --env-file .env exec -T airflow-scheduler python -m src.jobs.silver_transform --ref-date 2025-01-03
docker compose -f docker/docker-compose.yml --env-file .env exec -T airflow-scheduler python -m src.jobs.gold_modeling --ref-date 2025-01-03
```

As tabelas Delta são gravadas em `data/lakehouse/bronze/`, `data/lakehouse/silver/` e `data/lakehouse/gold/`.

### 7.5 Executar testes automatizados e a DAG no Airflow (Phase 4)

**1. Rodar a suíte `pytest` + `chispa` (dentro do container Docker):**

```powershell
docker compose -f docker/docker-compose.yml --env-file .env exec -T airflow-scheduler pytest /opt/airflow/project/tests -v
```

*(Na raiz do monorepo, o GitHub Actions em `.github/workflows/ci.yml` executa automaticamente `ruff`, verificação de compatibilidade Serverless e `pytest -v` a cada push/PR.)*

**2. Disparar a DAG completa na UI do Airflow:**
1. Abra **http://localhost:8080** (`airflow` / `airflow`).
2. Localize a DAG **`erp_supply_chain_lakehouse`** e ative o botão de *Unpause* (à esquerda).
3. Clique no botão **▶ (Trigger DAG) → Trigger DAG w/ config** e preencha:
   - `ref_date_override`: `2025-01-06` *(qualquer dia de 2025; deixe vazio em backfills agendados para usar `{{ ds }}`)*
   - `inject_anomalies`: `true` *(opcional, para ver Quarentena + SCD2 atuando na própria execução da DAG)*
4. Abra a aba **Graph** para acompanhar os 5 TaskGroups (`tg_replay_and_extract` → `tg_bronze_layer` → `tg_silver_layer` → `tg_gold_layer` → `tg_dq_audit_summary`) ficando verdes.

---

## 8. Preparação do Databricks (fazer antes da Phase 2)

Nada aqui gera custo: o **Databricks Free Edition** é gratuito e 100% serverless. O objetivo agora é deixar conta, token, catálogo e Volume prontos. **Jobs e dashboard só serão criados na Phase 5.**

### Passo 1: Criar a conta Free Edition
1. Acesse https://www.databricks.com/learn/free-edition e clique em **Sign up**.
2. Entre com Google, Microsoft ou e-mail. Um workspace é criado automaticamente.
3. Copie a URL do workspace do navegador (ex.: `https://dbc-a1b2c3d4-e5f6.cloud.databricks.com`). Esse é o seu **`DATABRICKS_HOST`** (sem a barra final e sem nada depois do `.com`).

### Passo 2: Gerar um Personal Access Token (PAT)
1. No workspace, clique no seu avatar (canto superior direito) → **Settings**.
2. **User → Developer → Access tokens → Manage → Generate new token**.
3. Comentário: `airflow-local`; validade: 90 dias.
4. Copie o token (começa com `dapi...`). **Ele só aparece uma vez.** Esse é o **`DATABRICKS_TOKEN`**.

> [!CAUTION]
> O token dá acesso total ao seu workspace. Ele vai **somente** no `.env` (que está no `.gitignore`). Nunca faça commit dele nem cole em notebooks.

### Passo 3: Criar catálogo, schemas e Volume
1. No menu lateral, abra **SQL Editor**.
2. No seletor de compute, escolha o **Serverless Starter Warehouse** (já vem criado na Free Edition).
3. Cole e execute o conteúdo de [`src/databricks/setup_unity_catalog.sql`](src/databricks/setup_unity_catalog.sql) (botão **Run all**).
4. Resultado esperado: o catálogo `erp_lakehouse` com os schemas `landing`, `bronze`, `silver`, `gold` e o Volume `landing.raw_files`.

> [!IMPORTANT]
> Se `CREATE CATALOG` falhar por permissão, use o catálogo padrão `workspace`: troque `erp_lakehouse` por `workspace` no script, rode de novo sem o passo 1 do script e defina `DATABRICKS_CATALOG=workspace` no `.env`. O restante do projeto se adapta por variável de ambiente.

### Passo 4: Conferir no Catalog Explorer
Menu **Catalog** → `erp_lakehouse` → `landing` → **Volumes** → `raw_files`. O caminho do Volume é:

```text
/Volumes/erp_lakehouse/landing/raw_files/
```

É para lá que o Airflow vai enviar os Parquet diários (`<source>/<entity>/ref_date=YYYY-MM-DD/`) a partir da Phase 2.

### Passo 5: Preencher o `.env` e testar a conexão

```dotenv
DATABRICKS_HOST=https://dbc-xxxxxxxx-xxxx.cloud.databricks.com
DATABRICKS_TOKEN=dapi...
DATABRICKS_CATALOG=erp_lakehouse
DATABRICKS_LANDING_SCHEMA=landing
DATABRICKS_VOLUME=raw_files
```

```powershell
python src/databricks/check_connection.py
```

O script valida a autenticação, o catálogo, os 4 schemas e o Volume, faz um **upload e delete de teste** no Volume e lista os SQL Warehouses. O esperado é `All checks passed.`

### Passo 6 (recomendado): Publicar o repositório no GitHub
O Job Serverless da Phase 5 vai ler o código direto do GitHub (Git folder / `git_source`). Já vale criar o repositório:

```powershell
git init
git add .
git commit -m "Phase 1: foundation, data inspection and ERP schema"
git branch -M main
git remote add origin https://github.com/<seu-usuario>/erp-supply-chain-lakehouse.git
git push -u origin main
```

Confira antes do push que `git status` **não** lista `.env` nem `data/raw_kaggle/*.csv`.

### Limites da Free Edition que moldam o projeto

| Limite | Impacto no design |
|---|---|
| Somente compute serverless (Spark Connect) | Proibido RDD/`sparkContext`; somente DataFrame API e Spark SQL |
| Cota diária de uso justo | Backfills grandes devem rodar no modo `local`; no Databricks, poucos dias por vez |
| Máx. 5 tasks de job simultâneas | Job com Bronze → Silver → Gold → DQ Audit sequenciais |
| 1 SQL Warehouse 2X-Small | Marts Gold pré-agregados para o dashboard ser leve |
| Internet de saída restrita | Entrypoint `run_medallion_task.py` com zero dependências externas (apenas stdlib + PySpark/Delta nativos) |

### Passo 7: Implantar e executar o Job Serverless + Dashboard SQL (Phase 5)

1. **Garanta que o código mais recente está no GitHub (`main`)**, pois o Job Serverless lê `run_medallion_task.py` direto do repositório via `git_source`.
2. **Implante (crie ou atualize) o Job Serverless via SDK** e salve o `DATABRICKS_JOB_ID` impresso no seu `.env`:
   ```powershell
   python -m src.databricks.deploy_job
   ```
3. **Dispare o pipeline no Databricks Serverless** (em ordem cronológica para popular `bronze`, `silver` e `gold`, incluindo histórico SCD2 e quarentena):
   ```powershell
   python -m src.databricks.deploy_job --run-ref-date 2025-01-03
   python -m src.databricks.deploy_job --run-ref-date 2025-01-04
   python -m src.databricks.deploy_job --run-ref-date 2025-01-05
   ```
   *(Para orquestrar tudo automaticamente pelo Airflow em nuvem, altere `EXECUTION_MODE=databricks` e `DATABRICKS_JOB_ID=<id>` no `.env`, reinicie os containers com `docker compose ... up -d` e dispare a DAG `erp_supply_chain_lakehouse`.)*
4. **Crie o Databricks AI/BI Dashboard:**
   - No Databricks, abra **Dashboards → Create dashboard** (conectado ao **Serverless Starter Warehouse**).
   - Adicione os 7 datasets/widgets usando as queries prontas de [`src/databricks/dashboard_queries.sql`](src/databricks/dashboard_queries.sql) (KPIs executivos, OTIF/Lead Time P95 por fornecedor, impacto de sobretaxas por clima/eventos, risco de estoque por classe ABC, tendência de margem, observabilidade de DQ e histórico SCD2).

---

## 9. Decisões de Arquitetura & Trade-offs

| Decisão | Alternativa descartada | Por que escolhemos assim |
|---|---|---|
| **Dual-Mode (`local` \| `databricks`) no mesmo código** | Notebooks separados para Databricks | Elimina código duplicado; a mesma transformação validada por `pytest` + `chispa` no CI roda em produção no Databricks Serverless. |
| **100% DataFrame API / Spark SQL (guardrail AST no CI)** | UDFs Python / `.rdd` / `sparkContext` | Garante compatibilidade nativa com Spark Connect / Databricks Serverless e execução vetorizada no Catalyst/Photon. |
| **Padrão Quarentena + Circuit Breaker (`10%`)** | Descartar silenciosamente ou quebrar no 1º registro inválido | Falhas pontuais (~2%) vão para `silver_quarantine` com `failed_rules` + `raw_payload_json` sem parar o negócio; falhas sistêmicas (`>10%`) disparam `DataQualityThresholdExceeded` após gravar a auditoria. |
| **SCD Type 2 via `MERGE INTO` atômico + SK SHA-256** | `monotonically_increasing_id()` + overwrite | Chave substituta determinística (`sha2(natural_key \| effective_from)`) garante idempotência total em re-execuções e backfills sem gerar versões duplicadas. |
| **Inspeção prévia dos CSVs (Decisões D1–D6)** | Assumir o schema da documentação do Kaggle | Detectou `WEATHER_CLEAN.csv` corrompido (linha 3287), ausência de coluna de sobretaxa (derivada como `unit_cost - base_cost`) e backlog em 2024-12-17 antes de escrever qualquer DDL. |

---

## 10. Evidências de execução (Screenshots)

### Phase 2 — Ingestão incremental por watermark e upload para o Unity Catalog Volume

**1. Pipeline CLI (Replay ERP + Extração incremental + Upload via Databricks SDK):**  
Execução de um dia operacional (`2025-01-05`) mostrando a detecção dinâmica do trecho corrompido em `WEATHER_CLEAN.csv` (Decisão D2), extração incremental via watermark `updated_at` (`0` linhas em mestres inalterados, apenas deltas em `purchasing`/`sales`), conversão para Parquet particionado e envio direto para o Volume no Databricks.

![Execução do replay diário, extração incremental e upload para Databricks](docs/images/phase2_incremental_ingestion_cli.png)

**2. Databricks Unity Catalog — Estrutura Medallion e Landing Volume:**  
Catálogo `erp_lakehouse` com os schemas `landing`, `bronze`, `silver` e `gold`, e o Volume gerenciado `landing.raw_files` recebendo os arquivos Parquet particionados por fonte, entidade e `ref_date=YYYY-MM-DD`.

![Databricks Unity Catalog Volume com arquivos Parquet particionados](docs/images/phase2_databricks_uc_volume.png)

### Phase 4 — Orquestração no Apache Airflow e CI/CD no GitHub Actions

**3. Apache Airflow — Graph View com os 5 TaskGroups em execução:**  
DAG `erp_supply_chain_lakehouse` executada com sucesso de ponta a ponta (`tg_replay_and_extract` → `tg_bronze_layer` → `tg_silver_layer` → `tg_gold_layer` → `tg_dq_audit_summary`).

![Apache Airflow Graph View com 5 TaskGroups](docs/images/phase4_airflow_dag_graph.png)

**4. GitHub Actions CI — Lint, Serverless Guardrail e Testes PySpark/Delta:**  
Execução automatizada em nuvem validando `ruff`, compatibilidade Spark Connect/Serverless (zero RDDs), sintaxe da DAG e toda a suíte `pytest` + `chispa`.

![GitHub Actions CI passando todos os steps](docs/images/phase4_github_actions_ci.png)

### Phase 5 — Databricks Serverless Workflow, Unity Catalog Lineage & AI/BI Dashboard

**5. Databricks Serverless Job — Execuções encadeadas (`bronze` → `silver` → `gold` → `dq_audit`):**  
Workflow Serverless `erp-supply-chain-lakehouse-medallion` lendo direto do GitHub, com 4 execuções consecutivas verdes processando múltiplos dias (29 tabelas upstream → 40 tabelas downstream).

![Databricks Serverless Job com 4 tasks verdes](docs/images/phase5_databricks_serverless_job.png)

**6. Unity Catalog — Tabelas Delta Medallion e Linhagem automática (Lineage):**  
Schemas `bronze` (13 tabelas), `silver` (15 tabelas, incluindo SCD2 e `silver_quarantine`) e `gold` (12 tabelas) populados no catálogo `erp_lakehouse`, com linhagem fim a fim rastreada automaticamente pelo Unity Catalog.

![Unity Catalog Explorer e Lineage da camada Gold](docs/images/phase5_unity_catalog_lineage.png)

**7. Databricks AI/BI Dashboard — Visão Executiva de Supply Chain & Data Quality:**  
Dashboard alimentado diretamente pela camada Gold (`mart_supplier_otif_performance`, `mart_inventory_risk_health`, `mart_data_quality_observability`, `fct_sales` e `fct_purchasing`), exibindo OTIF %, receita líquida, custo de sobretaxas por fornecedor/modal, distribuição Pareto por classe ABC e taxa de aprovação de Data Quality.

![Databricks AI/BI SQL Dashboard](docs/images/phase5_databricks_sql_dashboard.png)

---

## 11. Sobre o Makefile

O `make` é só um **atalho de comandos**: `make up` executa o longo `docker compose -f docker/docker-compose.yml --env-file .env up -d`, `make inspect` roda a inspeção etc. **Ele não é obrigatório.** Todo alvo tem um comando equivalente, mostrado neste README. No CI (GitHub Actions, Linux) ele já vem instalado.

| `make` | PowerShell equivalente |
|---|---|
| `make install` | `pip install -e ".[dev]"` |
| `make inspect` | `python src/replay/inspect_kaggle_schema.py --quiet` |
| `make replay REF_DATE=2025-01-03` | `python -m src.replay.load_daily_erp --ref-date 2025-01-03` |
| `make replay-chaos REF_DATE=2025-01-04` | `python -m src.replay.load_daily_erp --ref-date 2025-01-04 --inject-anomalies` |
| `make extract REF_DATE=2025-01-03` | `python -m src.ingestion.extract_to_landing --ref-date 2025-01-03` |
| `make upload REF_DATE=2025-01-03` | `python -m src.ingestion.upload_to_databricks --ref-date 2025-01-03` |
| `make bronze REF_DATE=2025-01-03` | `docker compose -f docker/docker-compose.yml --env-file .env exec -T airflow-scheduler python -m src.jobs.bronze_ingestion --ref-date 2025-01-03` |
| `make silver REF_DATE=2025-01-03` | `docker compose -f docker/docker-compose.yml --env-file .env exec -T airflow-scheduler python -m src.jobs.silver_transform --ref-date 2025-01-03` |
| `make gold REF_DATE=2025-01-03` | `docker compose -f docker/docker-compose.yml --env-file .env exec -T airflow-scheduler python -m src.jobs.gold_modeling --ref-date 2025-01-03` |
| `make deploy-job` | `python -m src.databricks.deploy_job` |
| `make lint` | `ruff check src tests airflow; ruff format --check src tests airflow` |
| `make test` | `python -m pytest` |
| `make up` | `docker compose -f docker/docker-compose.yml --env-file .env up -d` |
| `make down` / `make reset` | `... down` / `... down -v` |
| `make psql` | `docker compose -f docker/docker-compose.yml --env-file .env exec erp-postgres psql -U erp_user -d erp_db` |

Se quiser usá-lo no Windows: abra o **Git Bash** (vem com o Git) ou o WSL e instale o GNU Make (`winget install ezwinports.make`). Os alvos usam sintaxe de shell POSIX, por isso não funcionam no PowerShell puro.

## 12. Solução de problemas

| Sintoma | Causa / solução |
|---|---|
| `docker: unknown command: docker compose` | Use `docker-compose` (binário standalone do Docker Desktop) com os mesmos argumentos |
| Porta 5433 ou 8080 ocupada | Altere `ERP_DB_PORT` / `AIRFLOW_WEB_PORT` no `.env` |
| Tabelas `erp.*` não aparecem | O DDL só roda com o volume vazio: `docker compose ... down -v` e suba de novo |
| `airflow-init` falha | `docker compose ... logs airflow-init`; normalmente o Postgres de metadados ainda não estava pronto (rode `up -d` novamente) |
| `check_connection.py` → 401/403 | Token expirado/incorreto ou `DATABRICKS_HOST` com caminho extra após `.com` |
