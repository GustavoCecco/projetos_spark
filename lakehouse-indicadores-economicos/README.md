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
- [ ] **Fase 3 — Ingestão Resiliente e Upload para o Databricks Volume**
- [ ] **Fase 4 — Transformações PySpark (Bronze → Silver → Gold) + Jobs no Terraform**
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
│   ├── ingestion/              # Clientes BCB, AwesomeAPI e Uploader (Fase 3)
│   ├── transformations/        # Lógica PySpark pura Bronze/Silver/Gold/Quality (Fase 4)
│   └── jobs/                   # Entrypoints Databricks Jobs Serverless (Fase 4)
├── terraform/
│   ├── main.tf                 # Provider databricks/databricks
│   ├── variables.tf            # Parametrização (catalog_name, project_prefix, environment)
│   ├── unity_catalog.tf        # Schemas Medalhão e Volume raw_files
│   └── outputs.tf              # Outputs do catálogo, schemas e caminho do Volume
├── tests/
│   ├── conftest.py             # Fixture SparkSession local (UTC, Windows/Linux)
│   └── test_spark_smoke.py     # Teste smoke PySpark + DecimalType(18, 6)
├── .env.example
├── .gitignore
├── Makefile
├── pyproject.toml
├── SPEC.md
└── README.md
```

---

## Como Executar Localmente (Fases 1 e 2)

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

---

## Evidências de Execução

### Fase 2 — Provisionamento do Unity Catalog via Terraform

Aplicação declarativa dos 4 schemas da arquitetura Medalhão (`landing`, `bronze`, `silver`, `gold`) e do Volume gerenciado `raw_files` no catálogo `economic_lakehouse`:

![Terraform Apply — Provisionamento Unity Catalog](docs/images/fase2_terraform_apply.png)

Estrutura provisionada e verificada no **Databricks Catalog Explorer** (`economic_lakehouse`):

![Databricks Unity Catalog — Schemas Medalhão](docs/images/fase2_unity_catalog_schemas.png)

> *Evidências das Fases 3 a 6 (ingestão no Volume, jobs Serverless, DAG do Airflow, tabelas Gold e CI verde) serão adicionadas conforme cada fase for concluída.*
