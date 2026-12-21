# SPEC.md — Lakehouse de Indicadores Econômicos e Câmbio

## 1. Visão Geral e Objetivo

Construir um pipeline de Engenharia de Dados ponta a ponta (*end-to-end*) em arquitetura **Medalhão (Bronze, Silver, Gold)** para ingestão, tratamento, modelagem analítica e disponibilização de indicadores econômicos brasileiros e cotações de câmbio/cripto.

O projeto foi desenhado para demonstrar práticas de nível **Pleno** em ambiente próximo ao de produção:
- **Processamento distribuído:** PySpark + Delta Lake no Databricks (compute Serverless / Free Edition).
- **Orquestração:** Apache Airflow executando em contêineres Docker locais.
- **Infraestrutura como Código (IaC):** Terraform provisionando schemas, volumes, scripts e jobs no Databricks.
- **Qualidade e Confiabilidade:** Idempotência, tipagem financeira segura (`DecimalType`), quarentena de dados inválidos (*Dead Letter Table*), testes unitários com `pytest` e pipeline de CI no GitHub Actions.

---

## 2. Arquitetura e Fluxo de Dados

O pipeline adota uma arquitetura desacoplada para contornar restrições comuns de saída de rede (*egress*) em ambientes Databricks Serverless gratuitos e espelhar o padrão corporativo de separação entre ingestão e processamento:

1. **Provisionamento (Terraform):** Cria no Unity Catalog do Databricks os schemas (`landing`, `bronze`, `silver`, `gold`), o Volume de arquivos brutos (`raw_files`), realiza o upload dos scripts PySpark e registra os Databricks Jobs (Serverless).
2. **Orquestração e Extração (Airflow no Docker):** A DAG diária consome as APIs públicas (Banco Central e AwesomeAPI) parametrizadas pela data de execução (`ds`), valida o payload básico e grava os arquivos JSON brutos no Volume do Unity Catalog via `databricks-sdk`.
3. **Camada Bronze (PySpark no Databricks):** Lê os JSONs do Volume de landing e persiste em tabelas Delta brutas (*append-only* ou particionadas por data de carga) adicionando colunas técnicas de rastreabilidade.
4. **Camada Silver (PySpark no Databricks):** Aplica tipagem forte (`DecimalType`), padronização de datas e chaves, deduplicação idempotente via Delta `MERGE INTO` e direciona registros corrompidos ou fora de faixa para uma tabela de quarentena.
5. **Camada Gold (PySpark no Databricks):** Constrói o modelo dimensional (*Star Schema*) com calendário contínuo, preenchimento de fins de semana/feriados (*forward fill*), médias móveis, variação percentual D-1 e spread entre Dólar PTAX e Dólar Comercial.

---

## 3. Fontes de Dados

### Fonte A: Banco Central do Brasil — API SGS (Séries Temporais)
- **Endpoint base:** `https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados?formato=json&dataInicial={dd/MM/yyyy}&dataFinal={dd/MM/yyyy}`
- **Autenticação:** Não requer API key.
- **Séries selecionadas:**
  - `1`: Dólar Americano — Taxa PTAX (Venda, diária)
  - `11`: Taxa Selic (diária)
  - `433`: IPCA (variação percentual mensal)
- **Particularidades técnicas:** Datas vêm no formato `dd/MM/yyyy`, valores chegam como string decimal e séries diárias possuem limite de janela temporal por requisição (dividir requisições de backfill em blocos de no máximo 5 anos por segurança).

### Fonte B: AwesomeAPI — Cotações de Moedas e Cripto
- **Endpoint histórico/diário:** `https://economia.awesomeapi.com.br/json/daily/{par}/{dias}`
- **Autenticação:** Não requer API key para uso básico (respeitar *rate limit* com backoff exponencial).
- **Pares selecionados:** `USD-BRL` (Dólar Comercial), `EUR-BRL` (Euro) e `BTC-BRL` (Bitcoin).
- **Particularidades técnicas:** Retorna timestamps em Unix epoch (`timestamp`), valores de compra/venda (`bid`, `ask`, `high`, `low`) como string e pode operar em dias em que o BCB não publica cotação (ex.: Bitcoin nos finais de semana).

---

## 4. Modelagem de Dados (Arquitetura Medalhão)

O catálogo raiz no Unity Catalog deve ser parametrizável (padrão sugerido: `workspace`, compatível com Databricks Free Edition).

### 4.1 Landing (Unity Catalog Volume)
- **Caminho:** `/Volumes/{catalog}/landing/raw_files/{fonte}/{entidade}/dt={YYYY-MM-DD}/payload.json`
- **Formato:** JSON bruto exatamente como retornado pelas APIs.

### 4.2 Bronze (`{catalog}.bronze`)
Tabelas Delta mantendo o conteúdo fiel à origem + metadados de auditoria:
- `bronze.bcb_sgs_raw`
- `bronze.awesomeapi_cotacoes_raw`
- **Colunas técnicas obrigatórias:**
  - `_ingested_at` (`TimestampType`)
  - `_execution_date` (`DateType` — data lógica do Airflow)
  - `_source_system` (`StringType`)
  - `_source_file` (`StringType` — caminho do arquivo no Volume)

### 4.3 Silver (`{catalog}.silver`)
Dados limpos, tipados, deduplicados via `MERGE INTO` e validados:
- **`silver.indicadores_bcb`**
  - Chave natural: `(codigo_serie, data_referencia)`
  - Colunas: `codigo_serie` (`IntegerType`), `nome_indicador` (`StringType`), `data_referencia` (`DateType`), `valor` (`DecimalType(18, 6)`), `updated_at` (`TimestampType`)
- **`silver.cotacoes_mercado`**
  - Chave natural: `(par_moeda, data_referencia)`
  - Colunas: `par_moeda` (`StringType`), `data_referencia` (`DateType`), `bid` (`DecimalType(18, 6)`), `ask` (`DecimalType(18, 6)`), `high` (`DecimalType(18, 6)`), `low` (`DecimalType(18, 6)`), `timestamp_cotacao` (`TimestampType`), `updated_at` (`TimestampType`)
- **`silver.quarantine_registros`** *(Data Quality / Dead Letter)*
  - Armazena registros rejeitados (nulos em chaves, valores negativos ou zerados em cotações, datas inválidas ou parse quebrado) com colunas: `tabela_origem`, `payload_bruto`, `motivo_rejeicao`, `_execution_date`, `_quarantined_at`.

### 4.4 Gold (`{catalog}.gold`)
Modelo analítico pronto para BI e consumo de negócio:
- **`gold.dim_calendario`**: Calendário contínuo (`data_referencia`, `ano`, `mes`, `dia`, `dia_semana`, `is_fim_de_semana`, `ano_mes`).
- **`gold.dim_indicadores`**: Catálogo de métricas (`id_indicador`, `codigo_origem`, `nome`, `categoria`, `frequencia`, `unidade_medida`, `fonte`).
- **`gold.fato_indicadores_diarios`**:
  - Grão: `(data_referencia, id_indicador)` sobre o calendário contínuo.
  - Regras de negócio:
    - **Forward Fill:** Para fins de semana e feriados sem publicação do BCB, propagar o último valor válido conhecido via `Window` (`last(..., ignorenulls=True)`), marcando uma flag booleana `is_valor_propagado`.
    - **Variação D-1 (%):** Comparação com o dia anterior via `lag()`.
    - **Médias Móveis:** Média móvel de 7 dias e 30 dias (`Window.rowsBetween`).
    - **Volatilidade 30d:** Desvio padrão móvel de 30 dias.
- **`gold.fato_spread_dolar_diario`**:
  - Compara diariamente o **Dólar PTAX (BCB)** contra o **Dólar Comercial (AwesomeAPI)**, calculando `spread_absoluto` e `spread_percentual`.

---

## 5. Estrutura do Repositório

```text
lakehouse-indicadores-economicos/
├── .github/
│   └── workflows/
│       └── ci.yml                  # Lint (ruff), testes unitários (pytest) e terraform validate
├── airflow/
│   ├── dags/
│   │   └── dag_indicadores_economicos.py
│   ├── plugins/
│   └── Dockerfile                  # Imagem Airflow com databricks-sdk e providers necessários
├── src/
│   ├── ingestion/
│   │   ├── bcb_client.py           # Cliente resiliente para API SGS
│   │   ├── awesomeapi_client.py    # Cliente resiliente para AwesomeAPI
│   │   └── uploader.py             # Upload para Databricks Unity Catalog Volume
│   ├── transformations/            # Lógica PySpark pura (desacoplada do Databricks p/ pytest)
│   │   ├── bronze.py
│   │   ├── silver.py
│   │   ├── gold.py
│   │   └── quality.py              # Regras de validação e roteamento para quarentena
│   └── jobs/                       # Entrypoints executados pelos Databricks Jobs
│       ├── run_bronze.py
│       ├── run_silver.py
│       └── run_gold.py
├── terraform/
│   ├── main.tf
│   ├── variables.tf
│   ├── outputs.tf
│   ├── unity_catalog.tf            # Schemas e Volumes
│   └── jobs.tf                     # Upload de scripts e definição dos Databricks Jobs Serverless
├── tests/
│   ├── conftest.py                 # Fixture SparkSession local
│   ├── test_ingestion.py
│   ├── test_silver_transformations.py
│   └── test_gold_transformations.py
├── docker-compose.yml
├── pyproject.toml
├── Makefile
├── .env.example
├── .gitignore
├── SPEC.md
└── README.md
```

---

## 6. Padrões Técnicos e Guardrails

1. **Precisão financeira:** Nunca usar `FloatType` ou `DoubleType` para valores monetários ou taxas; utilizar `DecimalType(18, 6)` na Silver e na Gold.
2. **Idempotência obrigatória:** Reexecutar o pipeline para qualquer data `YYYY-MM-DD` não pode gerar duplicidade. Usar Delta `MERGE INTO` na Silver/Gold e sobrescrita determinística do arquivo por data na Landing.
3. **Separação entre I/O e Transformação:** Toda lógica de transformação em `src/transformations/` deve receber e retornar `DataFrame`s PySpark puros, sem dependência direta de `dbutils`, garantindo execução rápida de testes unitários localmente.
4. **Segurança de credenciais:** Proibido hardcode de tokens, URLs de workspace ou senhas. Toda configuração sensível deve vir via variáveis de ambiente (`.env` ignorado no `.gitignore` e `TF_VAR_*` no Terraform).
5. **Databricks Serverless:** Os jobs provisionados pelo Terraform devem usar compute **Serverless** (compatível com Databricks Free Edition), sem provisionar clusters clássicos pagos.
6. **Qualidade de código:** Type hints em todo código Python, logging estruturado (`logging`, nunca `print` em código de produção), formatação/lint com `ruff` e testes automatizados com `pytest`.

---

## 7. Plano de Implementação em Fases

O projeto deve ser implementado estritamente na ordem abaixo. Cada fase só é considerada concluída após atender a todos os seus **Critérios de Aceite (Definition of Done)**.

### Fase 1 — Fundação do Projeto e Ambiente de Desenvolvimento
- **Objetivo:** Criar a base padronizada do repositório e garantir ambiente reproduzível para desenvolvimento e testes locais.
- **Entregáveis:**
  - Estrutura completa de diretórios conforme Seção 5.
  - `pyproject.toml` configurado com dependências (`pyspark`, `delta-spark`, `requests`, `tenacity`, `databricks-sdk`, `pytest`, `ruff`) e regras de lint.
  - `.env.example`, `.gitignore` (incluindo `.terraform/`, `*.tfstate`, `.env`, `__pycache__/`, `spark-warehouse/`).
  - `Makefile` com comandos úteis (`make lint`, `make test`, `make tf-plan`, `make up`, `make down`).
  - `tests/conftest.py` com fixture funcional de `SparkSession` local.
- **Critérios de Aceite:**
  - `ruff check .` passa sem erros.
  - Um teste smoke no `pytest` inicializa o Spark local e passa com sucesso.

### Fase 2 — Infraestrutura como Código no Databricks (Terraform)
- **Objetivo:** Provisionar de forma declarativa toda a estrutura de dados no Unity Catalog do Databricks.
- **Entregáveis:**
  - `terraform/main.tf` configurado com o provider `databricks/databricks`.
  - `terraform/variables.tf` com `catalog_name` (default `"workspace"`), `project_prefix` e `environment` (default `"dev"`).
  - `terraform/unity_catalog.tf` criando os schemas `landing`, `bronze`, `silver`, `gold` e o Volume `raw_files` dentro de `landing`.
  - `terraform/outputs.tf` expondo o caminho completo do Volume e os nomes dos schemas criados.
- **Critérios de Aceite:**
  - `terraform fmt -check` e `terraform validate` passam sem erros.
  - `terraform plan` (com credenciais via `DATABRICKS_HOST` e `DATABRICKS_TOKEN`) gera plano válido sem exigir criação de clusters clássicos.

### Fase 3 — Ingestão Resiliente e Upload para o Databricks Volume
- **Objetivo:** Extrair dados das APIs externas com resiliência, suporte a backfill histórico e envio automático ao Volume do Unity Catalog.
- **Entregáveis:**
  - `src/ingestion/bcb_client.py`: consulta séries `1`, `11` e `433` por intervalo de datas, com retry/backoff (`tenacity`), timeout explícito e fatiamento automático de janelas longas.
  - `src/ingestion/awesomeapi_client.py`: consulta `USD-BRL`, `EUR-BRL` e `BTC-BRL` com tratamento de erro HTTP e parsing seguro.
  - `src/ingestion/uploader.py`: gravação local opcional (modo dry-run) e upload idempotente para `/Volumes/{catalog}/landing/raw_files/...` via `WorkspaceClient().files.upload`.
  - `tests/test_ingestion.py`: testes unitários usando mocks HTTP (sem depender da internet no CI).
- **Critérios de Aceite:**
  - Todos os testes de ingestão passam com mocks cobrindo sucesso, timeout/retry e resposta vazia.
  - Execução manual via CLI local consegue baixar dados dos últimos 30 dias e subir os JSONs no Volume do Databricks.

### Fase 4 — Transformações PySpark (Bronze → Silver → Gold) + Jobs no Terraform
- **Objetivo:** Implementar todas as regras de negócio da Arquitetura Medalhão em PySpark testável e registrá-las como Databricks Jobs via Terraform.
- **Entregáveis:**
  - `src/transformations/bronze.py`: leitura de JSON com adição de metadados técnicos.
  - `src/transformations/quality.py`: função de validação que separa registros válidos de inválidos com justificativa (`motivo_rejeicao`).
  - `src/transformations/silver.py`: cast para `DecimalType(18, 6)`, parsing de datas, deduplicação por chave natural (mantendo registro mais recente) e lógica de `MERGE INTO`.
  - `src/transformations/gold.py`: geração de `dim_calendario`, `dim_indicadores`, `fato_indicadores_diarios` (com *forward fill*, variação D-1, média móvel 7d/30d e volatilidade 30d) e `fato_spread_dolar_diario`.
  - `src/jobs/run_bronze.py`, `run_silver.py`, `run_gold.py`: entrypoints parametrizáveis via argumentos CLI (`--catalog`, `--execution_date`).
  - `terraform/jobs.tf`: upload dos arquivos Python para o Workspace do Databricks e criação dos Jobs Serverless (ou um Job multi-task com dependências Bronze → Silver → Gold).
  - `tests/test_silver_transformations.py` e `tests/test_gold_transformations.py` cobrindo casos de borda (finais de semana sem cotação, valores nulos/negativos indo para quarentena, registros duplicados e precisão decimal).
- **Critérios de Aceite:**
  - 100% dos testes unitários PySpark passam localmente via `pytest`.
  - `terraform apply` sobe os scripts e cria o Job Serverless no Databricks; execução manual do Job popula as tabelas `bronze`, `silver` e `gold` no Unity Catalog sem erros.

### Fase 5 — Orquestração com Apache Airflow em Docker
- **Objetivo:** Orquestrar a extração e o disparo dos processamentos no Databricks com agendamento diário, controle de dependências e suporte a backfill.
- **Entregáveis:**
  - `airflow/Dockerfile` e `docker-compose.yml` subindo Airflow + Postgres de metadados de forma enxuta para ambiente local.
  - `airflow/dags/dag_indicadores_economicos.py` utilizando TaskFlow API:
    - `extract_and_upload_bcb` (paralela)
    - `extract_and_upload_awesomeapi` (paralela)
    - `trigger_databricks_medallion_job` (dispara o Job no Databricks passando `execution_date = {{ ds }}` e aguarda conclusão)
    - `validate_gold_freshness` (verificação final de sucesso/contagem de registros ou logging estruturado do resultado)
  - Configuração de `retries`, `retry_delay`, `catchup=False` (com suporte a disparo manual parametrizado para backfill) e callback de log em caso de falha.
- **Critérios de Aceite:**
  - `docker compose up -d` sobe o Airflow localmente e a DAG aparece sem erros de importação.
  - Execução ponta a ponta da DAG na UI do Airflow conclui todas as tasks com status `success`.
  - Reexecutar a DAG para a mesma data (`ds`) conclui com sucesso e mantém a mesma contagem de linhas na Silver e Gold (prova de idempotência).

### Fase 6 — CI/CD, Observabilidade e Documentação de Portfólio
- **Objetivo:** Finalizar o repositório com padrão profissional pronto para avaliação técnica em processos seletivos de nível Pleno.
- **Entregáveis:**
  - `.github/workflows/ci.yml` executando automaticamente em push/PR:
    1. `ruff check` e `ruff format --check`
    2. `pytest` (ingestão + transformações PySpark)
    3. `terraform fmt -check` e `terraform validate`
  - Resumo estruturado nos logs dos jobs (linhas lidas, inseridas/atualizadas e enviadas para quarentena).
  - `README.md` completo contendo: contexto de negócio, explicação da arquitetura, decisões técnicas (por que Delta Lake, por que `DecimalType`, por que extração no Airflow + processamento Serverless, separação Terraform vs. código de aplicação), passo a passo de execução local e seção preparada para capturas de tela (DAG no Airflow, Unity Catalog e resultados da Gold).
- **Critérios de Aceite:**
  - Workflow do GitHub Actions passa verde em todos os jobs.
  - Qualquer desenvolvedor consegue entender a arquitetura e reproduzir o projeto seguindo apenas o `README.md`.

---

## 8. Instruções de Operação para o Assistente de Código

Ao atuar neste repositório, siga rigorosamente estas regras:
1. **Trabalhe uma fase por vez.** Nunca avance para a próxima fase antes de concluir e validar os Critérios de Aceite da fase atual.
2. **Antes de codificar cada fase**, apresente um resumo curto dos arquivos que serão criados ou alterados.
3. **Ao concluir cada fase**, execute e indique os comandos exatos para validação manual para que eu possa aprender e entender os testes, o linter e o Terraform validate correspondentes, relatando o status de cada critério de aceite.
4. **Respeite o desacoplamento:** Nunca misture chamadas de rede ou `dbutils` dentro das funções puras em `src/transformations/`.
5. **Mantenha simplicidade intencional:** Evite adicionar ferramentas fora do escopo (ex.: Kafka, Spark Streaming, dbt) a menos que explicitamente solicitado. O foco é profundidade e excelência na stack definida.
