# Projetos de Engenharia de Dados com Apache Spark (PySpark)

Repositório central reunindo **projetos de portfólio *end-to-end*** em Arquitetura Medalhão (Data Lakehouse) e **trilhas práticas de estudo** focadas em **Apache Spark / PySpark**, **Delta Lake**, **Databricks**, **Apache Airflow** e **Infraestrutura como Código (Terraform)**.

---

## 🧭 Navegação Rápida e Resumo dos Projetos

| Projeto / Pasta | Tipo | Resumo | Principais Tecnologias | Status | Documentação |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **[erp-supply-chain-lakehouse](./erp-supply-chain-lakehouse/)** | Portfólio | Lakehouse Medalhão (Bronze → Silver → Gold) simulando 365 dias de um ERP/WMS de supply chain, com replay diário, motor de Data Quality com quarentena, SCD Type 2, Star Schema (OTIF, estoque, classe ABC) e execução dual-mode (local e Databricks Serverless). | PySpark, Delta Lake, Airflow, PostgreSQL, Docker, Databricks, CI/CD | ✅ Concluído | [README](./erp-supply-chain-lakehouse/README.md) · [SPEC](./erp-supply-chain-lakehouse/SPEC.MD) |
| **[lakehouse-indicadores-economicos](./lakehouse-indicadores-economicos/)** | Portfólio | Pipeline *end-to-end* de indicadores macroeconômicos (Banco Central — PTAX, Selic, IPCA) e câmbio/cripto (AwesomeAPI), com Unity Catalog e Jobs Serverless provisionados via Terraform, precisão financeira (`Decimal(18,6)`), quarentena DQ, `MERGE INTO`, *forward fill*, médias móveis e spread. | PySpark, Delta Lake, Terraform (IaC), Databricks, Airflow, Docker, pytest | 🚧 Em andamento *(Fases 1–4/6)* | [README](./lakehouse-indicadores-economicos/README.md) · [SPEC](./lakehouse-indicadores-economicos/SPEC.md) |
| **[projeto-puc](./projeto-puc/)** | Portfólio | Lakehouse analítico de aviação civil: ingestão JDBC particionada de uma base relacional Oracle (8 tabelas, ~289 mil registros) para Parquet/Snappy, enriquecida com a base aberta global OurAirports (86 mil aeródromos, 50 mil pistas) via ponte ICAO/IATA (95,56% de pareamento). Consultas avançadas com Haversine/ASK, Window Functions, curva ABC, índice de estresse operacional por pista e corredores intercontinentais, além de auditoria de qualidade de dados. | PySpark, JDBC (Oracle/SQLite), Parquet, Oracle Database, Docker Compose, Matplotlib | ✅ Concluído | [README](./projeto-puc/README.md) |
| **[estudos](./estudos/)** | Laboratório | Laboratório prático em scripts Python com geração própria de massas de dados sujas (`setup_dados.py`), 8 aulas progressivas (leitura multi-formato, limpeza, agregações, joins, JSON aninhado, Window Functions, Spark SQL, mini-ETL Medalhão) e gabaritos comentados. | PySpark, Spark SQL, PyArrow, Pandas | ✅ Concluído | [README](./estudos/README.md) |
| **[estudos/pyspark-aulas-yt](./estudos/pyspark-aulas-yt/)** | Estudos (Notebooks) | Trilha com 27 notebooks Jupyter cobrindo do básico ao avançado: DataFrames, Parquet/ORC/JSON, arquitetura de cluster, DAG e planos de execução, otimização de shuffles e joins, caching, AQE, data skew/spillage, Spark SQL, Delta Lake (Z-Ordering) e memória/OOM. | PySpark, Jupyter, Spark SQL, Delta Lake | 📚 Em estudo | [README](./estudos/pyspark-aulas-yt/README.md) |

---

## 📁 Estrutura do Repositório

```text
projetos_spark/
├── erp-supply-chain-lakehouse/        # Projeto Lakehouse ERP & Supply Chain (Docker + Airflow + Databricks)
├── lakehouse-indicadores-economicos/  # Projeto Lakehouse BCB & Câmbio (Terraform + Databricks + Airflow)
├── projeto-puc/                       # Aviation Analytics Lakehouse (Oracle JDBC + OurAirports + Spark)
├── estudos/
│   ├── aulas/                         # 8 aulas práticas em Python (do zero ao mini-ETL Medalhão)
│   ├── exercicios_gabarito/           # Gabaritos comentados das aulas
│   ├── setup_dados.py                 # Gerador das massas de dados do laboratório
│   └── pyspark-aulas-yt/              # 27 notebooks Jupyter de PySpark (básico ao avançado)
└── README.md                          # Este guia de navegação
```

---

## 🛠️ Principais Conceitos Aplicados no Repositório

- **Arquitetura Medalhão (Landing → Bronze → Silver → Gold):** separação clara entre ingestão bruta com auditoria, camada tratada/deduplicada e modelagem dimensional (*Star Schema* e *data marts*).
- **Qualidade e Confiabilidade de Dados:** motores de Data Quality com padrão de quarentena (*Dead Letter Table*), cargas idempotentes (`MERGE INTO` / `replaceWhere`), SCD Type 2 e testes automatizados (`pytest` + `chispa`).
- **Boas Práticas de Engenharia:** Infraestrutura como Código com Terraform, conteinerização com Docker, orquestração com Apache Airflow, lint com `ruff` e integração contínua via GitHub Actions.
- **Performance e Fundamentos de Spark:** particionamento, *broadcast joins*, redução de *shuffles*, AQE, *caching*, Spark SQL e otimização em Delta Lake.
- **Integração Multi-Origem:** ingestão JDBC paralela de bancos relacionais (Oracle) com *predicate pushdown* e `fetchsize` ajustado, combinada a dados abertos em CSV com schema explícito e cruzamento por chaves normalizadas.

---

## ▶️ Como Explorar

Cada pasta possui seu próprio ambiente virtual isolado e documentação detalhada de instalação e execução:
1. Escolha um projeto ou trilha na tabela acima e acesse o respectivo **`README.md`**.
2. Em geral, os projetos utilizam **Python 3.11+**, **Java 17 (JDK)** para execução local do PySpark e, nos projetos de Lakehouse, **Docker**, **Terraform** e/ou **Databricks Free Edition**.
