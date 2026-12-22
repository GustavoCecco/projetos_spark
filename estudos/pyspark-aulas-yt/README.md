# Estudos Práticos de PySpark — Do Básico ao Avançado

Este diretório reúne notebooks práticos voltados ao estudo progressivo de **Apache Spark com PySpark**, cobrindo desde a criação de uma `SparkSession` e transformações básicas de DataFrames até tópicos avançados de arquitetura, tunning de performance, gestão de memória, Spark SQL e Delta Lake.

---

## 🎯 Objetivo

Consolidar na prática os fundamentos e técnicas avançadas de engenharia de dados com PySpark:
- Manipulação e transformação de dados estruturados e semiestruturados (CSV, JSON, Parquet, ORC).
- Compreensão da arquitetura de execução do Spark (cluster, DAG, planos físicos/lógicos, partições e shuffles).
- Otimização de jobs distribuídos (caching, broadcast, joins otimizados, AQE, skew, spillage e gerenciamento de memória).
- Consultas analíticas com **Spark SQL** e construção de tabelas transacionais com **Delta Lake**.

---

## 📚 Trilha de Notebooks

### 1. Fundamentos e Transformações
| # | Notebook | Conteúdo Principal |
| :--- | :--- | :--- |
| 01 | `01_spark_session.ipynb` | Criação de `SparkSession`, DataFrames, partições e escrita inicial |
| 02 | `02_basic_transformations_1.ipynb` | Seleção de colunas, filtros e transformações básicas |
| 03 | `03_basic_transformations_2.ipynb` | Manipulação de colunas, tipos e expressões |
| 04 | `04_string_and_dates.ipynb` | Funções de string, tratamento de datas e timestamps |
| 05 | `05_sort_union_aggregation.ipynb` | Ordenação, uniões (`union`) e agregações (`groupBy`, `agg`) |
| 06 | `06_unique_data_and_window.ipynb` | Remoção de duplicatas e Window Functions |
| 07 | `07_joins_and_data_partitions.ipynb` | Joins e entendimento de particionamento de dados |

### 2. Leitura e Escrita de Formatos de Dados
| # | Notebook | Conteúdo Principal |
| :--- | :--- | :--- |
| 08 | `08_reading_from_csv_files.ipynb` | Leitura de arquivos CSV, schemas e opções de parsing |
| 09 | `09_reading_complex_data_formats.ipynb` | Leitura de formatos colunares complexos (Parquet e ORC) |
| 10 | `10_read_json_files.ipynb` | Leitura de JSON single-line, multi-line e estruturas aninhadas |
| 11 | `11_writing_data.ipynb` | Escrita de dados, modos de gravação e particionamento em disco |

### 3. Arquitetura, Execução e Otimização
| # | Notebook / Script | Conteúdo Principal |
| :--- | :--- | :--- |
| 12 | `12_understand cluster.ipynb` / `12_understand_cluster.py` | Arquitetura de cluster, Driver, Executors e recursos |
| 13 | `13_User_Defined_Functions.ipynb` | Criação e uso de UDFs (User Defined Functions) |
| 14 | `14_understand_dag_plan.ipynb` | Análise de DAG, Jobs, Stages, Tasks e plano de execução |
| 15 | `15_optimizing_shuffles.ipynb` | Entendimento e redução de shuffles |
| 16 | `16_spark_caching_techiniques.ipynb` | Técnicas de `cache()` e `persist()` |
| 17 | `17_distributed_shared_variables.ipynb` | Broadcast Variables e Accumulators |
| 18 | `18_optimizing_joins.ipynb` | Estratégias de otimização de joins (Broadcast, Sort-Merge, Bucketing) |
| 19 | `19_dynamic_allocation.ipynb` | Alocação dinâmica de executors |
| 20 | `20_skewness_and_spillage.ipynb` | Tratamento de Data Skew e Spillage em disco |
| 21 | `21_aqe_spark.ipynb` | Adaptive Query Execution (AQE) |

### 4. Spark SQL, Delta Lake e Concorrência / Memória
| # | Notebook | Conteúdo Principal |
| :--- | :--- | :--- |
| 22 | `22_spark_sql.ipynb` | Consultas SQL integradas ao Spark (`Spark SQL`) |
| 23 | `23_delta_lake.ipynb` | Introdução ao Delta Lake (ACID, Time Travel, Schema Evolution) |
| 24 | `24_data_scanning_and_partitioning.ipynb` | Data Scanning, Partition Pruning e otimização de leitura |
| 25 | `25_delta_lake_optimization_and_z_ordering.ipynb` | Compactação (`OPTIMIZE`) e Z-Ordering no Delta Lake |
| 26 | `26_run_concurrent_tasks.ipynb` | Execução concorrente de tarefas no Spark |
| 27 | `27_spark_memory_and_oom.ipynb` | Gerenciamento de memória no Spark e prevenção de OutOfMemory (OOM) |

---

## ▶️ Como Executar Localmente

1. Utilize o ambiente virtual configurado em `../.venv` (`Python 3.11` + `PySpark 3.5` + `Java 17`).
2. Ao abrir qualquer notebook `.ipynb` no VS Code, selecione o kernel **`Python (PySpark estudos)`** (ou `estudos\.venv`).
3. Execute as células em ordem e encerre a sessão ao finalizar os estudos com:
   ```python
   spark.stop()
   ```

> **Nota sobre dados:** a pasta `datasets/` e os arquivos gerados em `data/` são mantidos apenas localmente (ignorados no `.gitignore`) devido ao tamanho dos arquivos de entrada.
