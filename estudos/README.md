# Laboratório Prático de PySpark — Do Zero ao Pipeline ETL

Bem-vindo ao seu laboratório prático de **Apache Spark com PySpark**!  
Este repositório foi estruturado como um curso mão na massa com massas de dados realistas (simulando um e-commerce com clientes, produtos, pedidos, itens, entregas e vendas sujas), 8 aulas progressivas e gabaritos comentados.

---

## 📁 Estrutura do Repositório

```text
estudos/
├── README.md                                        # Guia de instalação, trilha e cheatsheet
├── requirements.txt                                 # Dependências Python (PySpark, PyArrow, Pandas)
├── setup_dados.py                                   # Gerador automático das massas de dados
├── dados/
│   ├── raw/                                         # Arquivos de entrada gerados pelo setup_dados.py
│   └── output/                                      # Saídas gravadas pelas aulas e mini-ETL
├── aulas/
│   ├── aula_01_primeiros_passos_e_leitura.py        # SparkSession, leituras e Schema
│   ├── aula_02_selecao_filtros_e_colunas.py         # Select, Filter, WithColumn, OrderBy
│   ├── aula_03_limpeza_e_tratamento.py              # Nulos, duplicatas, strings, datas, when
│   ├── aula_04_agregacoes_e_agrupamentos.py         # GroupBy, Agg, Pivot, pós-agregação
│   ├── aula_05_joins_e_unioes.py                    # Joins, Union e Broadcast Join
│   ├── aula_06_json_aninhado_e_arrays.py            # Structs, Explode, Collect List/Set
│   ├── aula_07_window_functions_e_spark_sql.py      # Window Functions e Spark SQL
│   └── aula_08_escrita_particionamento_e_mini_etl.py # Escrita, PartitionBy, Explain e ETL Medallion
└── exercicios_gabarito/
    ├── gabarito_aula_01.py                          # Respostas comentadas da Aula 01
    ├── gabarito_aula_02.py                          # ...
    └── ... até gabarito_aula_08.py
```

---

## ⚙️ Pré-requisitos e Instalação

O Apache Spark roda sobre a JVM (Java Virtual Machine), mesmo quando programamos em Python com PySpark. Portanto, você precisa de **Python** e **Java JDK**.

### 1. Python (3.9 a 3.11 recomendado)
Verifique se o Python está instalado:
```powershell
python --version
```

### 2. Java JDK (Versão 17 LTS recomendada)
O PySpark 3.5 funciona com Java 8, 11 ou 17 (recomenda-se **Java 17 LTS**, pois também prepara seu ambiente para o Spark 4).

**No Windows (via winget no PowerShell):**
```powershell
winget install EclipseAdoptium.Temurin.17.JDK
```
> Após instalar, **feche e abra um novo terminal** para carregar o `JAVA_HOME` e o `PATH`. Valide com:
```powershell
java -version
```

**No Linux (Ubuntu/Debian):**
```bash
sudo apt update && sudo apt install -y openjdk-17-jdk
java -version
```

**No macOS (via Homebrew):**
```bash
brew install openjdk@17
```

### 3. Ambiente Virtual e Dependências
Entre na pasta `estudos`, ative o ambiente virtual (`.venv`) e instale os pacotes:

**Windows (PowerShell):**
```powershell
cd d:\projetos_spark\estudos

# Se ainda não existir o .venv, crie com:
# python -m venv .venv

.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```
> **Nota:** Se o PowerShell bloquear a execução de scripts, rode uma única vez:  
> `Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope CurrentUser`

**Linux / macOS:**
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 4. Observação Importante para Windows (Escrita de Arquivos na Aula 08)
Para **ler** arquivos e executar as Aulas 01 a 07 no Windows, apenas Python + Java já bastam.  
Porém, ao **gravar** arquivos com Spark (`df.write.parquet(...)` na Aula 08), o Hadoop no Windows exige o binário `winutils.exe` e a DLL `hadoop.dll`:

1. Baixe `winutils.exe` e `hadoop.dll` compatíveis com Hadoop 3.3.x (ex.: repositório `cdarlint/winutils` no GitHub, pasta `hadoop-3.3.5/bin`).
2. Salve ambos em `C:\hadoop\bin\`.
3. Configure a variável de ambiente do Windows:
   - `HADOOP_HOME` = `C:\hadoop`
   - Adicione `%HADOOP_HOME%\bin` ao `PATH`.
4. Abra um novo terminal e rode a Aula 08 normalmente.

---

## 🚀 Como Começar (Passo a Passo)

```powershell
# 1. Ative o ambiente virtual
.\.venv\Scripts\Activate.ps1

# 2. Gere todas as massas de dados em dados/raw/
python setup_dados.py

# 3. Execute a Aula 01 para validar Python + Java + PySpark
python aulas\aula_01_primeiros_passos_e_leitura.py
```

---

## 📚 Ordem Recomendada das Aulas

| Aula | Arquivo | Principais Conceitos |
| :--- | :--- | :--- |
| **01** | `aula_01_primeiros_passos_e_leitura.py` | `SparkSession`, Lazy Evaluation, leitura de CSV/TSV/JSON/JSONL/Parquet, `inferSchema` vs `StructType` |
| **02** | `aula_02_selecao_filtros_e_colunas.py` | `select`, `filter`/`where`, lógica booleana, `isin`, `contains`, `withColumn`, `drop`, `distinct`, `orderBy` |
| **03** | `aula_03_limpeza_e_tratamento.py` | `na.drop`/`fill`, `coalesce`, `dropDuplicates`, `cast`, strings (`trim`, `regexp_replace`, `split`), datas, `when/otherwise` |
| **04** | `aula_04_agregacoes_e_agrupamentos.py` | `groupBy`, `agg`, `sum`/`avg`/`min`/`max`/`countDistinct`, `round`, `pivot`, filtros pós-agregação |
| **05** | `aula_05_joins_e_unioes.py` | `inner`, `left`, `right`, `full`, `left_anti`, `left_semi`, evitar colunas duplicadas, `union`/`unionByName`, `broadcast` |
| **06** | `aula_06_json_aninhado_e_arrays.py` | Structs (`col("dimensoes.peso_kg")`), `explode`, `explode_outer`, `size`, `array_contains`, `struct`, `collect_list`/`collect_set` |
| **07** | `aula_07_window_functions_e_spark_sql.py` | `Window.partitionBy().orderBy()`, `row_number`, `rank`, `dense_rank`, `lag`, `lead`, soma acumulada, `createOrReplaceTempView`, `spark.sql()` |
| **08** | `aula_08_escrita_particionamento_e_mini_etl.py` | Escrita Parquet/CSV/JSON, `mode`, `partitionBy`, `repartition` vs `coalesce`, `cache()`, `explain()`, Mini-ETL Bronze -> Silver -> Gold |

> **Dica de estudo:** Ao final de cada aula existem **2 a 3 exercícios comentados**. Tente resolvê-los primeiro antes de consultar o arquivo correspondente em `exercicios_gabarito/`.

---

## 📊 Massas de Dados Geradas (`dados/raw/`)

O script `setup_dados.py` cria 6 arquivos com problemas propositais do dia a dia de Engenharia de Dados:

1. **`clientes.csv`** (`;`): ~80 clientes com e-mails nulos, nomes com espaços extras/capitalização misturada e duplicatas.
2. **`produtos.json`** (JSON estruturado): ~45 produtos com structs aninhados (`dimensoes`, `fornecedor`) e arrays (`tags`, incluindo vazios e nulos).
3. **`pedidos.parquet`** (Parquet): ~150 pedidos com tipos nativos, alguns `id_cliente` órfãos e alguns valores anômalos.
4. **`itens_pedido.tsv`** (`\t`): ~200 itens ligando pedidos a produtos, com quantidades e descontos.
5. **`entregas_log.jsonl`** (JSON Lines): ~180 eventos logísticos com timestamps e eventos duplicados.
6. **`vendas_sujas.csv`** (`,`): ~120 registros sujos com valores em texto (`"R$ 1.250,50"`), datas em múltiplos formatos, duplicatas e muitos nulos.

---

## 📝 Cola Rápida (Cheatsheet PySpark)

### Importação Padrão e Sessão
```python
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("MeuApp")
    .master("local[*]")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
```

### Leitura de Dados
```python
df_csv = spark.read.option("header", True).option("sep", ";").option("inferSchema", True).csv("arquivo.csv")
df_tsv = spark.read.option("header", True).option("sep", "\t").csv("arquivo.tsv")
df_json = spark.read.option("multiLine", True).json("estruturado.json")
df_jsonl = spark.read.json("eventos.jsonl")
df_parquet = spark.read.parquet("dados.parquet")
```

### Transformações Essenciais (Lazy — só executam quando uma Ação é chamada)
```python
# Seleção e filtros
df.select("col1", F.col("col2").alias("novo_nome"))
df.filter((F.col("valor") > 100) & (F.col("status").isin("ENTREGUE", "ENVIADO")))

# Colunas e condicionais
df.withColumn("faixa", F.when(F.col("valor") >= 500, "Alto").otherwise("Normal"))
df.withColumnRenamed("antigo", "novo").drop("coluna_inutil")

# Limpeza
df.na.fill({"email": "nao_informado"}).na.drop(subset=["id_cliente"])
df.dropDuplicates(["id_evento"])
df.withColumn("nome", F.initcap(F.trim(F.regexp_replace("nome", r"\s+", " "))))

# Datas
df.withColumn("data", F.to_date("data_str", "dd/MM/yyyy"))
df.withColumn("ano", F.year("data")).withColumn("mes", F.month("data"))

# Agregações
df.groupBy("categoria").agg(
    F.count("*").alias("qtd"),
    F.round(F.sum("valor"), 2).alias("total"),
    F.countDistinct("id_cliente").alias("clientes_unicos"),
)

# Joins
df_a.join(df_b, on="id_cliente", how="left")
df_a.join(F.broadcast(df_pequeno), on="id_produto", how="inner")

# Arrays e Structs
df.select("id_produto", F.col("dimensoes.peso_kg").alias("peso"))
df.select("id_produto", F.explode_outer("tags").alias("tag"))

# Window Functions
w = Window.partitionBy("id_cliente").orderBy(F.col("data_pedido").desc())
df.withColumn("rn", F.row_number().over(w))

# Spark SQL
df.createOrReplaceTempView("pedidos")
spark.sql("SELECT status, COUNT(*) AS qtd FROM pedidos GROUP BY status")
```

### Ações Principais (Disparam a execução real no Spark)
```python
df.show(10, truncate=False)
df.count()
df.printSchema()
df.describe().show()
df.explain(True)
df.write.mode("overwrite").partitionBy("ano").parquet("dados/output/resultado")
```

### Encerramento
```python
spark.stop()
```
