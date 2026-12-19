import os
import sys
from pathlib import Path
from pyspark.sql import SparkSession

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

RAW_DIR = Path(__file__).resolve().parent.parent / "dados" / "raw"

spark = (
    SparkSession.builder
    .appName("MeuExercicio01")
    .master("local[*]")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# =============================================================================
# EXERCÍCIOS PARA PRATICAR (Tente resolver antes de olhar o gabarito!)
# =============================================================================
# Exercício 1:
#   Leia o arquivo `dados/raw/vendas_sujas.csv` (delimitado por `,` e com cabeçalho)
#   usando `inferSchema=True`. Imprima o schema, a contagem total de linhas e as
#   10 primeiras linhas sem truncar (`truncate=False`). Repare qual tipo o Spark
#   atribuiu à coluna `valor_bruto` e por quê!


df_sujas = (
    spark.read
    .option("header", True)
    .option("sep", ",")
    .option("inferSchema", True)
    .csv(str("dados/raw/vendas_sujas.csv"))
)
df_sujas.printSchema()
print(f"Total de linhas: {df_sujas.count()}")
df_sujas.show(10, truncate=False)


#
# Exercício 2:
#   Crie um schema explícito com `StructType`/`StructField` para o arquivo
#   `dados/raw/clientes.csv`, garantindo que `data_cadastro` seja lida já como
#   `DateType` e as demais colunas como `StringType`. Exiba o schema e 5 linhas.


# Exercício 3:
#   Leia `dados/raw/itens_pedido.tsv` com schema explícito e use `describe()`
#   para descobrir a quantidade mínima, máxima e média vendida por item, bem como
#   o menor e maior `preco_unitario`.
#
# Gabarito disponível em: exercicios_gabarito/gabarito_aula_01.py

spark.stop()