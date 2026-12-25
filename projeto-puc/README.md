# ✈️ Aviation Analytics Lakehouse — Apache Spark + Oracle + OurAirports

Projeto pessoal de engenharia de dados no qual evoluí uma base relacional de aviação civil (originalmente modelada e otimizada em **Oracle Database**) para uma **arquitetura analítica distribuída** baseada em **Apache Spark 3.5.3 (PySpark)** e armazenamento colunar em **Apache Parquet**, enriquecendo-a com uma base pública global de infraestrutura aeroportuária (**OurAirports**).

O objetivo foi construir um pipeline completo — ingestão, limpeza, auditoria de qualidade, persistência em camada curada e consultas analíticas avançadas — e extrair insights operacionais e comerciais que não seriam possíveis olhando apenas para o banco relacional.

**Stack:** Apache Spark 3.5.3 (PySpark) · JDBC (Oracle `ojdbc11` / SQLite JDBC) · Apache Parquet (Snappy) · Oracle Database Free · Docker Compose · Python 3.11 · Matplotlib

---

## 📌 Sumário

1. [Motivação](#-motivação)
2. [Arquitetura](#-arquitetura)
3. [Estrutura do repositório](#-estrutura-do-repositório)
4. [Etapa 1 — Ingestão da base relacional via JDBC](#-etapa-1--ingestão-da-base-relacional-via-jdbc)
5. [Etapa 2 — Consultas analíticas na base relacional](#-etapa-2--consultas-analíticas-na-base-relacional)
6. [Etapa 3 — Nova base: OurAirports](#-etapa-3--nova-base-ourairports)
7. [Etapa 4 — Consultas na nova base e consultas híbridas](#-etapa-4--consultas-na-nova-base-e-consultas-híbridas)
8. [Descobertas de qualidade de dados](#-descobertas-de-qualidade-de-dados)
9. [Como reproduzir](#-como-reproduzir)
10. [Aprendizados e próximos passos](#-aprendizados-e-próximos-passos)
11. [Referências](#-referências)

---

## 💡 Motivação

A base de origem é um esquema relacional de aviação civil com **8 tabelas** e **289.355 registros**:

| Tabela | Conteúdo | Registros |
|---|---|---:|
| `AIR_AIRLINES` | Companhias aéreas | 113 |
| `AIR_AIRPLANE_TYPES` | Tipos/modelos de aeronaves | 342 |
| `AIR_AIRPLANES` | Frota (aeronaves e capacidade) | 5.583 |
| `AIR_AIRPORTS` | Aeroportos (ICAO/IATA) | 9.854 |
| `AIR_AIRPORTS_GEO` | Coordenadas geográficas dos aeroportos | 9.854 |
| `AIR_FLIGHTS_SCHEDULES` | Programação semanal de voos | 1.424 |
| `AIR_FLIGHTS` | Voos realizados | 79.634 |
| `AIR_BOOKINGS` | Reservas de passageiros | 182.551 |

No Oracle, índices B-Tree e restrições de integridade reduziram em até **74,3%** o custo das consultas transacionais pontuais. Porém, cenários analíticos de larga escala — cálculos geoespaciais, funções de janela temporais, curvas de Pareto e cruzamento com bases externas heterogêneas — pedem um motor distribuído de computação em memória. Daí a migração da carga analítica para o Spark.

### Objetivos

- **Integração relacional via JDBC:** pipeline escalável Oracle → Spark com leitura paralela particionada, *predicate pushdown*, ajuste de `fetchsize`, tipagem estrita e persistência em Parquet/Snappy.
- **Exploração analítica da base original:** três consultas complexas usando *Broadcast Hash Joins*, expressões nativas Tungsten (fórmula de Haversine), *Window Functions* (média móvel, `LAG`, ranking, Pareto ABC) e percentis aproximados.
- **Enriquecimento com dados abertos:** ingestão e auditoria da base global **OurAirports** (86.395 aeródromos, 49.908 pistas, 249 países), integrada à base relacional via chaves ICAO/IATA normalizadas (**95,56%** de pareamento).
- **Análises híbridas:** estresse operacional por pista ativa, incompatibilidades físicas entre aeronaves widebody e pistas curtas, corredores intercontinentais e operações em alta altitude.

---

## 🏗️ Arquitetura

O projeto segue o padrão **Medallion (Bronze → Silver)**, desacoplando o banco transacional (OLTP) das cargas analíticas pesadas (OLAP).

```mermaid
flowchart LR
    subgraph Fontes
        ORA[("Oracle Database Free<br/>8 tabelas AIR_*")]
        SQL[("SQLite espelho portátil<br/>air_phase1.db")]
        CSV["OurAirports CSV<br/>airports / runways / countries"]
    end
    subgraph Spark["Apache Spark 3.5.3 (PySpark)"]
        J["01 - Ingestão JDBC particionada"]
        C["03 - Ingestão CSV com schema explícito"]
        Q1["02 - Consultas base relacional"]
        Q2["04 - Consultas OurAirports + híbridas"]
    end
    subgraph Silver["Camada Silver - Parquet/Snappy"]
        S1["silver/phase1"]
        S2["silver/phase2<br/>(particionado por continente)"]
    end
    ORA --> J
    SQL --> J
    CSV --> C
    J --> S1
    C --> S2
    S1 --> Q1
    S1 --> Q2
    S2 --> Q2
    Q1 --> OUT["output/*.json + figures/"]
    Q2 --> OUT
```

A infraestrutura é containerizada em [docker-compose.yml](docker-compose.yml):

- **`oracle`** — `gvenzl/oracle-free:latest` (porta 1521, serviço `FREEPDB1`).
- **`spark-master`** — `apache/spark:3.5.3-python3` (UI em `8080`, master em `7077`, app UI em `4040`).
- **`spark-worker`** — 2 cores / 2 GB de memória.
- Todos conectados na rede bridge dedicada `air-analytics-net`.

Para rodar sem Docker, o script de ingestão implementa uma **fábrica JDBC parametrizada** (`DB_ENGINE=oracle|sqlite`): o mesmo protocolo `spark.read.format("jdbc")` é executado sobre um espelho SQLite com as mesmas 8 tabelas (`data/air_phase1.db`).

---

## 📁 Estrutura do repositório

```text
projeto-puc/
├── docker-compose.yml               # Oracle Database Free + cluster Apache Spark 3.5.3
├── README.md
├── data/
│   ├── air_phase1.db                # Espelho relacional portátil (SQLite) das 8 tabelas AIR_*
│   ├── raw/                         # CSVs brutos do OurAirports (CC0)
│   │   ├── airports.csv             # 86.395 aeródromos
│   │   ├── runways.csv              # 49.908 pistas
│   │   └── countries.csv            # 249 países/territórios ISO-3166
│   └── silver/                      # Camada curada em Parquet (Snappy)
│       ├── phase1/                  # Tabelas relacionais ingeridas via JDBC
│       └── phase2/                  # OurAirports padronizado (airports particionado por continente)
├── scripts/
│   ├── 01_ingest_phase1_jdbc.py     # Ingestão JDBC particionada -> Parquet
│   ├── 02_queries_phase1.py         # 3 consultas analíticas na base relacional
│   ├── 03_ingest_ourairports.py     # Ingestão com schema explícito, limpeza e conversão SI
│   ├── 04_queries_phase2_hybrid.py  # 3 consultas (OurAirports + híbridas via ICAO/IATA)
│   ├── 05_generate_charts.py        # Geração das figuras analíticas
│   └── 06_build_report.py           # Geração automatizada do relatório técnico (.docx/.pdf)
└── output/
    ├── phase1_ingestion_metrics.json
    ├── phase1_query_results.json
    ├── phase2_ingestion_metrics.json
    ├── phase2_query_results.json
    └── figures/                     # Gráficos gerados
```

---

## 🔌 Etapa 1 — Ingestão da base relacional via JDBC

Script: [`scripts/01_ingest_phase1_jdbc.py`](scripts/01_ingest_phase1_jdbc.py)

### Conexão e otimizações

- **Drivers:** Oracle Thin `ojdbc11` (`com.oracle.database.jdbc:ojdbc11:23.4.0.24.05`, URL `jdbc:oracle:thin:@//oracle-db:1521/FREEPDB1`) ou Xerial `sqlite-jdbc-3.47.0.0.jar` no modo portátil. Ambos usam a mesma API DataSource JDBC do Spark.
- **Leitura paralela particionada nas tabelas fato:** por padrão, `spark.read.jdbc` abre uma única conexão e puxa a tabela inteira por um executor. Para `AIR_FLIGHTS` e `AIR_BOOKINGS`, o pipeline executa antes um `SELECT MIN(pk), MAX(pk)` leve no SGBD e configura dinamicamente `partitionColumn`, `lowerBound`, `upperBound` e `numPartitions` (**4 partições** por `FLIGHT_ID` e **8 partições** por `BOOKING_ID`), disparando consultas concorrentes com intervalos disjuntos.
- **`fetchsize=10000` e `pushDownPredicate=true`:** o driver Oracle usa `fetchsize=10` por padrão (milhares de *round-trips*). O ajuste reduz drasticamente a latência e delega filtros aos índices B-Tree do banco.
- **Tuning do Spark:** Adaptive Query Execution (`coalescePartitions` e `skewJoin`), `KryoSerializer`, timezone fixo em UTC e `autoBroadcastJoinThreshold=10MB` para que todas as dimensões sejam distribuídas via *Broadcast Hash Join* sem shuffle.

```python
def read_jdbc_partitioned(spark, url, driver, props, table, part_col, num_parts):
    # 1) Pushdown leve no SGBD para descobrir os limites da PK
    bounds_q = f"(SELECT MIN({part_col}) AS min_id, MAX({part_col}) AS max_id FROM {table}) t"
    bounds = spark.read.format("jdbc").options(url=url, driver=driver, dbtable=bounds_q, **props).load().collect()[0]
    # 2) Extração concorrente em num_parts conexões
    return spark.read.format("jdbc").options(
        url=url, driver=driver, dbtable=table,
        partitionColumn=part_col,
        lowerBound=str(int(bounds["min_id"])), upperBound=str(int(bounds["max_id"])),
        numPartitions=str(num_parts),
        fetchsize="10000", pushDownPredicate="true", **props
    ).load()
```

### Limpeza e tipagem

- **`CHAR(n)` com *right-padding*:** colunas como `FLIGHTNO CHAR(8)`, `IATA CHAR(2/3)`, `ICAO CHAR(4)` e `SEAT CHAR(4)` chegam com espaços à direita. Apliquei `F.upper(F.trim(...))` em todas as chaves textuais para evitar *joins* silenciosamente vazios.
- **`NUMBER` → `INT/LONG/DOUBLE`:** colunas `NUMBER` sem escala chegam como `DecimalType(38,10)`, penalizando memória e vetorização; foi feito *cast* explícito.
- **Datas e atributos derivados:** partida/chegada normalizadas com `to_timestamp()` em UTC e criação da métrica `duration_min` em `AIR_FLIGHTS`.
- **Persistência:** as 8 tabelas foram gravadas em Parquet/Snappy. O volume caiu de **23,21 MB** no banco para **5,05 MB** — redução de **78,2%** em disco.

### Métricas de ingestão

| Tabela | Registros | Estratégia JDBC | Partições | Parquet (Snappy) | Tempo |
|---|---:|---|---:|---:|---:|
| AIR_AIRLINES | 113 | Single-partition | 1 | 3,9 KB | 4,62 s |
| AIR_AIRPLANE_TYPES | 342 | Single-partition | 1 | 5,7 KB | 0,43 s |
| AIR_AIRPLANES | 5.583 | Single-partition | 1 | 29,6 KB | 0,50 s |
| AIR_AIRPORTS | 9.854 | Single-partition | 1 | 211,9 KB | 0,64 s |
| AIR_AIRPORTS_GEO | 9.854 | Single-partition | 1 | 351,0 KB | 0,68 s |
| AIR_FLIGHTS_SCHEDULES | 1.424 | Single-partition | 1 | 27,3 KB | 0,67 s |
| AIR_FLIGHTS | 79.634 | `FLIGHT_ID` | 4 | 1.980,8 KB | 1,17 s |
| AIR_BOOKINGS | 182.551 | `BOOKING_ID` | 8 | 2.562,6 KB | 0,81 s |
| **Total** | **289.355** | — | — | **5,05 MB** | **9,52 s** |

---

## 📊 Etapa 2 — Consultas analíticas na base relacional

Script: [`scripts/02_queries_phase1.py`](scripts/02_queries_phase1.py) — tudo com APIs nativas de DataFrame/Spark SQL (sem UDFs Python) para aproveitar o *Whole-Stage Codegen* do Tungsten.

### Consulta 1 — Distância geodésica (Haversine) e oferta ASK por companhia

O **ASK (Available Seat Kilometers)** é a principal métrica de capacidade da aviação: assentos × distância voada. A consulta junta 5 tabelas (`AIR_FLIGHTS`, `AIR_AIRLINES`, `AIR_AIRPLANES`, `AIR_AIRPLANE_TYPES` e `AIR_AIRPORTS_GEO` duas vezes — origem e destino), calcula a distância de grande círculo com Haversine em funções nativas do Spark e usa `dense_rank()` + soma acumulada em janela global para ranquear as 113 companhias por ASK, *market share*, utilização de frota e internacionalização.

```python
def haversine_km(lat1, lon1, lat2, lon2):
    dlat, dlon = F.radians(lat2 - lat1), F.radians(lon2 - lon1)
    a = F.pow(F.sin(dlat / 2), 2) + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.pow(F.sin(dlon / 2), 2)
    return F.lit(6371.0) * F.lit(2.0) * F.atan2(F.sqrt(a), F.sqrt(F.lit(1.0) - a))
```

**Resultados:**
- 79.634 voos geraram **134,67 bilhões de ASK**, com distância média de **7.120 km** e **91,83%** de voos internacionais.
- Líder: **Vanuatu Airlines (VA)** com 1.818,85 M ASK (1,35% de share), seguida pela **Peru Airlines (PE)** com 1.787,56 M.
- Insight de eficiência de frota: a Peru Airlines chega ao 2º lugar com apenas **7 aeronaves** de grande porte (351,8 assentos em média, 102,9 voos/aeronave), enquanto a última colocada concentra 820 voos em uma única aeronave regional de 78 assentos.
- O Top 15 detém só **17,87%** do ASK global — malha bem distribuída entre as companhias.

| # | Companhia (IATA) | Voos | Frota | Cap. média | Dist. (km) | ASK (M) | Acum. |
|---|---|---:|---:|---:|---:|---:|---:|
| 1 | Vanuatu Airlines (VA) | 870 | 28 | 292,3 | 7.162 | 1.818,8 | 1,35% |
| 2 | Peru Airlines (PE) | 720 | 7 | 351,8 | 6.900 | 1.787,6 | 2,68% |
| 3 | Ethiopia Airlines (ET) | 741 | 30 | 314,5 | 7.545 | 1.733,3 | 3,97% |
| 4 | Hungary Airlines (HU) | 747 | 12 | 321,2 | 7.119 | 1.696,2 | 5,22% |
| 5 | Yugoslavia Airlines (YU) | 799 | 22 | 311,3 | 6.716 | 1.652,8 | 6,45% |
| 6 | Micronesia Airlines (MI) | 900 | 78 | 270,6 | 6.741 | 1.619,9 | 7,65% |
| 7 | Tunisia Airlines (TU) | 873 | 59 | 257,9 | 7.021 | 1.596,7 | 8,84% |
| 8 | Falkland Is Airlines (FA) | 785 | 64 | 294,7 | 6.885 | 1.593,8 | 10,02% |
| 9 | Equatorial Guinea Ai (EQ) | 776 | 81 | 245,0 | 8.261 | 1.566,0 | 11,19% |
| 10 | Puerto Rico Airlines (PU) | 787 | 84 | 257,9 | 7.545 | 1.542,0 | 12,33% |

![Ranking ASK por companhia](output/figures/fig1_phase1_airlines_ask.png)

### Consulta 2 — Sazonalidade diária (MA-3 / LAG) e horário de pico nos hubs

Combina agregação temporal com janelas ordenadas no tempo — média móvel de 3 dias (`rowsBetween(-2, 0)`) e variação dia a dia com `F.lag()` — e consolida partidas e chegadas com `unionByName()`, usando `row_number() OVER (PARTITION BY airport_id)` para achar a hora de pico UTC e o índice de concentração horária dos 10 aeroportos mais movimentados.

**Resultados:**
- Entre 01/06/2015 e 17/06/2015 há uma **periodicidade semanal determinística**: terças-feiras são o pico (**5.085 voos/dia**, +3,25% sobre segunda, >1,21 milhão de assentos), seguidas por sextas (5.017); quintas são o vale (4.894).
- O `LAG()` capturou automaticamente uma **anomalia de corte de extração** em 17/06/2015 (apenas 2 voos, −99,96%), derrubando a média móvel de 4.998,7 para 3.337,3.
- Aeroclub/Aracaju (Brasil) apresenta o maior gargalo horário do Top 10: **34,18%** das operações às 10h UTC.

| # | Aeroporto (cidade) | País | Mov. | Dec/Pou | Assentos | Pico UTC (%) |
|---|---|---|---:|---|---:|---|
| 1 | Hameenkyro | Finlândia | 83 | 54/29 | 19.794 | 00h (16,9%) |
| 2 | Kelowna | Canadá | 81 | 36/45 | 19.690 | 11h (19,8%) |
| 3 | Aeroclub (Aracaju) | Brasil | 79 | 56/23 | 19.452 | 10h (34,2%) |
| 4 | Haguenau | França | 78 | 37/41 | 14.272 | 05h (28,2%) |
| 5 | Stykkisholmur | Islândia | 78 | 39/39 | 17.577 | 00h (17,9%) |
| 6 | Palma de Mallorca | Espanha | 76 | 27/49 | 19.719 | 14h (28,9%) |
| 7 | Wadi Halfa | Sudão | 73 | 31/42 | 14.889 | 02h (21,9%) |
| 8 | Greater Rockford | EUA | 71 | 28/43 | 19.370 | 21h (28,2%) |

### Consulta 3 — Zonas de cabine (RegEx), percentis e curva ABC de receita

Sobre a maior tabela (`AIR_BOOKINGS`: 182.551 reservas, 1.498 voos, 35.839 passageiros únicos), usa `regexp_extract` para decompor o assento (ex.: `107B`) em fileira e letra, segmentando a cabine em 4 zonas (Dianteira 1–10, Intermediária 11–30, Traseira 31–60, Widebody estendida 61+). Calcula quartis e P95 com `percentile_approx()` e monta uma **curva ABC (Pareto)** por voo com janelas cumulativas.

**Resultados:**
- Receita bruta de **US$ 45.913.410,25**, tarifa média de **US$ 251,51** (mín. US$ 1, máx. US$ 501).
- Todas as zonas têm média ~US$ 251–252, mediana ~US$ 251 e desvio-padrão ~US$ 144,4 — exatamente o valor teórico de uma distribuição uniforme entre 1 e 501 (σ = 500/√12 ≈ 144,34). Ou seja: **não há precificação diferenciada por posição do assento**.
- **709 voos (47,3%)** respondem por **80% da receita**, com média de US$ 51.783 por voo — quase 7× a média dos voos classe C.

| Classe ABC | Voos (%) | Bilhetes | Receita (%) | Bilhetes/voo | Receita/voo |
|---|---|---:|---|---:|---:|
| A (até 80%) | 709 (47,3%) | 145.983 | US$ 36.714.211,13 (80,0%) | 205,9 | US$ 51.783,09 |
| B (80%–95%) | 486 (32,4%) | 27.220 | US$ 6.897.862,46 (15,0%) | 56,0 | US$ 14.193,13 |
| C (últimos 5%) | 303 (20,2%) | 9.348 | US$ 2.301.336,66 (5,0%) | 30,9 | US$ 7.595,17 |

![Série diária e curva ABC](output/figures/fig2_phase1_temporal_bookings.png)

---

## 🌍 Etapa 3 — Nova base: OurAirports

### Sobre a base

- **Origem:** [OurAirports Open Aviation Data](https://ourairports.com/data/) (domínio público, CC0 1.0), mantida pela comunidade sob curadoria de David Megginson ([GitHub](https://github.com/davidmegginson/ourairports-data)), atualizada continuamente a partir de publicações aeronáuticas oficiais (AIPs, FAA, Eurocontrol, ANAC).
- **Estrutura:** três CSVs (UTF-8, RFC-4180):
  - `airports.csv` (19 colunas) — identificadores (`ident`, `icao_code`, `iata_code`, `gps_code`, `local_code`), tipo (`large_airport`, `medium_airport`, `small_airport`, `heliport`, `seaplane_base`, `balloonport`, `closed`), coordenadas WGS84, elevação em pés, continente, país, região, município e `scheduled_service`.
  - `runways.csv` (20 colunas) — FK `airport_ref → airports.id`, comprimento/largura em pés, superfície, iluminação, status de fechamento e cabeceiras.
  - `countries.csv` (6 colunas) — domínio ISO-3166-1 (código, nome, continente).
- **Características:** preenchimento heterogêneo (só 10,5% dos aeródromos têm IATA, 12,4% têm ICAO oficial, 5,0% operam voos regulares, 82,7% informam altitude); unidades imperiais; e centenas de abreviações livres na coluna `surface` (`ASPH`, `ASP`, `ASPH-G`, `CON`, `CONC`, `BIT`, `TURF`, `GRS`, `GRVL`, `WATER`…). Predominam `small_airport` (49,5%) e `heliport` (27,0%); há 1.174 `large_airport` e 13.689 aeródromos fechados.
- **Tamanho:** 136.552 registros / 16,10 MB em CSV → **7,43 MB** em Parquet/Snappy (−53,8%).

### Por que essa base?

1. **Cobertura global:** a base relacional abrange 9.854 aeroportos em todos os continentes; uma base apenas nacional cobriria ~6%. Com o OurAirports, o pareamento foi de **95,56%** (9.416 aeroportos: 9.283 por ICAO + 133 via fallback IATA).
2. **Enriquecimento dimensional inédito:** pistas ativas, comprimento em metros, pavimentação, iluminação, altitude, continente e porte do aeródromo — atributos que não existiam na base original e permitem auditar a viabilidade física das operações.
3. **Riqueza de engenharia de dados:** exige schemas explícitos, tratamento de texto livre com RegEx, conversão de unidades, deduplicação determinística por *Window Function* e particionamento colunar.

### Pipeline de ingestão

Script: [`scripts/03_ingest_ourairports.py`](scripts/03_ingest_ourairports.py)

1. **Schema explícito (`StructType`) e quarentena de registros corrompidos** — evitei `inferSchema=True` (que faz duas varreduras e pode estragar códigos com zeros à esquerda). Declarei `AIRPORTS_SCHEMA`, `RUNWAYS_SCHEMA` e `COUNTRIES_SCHEMA` com coluna `_corrupt_record`, `mode=PERMISSIVE`, `multiLine=True` e `escape='"'`. Resultado: **0 registros corrompidos** em 136.552.
2. **Armadilha do "NA" (North America)** — leitores CSV costumam interpretar `NA` como nulo. Mantive `nullValue` vazio e apliquei `coalesce(upper(trim(continent)), 'NA')`, preservando os **30.585** aeródromos norte-americanos.
3. **Padronização semântica e chave de junção** — conversão para SI (0,3048 m/ft) gerando `elevation_m`, `length_m` e `width_m`; normalização das superfícies via `rlike` em 7 categorias (`PAVED_ASPHALT`, `PAVED_CONCRETE`, `PAVED_OTHER`, `UNPAVED_GRASS_TURF`, `UNPAVED_GRAVEL_DIRT`, `WATER_ICE`, `OTHER_UNKNOWN`); chave `icao_norm = coalesce(icao_code, gps_code, ident)` com prioridade `large > medium > small` para resolver duplicidades via `row_number()`.
4. **Parquet/Snappy com *partition pruning*** — `ourairports_airports` particionado fisicamente por continente (`partitionBy('continent')`).

| Arquivo | Linhas | Corrompidos | CSV bruto | Parquet Snappy | Compressão | Tempo |
|---|---:|---:|---:|---:|---:|---:|
| airports.csv | 86.395 | 0 | 12.465,6 KB | 5.796,9 KB | −53,5% | 8,55 s |
| runways.csv | 49.908 | 0 | 3.995,2 KB | 1.809,4 KB | −54,7% | 1,81 s |
| countries.csv | 249 | 0 | 24,0 KB | 5,9 KB | −75,5% | 0,68 s |
| **Total** | **136.552** | **0** | **16,10 MB** | **7,43 MB** | **−53,8%** | **11,04 s** |

---

## 🔗 Etapa 4 — Consultas na nova base e consultas híbridas

Script: [`scripts/04_queries_phase2_hybrid.py`](scripts/04_queries_phase2_hybrid.py)

A integração entre as bases usa uma **ponte determinística 1:1 ICAO/IATA** (prioridade ICAO + fallback IATA), com 95,56% de cobertura.

### Consulta 1 — Infraestrutura aeroportuária global por continente

Cruza aeródromos, pistas ativas (pré-agregadas por aeródromo para reduzir cardinalidade antes do *join*) e países, e aplica `dense_rank() OVER (PARTITION BY continent)` para ranquear os 3 países líderes de cada continente.

**Resultados:**
- **América do Norte** concentra o maior volume (30.585 aeródromos ativos, 25.250 pistas), puxada pelos EUA (24.991 aeródromos).
- **América do Sul** é a 2ª do mundo em aeródromos ativos (11.964), liderada pelo **Brasil** (7.806 aeródromos, 28 grandes aeroportos, 2.571 pistas pavimentadas), mas tem a **menor taxa de iluminação noturna** entre continentes habitados (10,9%) — reflexo de muitas pistas regionais e agrícolas.
- **Ásia** lidera em infraestrutura comercial pesada: 423 grandes aeroportos (China 69, Índia 43, Japão 29), 79,6% de pistas pavimentadas e maior pista média de 2.077 m.

| Continente | Aeródromos | Grandes | Pistas ativas | % Pav. | % Ilum. | Pista média |
|---|---:|---:|---:|---:|---:|---:|
| América do Norte (NA) | 30.585 | 189 | 25.250 | 48,3% | 28,9% | 777 m |
| América do Sul (SA) | 11.964 | 86 | 7.516 | 44,2% | 10,9% | 865 m |
| Ásia (AS) | 11.452 | 423 | 2.882 | 79,6% | 48,6% | 2.077 m |
| Europa (EU) | 10.797 | 260 | 4.817 | 44,2% | 28,3% | 1.169 m |
| Oceania (OC) | 3.962 | 47 | 3.006 | 20,9% | 17,4% | 1.127 m |
| África (AF) | 3.905 | 169 | 1.233 | 71,8% | 35,6% | 2.078 m |
| Antártida (AN) | 41 | 0 | 17 | 0,0% | 23,5% | 2.158 m |

![Infraestrutura global](output/figures/fig3_phase2_global_infra.png)

### Consulta 2 (híbrida) — Índice de estresse operacional × capacidade física das pistas

Cruza a movimentação real (decolagens, pousos, assentos e operações **widebody** — aeronaves com ≥ 300 assentos) da base relacional com o número de pistas ativas, porte e maior pista do OurAirports. Calcula o **Índice de Estresse Operacional** (movimentos por pista ativa) e classifica cada aeroporto em **CRÍTICO / ALTO / MODERADO / BAIXO**:

- **CRÍTICO:** ≥ 50 mov./pista **ou** ≥ 15 operações widebody em pista < 2.000 m
- **ALTO:** ≥ 30 · **MODERADO:** ≥ 15 · **BAIXO:** demais

**Descobertas (impossíveis de ver só com a base relacional):**
- **3.574 `small_airport`** concentram **68.451 movimentos** (pista média de 1.252 m), incluindo **26.424 operações widebody** — 4× o volume dos 891 `large_airport` (17.044 movimentos, pista média de 3.046 m).
- **380 movimentos** em 17 aeroportos já **fechados** e **511 movimentos** em 29 **heliportos**.
- **441 aeroportos** em risco CRÍTICO.

| ICAO (IATA) | Aeroporto (país) | Porte | Mov. | Pistas | Mov/pista | Maior pista | Risco |
|---|---|---|---:|---:|---:|---:|---|
| EFHM (–) | Hameenkyro (Finlândia) | small | 83 | 1 | 83,0 | 914 m | CRÍTICO |
| CYLW (YLW) | Kelowna (Canadá) | large | 81 | 1 | 81,0 | 2.754 m | CRÍTICO |
| BIST (SYK) | Stykkisholmur (Islândia) | small | 78 | 1 | 78,0 | 1.120 m | CRÍTICO |
| HSSW (WHF) | Wadi Halfa (Sudão) | small | 73 | 1 | 73,0 | 2.000 m | CRÍTICO |
| CYMW (YMW) | Maniwaki (Canadá) | small | 70 | 1 | 70,0 | 1.500 m | CRÍTICO |
| CBH2 (–) | Helmet (Canadá) | small | 65 | 1 | 65,0 | 1.378 m | CRÍTICO |
| LFQY (–) | Steinbourg (França) | small | 65 | 1 | 65,0 | 665 m | CRÍTICO |
| LEZL (SVQ) | San Pablo (Espanha) | large | 65 | 1 | 65,0 | 3.362 m | CRÍTICO |
| EDNU (–) | Thannhausen (Alemanha) | small | 65 | 1 | 65,0 | 500 m | CRÍTICO |
| HRYI (BTQ) | Butare (Ruanda) | small | 64 | 1 | 64,0 | 1.219 m | CRÍTICO |

### Consulta 3 (híbrida) — Malha intercontinental, corredores globais e alta altitude

Enriquece cada voo com continente, país, elevação e pista de origem/destino do OurAirports — **72.506 voos** pareados nas duas pontas (91% da malha). Classifica em **Doméstico / Intracontinental internacional / Intercontinental**, identifica corredores (com Haversine e ASK) e avalia o efeito da altitude de decolagem (≥ 1.500 m, onde o ar rarefeito reduz a sustentação e exige pistas mais longas).

**Resultados:**
- Voos **intercontinentais** dominam: **54.219 voos (74,8%)**, 8.697 km e 12,93 h em média, **91,4% do ASK** pareado. Intracontinentais: 12.241 (2.722 km); domésticos: 6.046 (1.842 km).
- Corredor mais movimentado: **EU ↔ NA** (12.990 voos; 22.704,9 M ASK), seguido de NA ↔ SA e AF ↔ NA.
- Os **224 aeroportos de alta altitude** (média 2.003 m) têm maior pista média de **2.385 m — 35,4% mais longa** que a dos terminais de baixa altitude (1.762 m), confirmando empiricamente a exigência aerodinâmica (ex.: Sanaa Intl a 2.199 m com pista de 3.252 m; Jauja, Peru, a 3.363 m com 2.810 m).

| Corredor | Voos | Assentos ofertados | Dist. média | Duração média | ASK total |
|---|---:|---:|---:|---:|---:|
| EU ↔ NA | 12.990 | 3.090.267 | 7.354 km | 11,92 h | 22.704,9 M |
| NA ↔ SA | 7.132 | 1.689.271 | 7.513 km | 10,73 h | 12.680,6 M |
| AF ↔ NA | 6.681 | 1.579.827 | 11.711 km | 16,65 h | 18.495,6 M |
| AF ↔ EU | 5.268 | 1.253.829 | 6.158 km | 8,97 h | 7.746,4 M |
| AS ↔ EU | 4.570 | 1.091.573 | 7.149 km | 11,03 h | 7.776,1 M |
| EU ↔ SA | 4.518 | 1.075.997 | 9.902 km | 14,16 h | 10.650,6 M |
| AF ↔ AS | 2.790 | 687.676 | 8.211 km | 11,94 h | 5.653,6 M |
| AF ↔ SA | 2.572 | 612.175 | 8.967 km | 13,06 h | 5.455,8 M |

![Estresse por pista e corredores intercontinentais](output/figures/fig4_hybrid_stress_corridors.png)

---

## 🔍 Descobertas de qualidade de dados

A auditoria automatizada no Spark revelou problemas que passariam despercebidos em consultas isoladas:

- **Integridade referencial quebrada entre voos e reservas:** `FLIGHT_ID` em `AIR_FLIGHTS` vai de 1 a 131.058, enquanto em `AIR_BOOKINGS` vai de 139.250 a 643.972 — **interseção nula**. Detectar isso antes da modelagem evitou *joins* vazios e orientou a Consulta 3 a trabalhar diretamente sobre as reservas.
- **Dia parcial no fim da série:** 17/06/2015 tem apenas 2 voos (−99,96%), evidenciando corte na extração.
- **Precificação uniforme:** tarifas seguem distribuição uniforme sem diferenciação por zona de cabine.
- **Alocação fisicamente irreal:** 26.424 operações widebody em aeródromos `small_airport`, além de voos em aeroportos fechados e heliportos.

---

## ▶️ Como reproduzir

### Opção A — Docker Compose (Oracle + cluster Spark)

```bash
docker compose up -d
# Após carregar o esquema AIR_* no Oracle:
docker exec -it spark-master spark-submit \
  --packages com.oracle.database.jdbc:ojdbc11:23.4.0.24.05 \
  /opt/spark/work-dir/scripts/01_ingest_phase1_jdbc.py
```

### Opção B — Execução local (PySpark 3.5.3 + SQLite JDBC)

```bash
export DB_ENGINE=sqlite
export JDBC_JAR_PATH=/caminho/para/sqlite-jdbc-3.47.0.0.jar
python scripts/01_ingest_phase1_jdbc.py      # Ingestão JDBC -> silver/phase1
python scripts/02_queries_phase1.py          # Consultas na base relacional
python scripts/03_ingest_ourairports.py      # Ingestão OurAirports -> silver/phase2
python scripts/04_queries_phase2_hybrid.py   # Consultas OurAirports + híbridas
python scripts/05_generate_charts.py         # Gráficos em output/figures
```

Os resultados de cada etapa ficam em `output/*.json`.

---

## 🧠 Aprendizados e próximos passos

### Principais aprendizados

- **Ingestão e armazenamento colunar:** JDBC particionado + `fetchsize` alto + *Broadcast Hash Joins* + Parquet/Snappy reduziram o espaço em disco (−78,2% na base relacional, −53,8% no OurAirports) e aceleraram consultas com múltiplas junções e janelas, poupando o banco transacional.
- **Auditoria de dados é parte do pipeline:** várias inconsistências só apareceram graças a validações automáticas.
- **Valor do enriquecimento multi-origem:** cruzar operações com infraestrutura física permitiu medir estresse por pista, mapear corredores e validar a relação altitude × comprimento de pista.

### Próximos passos

- **Delta Lake / Apache Iceberg:** transações ACID, *time travel*, *schema evolution* e cargas incrementais (MERGE/CDC) a partir do Oracle.
- **Spark Structured Streaming:** ingestão de telemetria ADS-B (OpenSky Network) e meteorologia METAR/TAF via Kafka para atrasos e congestionamento em tempo real.
- **Spark MLlib + orquestração:** modelos de *Gradient-Boosted Trees* para precificação dinâmica e previsão de risco operacional, orquestrados com Apache Airflow e monitorados via Spark History Server.

---

## 📚 Referências

- Apache Spark 3.5.3 Documentation — [JDBC To Other Databases](https://spark.apache.org/docs/3.5.3/sql-data-sources-jdbc.html) & Performance Tuning.
- [Apache Parquet Documentation](https://parquet.apache.org/docs/).
- Armbrust, M. et al. *Spark SQL: Relational Data Processing in Spark*. SIGMOD, 2015.
- Armbrust, M. et al. *Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics*. CIDR, 2021.
- Chambers, B.; Zaharia, M. *Spark: The Definitive Guide*. O'Reilly, 2018.
- Karau, H. et al. *Learning Spark*, 2ª ed. O'Reilly, 2020.
- Kleppmann, M. *Designing Data-Intensive Applications*. O'Reilly, 2017.
- Megginson, D. [OurAirports Open Aviation Data](https://ourairports.com/data/) (CC0 1.0).
- Oracle Corporation. [Oracle Database JDBC Developer's Guide (ojdbc11)](https://docs.oracle.com/en/database/oracle/oracle-database/23/jjdbc/).
- Zaharia, M. et al. *Apache Spark: A Unified Engine for Big Data Processing*. Communications of the ACM, 2016.
