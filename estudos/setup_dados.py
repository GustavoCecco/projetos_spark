"""
setup_dados.py
==============
Script gerador de massas de dados realistas para o laboratório de PySpark.

Cria automaticamente a pasta `dados/raw/` (e garante `dados/output/`) com 6 arquivos
simulando um cenário de e-commerce (clientes, produtos, pedidos, itens, entregas e
vendas sujas), contendo problemas reais de dados de propósito:
- Valores nulos e strings vazias
- Espaços extras e capitalização inconsistente
- Registros duplicados
- Datas em formatos diferentes e inválidos
- Valores monetários formatados como texto ("R$ 1.250,50")
- Campos aninhados (structs) e listas (arrays) em JSON
- Chaves órfãs entre tabelas para testar diferentes tipos de JOIN

Execução:
    python setup_dados.py
"""

from __future__ import annotations

import csv
import json
import random
from datetime import date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


# Semente fixa para que os dados gerados sejam 100% reproduzíveis em qualquer máquina
SEED = 42
random.seed(SEED)

BASE_DIR = Path(__file__).resolve().parent
RAW_DIR = BASE_DIR / "dados" / "raw"
OUTPUT_DIR = BASE_DIR / "dados" / "output"


def garantir_diretorios() -> None:
    """Cria as pastas dados/raw e dados/output caso ainda não existam."""
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


def gerar_clientes_csv() -> list[str]:
    """
    1. clientes.csv (~80 registros)
    - Delimitado por ponto e vírgula (;) com cabeçalho
    - Alguns e-mails nulos
    - Nomes com espaços extras e capitalização misturada
    - Estados com espaços e letras minúsculas
    - Algumas duplicatas propositais
    """
    primeiros_nomes = [
        "Ana", "Bruno", "Carlos", "Daniela", "Eduardo", "Fernanda", "Gabriel",
        "Helena", "Igor", "Juliana", "Lucas", "Mariana", "Nicolas", "Olivia",
        "Paulo", "Rafaela", "Sergio", "Tatiana", "Vinicius", "Yasmin",
    ]
    sobrenomes = [
        "Silva", "Santos", "Oliveira", "Souza", "Pereira", "Costa", "Rodrigues",
        "Almeida", "Nascimento", "Lima", "Araujo", "Fernandes", "Carvalho", "Gomes",
    ]
    cidades_uf = [
        ("Sao Paulo", "SP"), ("Campinas", "SP"), ("Rio de Janeiro", "RJ"),
        ("Niteroi", "RJ"), ("Belo Horizonte", "MG"), ("Curitiba", "PR"),
        ("Porto Alegre", "RS"), ("Florianopolis", "SC"), ("Salvador", "BA"),
        ("Recife", "PE"), ("Brasilia", "DF"), ("Fortaleza", "CE"),
    ]
    segmentos = ["Varejo", "Varejo", "Varejo", "Corporativo", "VIP", None]

    linhas = []
    ids_clientes = []
    data_base = date(2023, 1, 1)

    for i in range(1, 76):
        id_cli = f"CLI-{i:03d}"
        ids_clientes.append(id_cli)

        nome_limpo = f"{random.choice(primeiros_nomes)} {random.choice(sobrenomes)}"
        # Introduz sujeira proposital em ~40% dos nomes
        sorteio_nome = random.random()
        if sorteio_nome < 0.15:
            nome = f"  {nome_limpo.upper()}  "
        elif sorteio_nome < 0.30:
            partes = nome_limpo.split()
            nome = f" {partes[0].lower()}   {partes[1].upper()} "
        elif sorteio_nome < 0.40:
            nome = nome_limpo.lower()
        else:
            nome = nome_limpo

        # ~18% dos clientes sem e-mail (nulo/vazio no CSV)
        if random.random() < 0.18:
            email = ""
        else:
            slug = nome_limpo.lower().replace(" ", ".")
            dominio = random.choice(["gmail.com", "empresa.com.br", "outlook.com", "uol.com.br"])
            email = f"{slug}{i}@{dominio}"

        cidade, uf = random.choice(cidades_uf)
        if random.random() < 0.25:
            uf = f" {uf.lower()} "
        if random.random() < 0.20:
            cidade = f"  {cidade} "

        segmento = random.choice(segmentos) or ""
        data_cad = "" if random.random() < 0.08 else (data_base + timedelta(days=random.randint(0, 720))).isoformat()

        linhas.append({
            "id_cliente": id_cli,
            "nome": nome,
            "email": email,
            "cidade": cidade,
            "estado": uf,
            "segmento": segmento,
            "data_cadastro": data_cad,
        })

    # Adiciona 5 registros duplicados propositalmente (3 cópias exatas + 2 com mesmo id_cliente)
    for idx in [2, 10, 25]:
        linhas.append(dict(linhas[idx]))
    for idx in [5, 18]:
        duplicado = dict(linhas[idx])
        duplicado["email"] = ""  # Versão desatualizada sem e-mail
        linhas.append(duplicado)

    caminho = RAW_DIR / "clientes.csv"
    campos = ["id_cliente", "nome", "email", "cidade", "estado", "segmento", "data_cadastro"]
    with caminho.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=campos, delimiter=";")
        writer.writeheader()
        writer.writerows(linhas)

    print(f"[OK] {caminho.name:<22} -> {len(linhas):>3} registros gerados")
    return ids_clientes


def gerar_produtos_json() -> list[dict]:
    """
    2. produtos.json (45 registros)
    - JSON estruturado (array multi-linha) com structs aninhados e arrays:
      - tags: lista de strings (algumas vazias e algumas nulas para explode vs explode_outer)
      - dimensoes: {peso_kg, altura_cm, largura_cm, profundidade_cm}
      - fornecedor: {nome, pais}
    """
    catalogo_base = [
        ("Notebook Pro 15", "Eletronicos", 4899.90),
        ("Notebook Ultrafino 14", "Eletronicos", 3699.00),
        ("Monitor LED 27 4K", "Eletronicos", 2199.90),
        ("Monitor Curvo 32", "Eletronicos", 2799.00),
        ("Tablet Studio 11", "Eletronicos", 1899.50),
        ("Smartphone X10", "Eletronicos", 2599.00),
        ("Smartwatch Fit Pro", "Eletronicos", 899.90),
        ("Caixa de Som Bluetooth", "Eletronicos", 349.90),
        ("Webcam Full HD Pro", "Eletronicos", 289.00),
        ("Mouse Sem Fio Ergonomico", "Perifericos", 149.90),
        ("Mouse Gamer RGB 16000DPI", "Perifericos", 259.90),
        ("Teclado Mecanico Switch Brown", "Perifericos", 429.90),
        ("Teclado Compacto Bluetooth", "Perifericos", 219.00),
        ("Headset Noise Cancelling", "Perifericos", 599.90),
        ("Microfone Condensador USB", "Perifericos", 389.50),
        ("Hub USB-C 8 em 1", "Perifericos", 179.90),
        ("Dock Station Thunderbolt", "Perifericos", 849.00),
        ("Mousepad Extra Grande", "Perifericos", 79.90),
        ("Cadeira Ergonomica Mesh", "Moveis", 1299.00),
        ("Cadeira Presidente Couro", "Moveis", 1699.90),
        ("Mesa Escritorio 140cm", "Moveis", 899.00),
        ("Mesa Regulagem Eletrica", "Moveis", 2499.00),
        ("Estante Modular 5 Prateleiras", "Moveis", 549.90),
        ("Gaveteiro com Rodinhas", "Moveis", 419.00),
        ("Suporte Articulado Monitor", "Moveis", 229.90),
        ("Apoio Ergonomico para Pes", "Moveis", 119.90),
        ("Luminaria LED Articulada", "Escritorio", 139.90),
        ("Quadro Branco Magnetico", "Escritorio", 189.00),
        ("Organizador de Cabos", "Escritorio", 49.90),
        ("Kit Canetas Tecnicas", "Escritorio", 64.90),
        ("Caderno Inteligente A4", "Escritorio", 89.90),
        ("Fragmentadora de Papel", "Escritorio", 459.00),
        ("Impressora Multifuncional Wi-Fi", "Escritorio", 999.00),
        ("Calculadora Cientifica", "Escritorio", 95.00),
        ("Mochila Executiva Impermeavel", "Acessorios", 279.90),
        ("Capa Neoprene Notebook 15", "Acessorios", 69.90),
        ("Carregador GaN 65W", "Acessorios", 189.90),
        ("Cabo USB-C 2m Trancado", "Acessorios", 45.90),
        ("Power Bank 20000mAh", "Acessorios", 229.00),
        ("Filtro de Linha 8 Tomadas", "Acessorios", 79.00),
        ("Suporte Dobravel Notebook", "Acessorios", 99.90),
        ("SSD Externo 1TB USB-C", "Acessorios", 549.00),
        ("Pen Drive 128GB Metal", "Acessorios", 59.90),
        ("Adaptador HDMI para USB-C", "Acessorios", 84.90),
        ("Kit Limpeza de Telas", "Acessorios", 39.90),
    ]

    pool_tags = [
        "frete_gratis", "mais_vendido", "lancamento", "promocao",
        "home_office", "gamer", "sustentavel", "corporativo", "bivolt",
    ]
    fornecedores = [
        {"nome": "TechBrasil Distribuicao", "pais": "Brasil"},
        {"nome": "GlobalParts Asia", "pais": "China"},
        {"nome": "ErgoOffice Ltda", "pais": "Brasil"},
        {"nome": "Nordic Design Supply", "pais": "Alemanha"},
        {"nome": "Pacific Electronics", "pais": "Estados Unidos"},
    ]

    produtos = []
    for idx, (nome, categoria, preco) in enumerate(catalogo_base, start=1):
        # Alguns produtos terão lista vazia [] ou None em tags para treinar explode vs explode_outer
        if idx in (10, 28):
            tags = []
        elif idx in (19, 37):
            tags = None
        else:
            tags = random.sample(pool_tags, k=random.randint(1, 3))

        peso = round(random.uniform(0.15, 18.5 if categoria == "Moveis" else 3.8), 2)
        produtos.append({
            "id_produto": f"PRD-{idx:03d}",
            "nome_produto": nome,
            "categoria": categoria,
            "preco_unitario": preco,
            "ativo": idx not in (14, 32, 44),
            "tags": tags,
            "dimensoes": {
                "peso_kg": peso,
                "altura_cm": round(random.uniform(2.0, 95.0 if categoria == "Moveis" else 35.0), 1),
                "largura_cm": round(random.uniform(5.0, 140.0 if categoria == "Moveis" else 45.0), 1),
                "profundidade_cm": round(random.uniform(2.0, 70.0 if categoria == "Moveis" else 30.0), 1),
            },
            "fornecedor": random.choice(fornecedores),
        })

    caminho = RAW_DIR / "produtos.json"
    with caminho.open("w", encoding="utf-8") as f:
        json.dump(produtos, f, ensure_ascii=False, indent=2)

    print(f"[OK] {caminho.name:<22} -> {len(produtos):>3} registros gerados")
    return produtos


def gerar_pedidos_parquet_e_itens_tsv(
    ids_clientes: list[str], produtos: list[dict]
) -> list[dict]:
    """
    3. pedidos.parquet (150 registros)
    - Gerado via PyArrow com tipos nativos (string, date32, float64)
    - Contém alguns id_cliente órfãos (CLI-991..CLI-995) para testar JOINs
    - Contém alguns valores nulos/negativos para testar limpeza e filtros

    4. itens_pedido.tsv (~200 registros)
    - Delimitado por TAB (\t) ligando pedidos e produtos
    """
    # Deixa os últimos 10 clientes sem pedidos propositalmente (útil para left_anti join!)
    clientes_compradores = ids_clientes[:-10]
    clientes_orfaos = ["CLI-991", "CLI-992", "CLI-993", "CLI-994", "CLI-995"]

    status_opcoes = ["ENTREGUE", "ENTREGUE", "ENTREGUE", "ENVIADO", "PROCESSANDO", "CANCELADO"]
    pagamentos = ["PIX", "CARTAO_CREDITO", "BOLETO", "CARTAO_DEBITO"]
    canais = ["Web", "App", "Loja Fisica"]

    data_inicio = date(2025, 1, 5)
    pedidos = []
    itens = []
    seq_item = 1

    for i in range(1, 151):
        id_ped = f"PED-{1000 + i}"
        # 5 pedidos com cliente órfão (não cadastrado em clientes.csv)
        if i in (12, 47, 83, 119, 144):
            id_cli = random.choice(clientes_orfaos)
        else:
            id_cli = random.choice(clientes_compradores)

        data_ped = data_inicio + timedelta(days=random.randint(0, 480))
        status = random.choice(status_opcoes)
        forma_pag = random.choice(pagamentos)
        canal = random.choice(canais)

        # Gera 1 ou 2 itens para a maioria dos pedidos (total ~200 itens)
        qtd_itens = 2 if i % 3 == 0 else 1
        prods_escolhidos = random.sample(produtos, k=qtd_itens)
        soma_pedido = 0.0

        for prod in prods_escolhidos:
            qtd = random.randint(1, 4)
            preco = float(prod["preco_unitario"])
            # ~10% dos itens com desconto nulo para demonstrar tratamento
            if random.random() < 0.10:
                desconto_pct = ""
                desconto_calc = 0.0
            else:
                desconto_calc = random.choice([0.0, 0.0, 0.05, 0.10, 0.15, 0.20])
                desconto_pct = f"{desconto_calc:.2f}"

            subtotal = round(qtd * preco * (1.0 - desconto_calc), 2)
            soma_pedido += subtotal

            itens.append({
                "id_item": f"ITM-{seq_item:04d}",
                "id_pedido": id_ped,
                "id_produto": prod["id_produto"],
                "quantidade": qtd,
                "preco_unitario": f"{preco:.2f}",
                "desconto_pct": desconto_pct,
            })
            seq_item += 1

        # Introduz 3 anomalias propositais em valor_total (nulo ou negativo)
        if i in (29, 94):
            valor_total = None
        elif i == 131:
            valor_total = -150.00
        else:
            valor_total = round(soma_pedido, 2)

        pedidos.append({
            "id_pedido": id_ped,
            "id_cliente": id_cli,
            "data_pedido": data_ped,
            "valor_total": valor_total,
            "status": status,
            "forma_pagamento": forma_pag,
            "canal_venda": canal,
        })

    # Escreve pedidos.parquet usando PyArrow com schema explícito
    schema_parquet = pa.schema([
        ("id_pedido", pa.string()),
        ("id_cliente", pa.string()),
        ("data_pedido", pa.date32()),
        ("valor_total", pa.float64()),
        ("status", pa.string()),
        ("forma_pagamento", pa.string()),
        ("canal_venda", pa.string()),
    ])
    tabela_pedidos = pa.Table.from_pylist(pedidos, schema=schema_parquet)
    caminho_parquet = RAW_DIR / "pedidos.parquet"
    pq.write_table(tabela_pedidos, caminho_parquet)
    print(f"[OK] {caminho_parquet.name:<22} -> {len(pedidos):>3} registros gerados")

    # Escreve itens_pedido.tsv delimitado por tabulação (\t)
    caminho_tsv = RAW_DIR / "itens_pedido.tsv"
    campos_tsv = ["id_item", "id_pedido", "id_produto", "quantidade", "preco_unitario", "desconto_pct"]
    with caminho_tsv.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=campos_tsv, delimiter="\t")
        writer.writeheader()
        writer.writerows(itens)
    print(f"[OK] {caminho_tsv.name:<22} -> {len(itens):>3} registros gerados")

    return pedidos


def gerar_entregas_jsonl(pedidos: list[dict]) -> None:
    """
    5. entregas_log.jsonl (~180 registros)
    - JSON Lines (1 objeto JSON por linha)
    - Eventos logísticos sequenciais por pedido com timestamps crescentes
    - ~15 eventos duplicados propositalmente (simulando reentrega de mensagens/webhooks)
    """
    transportadoras = ["LogExpress", "RapidoSul", "BrasilCargas", "VeloceEntregas"]
    hubs = ["CD-Sao Paulo", "CD-Guarulhos", "CD-Campinas", "CD-Rio", "CD-Curitiba", "CD-Betim", "CD-Recife"]
    observacoes = [None, None, None, "Recebido na portaria", "Chuva forte na rota", "Tentativa reprogramada"]

    eventos = []
    seq_evt = 1

    # Seleciona os 60 primeiros pedidos não cancelados para gerar histórico de rastreio
    pedidos_enviados = [p for p in pedidos if p["status"] != "CANCELADO"][:60]

    for ped in pedidos_enviados:
        transp = random.choice(transportadoras)
        dt_base = datetime.combine(ped["data_pedido"], datetime.min.time()) + timedelta(
            hours=random.randint(8, 18), minutes=random.randint(0, 59)
        )

        # Sequência realista de status conforme o status do pedido
        if ped["status"] == "ENTREGUE":
            etapas = ["COLETADO", "EM_TRANSITO", "SAIU_PARA_ENTREGA", "ENTREGUE"]
        elif ped["status"] == "ENVIADO":
            etapas = ["COLETADO", "EM_TRANSITO", random.choice(["SAIU_PARA_ENTREGA", "ATRASADO"])]
        else:
            etapas = ["COLETADO"]

        dt_atual = dt_base
        for etapa in etapas:
            dt_atual += timedelta(hours=random.randint(4, 36), minutes=random.randint(0, 59))
            eventos.append({
                "id_evento": f"EVT-{seq_evt:05d}",
                "id_pedido": ped["id_pedido"],
                "transportadora": transp,
                "status_entrega": etapa,
                "timestamp_evento": dt_atual.strftime("%Y-%m-%d %H:%M:%S"),
                "cidade_hub": random.choice(hubs),
                "observacao": random.choice(observacoes),
            })
            seq_evt += 1

    # Limita a ~165 eventos únicos + 15 duplicados = ~180 linhas
    eventos = eventos[:165]
    duplicados = [dict(eventos[i]) for i in range(0, 150, 10)]
    eventos.extend(duplicados)
    random.shuffle(eventos)

    caminho = RAW_DIR / "entregas_log.jsonl"
    with caminho.open("w", encoding="utf-8") as f:
        for evt in eventos:
            f.write(json.dumps(evt, ensure_ascii=False) + "\n")

    print(f"[OK] {caminho.name:<22} -> {len(eventos):>3} registros gerados (com {len(duplicados)} duplicatas)")


def gerar_vendas_sujas_csv() -> None:
    """
    6. vendas_sujas.csv (~120 registros)
    - Arquivo propositalmente bagunçado para a Aula 03 (Limpeza e Tratamento):
      - Valores monetários em texto brasileiro ("R$ 1.250,50", "R$ 89,90", "N/A")
      - Datas em 4 formatos misturados + datas inválidas
      - Linhas duplicadas (exatas e parciais)
      - Espaços extras, capitalização misturada e muitos nulos
    """
    nomes = [
        "  joao   SILVA ", "MARIA oliveira", " Pedro Santos  ", "ana COSTA",
        "Lucas Pereira", "  CARLA   souza", "rafael lima", "", "Beatriz Gomes",
    ]
    categorias = ["Eletronicos", "eletronicos", " PERIFERICOS ", "Moveis", "escritorio", "Acessorios", ""]
    ufs = ["sp", " SP ", "rj", "RJ", " mg ", "PR", "rs", "BA", "", "XX"]
    obs_opcoes = ["", "", "", "", "cliente pediu NF", "venda promocional", "revisar cadastro"]

    linhas = []
    data_base = date(2025, 1, 1)

    for i in range(1, 109):
        id_venda = f"VND-{i:04d}"
        dt = data_base + timedelta(days=random.randint(0, 420))

        # Mistura 4 formatos de data + casos inválidos/nulos
        r_dt = random.random()
        if r_dt < 0.35:
            data_str = dt.strftime("%Y-%m-%d")       # ISO: 2025-03-15
        elif r_dt < 0.65:
            data_str = dt.strftime("%d/%m/%Y")       # BR: 15/03/2025
        elif r_dt < 0.80:
            data_str = dt.strftime("%Y/%m/%d")       # Barra ISO: 2025/03/15
        elif r_dt < 0.90:
            data_str = dt.strftime("%d-%m-%Y")       # Hífen BR: 15-03-2025
        elif r_dt < 0.95:
            data_str = "data_invalida"
        else:
            data_str = ""

        # Formata valor monetário como string bagunçada
        valor_num = round(random.uniform(35.0, 4950.0), 2)
        r_val = random.random()
        if r_val < 0.55:
            # Formato BR: "R$ 1.250,50"
            inteiro, centavos = f"{valor_num:,.2f}".split(".")
            valor_str = f"R$ {inteiro.replace(',', '.')},{centavos}"
        elif r_val < 0.75:
            # Com espaços extras: "  R$ 89,90 "
            valor_str = f"  R$ {str(valor_num).replace('.', ',')} "
        elif r_val < 0.88:
            # Padrão americano já numérico em texto: "450.00"
            valor_str = f"{valor_num:.2f}"
        elif r_val < 0.94:
            valor_str = "N/A"
        else:
            valor_str = ""

        desconto_str = random.choice(["0%", "5%", "10%", "15%", "0", "-", ""])

        linhas.append({
            "id_venda": id_venda,
            "cliente_nome": random.choice(nomes),
            "categoria_produto": random.choice(categorias),
            "valor_bruto": valor_str,
            "desconto": desconto_str,
            "data_venda": data_str,
            "uf": random.choice(ufs),
            "observacao": random.choice(obs_opcoes),
        })

    # Adiciona 12 duplicatas propositais (8 exatas + 4 com mesmo id_venda)
    for idx in [0, 7, 14, 21, 35, 49, 63, 77]:
        linhas.append(dict(linhas[idx]))
    for idx in [3, 18, 42, 88]:
        dup = dict(linhas[idx])
        dup["observacao"] = "registro reenviado"
        linhas.append(dup)

    caminho = RAW_DIR / "vendas_sujas.csv"
    campos = [
        "id_venda", "cliente_nome", "categoria_produto", "valor_bruto",
        "desconto", "data_venda", "uf", "observacao",
    ]
    with caminho.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=campos, delimiter=",")
        writer.writeheader()
        writer.writerows(linhas)

    print(f"[OK] {caminho.name:<22} -> {len(linhas):>3} registros gerados")


def main() -> None:
    print("=" * 65)
    print("  GERANDO MASSAS DE DADOS DO LABORATORIO PYSPARK")
    print("=" * 65)
    garantir_diretorios()

    ids_clientes = gerar_clientes_csv()
    produtos = gerar_produtos_json()
    pedidos = gerar_pedidos_parquet_e_itens_tsv(ids_clientes, produtos)
    gerar_entregas_jsonl(pedidos)
    gerar_vendas_sujas_csv()

    print("=" * 65)
    print(f"Arquivos salvos em: {RAW_DIR}")
    print("Tudo pronto! Agora execute: python aulas/aula_01_primeiros_passos_e_leitura.py")
    print("=" * 65)


if __name__ == "__main__":
    main()
