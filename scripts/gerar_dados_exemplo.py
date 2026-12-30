"""Gera o CSV de preços FICTÍCIOS usado no projeto de estudo.

Nenhum dado deste repositório é real: os preços, pesos e categorias foram
inventados só para praticar engenharia/análise de dados no Databricks.

Como funciona
-------------
1. Cada insumo tem um preço inicial (dez/2022) e uma inflação anual "alvo"
   para 2023, 2024, 2025 e 2026.
2. Mês a mês, o preço sobe pela taxa mensal equivalente à inflação anual
   (juros compostos) mais um ruído aleatório (volatilidade do insumo).
3. A semente fixa (SEED) garante que o resultado seja sempre o mesmo.

Uso:
    python scripts/gerar_dados_exemplo.py                 # grava data/precos_insumos_long.csv
    python scripts/gerar_dados_exemplo.py outro_caminho.csv
"""
import csv
import random
import sys
from pathlib import Path

SEED = 2026
MESES = ["jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez"]
ANOS = (2023, 2024, 2025, 2026)

# nome, categoria, unidade, preço base (dez/22), inflação anual 2023..2026,
# volatilidade mensal (desvio-padrão do ruído), peso bruto na cesta
INSUMOS = [
    ("Farinha de trigo", "Grãos e Farinhas", "kg", 3.80, [0.06, 0.09, 0.12, 0.05], 0.012, 5),
    ("Açúcar", "Grãos e Farinhas", "kg", 3.60, [-0.02, 0.07, 0.05, 0.03], 0.012, 4),
    ("Arroz", "Grãos e Farinhas", "kg", 4.50, [0.04, 0.12, 0.18, -0.03], 0.012, 5),
    ("Feijão", "Grãos e Farinhas", "kg", 7.20, [-0.08, 0.10, 0.08, 0.02], 0.020, 3),
    ("Leite", "Laticínios e Ovos", "L", 4.30, [0.05, 0.08, 0.10, 0.06], 0.012, 7),
    ("Manteiga", "Laticínios e Ovos", "kg", 38.00, [0.04, 0.09, 0.12, 0.07], 0.012, 5),
    ("Queijo mussarela", "Laticínios e Ovos", "kg", 36.00, [0.05, 0.08, 0.09, 0.06], 0.010, 7),
    ("Ovos", "Laticínios e Ovos", "dúzia", 8.50, [0.03, 0.12, 0.20, 0.04], 0.030, 5),
    ("Creme de leite", "Laticínios e Ovos", "kg", 14.00, [0.04, 0.06, 0.07, 0.05], 0.010, 2),
    ("Óleo de soja", "Óleos e Gorduras", "L", 7.00, [-0.05, 0.10, 0.15, 0.06], 0.020, 4),
    ("Azeite", "Óleos e Gorduras", "L", 38.00, [0.12, 0.30, 0.10, -0.08], 0.020, 2),
    ("Frango", "Proteínas", "kg", 9.80, [0.02, 0.06, 0.09, 0.05], 0.020, 9),
    ("Carne bovina (alcatra)", "Proteínas", "kg", 42.00, [-0.04, 0.10, 0.18, 0.08], 0.020, 12),
    ("Linguiça", "Proteínas", "kg", 18.00, [0.04, 0.07, 0.08, 0.05], 0.012, 3),
    ("Café", "Bebidas", "kg", 32.00, [0.05, 0.25, 0.30, 0.04], 0.025, 5),
    ("Suco concentrado", "Bebidas", "L", 15.00, [0.04, 0.06, 0.07, 0.05], 0.010, 2),
    ("Tomate", "Hortifruti", "kg", 6.00, [0.00, 0.05, 0.08, 0.02], 0.060, 3),
    ("Batata", "Hortifruti", "kg", 5.00, [0.02, 0.08, 0.05, 0.03], 0.050, 2),
    ("Embalagem plástica", "Embalagens", "cento", 48.00, [0.03, 0.05, 0.07, 0.05], 0.008, 4),
    ("Caixa de papelão", "Embalagens", "cento", 120.00, [0.04, 0.07, 0.08, 0.06], 0.008, 3),
    ("Sacola kraft", "Embalagens", "cento", 65.00, [0.03, 0.06, 0.07, 0.04], 0.008, 2),
    ("Detergente", "Limpeza", "L", 6.20, [0.02, 0.04, 0.05, 0.04], 0.006, 2),
    ("Desinfetante", "Limpeza", "L", 8.40, [0.02, 0.04, 0.05, 0.03], 0.006, 2),
    ("Gás GLP", "Energia", "botijão 13 kg", 98.00, [0.00, 0.06, 0.08, 0.05], 0.006, 5),
    ("Energia elétrica", "Energia", "100 kWh", 85.00, [0.06, 0.04, 0.10, 0.07], 0.008, 6),
]


def datas():
    """dez/2022 (base) + 48 meses (jan/2023 a dez/2026), sempre no dia 1."""
    lista = ["2022-12-01"]
    for ano in ANOS:
        for mes in range(12):
            lista.append(f"{ano}-{mes + 1:02d}-01")
    return lista


def pesos_normalizados():
    """Transforma os pesos brutos em percentuais que somam exatamente 100%."""
    total = sum(i[6] for i in INSUMOS)
    pesos = [round(i[6] / total, 3) for i in INSUMOS]
    pesos[0] = round(pesos[0] + (1 - sum(pesos)), 3)  # ajusta o resíduo de arredondamento
    return pesos


def gerar_precos():
    """Devolve uma lista de preços (49 valores) para cada insumo."""
    random.seed(SEED)
    todos = []
    for _nome, _cat, _un, base, taxas_anuais, vol, _peso in INSUMOS:
        preco = base
        serie = [round(preco, 2)]
        for mes in range(48):
            taxa_anual = taxas_anuais[mes // 12]
            passo = (1 + taxa_anual) ** (1 / 12) - 1 + random.gauss(0, vol)
            preco = max(preco * (1 + passo), 0.01)
            serie.append(round(preco, 2))
        todos.append(serie)
    return todos


def main(destino):
    destino = Path(destino)
    destino.parent.mkdir(parents=True, exist_ok=True)
    datas_ref = datas()
    pesos = pesos_normalizados()
    precos = gerar_precos()
    with open(destino, "w", newline="", encoding="utf-8") as fh:
        escritor = csv.writer(fh)
        escritor.writerow(["data_referencia", "insumo", "categoria", "unidade", "peso_custo", "preco"])
        for insumo, peso, serie in zip(INSUMOS, pesos, precos):
            for data, preco in zip(datas_ref, serie):
                escritor.writerow([data, insumo[0], insumo[1], insumo[2], peso, f"{preco:.2f}"])
    print(f"{len(INSUMOS)} insumos x {len(datas_ref)} meses gravados em {destino}")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "data/precos_insumos_long.csv")
