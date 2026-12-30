# 📊 Databricks Lab 01 · Controle de Inflação Interna

![Databricks](https://img.shields.io/badge/Databricks-Free%20Edition-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-medalh%C3%A3o-00ADD4)
![PySpark](https://img.shields.io/badge/PySpark-%2B%20SQL-E25A1C?logo=apachespark&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-Volumes-1B3139)
![Status](https://img.shields.io/badge/status-projeto%20de%20estudos-informational)

> [!IMPORTANT]
> **Este é um projeto de estudos.** Todos os dados (insumos, preços, pesos e categorias) são **fictícios**, gerados por um script com semente fixa. Nada aqui representa uma empresa, um preço ou um índice de inflação reais. O objetivo é praticar a construção de um pipeline analítico de ponta a ponta **dentro do Databricks**.

## 🎯 Por que este projeto existe

Este é o **primeiro laboratório** de uma série de repositórios sobre o uso do **Databricks para análise de dados**.

O ponto de partida é um problema comum no dia a dia de uma empresa: *quanto cada insumo ficou mais caro nos últimos meses?* A primeira versão foi uma planilha com dashboard para apresentar ao gerente (veja [`planilha/`](planilha/)). Aqui eu refaço a mesma solução na plataforma Databricks para aprender, na prática, como ela organiza ingestão, transformação, governança e visualização.

## 🧱 O que foi feito com o Databricks

| Etapa | Recurso do Databricks | Onde está |
|---|---|---|
| Armazenar o arquivo bruto | **Unity Catalog Volume** (`workspace.inflacao_interna.dados`) | [`data/`](data/) |
| Ingestão e limpeza | **Notebook** com **PySpark** em compute **serverless** | [`notebooks/01_inflacao_databricks.py`](notebooks/01_inflacao_databricks.py) |
| Armazenamento das camadas | Tabelas **Delta Lake** (bronze, silver, gold) no Unity Catalog | criadas pelo notebook |
| Cálculo das métricas | **Spark SQL** com funções de janela (`LAG`, `FIRST_VALUE`, `RANK`) | notebook, camada gold |
| Controle de qualidade | `assert` sobre contagens, pesos e **reconciliação com a planilha** | notebook |
| Visualização | **AI/BI Dashboard** (Lakeview) importado via arquivo `.lvdash.json` | [`dashboard/`](dashboard/) |

## 🏗️ Arquitetura

```mermaid
flowchart LR
    A["CSV fictício<br/>(Volume do Unity Catalog)"] --> B[("bronze_precos<br/>dado bruto + metadados")]
    B --> C[("silver_precos<br/>tipos, duplicatas, validação")]
    C --> D[("gold_variacao_mensal<br/>variação e índice base 100")]
    D --> E[("gold_indice_cesta")]
    D --> F[("gold_indice_categoria")]
    C --> G[("gold_ranking_insumos")]
    E --> H[("gold_inflacao_anual")]
    E --> I{{"AI/BI Dashboard"}}
    F --> I
    G --> I
    H --> I
```

**Por que camadas (medalhão)?** A bronze guarda o dado exatamente como chegou; a silver o deixa confiável; a gold entrega o que o negócio consome. Se a limpeza mudar, não é preciso buscar o dado de novo.

## 🖼️ Prévia do dashboard

Capturas de tela do dashboard criado no meu workspace Databricks (Free Edition):

![Indicadores do dashboard](docs/img/dashboard_01_kpis.png)

![Índice da cesta e inflação por ano](docs/img/dashboard_02_indice_e_inflacao_anual.png)

![Variação por categoria](docs/img/dashboard_03_categorias.png)

![Ranking dos insumos](docs/img/dashboard_04_ranking.png)

## 📐 Métricas calculadas

| Métrica | Definição |
|---|---|
| **Índice por insumo** | `preço do mês ÷ preço-base (dez/22) × 100` |
| **Índice da cesta** | média dos índices ponderada pelo **peso de cada insumo** nos custos (base fixa, estilo Laspeyres) |
| **Inflação acumulada** | `índice da cesta ÷ 100 − 1` |
| **Inflação 12 meses** | índice atual ÷ índice de 12 meses atrás − 1 |
| **Inflação anual** | dezembro ÷ dezembro anterior − 1 |
| **Média anual composta** | `(preço atual ÷ preço inicial)^(12 ÷ nº de meses) − 1` |
| **Alerta** | insumo com alta em 12 meses acima do limite (padrão: 10%) |

**Resultado com os dados de exemplo:** 33,0% acumulado em 4 anos, 6,1% nos últimos 12 meses e 7,4% ao ano em média. O insumo que mais subiu foi o Café (+112,6%).

## 🗂️ Dicionário de dados

Arquivo: [`data/precos_insumos_long.csv`](data/precos_insumos_long.csv), com 1.225 linhas (25 insumos × 49 meses, de dez/2022 a dez/2026).

| Coluna | Tipo | Descrição |
|---|---|---|
| `data_referencia` | data | primeiro dia do mês |
| `insumo` | texto | nome do insumo |
| `categoria` | texto | uma das 9 categorias |
| `unidade` | texto | unidade de compra (kg, L, cento…) |
| `peso_custo` | decimal | participação do insumo no custo total (soma = 100%) |
| `preco` | decimal | preço em R$ por unidade de compra |

Os dados são reproduzíveis: `python scripts/gerar_dados_exemplo.py` gera exatamente o mesmo arquivo.

## 📁 Estrutura do repositório

```text
.
├── README.md
├── data/
│   └── precos_insumos_long.csv            # dados fictícios (formato longo)
├── notebooks/
│   └── 01_inflacao_databricks.py          # notebook Databricks (bronze → silver → gold)
├── dashboard/
│   └── inflacao_interna.lvdash.json       # AI/BI Dashboard exportável
├── planilha/
│   └── controle_inflacao_interna_4anos.xlsx  # versão original em planilha
├── scripts/
│   └── gerar_dados_exemplo.py             # gerador dos dados fictícios
└── docs/img/                              # capturas de tela do dashboard
```

## ▶️ Como reproduzir

Você só precisa de uma conta gratuita da [Databricks Free Edition](https://www.databricks.com/learn/free-edition).

1. **Subir o dado.** No notebook, rode as células 1 e 2 (criam o schema `inflacao_interna` e o volume `dados`). Em **Catalog**, abra o volume e use **Upload to this volume** para enviar `data/precos_insumos_long.csv`.
2. **Importar o notebook.** Em **Workspace**, abra a sua pasta pessoal, escolha **Import** e envie `notebooks/01_inflacao_databricks.py`. Alternativa: crie uma **Git folder** apontando para este repositório.
3. **Executar.** Clique em **Run all**. A última célula compara os resultados com a planilha e falha se algum número não bater.
4. **Importar o dashboard.** Em **Dashboards**, abra a seta ao lado de *Create dashboard*, escolha **Import dashboard from file** e envie `dashboard/inflacao_interna.lvdash.json`.
5. **Ajustes finos (manuais).** Veja a seção abaixo.

> Se você usa uma conta paga, troque `CATALOG = "workspace"` na primeira célula pelo catálogo que você pode usar.

## 🧠 Conceitos praticados e armadilhas encontradas

- **Free Edition:** catálogo padrão `workspace`, compute apenas **serverless** e arquivos brutos em **Volumes** do Unity Catalog (não em DBFS).
- **Schema explícito** na leitura do CSV, em vez de `inferSchema`, para documentar o contrato do dado.
- **Idempotência:** `CREATE ... IF NOT EXISTS` e `CREATE OR REPLACE TABLE` permitem rodar o notebook várias vezes.
- **Funções de janela** (`LAG`, `FIRST_VALUE`, `RANK`) substituem as fórmulas de planilha e escalam para milhões de linhas.
- **CTEs** deixam consultas longas legíveis (ver `gold_ranking_insumos`).
- **Reconciliação:** comparar o resultado novo com uma fonte conhecida (a planilha) antes de confiar no pipeline.
- **Delta Lake:** `DESCRIBE HISTORY` e *time travel* (`VERSION AS OF`) sem esforço extra.
- **Armadilha do dashboard por JSON:** ao importar o `.lvdash.json`, o widget de **tabela** abriu sem colunas. Foi preciso adicioná-las em *Columns → Select all* e formatar `var_acumulada` e `var_12m` como percentual na aba *Format*. Os demais widgets vieram prontos.
- **Armadilha do Power BI:** na tela de dashboards, existe um campo de importação do Power BI separado. Envie o `.lvdash.json` pelo menu **Import dashboard from file**.

## ⚠️ Limitações conhecidas

- Dados fictícios e sem sazonalidade real; o objetivo é didático.
- Os pesos são fixos (base de dez/22): não refletem mudança no mix de compras ao longo do tempo.
- A carga usa `overwrite`; uma carga incremental exigiria `MERGE` ou Auto Loader.
- O dashboard está como rascunho no workspace (não publicado).

## 🛣️ Próximos passos

- [ ] Agendar o notebook como **Job** mensal
- [ ] Ingestão incremental com **Auto Loader**
- [ ] Reescrever as camadas como **Lakeflow Spark Declarative Pipelines**
- [ ] Camada gold com **dbt** (adaptador `dbt-databricks`)
- [ ] Testes de qualidade de dados mais completos
- [ ] Perguntas em linguagem natural com um **Genie space**

## 🧪 Série Databricks Lab

| # | Projeto | Tema |
|---|---|---|
| 01 | **Controle de Inflação Interna** (este repositório) | Delta Lake, medalhão, AI/BI Dashboards |
| 02 | _em breve_ | |

## 👤 Autor

Projeto de estudos mantido por [@bluesky2019](https://github.com/bluesky2019). Mais conteúdo sobre dados no blog [Tecnologia atual em dados](https://blog.data-structure.tech).
