# Databricks notebook source
# MAGIC %md
# MAGIC # Controle de Inflação Interna no Databricks
# MAGIC
# MAGIC Este notebook leva o projeto da planilha para o Databricks, passo a passo.
# MAGIC
# MAGIC ## O que vamos construir
# MAGIC Uma **arquitetura em camadas (medalhão)**, o padrão mais usado em engenharia de dados:
# MAGIC
# MAGIC | Camada | Papel | Tabela |
# MAGIC |---|---|---|
# MAGIC | **Bronze** | Dado bruto, do jeito que chegou (só adicionamos metadados) | `bronze_precos` |
# MAGIC | **Silver** | Dado limpo, com tipos corretos e validado | `silver_precos` |
# MAGIC | **Gold** | Dado pronto para uso: índices, rankings, KPIs | `gold_*` |
# MAGIC
# MAGIC Por que separar em camadas? Se algo der errado na limpeza, você não precisa buscar o dado de novo: ele continua intacto na bronze.
# MAGIC
# MAGIC ## Como usar
# MAGIC 1. Importe este arquivo (Workspace > Import) ou cole cada bloco em uma célula do seu notebook.
# MAGIC 2. Siga a ordem das células, de cima para baixo.
# MAGIC 3. Leia os comentários: eles explicam o *porquê* de cada passo.
# MAGIC
# MAGIC > Os dados são **fictícios** (os mesmos da planilha). Depois você troca pelo CSV com seus preços reais.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 0 – Subir o CSV (feito pela interface)
# MAGIC
# MAGIC Primeiro rode a célula 1 (configuração) e a célula 2 (cria o schema e o *volume*). Depois:
# MAGIC
# MAGIC 1. No menu lateral, abra **Catalog**.
# MAGIC 2. Navegue até `workspace` > `inflacao_interna` > `dados` (o volume).
# MAGIC 3. Clique em **Upload to this volume** e envie o arquivo `precos_insumos_long.csv`.
# MAGIC
# MAGIC **O que é um Volume?** Uma pasta de arquivos governada pelo Unity Catalog. É o lugar certo para guardar arquivos brutos (CSV, JSON, PDF) que depois viram tabelas.

# COMMAND ----------

# 1) CONFIGURAÇÃO ---------------------------------------------------------
# Todos os nomes ficam aqui no topo: se algo mudar (catálogo, limite), você altera só neste lugar.

# Na Databricks Free Edition o catálogo padrão se chama "workspace".
# Em contas pagas, troque pelo catálogo que você tem permissão para usar (ex.: "main").
CATALOG = "workspace"
SCHEMA = "inflacao_interna"
VOLUME = "dados"
ARQUIVO_CSV = "precos_insumos_long.csv"

# Limite de alerta: insumo com alta de 12 meses igual ou maior que isso vira "ALERTA"
# (é o mesmo parâmetro da célula Dados!C2 da planilha).
LIMITE_ALERTA = 0.10

# Atalhos para não repetir texto
T = f"{CATALOG}.{SCHEMA}"                                   # prefixo das tabelas
CAMINHO_CSV = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/{ARQUIVO_CSV}"

print("Tabelas ficarão em:", T)
print("CSV esperado em   :", CAMINHO_CSV)

# COMMAND ----------

# 2) CRIAR SCHEMA E VOLUME -------------------------------------------------
# Hierarquia do Unity Catalog:  catálogo > schema > (tabelas | volumes)
# "IF NOT EXISTS" deixa a célula segura para rodar várias vezes (idempotente).

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {T}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {T}.{VOLUME}")

# Depois de subir o CSV (Passo 0), esta linha lista os arquivos do volume:
display(dbutils.fs.ls(f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Camada Bronze – ingestão
# MAGIC
# MAGIC Objetivo: ler o CSV e gravar como tabela **Delta**, sem mexer nos valores.
# MAGIC
# MAGIC Dois cuidados importantes:
# MAGIC - **Schema explícito.** Deixar o Spark "adivinhar" os tipos (`inferSchema`) é lento e pode errar. Declarar o schema documenta o contrato do dado.
# MAGIC - **Metadados de ingestão.** Guardamos *quando* e *de qual arquivo* o dado veio. Isso ajuda muito em auditoria e depuração.

# COMMAND ----------

# 3) BRONZE ---------------------------------------------------------------
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# Na bronze lemos a data como texto (StringType): quem converte o tipo é a silver.
schema_bruto = StructType([
    StructField("data_referencia", StringType(), True),
    StructField("insumo", StringType(), True),
    StructField("categoria", StringType(), True),
    StructField("unidade", StringType(), True),
    StructField("peso_custo", DoubleType(), True),
    StructField("preco", DoubleType(), True),
])

df_bronze = (
    spark.read.format("csv")
    .option("header", True)          # a 1ª linha do CSV é o cabeçalho
    .schema(schema_bruto)            # usa o schema declarado acima
    .load(CAMINHO_CSV)
    .select(
        "*",
        F.current_timestamp().alias("_ingerido_em"),             # quando carregamos
        F.col("_metadata.file_path").alias("_arquivo_origem"),   # de onde veio
    )
)

# mode("overwrite") recria a tabela a cada execução. Bom para aprender; em produção
# você normalmente adicionaria só os dados novos (append).
(df_bronze.write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{T}.bronze_precos"))

print("Linhas na bronze:", spark.table(f"{T}.bronze_precos").count())
display(spark.table(f"{T}.bronze_precos").limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Camada Silver – limpeza e validação
# MAGIC
# MAGIC Aqui transformamos o dado bruto em dado **confiável**:
# MAGIC - converter `data_referencia` de texto para `DATE`;
# MAGIC - remover espaços e padronizar texto;
# MAGIC - descartar duplicatas (mesmo insumo no mesmo mês);
# MAGIC - rejeitar preços nulos ou menores/iguais a zero;
# MAGIC - **checar a qualidade** e parar o notebook se algo estiver errado.
# MAGIC
# MAGIC Regra de ouro: *melhor falhar cedo e com mensagem clara do que gerar um dashboard com número errado*.

# COMMAND ----------

# 4) SILVER ---------------------------------------------------------------
bronze = spark.table(f"{T}.bronze_precos")

silver = (
    bronze
    .withColumn("data_referencia", F.to_date("data_referencia", "yyyy-MM-dd"))
    .withColumn("insumo", F.trim("insumo"))
    .withColumn("categoria", F.trim("categoria"))
    .withColumn("unidade", F.trim("unidade"))
    .dropDuplicates(["insumo", "data_referencia"])   # 1 linha por insumo e mês
)

# Separamos o que é válido do que será rejeitado, para poder contar os dois.
valido = F.col("preco").isNotNull() & (F.col("preco") > 0) & F.col("data_referencia").isNotNull()
silver_ok = silver.filter(valido).select(
    "data_referencia", "insumo", "categoria", "unidade", "peso_custo", "preco"
)
n_rejeitadas = silver.filter(~valido).count()

(silver_ok.write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{T}.silver_precos"))

# --- Verificações de qualidade (data quality checks) ---
s = spark.table(f"{T}.silver_precos")
n_linhas = s.count()
n_insumos = s.select("insumo").distinct().count()
n_meses = s.select("data_referencia").distinct().count()
soma_pesos = (s.select("insumo", "peso_custo").distinct()
                .agg(F.sum("peso_custo")).first()[0])

print(f"Linhas: {n_linhas} | Insumos: {n_insumos} | Meses: {n_meses} | Rejeitadas: {n_rejeitadas}")
print(f"Soma dos pesos: {soma_pesos:.4f}")

# Cada insumo deve ter um preço em TODOS os meses (tabela "completa"):
assert n_linhas == n_insumos * n_meses, "Há meses faltando para algum insumo!"
# Os pesos representam a participação nos custos e devem somar 100%:
assert abs(soma_pesos - 1.0) < 0.001, "Os pesos dos insumos não somam 100%!"
print("Checagens de qualidade: OK")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Camada Gold – as métricas do projeto
# MAGIC
# MAGIC Agora calculamos o que a planilha fazia com fórmulas. Em vez de `=B6/A6-1`, usamos **funções de janela (window functions)** do SQL.
# MAGIC
# MAGIC Uma janela olha para linhas vizinhas dentro de um grupo, sem juntar as linhas:
# MAGIC
# MAGIC | Função | O que faz | Equivalente na planilha |
# MAGIC |---|---|---|
# MAGIC | `LAG(preco)` | valor da linha anterior | célula da esquerda |
# MAGIC | `LAG(preco, 12)` | valor de 12 linhas atrás | mesmo mês do ano anterior |
# MAGIC | `FIRST_VALUE(preco)` | primeiro valor do grupo | preço da base (dez/22) |
# MAGIC | `RANK()` | posição no ranking | coluna Ranking |
# MAGIC
# MAGIC `PARTITION BY insumo` faz a janela reiniciar para cada insumo; `ORDER BY data_referencia` define a ordem do tempo.

# COMMAND ----------

# 5) GOLD 1: variação mensal e índice base 100 por insumo -----------------
# Índice base 100: preço do mês / preço do primeiro mês x 100.
# Se o índice está em 133, o preço subiu 33% desde a base.
spark.sql(f"""
CREATE OR REPLACE TABLE {T}.gold_variacao_mensal AS
SELECT
  data_referencia,
  insumo,
  categoria,
  peso_custo,
  preco,
  LAG(preco) OVER w                          AS preco_anterior,
  preco / LAG(preco) OVER w - 1              AS var_mensal,
  preco / FIRST_VALUE(preco) OVER w * 100    AS indice_base100
FROM {T}.silver_precos
WINDOW w AS (PARTITION BY insumo ORDER BY data_referencia)
""")

display(spark.table(f"{T}.gold_variacao_mensal")
        .filter("insumo = 'Café'").orderBy("data_referencia").limit(8))

# COMMAND ----------

# 6) GOLD 2: índice da cesta (inflação interna geral) ---------------------
# Média ponderada dos índices de cada insumo, usando o peso no custo total.
# É a mesma conta da linha "Cesta ponderada" da planilha.
spark.sql(f"""
CREATE OR REPLACE TABLE {T}.gold_indice_cesta AS
WITH cesta AS (
  SELECT data_referencia,
         SUM(peso_custo * indice_base100) / SUM(peso_custo) AS indice_cesta
  FROM {T}.gold_variacao_mensal
  GROUP BY data_referencia
)
SELECT
  data_referencia,
  indice_cesta,
  indice_cesta / LAG(indice_cesta)     OVER w - 1  AS var_mensal,
  indice_cesta / LAG(indice_cesta, 12) OVER w - 1  AS var_12m,
  indice_cesta / 100 - 1                           AS var_acumulada
FROM cesta
WINDOW w AS (ORDER BY data_referencia)
""")

display(spark.table(f"{T}.gold_indice_cesta").orderBy(F.col("data_referencia").desc()).limit(6))

# COMMAND ----------

# 7) GOLD 3: índice por categoria -----------------------------------------
# Igual à cesta, mas agrupando também por categoria.
spark.sql(f"""
CREATE OR REPLACE TABLE {T}.gold_indice_categoria AS
WITH cat AS (
  SELECT data_referencia, categoria,
         SUM(peso_custo * indice_base100) / SUM(peso_custo) AS indice
  FROM {T}.gold_variacao_mensal
  GROUP BY data_referencia, categoria
)
SELECT
  data_referencia,
  categoria,
  indice,
  indice / LAG(indice, 12) OVER w - 1  AS var_12m,
  indice / 100 - 1                     AS var_acumulada
FROM cat
WINDOW w AS (PARTITION BY categoria ORDER BY data_referencia)
""")

display(spark.sql(f"""
  SELECT categoria, ROUND(var_acumulada*100, 1) AS var_acumulada_pct, ROUND(var_12m*100, 1) AS var_12m_pct
  FROM {T}.gold_indice_categoria
  WHERE data_referencia = (SELECT MAX(data_referencia) FROM {T}.gold_indice_categoria)
  ORDER BY var_acumulada DESC
"""))

# COMMAND ----------

# 8) GOLD 4: ranking dos insumos ------------------------------------------
# Aqui usamos CTEs (WITH ...): etapas nomeadas que deixam a consulta legível.
#   base    -> numera as linhas de cada insumo do mais antigo e do mais recente
#   pivo    -> pega o preço inicial, atual, de 3 e de 12 meses atrás
#   metricas-> calcula as variações
#   final   -> aplica o alerta e o ranking
# rn_desc = 1 é o mês mais recente; 4 é 3 meses antes; 13 é 12 meses antes.
spark.sql(f"""
CREATE OR REPLACE TABLE {T}.gold_ranking_insumos AS
WITH base AS (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY insumo ORDER BY data_referencia ASC)  AS rn_asc,
         ROW_NUMBER() OVER (PARTITION BY insumo ORDER BY data_referencia DESC) AS rn_desc
  FROM {T}.silver_precos
),
pivo AS (
  SELECT insumo, categoria, unidade, peso_custo,
         MAX(CASE WHEN rn_asc  = 1  THEN preco END) AS preco_inicial,
         MAX(CASE WHEN rn_desc = 1  THEN preco END) AS preco_atual,
         MAX(CASE WHEN rn_desc = 4  THEN preco END) AS preco_3m,
         MAX(CASE WHEN rn_desc = 13 THEN preco END) AS preco_12m,
         COUNT(*) - 1                               AS n_meses
  FROM base
  GROUP BY insumo, categoria, unidade, peso_custo
),
metricas AS (
  SELECT *,
         preco_atual / preco_inicial - 1                      AS var_acumulada,
         preco_atual / preco_3m - 1                           AS var_3m,
         preco_atual / preco_12m - 1                          AS var_12m,
         POWER(preco_atual / preco_inicial, 12.0 / n_meses) - 1 AS media_anual_composta
  FROM pivo
)
SELECT *,
       peso_custo * var_acumulada                             AS contribuicao_cesta,
       CASE WHEN var_12m >= {LIMITE_ALERTA} THEN 'ALERTA' ELSE 'Ok' END AS situacao,
       RANK() OVER (ORDER BY var_acumulada DESC)              AS ranking
FROM metricas
""")

display(spark.sql(f"""
  SELECT ranking, insumo, categoria,
         ROUND(var_acumulada*100, 1) AS acumulada_pct,
         ROUND(var_12m*100, 1)       AS var_12m_pct,
         situacao
  FROM {T}.gold_ranking_insumos
  ORDER BY ranking
"""))

# COMMAND ----------

# 9) GOLD 5: inflação anual da cesta (dez a dez) --------------------------
# Pegamos só os meses de dezembro e comparamos cada um com o dezembro anterior.
spark.sql(f"""
CREATE OR REPLACE TABLE {T}.gold_inflacao_anual AS
WITH dezembros AS (
  SELECT YEAR(data_referencia) AS ano, indice_cesta
  FROM {T}.gold_indice_cesta
  WHERE MONTH(data_referencia) = 12
),
calc AS (
  SELECT ano, indice_cesta / LAG(indice_cesta) OVER (ORDER BY ano) - 1 AS inflacao_anual
  FROM dezembros
)
SELECT ano, inflacao_anual FROM calc WHERE inflacao_anual IS NOT NULL
""")

display(spark.table(f"{T}.gold_inflacao_anual").orderBy("ano"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência com a planilha
# MAGIC
# MAGIC Todo pipeline novo deve ser **reconciliado** com uma fonte conhecida. Como estamos usando os mesmos dados fictícios da planilha, os resultados precisam bater:
# MAGIC
# MAGIC | Métrica | Valor esperado |
# MAGIC |---|---|
# MAGIC | Inflação acumulada da cesta | 33,0% |
# MAGIC | Inflação dos últimos 12 meses | 6,1% |
# MAGIC | Inflação 2023 / 2024 / 2025 / 2026 | 2,9% / 11,2% / 9,5% / 6,1% |
# MAGIC | Insumo que mais subiu | Café, +112,6% |
# MAGIC
# MAGIC *(Valem só para o CSV de exemplo. Com seus dados reais, os números serão outros.)*

# COMMAND ----------

# 10) CONFERÊNCIA ---------------------------------------------------------
def perto(valor, esperado, tol=0.0006):
    return abs(valor - esperado) <= tol

ult = (spark.table(f"{T}.gold_indice_cesta")
       .orderBy(F.col("data_referencia").desc()).first())
anual = {r["ano"]: r["inflacao_anual"]
         for r in spark.table(f"{T}.gold_inflacao_anual").collect()}
topo = (spark.table(f"{T}.gold_ranking_insumos").filter("ranking = 1").first())

checagens = {
    "Acumulada da cesta = 33,0%":    perto(ult["var_acumulada"], 0.3304),
    "Últimos 12 meses = 6,1%":       perto(ult["var_12m"], 0.0613),
    "Inflação 2023 = 2,9%":          perto(anual[2023], 0.0293),
    "Inflação 2024 = 11,2%":         perto(anual[2024], 0.1122),
    "Inflação 2025 = 9,5%":          perto(anual[2025], 0.0950),
    "Inflação 2026 = 6,1%":          perto(anual[2026], 0.0613),
    "Maior alta é o Café (+112,6%)": topo["insumo"] == "Café" and perto(topo["var_acumulada"], 1.1256),
}
for nome, ok in checagens.items():
    print("OK  " if ok else "ERRO", nome)

assert all(checagens.values()), "Alguma métrica não bateu com a planilha!"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bônus: recursos do Delta Lake
# MAGIC
# MAGIC Todas as tabelas que criamos são **Delta**. Isso dá, sem esforço extra:
# MAGIC - **Histórico** de cada alteração (quem, quando, o quê);
# MAGIC - **Time travel**: consultar a tabela como ela era antes;
# MAGIC - **Transações ACID**: ou a escrita termina inteira ou não acontece.

# COMMAND ----------

# 11) DELTA: histórico e time travel --------------------------------------
# Cada vez que você roda uma célula "CREATE OR REPLACE", nasce uma nova versão.
display(spark.sql(f"DESCRIBE HISTORY {T}.gold_ranking_insumos"))

# Consultar a versão 0 (a primeira) da tabela:
display(spark.sql(f"SELECT * FROM {T}.gold_ranking_insumos VERSION AS OF 0 LIMIT 5"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dashboard no Databricks (AI/BI Dashboards)
# MAGIC
# MAGIC As tabelas gold já estão prontas para virar visuais. Passo a passo:
# MAGIC
# MAGIC 1. Menu lateral > **Dashboards** > **Create dashboard**.
# MAGIC 2. Aba **Data** > **Create from SQL**. Crie estes *datasets* (um por consulta; troque `workspace.inflacao_interna` se usou outro nome):
# MAGIC
# MAGIC **Dataset `kpis`** (cartões do topo)
# MAGIC ```sql
# MAGIC SELECT var_acumulada, var_12m,
# MAGIC        POWER(1 + var_acumulada, 12.0 / (SELECT COUNT(*) - 1 FROM workspace.inflacao_interna.gold_indice_cesta)) - 1 AS media_anual
# MAGIC FROM workspace.inflacao_interna.gold_indice_cesta
# MAGIC ORDER BY data_referencia DESC LIMIT 1
# MAGIC ```
# MAGIC
# MAGIC **Dataset `indice_cesta`** (gráfico de linha)
# MAGIC ```sql
# MAGIC SELECT data_referencia, indice_cesta FROM workspace.inflacao_interna.gold_indice_cesta ORDER BY data_referencia
# MAGIC ```
# MAGIC
# MAGIC **Dataset `ranking`** (tabela e barras)
# MAGIC ```sql
# MAGIC SELECT ranking, insumo, categoria, var_acumulada, var_12m, situacao
# MAGIC FROM workspace.inflacao_interna.gold_ranking_insumos ORDER BY ranking
# MAGIC ```
# MAGIC
# MAGIC **Dataset `por_ano`** (colunas)
# MAGIC ```sql
# MAGIC SELECT CAST(ano AS STRING) AS ano, inflacao_anual FROM workspace.inflacao_interna.gold_inflacao_anual ORDER BY ano
# MAGIC ```
# MAGIC
# MAGIC **Dataset `categorias`** (barras por categoria)
# MAGIC ```sql
# MAGIC SELECT categoria, var_acumulada, var_12m
# MAGIC FROM workspace.inflacao_interna.gold_indice_categoria
# MAGIC WHERE data_referencia = (SELECT MAX(data_referencia) FROM workspace.inflacao_interna.gold_indice_categoria)
# MAGIC ORDER BY var_acumulada DESC
# MAGIC ```
# MAGIC
# MAGIC 3. Aba **Canvas** > **Add a visualization** e monte os visuais:
# MAGIC    - 3 *Counters* com `kpis` (acumulada, 12 meses, média anual), formatados como percentual;
# MAGIC    - *Line* com `indice_cesta` (x = `data_referencia`, y = `indice_cesta`);
# MAGIC    - *Bar* com `por_ano` (x = `ano`, y = `inflacao_anual`);
# MAGIC    - *Bar* com `categorias` (x = `categoria`, y = `var_acumulada`);
# MAGIC    - *Table* com `ranking` (use o *Top 10* ordenando por `ranking`).
# MAGIC 4. Clique em **Publish** e compartilhe o link com o gerente.
# MAGIC
# MAGIC > Dica: no ranking, formate `var_acumulada` e `var_12m` como porcentagem e pinte `situacao = 'ALERTA'` de vermelho.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Atualização automática (Job)
# MAGIC
# MAGIC Para recalcular tudo todo mês sem abrir o notebook:
# MAGIC 1. Menu lateral > **Jobs & Pipelines** > **Create** > **Job**.
# MAGIC 2. Adicione uma tarefa do tipo **Notebook** apontando para este notebook.
# MAGIC 3. Em **Schedule**, escolha mensal (por exemplo, dia 5, às 07:00, fuso de São Paulo).
# MAGIC 4. Todo mês: suba o CSV atualizado no volume com o mesmo nome e o job reconstrói bronze, silver, gold e o dashboard.
# MAGIC
# MAGIC ## Exercícios para fixar
# MAGIC 1. Mude `LIMITE_ALERTA` para `0.15`, rode a célula 8 e veja quantos insumos viram ALERTA.
# MAGIC 2. Crie uma tabela gold com a **maior alta mensal** de cada insumo (dica: `MAX(var_mensal)` com `GROUP BY insumo`).
# MAGIC 3. Troque o `overwrite` da bronze por `append` e pense: que problema isso criaria? (resposta: duplicatas, e por isso a silver usa `dropDuplicates`).
# MAGIC 4. Troque o CSV pelos seus preços reais, mantendo as mesmas colunas, e rode tudo de novo.
# MAGIC
# MAGIC ## Próximos passos do seu estudo
# MAGIC - Transformar as camadas em **Lakeflow Spark Declarative Pipelines** (o antigo Delta Live Tables).
# MAGIC - Fazer a camada gold com **dbt** (que você já estuda) rodando sobre o Databricks.
# MAGIC - Usar o **Auto Loader** para ingerir CSVs novos automaticamente assim que chegarem ao volume.
