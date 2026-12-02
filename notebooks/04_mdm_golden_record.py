# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Ato 2 · MDM: um beneficiário, um golden record
# MAGIC
# MAGIC Versão compacta do pipeline do case [mdm-dedup-ia-databricks](https://github.com/SergiodLima/mdm-dedup-ia-databricks):
# MAGIC
# MAGIC 1. **Regra determinística:** mesmo CPF válido = mesma pessoa.
# MAGIC 2. **Blocking + score:** candidatos que compartilham (fonema do primeiro nome + último sobrenome) ou data de nascimento
# MAGIC    recebem um score ponderado (nome 0,45 · nascimento 0,30 · e-mail 0,15 · telefone 0,10).
# MAGIC    CPFs válidos e **diferentes** vetam o par (é isso que separa homônimos).
# MAGIC 3. **Clusters** (componentes conexos) e **sobrevivência**: cada campo do golden record vem da fonte mais confiável para ele.
# MAGIC
# MAGIC Aqui não usamos LLM no MDM: o foco deste case é o que vem depois. No case anterior, a IA julga só os pares ambíguos.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

s = (ler("silver_cadastro_fontes")
     .withColumn("bloco_nome", F.concat_ws("|", F.soundex("primeiro_nome"), F.col("ultimo_nome")))
     .withColumn("bloco_nasc", F.col("data_nascimento").cast("string")))

cols = ["id_registro", "fonte", "nome_match", "primeiro_nome", "ultimo_nome", "cpf", "cpf_valido",
        "data_nascimento", "email", "telefone_8", "bloco_nome", "bloco_nasc"]
a = s.select([F.col(c).alias(f"a_{c}") for c in cols])
b = s.select([F.col(c).alias(f"b_{c}") for c in cols])

# Camada 1: mesmo CPF válido
pares_cpf = (a.join(b, (F.col("a_cpf") == F.col("b_cpf")) & F.col("a_cpf_valido") & F.col("b_cpf_valido")
                    & (F.col("a_id_registro") < F.col("b_id_registro")))
             .select("a_id_registro", "b_id_registro").withColumn("camada", F.lit("1_cpf")).withColumn("score", F.lit(1.0)))

# Camada 2: blocking
candidatos = (a.join(b, (F.col("a_bloco_nome") == F.col("b_bloco_nome")) & (F.col("a_id_registro") < F.col("b_id_registro")))
              .unionByName(a.join(b, (F.col("a_bloco_nasc") == F.col("b_bloco_nasc"))
                                  & (F.col("a_id_registro") < F.col("b_id_registro"))))
              .dropDuplicates(["a_id_registro", "b_id_registro"]))


def sim(x, y):
    """Similaridade 0-1 baseada em distância de Levenshtein."""
    return F.when(x.isNull() | y.isNull(), F.lit(0.0)).otherwise(
        1 - F.levenshtein(x, y) / F.greatest(F.length(x), F.length(y), F.lit(1)))


nasc_invertida = F.date_format("a_data_nascimento", "yyyy-dd-MM") == F.date_format("b_data_nascimento", "yyyy-MM-dd")

pontuados = (candidatos
             .withColumn("sim_nome", F.greatest(sim(F.col("a_nome_match"), F.col("b_nome_match")),
                                                (sim(F.col("a_primeiro_nome"), F.col("b_primeiro_nome"))
                                                 + sim(F.col("a_ultimo_nome"), F.col("b_ultimo_nome"))) / 2))
             .withColumn("sim_nasc", F.when(F.col("a_data_nascimento") == F.col("b_data_nascimento"), 1.0)
                         .when(nasc_invertida, 0.8).otherwise(0.0))
             .withColumn("sim_email", F.when(F.col("a_email") == F.col("b_email"), 1.0).otherwise(0.0))
             .withColumn("sim_tel", F.when(F.col("a_telefone_8") == F.col("b_telefone_8"), 1.0).otherwise(0.0))
             .withColumn("score", F.round(0.45 * F.col("sim_nome") + 0.30 * F.col("sim_nasc")
                                          + 0.15 * F.col("sim_email") + 0.10 * F.col("sim_tel"), 4))
             .withColumn("veto_cpf", F.col("a_cpf_valido") & F.col("b_cpf_valido") & (F.col("a_cpf") != F.col("b_cpf"))))

pares_score = (pontuados.filter((F.col("score") >= LIMIAR_MATCH) & ~F.col("veto_cpf"))
               .select("a_id_registro", "b_id_registro", F.lit("2_score").alias("camada"), "score"))

pares = pares_cpf.unionByName(pares_score).dropDuplicates(["a_id_registro", "b_id_registro"])
pares = salvar(pares, "mdm_pares", "MDM - pares de registros considerados a mesma pessoa (camada e score)")
display(pares.groupBy("camada").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clusters (componentes conexos)
# MAGIC
# MAGIC Com alguns milhares de registros, resolver em Python (union-find) é simples e rápido.
# MAGIC Em volume de produção, a mesma etapa roda com GraphFrames ou propagação iterativa de rótulos em Spark.

# COMMAND ----------

ids = [r.id_registro for r in s.select("id_registro").collect()]
pai = {i: i for i in ids}


def raiz(x):
    while pai[x] != x:
        pai[x] = pai[pai[x]]
        x = pai[x]
    return x


for r in pares.select("a_id_registro", "b_id_registro").collect():
    ra, rb = raiz(r.a_id_registro), raiz(r.b_id_registro)
    if ra != rb:
        pai[max(ra, rb)] = min(ra, rb)

mapa = spark.createDataFrame([(i, raiz(i)) for i in ids], "id_registro string, cluster string")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sobrevivência: de onde vem cada campo do golden record
# MAGIC
# MAGIC | Campo | Regra |
# MAGIC |---|---|
# MAGIC | nome, nascimento | ERP (cadastro conferido no faturamento); senão adesão; senão app |
# MAGIC | CPF | primeiro CPF **válido** na ordem ERP → adesão → app |
# MAGIC | e-mail, telefone | app (o próprio beneficiário atualiza); senão adesão |

# COMMAND ----------

from pyspark.sql.window import Window

base = s.join(mapa, "id_registro").withColumn(
    "id_beneficiario", F.concat(F.lit("BEN-"), F.substring(F.sha2(F.col("cluster"), 256), 1, 10)))

prio_cadastro = F.when(F.col("fonte") == "ERP", 1).when(F.col("fonte") == "ADESAO", 2).otherwise(3)
prio_contato = F.when(F.col("fonte") == "APP", 1).when(F.col("fonte") == "ADESAO", 2).otherwise(3)


def melhor(coluna, prioridade, condicao=None):
    """Valor de 'coluna' vindo da fonte de maior prioridade (ignorando nulos)."""
    cond = F.col(coluna).isNotNull() if condicao is None else (F.col(coluna).isNotNull() & condicao)
    return F.min_by(F.when(cond, F.col(coluna)), F.when(cond, prioridade))


golden = (base.groupBy("id_beneficiario").agg(
    melhor("nome_norm", prio_cadastro).alias("nome"),
    melhor("nome_match", prio_cadastro).alias("nome_match"),
    melhor("data_nascimento", prio_cadastro).alias("data_nascimento"),
    melhor("cpf", prio_cadastro, F.col("cpf_valido")).alias("cpf"),
    melhor("email", prio_contato).alias("email"),
    melhor("telefone", prio_contato).alias("telefone"),
    F.count("*").alias("qtd_registros_origem"),
    F.array_sort(F.collect_set("fonte")).alias("fontes"),
    F.max((F.col("fonte") == "ERP").cast("int")).cast("boolean").alias("tem_registro_erp"),
))

golden = salvar(golden, "gold_beneficiario", "Gold - golden record do beneficiario (1 linha por pessoa)")
xref = salvar(base.select("id_beneficiario", "fonte", "id_origem", "id_registro"), "gold_xref_beneficiario",
              "Gold - de-para entre registros de origem e o golden record")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Avaliação contra o gabarito

# COMMAND ----------

from itertools import combinations

prev = xref.select("id_registro", "id_beneficiario").toPandas()
gab = ler("gabarito_registros").select(F.concat_ws(":", "fonte", "id_origem").alias("id_registro"), "pessoa_id").toPandas()


def pares_de(df, chave):
    out = set()
    for _, g in df.groupby(chave):
        out.update(combinations(sorted(g["id_registro"]), 2))
    return out


previstos, verdadeiros = pares_de(prev, "id_beneficiario"), pares_de(gab, "pessoa_id")
vp = len(previstos & verdadeiros)
precisao = vp / len(previstos) if previstos else 0
recall = vp / len(verdadeiros) if verdadeiros else 0
f1 = 2 * precisao * recall / (precisao + recall) if (precisao + recall) else 0
n_golden, n_pessoas = prev["id_beneficiario"].nunique(), gab["pessoa_id"].nunique()

metricas = spark.createDataFrame([(round(precisao, 4), round(recall, 4), round(f1, 4), n_golden, n_pessoas,
                                   len(prev), int(golden.filter(~F.col("tem_registro_erp")).count()))],
                                 "precisao double, recall double, f1 double, golden_records long, pessoas_reais long, "
                                 "registros_origem long, golden_sem_erp long")
salvar(metricas, "mdm_metricas", "MDM - precisao, recall e F1 contra o gabarito")
display(metricas)
