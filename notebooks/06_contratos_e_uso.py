# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Ato 2 · Contrato vigente e uso no ano
# MAGIC
# MAGIC - **`gold_contrato`**: plano atual e status de cada beneficiário, vindos **só do faturamento** (fonte da verdade).
# MAGIC   O plano informado pelo app e pela adesão fica registrado como divergência, não como verdade.
# MAGIC - **`gold_atendimento`**: cada atendimento ligado ao golden record (por CPF válido; sem CPF, por nome + nascimento).
# MAGIC - **`gold_uso_anual`**: quantos procedimentos de cada tipo o beneficiário já usou no ano (necessário para limites anuais).

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

silver = ler("silver_cadastro_fontes")
xref = ler("gold_xref_beneficiario")
golden = ler("gold_beneficiario")

contrato = (silver.filter(F.col("fonte") == "ERP").join(xref.select("id_registro", "id_beneficiario"), "id_registro")
            .select("id_beneficiario", F.col("id_origem").alias("id_cliente_erp"),
                    F.col("plano_informado").alias("plano"), F.col("data_inicio_plano"),
                    "status_contrato", "data_cancelamento")
            .withColumn("contrato_ativo_na_referencia",
                        (F.col("status_contrato") == "ATIVO")
                        | (F.col("data_cancelamento") > F.lit(DATA_REFERENCIA)))
            .withColumn("dias_no_plano_atual", F.datediff(F.lit(DATA_REFERENCIA), "data_inicio_plano")))

contrato = salvar(contrato, "gold_contrato", "Gold - contrato vigente por beneficiario (fonte: faturamento)")

# Beneficiário com mais de um contrato no ERP indica falha de MDM: a regra de qualidade (notebook 07) acompanha isso
display(contrato.groupBy("id_beneficiario").count().filter("count > 1"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Divergência de plano entre sistemas
# MAGIC Quanto da base o app e a adesão mostram com plano diferente do faturamento? É exatamente o tipo de
# MAGIC informação que confunde uma IA alimentada com dado cru.

# COMMAND ----------

divergencias = (silver.filter(F.col("fonte") != "ERP")
                .join(xref.select("id_registro", "id_beneficiario"), "id_registro")
                .join(contrato.select("id_beneficiario", F.col("plano").alias("plano_faturamento")), "id_beneficiario")
                .select("id_beneficiario", "fonte", "id_origem", "plano_informado", "plano_faturamento")
                .withColumn("divergente", F.col("plano_informado") != F.col("plano_faturamento")))
divergencias = salvar(divergencias, "gold_divergencia_plano",
                      "Gold - plano informado por app/adesao comparado ao faturamento")
display(divergencias.groupBy("fonte").agg(
    F.count("*").alias("registros"),
    F.round(100 * F.avg(F.col("divergente").cast("int")), 1).alias("pct_plano_divergente")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Atendimentos ligados ao golden record

# COMMAND ----------

at = ler("silver_atendimentos")

por_cpf = (at.filter("cpf_valido").join(golden.select("id_beneficiario", "cpf"), "cpf")
           .select("id_atendimento", "id_beneficiario", F.lit("cpf").alias("metodo_vinculo")))

# Sem CPF válido: nome + nascimento, aceitando só quando há exatamente um golden record com essa chave
chave_unica = (golden.groupBy("nome_match", "data_nascimento")
               .agg(F.count("*").alias("n"), F.first("id_beneficiario").alias("id_beneficiario"))
               .filter("n = 1").drop("n"))
por_nome = (at.join(por_cpf.select("id_atendimento"), "id_atendimento", "left_anti")
            .join(chave_unica, ["nome_match", "data_nascimento"])
            .select("id_atendimento", "id_beneficiario", F.lit("nome_nascimento").alias("metodo_vinculo")))

vinculos = por_cpf.unionByName(por_nome)
gold_at = (at.join(vinculos, "id_atendimento", "left")
           .select("id_atendimento", "id_beneficiario", "metodo_vinculo", "data_atendimento",
                   "procedimento_codigo", "procedimento_original", "dentista"))
gold_at = salvar(gold_at, "gold_atendimento", "Gold - atendimentos vinculados ao golden record")
display(gold_at.groupBy("metodo_vinculo").count())

# COMMAND ----------

uso = (gold_at.filter("id_beneficiario IS NOT NULL")
       .groupBy("id_beneficiario", F.year("data_atendimento").alias("ano"), "procedimento_codigo")
       .agg(F.count("*").alias("quantidade")))
salvar(uso, "gold_uso_anual", "Gold - quantidade de procedimentos por beneficiario, ano e tipo")
