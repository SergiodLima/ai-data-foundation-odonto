# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Ato 2 · Silver: padronização
# MAGIC
# MAGIC Primeiro passo da fundação: colocar as três fontes de cadastro e os atendimentos na mesma língua.
# MAGIC
# MAGIC - Nome: maiúsculas, sem acento, sem pontuação; versão para comparação sem partículas (DE, DA, DOS...).
# MAGIC - CPF: só dígitos e **validação do dígito verificador** (CPF inválido não serve como chave).
# MAGIC - Datas: aceita `AAAA-MM-DD` e `DD/MM/AAAA`; marca datas com dia ≤ 12 vindas do app (podem estar invertidas).
# MAGIC - Telefone e e-mail: só dígitos / minúsculas.
# MAGIC - Procedimento: texto livre vira código (`implante`, `canal`...).

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

def padronizar(df, fonte, id_col, nome_col, cpf_col, nasc_col, email_col, tel_col, plano_col,
               inicio_plano_col=None, status_col=None, cancel_col=None):
    return df.select(
        F.lit(fonte).alias("fonte"),
        F.col(id_col).alias("id_origem"),
        F.concat_ws(":", F.lit(fonte), F.col(id_col)).alias("id_registro"),
        F.col(nome_col).alias("nome_original"),
        col_texto_norm(F.col(nome_col)).alias("nome_norm"),
        col_nome_match(F.col(nome_col)).alias("nome_match"),
        F.nullif(col_digitos(F.col(cpf_col)), F.lit("")).alias("cpf") if cpf_col else F.lit(None).cast("string").alias("cpf"),
        col_data(nasc_col).alias("data_nascimento"),
        F.lower(F.trim(F.col(email_col))).alias("email") if email_col else F.lit(None).cast("string").alias("email"),
        F.nullif(col_digitos(F.col(tel_col)), F.lit("")).alias("telefone") if tel_col else F.lit(None).cast("string").alias("telefone"),
        F.upper(F.trim(F.col(plano_col))).alias("plano_informado"),
        (col_data(inicio_plano_col) if inicio_plano_col else F.lit(None).cast("date")).alias("data_inicio_plano"),
        (F.upper(F.col(status_col)) if status_col else F.lit(None).cast("string")).alias("status_contrato"),
        (col_data(cancel_col) if cancel_col else F.lit(None).cast("date")).alias("data_cancelamento"),
    )


erp = padronizar(ler("bronze_faturamento"), "ERP", "id_cliente_erp", "nome_cliente", "cpf", "dt_nascimento",
                 None, None, "plano", "dt_inicio_plano", "status_contrato", "dt_cancelamento")
ades = padronizar(ler("bronze_adesao"), "ADESAO", "id_proposta", "nome_titular", "cpf_titular", "data_nascimento",
                  "email", "telefone", "plano_contratado")
app = padronizar(ler("bronze_app"), "APP", "id_usuario", "nome_usuario", "cpf", "data_nascimento",
                 "email", "celular", "plano_exibido")

silver = (erp.unionByName(ades).unionByName(app)
          .withColumn("cpf_valido", F.coalesce(udf_cpf_valido(F.col("cpf")), F.lit(False)))
          .withColumn("primeiro_nome", F.element_at(F.split("nome_match", " "), 1))
          .withColumn("ultimo_nome", F.element_at(F.split("nome_match", " "), -1))
          .withColumn("telefone_8", F.when(F.length("telefone") >= 8, F.substring("telefone", -8, 8)))
          .withColumn("nasc_pode_estar_invertida",
                      (F.col("fonte") == "APP") & (F.dayofmonth("data_nascimento") <= 12)))

silver = salvar(silver, "silver_cadastro_fontes",
                "Silver - cadastros das 3 fontes padronizados (nome, CPF validado, datas, contatos)")

display(silver.groupBy("fonte").agg(
    F.count("*").alias("registros"),
    F.round(100 * F.avg(F.col("cpf").isNull().cast("int")), 1).alias("pct_sem_cpf"),
    F.round(100 * F.avg((F.col("cpf").isNotNull() & ~F.col("cpf_valido")).cast("int")), 1).alias("pct_cpf_invalido"),
    F.round(100 * F.avg(F.col("data_nascimento").isNull().cast("int")), 1).alias("pct_sem_nascimento"),
))

# COMMAND ----------

atend = (ler("bronze_atendimentos").select(
    "id_atendimento",
    F.nullif(col_digitos(F.col("cpf_paciente")), F.lit("")).alias("cpf"),
    col_nome_match(F.col("nome_paciente")).alias("nome_match"),
    col_data("dt_nascimento_paciente").alias("data_nascimento"),
    col_data("dt_atendimento").alias("data_atendimento"),
    F.col("procedimento").alias("procedimento_original"),
    col_procedimento_codigo(F.col("procedimento")).alias("procedimento_codigo"),
    "dentista")
    .withColumn("cpf_valido", F.coalesce(udf_cpf_valido(F.col("cpf")), F.lit(False))))

atend = salvar(atend, "silver_atendimentos", "Silver - atendimentos padronizados com codigo de procedimento")
display(atend.groupBy("procedimento_codigo").count().orderBy(F.desc("count")))
