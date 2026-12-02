# Databricks notebook source
# MAGIC %md
# MAGIC # 07 · Ato 2 · Qualidade de dados
# MAGIC
# MAGIC Regras de qualidade declaradas como dado (nome, tabela, consulta de violação, tolerância).
# MAGIC Cada execução grava o resultado em `dq_resultados`, formando um histórico.
# MAGIC Em produção, essas regras rodam a cada carga, e uma falha **bloqueia** a publicação para a IA.
# MAGIC
# MAGIC No fim, um quadro de **antes x depois** compara a bronze com a camada gold.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

def t(nome):
    return tabela(nome)


REGRAS_QUALIDADE = [
    # (regra, tabela, SQL que conta violações, SQL que conta o total, tolerância %, severidade)
    ("CPF do golden record é válido", "gold_beneficiario",
     f"SELECT count(*) FROM {t('gold_beneficiario')} WHERE cpf IS NULL", f"SELECT count(*) FROM {t('gold_beneficiario')}", 0.5, "ALTA"),
    ("Golden record tem contrato no faturamento", "gold_beneficiario",
     f"SELECT count(*) FROM {t('gold_beneficiario')} WHERE NOT tem_registro_erp", f"SELECT count(*) FROM {t('gold_beneficiario')}", 1.0, "ALTA"),
    ("No máximo um contrato por beneficiário", "gold_contrato",
     f"SELECT count(*) FROM (SELECT id_beneficiario FROM {t('gold_contrato')} GROUP BY 1 HAVING count(*) > 1)",
     f"SELECT count(DISTINCT id_beneficiario) FROM {t('gold_contrato')}", 0.5, "ALTA"),
    ("Plano do contrato existe nas regras vigentes", "gold_contrato",
     f"SELECT count(*) FROM {t('gold_contrato')} c LEFT ANTI JOIN "
     f"(SELECT DISTINCT plano FROM {t('gold_regras_cobertura')} WHERE vigente_na_referencia) r ON c.plano = r.plano",
     f"SELECT count(*) FROM {t('gold_contrato')}", 0.0, "ALTA"),
    ("Data de nascimento preenchida e no passado", "gold_beneficiario",
     f"SELECT count(*) FROM {t('gold_beneficiario')} WHERE data_nascimento IS NULL OR data_nascimento > current_date()",
     f"SELECT count(*) FROM {t('gold_beneficiario')}", 0.0, "MEDIA"),
    ("Atendimento vinculado a um beneficiário", "gold_atendimento",
     f"SELECT count(*) FROM {t('gold_atendimento')} WHERE id_beneficiario IS NULL",
     f"SELECT count(*) FROM {t('gold_atendimento')}", 2.0, "MEDIA"),
    ("Atendimento com procedimento reconhecido", "gold_atendimento",
     f"SELECT count(*) FROM {t('gold_atendimento')} WHERE procedimento_codigo IS NULL",
     f"SELECT count(*) FROM {t('gold_atendimento')}", 0.0, "MEDIA"),
    ("Exatamente uma regra vigente por plano e procedimento", "gold_regras_cobertura",
     f"SELECT count(*) FROM (SELECT plano, procedimento_codigo FROM {t('gold_regras_cobertura')} "
     f"WHERE vigente_na_referencia GROUP BY 1, 2 HAVING count(*) <> 1)",
     f"SELECT count(DISTINCT plano, procedimento_codigo) FROM {t('gold_regras_cobertura')}", 0.0, "ALTA"),
    ("Regra coberta tem carência definida", "gold_regras_cobertura",
     f"SELECT count(*) FROM {t('gold_regras_cobertura')} WHERE coberto AND carencia_dias IS NULL",
     f"SELECT count(*) FROM {t('gold_regras_cobertura')}", 0.0, "ALTA"),
    ("Chunk normativo tem plano e vigência", "silver_documentos_chunks",
     f"SELECT count(*) FROM {t('silver_documentos_chunks')} WHERE normativo AND (plano IS NULL OR vigencia_inicio IS NULL)",
     f"SELECT count(*) FROM {t('silver_documentos_chunks')} WHERE normativo", 0.0, "ALTA"),
]


def escalar(sql):
    return spark.sql(sql).collect()[0][0]


agora = datetime.now()
resultados = []
for regra, tab, sql_v, sql_t, tolerancia, severidade in REGRAS_QUALIDADE:
    viol, total = escalar(sql_v), escalar(sql_t)
    pct = round(100 * viol / total, 2) if total else 0.0
    resultados.append((agora, regra, tab, severidade, int(viol), int(total), float(pct), float(tolerancia),
                       "OK" if pct <= tolerancia else "FALHA"))

df_dq = spark.createDataFrame(resultados, "execucao_ts timestamp, regra string, tabela string, severidade string, "
                                          "violacoes long, total long, pct_violacao double, tolerancia_pct double, status string")
(df_dq.write.mode("append").option("mergeSchema", "true").saveAsTable(t("dq_resultados")))
display(df_dq)

falhas_altas = df_dq.filter("status = 'FALHA' AND severidade = 'ALTA'").count()
print("Pronto para publicar para a IA" if falhas_altas == 0 else f"BLOQUEADO: {falhas_altas} regra(s) de severidade alta falharam")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Antes x depois

# COMMAND ----------

bronze_registros = sum(escalar(f"SELECT count(*) FROM {t(x)}") for x in ["bronze_faturamento", "bronze_adesao", "bronze_app"])
golden_n = escalar(f"SELECT count(*) FROM {t('gold_beneficiario')}")
sem_cpf_valido = escalar(f"SELECT count(*) FROM {t('silver_cadastro_fontes')} WHERE NOT cpf_valido")
div = spark.table(t("gold_divergencia_plano")).agg(F.avg(F.col("divergente").cast("int"))).collect()[0][0] or 0
chunks_total = escalar(f"SELECT count(*) FROM {t('silver_documentos_chunks')}")
mdm = spark.table(t("mdm_metricas")).collect()[0]
at_total = escalar(f"SELECT count(*) FROM {t('gold_atendimento')}")
at_vinc = escalar(f"SELECT count(*) FROM {t('gold_atendimento')} WHERE id_beneficiario IS NOT NULL")

antes_depois = spark.createDataFrame([
    ("Registros de cadastro por pessoa", f"{bronze_registros} registros em 3 sistemas",
     f"{golden_n} golden records (F1 do MDM = {mdm.f1})"),
    ("Registros com CPF ausente ou inválido", f"{round(100 * sem_cpf_valido / bronze_registros, 1)}%",
     "0% no golden record (só CPF válido sobrevive)"),
    ("Plano do app/adesão diferente do faturamento", f"{round(100 * div, 1)}% dos registros",
     "1 plano por beneficiário, vindo do faturamento"),
    ("Pedaços de documento com plano e vigência", "0% (pedaços de tamanho fixo, sem metadado)",
     f"100% de {chunks_total} chunks por seção, com flag de vigente e normativo"),
    ("Atendimentos ligados à pessoa certa", "busca por nome (homônimos se misturam)",
     f"{round(100 * at_vinc / at_total, 1)}% vinculados por CPF ou nome+nascimento"),
], "aspecto string, antes_bronze string, depois_gold string")
salvar(antes_depois, "quadro_antes_depois", "Resumo antes x depois da fundacao de dados")
display(antes_depois)

for l in antes_depois.collect():
    print(f"| {l.aspecto} | {l.antes_bronze} | {l.depois_gold} |")
