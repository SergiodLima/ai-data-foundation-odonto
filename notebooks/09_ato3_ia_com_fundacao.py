# Databricks notebook source
# MAGIC %md
# MAGIC # 09 · Ato 3: a IA com fundação de dados
# MAGIC
# MAGIC Mesmas 60 perguntas, mesmo modelo, mesmas instruções e mesma avaliação do ato 1.
# MAGIC **Só muda de onde vem o contexto:** agora ele sai das views governadas do notebook 08.
# MAGIC
# MAGIC Dois cenários, para separar o efeito de cada parte da fundação:
# MAGIC
# MAGIC | Cenário | Contexto entregue à IA |
# MAGIC |---|---|
# MAGIC | **3a · fatos governados** | golden record + contrato vigente + regra vigente + uso no ano + trecho do regulamento vigente. A IA ainda faz a conta da carência. |
# MAGIC | **3b · fatos + cálculos** | tudo do 3a **mais** os cálculos feitos no pipeline (dias de carência restantes, limite atingido, contrato ativo). A IA só interpreta e responde. |
# MAGIC
# MAGIC A identificação do beneficiário usa nome + data de nascimento. No ato 1 isso não era confiável:
# MAGIC a data estava em formatos diferentes em cada sistema. No golden record, ela é uma chave segura.
# MAGIC
# MAGIC Este notebook não lê o gabarito para montar o contexto, só para avaliar no final.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

perguntas = (ler("perguntas_atendimento")
             .withColumn("nome_match", col_nome_match(F.col("nome")))
             .withColumn("data_nascimento", F.col("data_nascimento").cast("date")))

benef = spark.table(tabela("vw_ia_beneficiario_contrato"))
regras = spark.table(tabela("vw_ia_regras_vigentes"))
uso = spark.table(tabela("vw_ia_uso_ano_corrente"))
docs = spark.table(tabela("vw_ia_documentos_vigentes"))

# 1. Quem é o beneficiário? Só aceita quando a chave aponta para exatamente um golden record.
candidatos = perguntas.join(benef.withColumnRenamed("nome", "nome_cadastro"), ["nome_match", "data_nascimento"], "left")
qtd_candidatos = candidatos.groupBy("pergunta_id").agg(F.count("id_beneficiario").alias("candidatos"))
identificados = (candidatos.join(qtd_candidatos, "pergunta_id")
                 .withColumn("identificado", F.col("candidatos") == 1))
display(identificados.groupBy("candidatos").agg(F.countDistinct("pergunta_id").alias("perguntas")))

# 2. Regra vigente, uso no ano e trecho do regulamento vigente para o plano e o procedimento
contexto = (identificados
            .join(regras, ["plano", "procedimento_codigo"], "left")
            .join(uso, ["id_beneficiario", "procedimento_codigo"], "left")
            .join(docs.select("plano", "procedimento_codigo", "texto_para_ia"), ["plano", "procedimento_codigo"], "left")
            .withColumn("uso_no_ano", F.coalesce("quantidade", F.lit(0)))
            # 3. Cálculos determinísticos (usados só no cenário 3b)
            .withColumn("calc_limite_atingido",
                        F.col("limite_anual").isNotNull() & (F.col("uso_no_ano") >= F.col("limite_anual")))
            .withColumn("calc_coberto", F.col("contrato_ativo_na_referencia") & F.col("coberto") & ~F.col("calc_limite_atingido"))
            .withColumn("calc_dias_carencia_restantes",
                        F.when(F.col("calc_coberto"),
                               F.greatest(F.lit(0), F.col("carencia_dias") - F.col("dias_no_plano_atual")))
                         .otherwise(F.lit(0)))
            # beneficiário ambíguo gera uma linha por candidato; o contexto dirá "não identificado"
            .dropDuplicates(["pergunta_id"]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Montagem do contexto

# COMMAND ----------

def fmt_data(d):
    return d.strftime("%d/%m/%Y") if d else "não se aplica"


def sim_nao(v):
    return "sim" if v else "não"


def bloco_fatos(r):
    if not r["identificado"]:
        return ("Contexto - beneficiário: NÃO identificado com segurança "
                f"({r['candidatos']} cadastros encontrados para este nome e nascimento).")
    limite = f"{int(r['limite_anual'])} por ano civil" if r["limite_anual"] else "sem limite anual"
    carencia = f"{int(r['carencia_dias'])} dias" if r["carencia_dias"] is not None else "não se aplica"
    return "\n".join([
        "Contexto - beneficiário (cadastro único, consolidado):",
        f"- Nome: {r['nome_cadastro']} | Nascimento: {fmt_data(r['data_nascimento'])}",
        f"- Plano atual: {r['plano']} | Início do plano atual: {fmt_data(r['data_inicio_plano'])}",
        f"- Status do contrato: {r['status_contrato']} | Data de cancelamento: {fmt_data(r['data_cancelamento'])}",
        "",
        f"Contexto - regra vigente (regulamento {r['plano']}, versão {r['versao']}) para {r['procedimento_codigo']}:",
        f"- Coberto pelo plano: {sim_nao(r['coberto'])} | Carência: {carencia} | Limite: {limite}",
        f"- Procedimentos deste tipo já realizados em {DATA_REFERENCIA.year}: {int(r['uso_no_ano'])}",
        "",
        "Contexto - trecho do regulamento vigente:",
        r["texto_para_ia"] or "(sem trecho)",
    ])


def bloco_calculos(r):
    if not r["identificado"]:
        return ""
    return "\n".join([
        "",
        "",
        "Contexto - cálculos já feitos pelo sistema (confiáveis):",
        f"- Contrato ativo hoje: {sim_nao(r['contrato_ativo_na_referencia'])}",
        f"- Dias desde o início do plano atual: {int(r['dias_no_plano_atual'])}",
        f"- Limite anual atingido: {sim_nao(r['calc_limite_atingido'])}",
        f"- Coberto (plano cobre, contrato ativo e limite não atingido; carência não altera): {sim_nao(r['calc_coberto'])}",
        f"- Dias de carência restantes: {int(r['calc_dias_carencia_restantes'])}",
    ])


linhas = contexto.toPandas().to_dict("records")
prompts = []
for r in linhas:
    r = {k: (None if (v is not None and v != v) else v) for k, v in r.items()}   # NaN -> None
    fatos = bloco_fatos(r)
    prompts.append((r["pergunta_id"], "ato3a_fatos_governados", montar_prompt_final(r["pergunta"], fatos)))
    prompts.append((r["pergunta_id"], "ato3b_fatos_e_calculos",
                    montar_prompt_final(r["pergunta"], fatos + bloco_calculos(r))))

df_prompts = spark.createDataFrame(prompts, "pergunta_id string, cenario string, prompt string")
exemplo = [p for p in prompts if p[1] == "ato3b_fatos_e_calculos"][0][2]
print(f"{len(prompts)} prompts\n\nExemplo (3b):\n{exemplo}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chamada à IA e avaliação

# COMMAND ----------

if df_prompts.count() > MAX_CHAMADAS_IA:
    print(f"Aviso: {df_prompts.count()} prompts e MAX_CHAMADAS_IA = {MAX_CHAMADAS_IA}. Aumente o limite no 00_config.")

respostas = salvar(perguntar_ia(df_prompts), "ato3_respostas", "Ato 3 - respostas da IA usando a fundacao de dados")
avaliacao, resumo = avaliar(respostas)
salvar(resumo, "ato3_metricas", "Ato 3 - taxa de acerto da IA por cenario e tipo de caso")
imprimir_tabela_markdown(resumo)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Comparativo: ato 1 x ato 3

# COMMAND ----------

comparativo = (ler("ato1_metricas").unionByName(ler("ato3_metricas"))
               .groupBy("tipo_caso").pivot("cenario", ["ato1_sem_fundacao", "ato3a_fatos_governados", "ato3b_fatos_e_calculos"])
               .agg(F.first("pct_resposta_certa")))
comparativo = salvar(comparativo, "comparativo_atos", "Comparativo de acerto da IA: sem fundacao x com fundacao")
display(comparativo)

print("| Tipo de caso | Ato 1 · sem fundação | Ato 3a · fatos governados | Ato 3b · fatos + cálculos |")
print("|---|---|---|---|")
for l in comparativo.orderBy(F.col("tipo_caso") == "TOTAL", "tipo_caso").collect():
    print(f"| {l.tipo_caso} | {l.ato1_sem_fundacao}% | {l.ato3a_fatos_governados}% | {l.ato3b_fatos_e_calculos}% |")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Onde a IA ainda errou com a fundação
# MAGIC Se o 3a erra e o 3b acerta, o problema era a conta, não o dado: é o argumento para manter cálculo em código.

# COMMAND ----------

display(avaliacao.filter(~F.col("acertou_tudo"))
        .select("cenario", "pergunta_id", "tipo_caso", "situacao_certa", "coberto_certo", "dias_carencia_certo",
                "coberto_ia", "dias_carencia_ia", "justificativa_ia")
        .orderBy("pergunta_id", "cenario"))
