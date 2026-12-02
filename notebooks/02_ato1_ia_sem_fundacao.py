# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Ato 1: a IA sem fundação de dados
# MAGIC
# MAGIC Um assistente de atendimento responde perguntas de cobertura usando **os dados como estão hoje** (bronze),
# MAGIC do jeito que um protótipo de RAG costuma ser montado às pressas:
# MAGIC
# MAGIC - **Cadastro:** busca o beneficiário pelo nome (sem acento e sem diferença de maiúsculas) em todas as fontes e entrega tudo o que encontrar.
# MAGIC - **Atendimentos:** busca pelo nome do paciente.
# MAGIC - **Documentos:** divide os arquivos em pedaços de tamanho fixo e pega os 5 mais parecidos com a pergunta por palavra-chave.
# MAGIC
# MAGIC O modelo recebe uma instrução clara e a data de hoje. A mesma pergunta e o mesmo formato de resposta serão usados
# MAGIC no ato 3, com a fundação pronta. Assim a comparação fica justa: muda só a qualidade do dado.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import unicodedata


def chave_nome(s):
    s = "".join(ch for ch in unicodedata.normalize("NFD", s or "") if unicodedata.category(ch) != "Mn")
    return " ".join(s.lower().split())


perguntas = ler("perguntas_atendimento").select(
    "pergunta_id", "pergunta", "nome", "procedimento_codigo").toPandas()

fontes = {
    "faturamento": (ler("bronze_faturamento").toPandas(), "nome_cliente"),
    "adesao": (ler("bronze_adesao").toPandas(), "nome_titular"),
    "app": (ler("bronze_app").toPandas(), "nome_usuario"),
}
atend = ler("bronze_atendimentos").toPandas()
for df, col in fontes.values():
    df["_chave"] = df[col].map(chave_nome)
atend["_chave"] = atend["nome_paciente"].map(chave_nome)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Documentos "como vieram": pedaços de tamanho fixo, sem metadados

# COMMAND ----------

TAMANHO_PEDACO, SOBREPOSICAO, TOP_K = 500, 100, 5

pedacos = []
for nome_arq in sorted(os.listdir(caminho_volume())):
    with open(os.path.join(caminho_volume(), nome_arq), encoding="utf-8") as f:
        texto = f.read()
    passo = TAMANHO_PEDACO - SOBREPOSICAO
    for ini in range(0, max(1, len(texto) - SOBREPOSICAO), passo):
        pedacos.append({"documento": nome_arq, "texto": texto[ini:ini + TAMANHO_PEDACO]})
print(f"{len(pedacos)} pedaços de documento")

PALAVRAS_PROCEDIMENTO = {
    "limpeza": ["limpeza", "profilaxia"], "restauracao": ["restauracao"], "canal": ["canal", "endodontia"],
    "extracao": ["extracao"], "ortodontia": ["aparelho", "ortodontico"], "implante": ["implante"],
    "clareamento": ["clareamento"], "protese": ["protese"],
}


def buscar_pedacos(proc, planos_mencionados):
    termos = PALAVRAS_PROCEDIMENTO[proc] + [p.lower() for p in planos_mencionados]
    pontuados = []
    for p in pedacos:
        t = chave_nome(p["texto"])
        score = sum(t.count(termo) for termo in termos)
        if score:
            pontuados.append((score, p))
    pontuados.sort(key=lambda x: -x[0])
    return [p for _, p in pontuados[:TOP_K]]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Montagem do contexto e do prompt

# COMMAND ----------

def sem_nulos(reg):
    return {k: v for k, v in reg.items() if v is not None and v == v}   # v == v descarta NaN


def montar_prompt(linha):
    chave = chave_nome(linha["nome"])
    blocos, planos = [], set()
    for fonte, (df, _) in fontes.items():
        for reg in df[df["_chave"] == chave].drop(columns="_chave").to_dict("records"):
            reg = sem_nulos(reg)
            blocos.append(f"[{fonte}] {json.dumps(reg, ensure_ascii=False)}")
            for campo in ("plano", "plano_contratado", "plano_exibido"):
                if reg.get(campo):
                    planos.add(reg[campo])
    for reg in atend[atend["_chave"] == chave].drop(columns="_chave").to_dict("records"):
        blocos.append(f"[atendimentos] {json.dumps(sem_nulos(reg), ensure_ascii=False)}")
    docs = [f"[documento: {p['documento']}] {p['texto']}" for p in buscar_pedacos(linha["procedimento_codigo"], planos)]
    contexto = "\n".join(blocos) if blocos else "(nenhum registro encontrado)"
    texto_contexto = (f"Contexto - registros encontrados nos sistemas:\n{contexto}\n\n"
                      f"Contexto - trechos de documentos:\n" + "\n---\n".join(docs))
    return montar_prompt_final(linha["pergunta"], texto_contexto), len(blocos)


montados = perguntas.apply(montar_prompt, axis=1)
perguntas["prompt"] = [m[0] for m in montados]
perguntas["registros_no_contexto"] = [m[1] for m in montados]
print(perguntas["registros_no_contexto"].describe())
print("\nExemplo de prompt:\n", perguntas.loc[0, "prompt"][:2500])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chamada à IA e avaliação

# COMMAND ----------

df_prompts = (spark.createDataFrame(perguntas[["pergunta_id", "prompt", "registros_no_contexto"]])
              .withColumn("cenario", F.lit("ato1_sem_fundacao")))
respostas = salvar(perguntar_ia(df_prompts), "ato1_respostas", "Ato 1 - respostas da IA usando dados crus (bronze)")

# COMMAND ----------

avaliacao, resumo = avaliar(respostas)
salvar(resumo, "ato1_metricas", "Ato 1 - taxa de acerto da IA por tipo de caso")
imprimir_tabela_markdown(resumo)   # pronta para colar no README

# COMMAND ----------

# MAGIC %md
# MAGIC ### Onde a IA errou

# COMMAND ----------

display(avaliacao.filter(~F.col("acertou_tudo"))
        .select("pergunta_id", "tipo_caso", "situacao_certa", "coberto_certo", "dias_carencia_certo",
                "coberto_ia", "dias_carencia_ia", "justificativa_ia", "registros_no_contexto"))
