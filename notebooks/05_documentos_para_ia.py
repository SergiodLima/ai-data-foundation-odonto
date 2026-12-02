# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Ato 2 · Documentos prontos para IA
# MAGIC
# MAGIC No ato 1, os documentos foram cortados em pedaços de tamanho fixo. Um pedaço sobre "implante" não dizia
# MAGIC de qual plano nem de qual versão ele era. Aqui os documentos viram dado governado:
# MAGIC
# MAGIC 1. **Metadados extraídos do cabeçalho:** tipo (regulamento x material comercial), plano, versão, início e fim da vigência.
# MAGIC 2. **Chunks por seção** (um procedimento por chunk), cada um com os metadados e um cabeçalho de contexto no próprio texto.
# MAGIC 3. **Flag `vigente_na_referencia`** e **flag `normativo`**: material comercial não vale como regra.
# MAGIC 4. **Regras estruturadas** (coberto, carência, limite) extraídas dos regulamentos para a tabela `gold_regras_cobertura`.
# MAGIC    A IA não precisa "ler" a regra: pode consultá-la. A extração aqui é por padrão de texto porque os regulamentos
# MAGIC    são padronizados; com PDFs reais, o mesmo papel é feito por `ai_parse_document` / `ai_extract`.
# MAGIC 5. **Embeddings** (se houver modelo disponível no workspace), para a busca semântica do ato 3.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

def data_br_para_date(txt):
    return datetime.strptime(txt, "%d/%m/%Y").date() if txt else None


def ler_metadados(nome_arq, texto):
    cabecalho = texto[:400]
    normativo = cabecalho.upper().startswith("REGULAMENTO")
    plano = re.search(r"PLANO ODONTOL[ÓO]GICO (\w+)", cabecalho)
    versao = re.search(r"Vers[ãa]o (\d{4})", cabecalho)
    vig_fechada = re.search(r"Vig[êe]ncia: de (\d{2}/\d{2}/\d{4}) a (\d{2}/\d{2}/\d{4})", cabecalho)
    vig_aberta = re.search(r"Vig[êe]ncia: a partir de (\d{2}/\d{2}/\d{4})", cabecalho)
    inicio = data_br_para_date((vig_fechada or vig_aberta).group(1)) if (vig_fechada or vig_aberta) else None
    fim = data_br_para_date(vig_fechada.group(2)) if vig_fechada else None
    return dict(
        documento=nome_arq,
        tipo_documento="REGULAMENTO" if normativo else "MATERIAL_COMERCIAL",
        normativo=normativo,
        plano=plano.group(1).upper() if plano else None,
        versao=versao.group(1) if versao else None,
        vigencia_inicio=inicio,
        vigencia_fim=fim,
    )


chunks = []
for nome_arq in sorted(os.listdir(caminho_volume())):
    with open(os.path.join(caminho_volume(), nome_arq), encoding="utf-8") as f:
        texto = f.read()
    meta = ler_metadados(nome_arq, texto)
    secoes = re.split(r"\n### ", texto)
    for i, secao in enumerate(secoes[1:], start=1):
        titulo, _, corpo = secao.partition("\n")
        corpo = corpo.split("\n\n")[0].strip()            # só o parágrafo da seção
        if meta["normativo"]:
            fim_txt = meta["vigencia_fim"].strftime("%d/%m/%Y") if meta["vigencia_fim"] else "indeterminado"
            prefixo = (f"Regulamento do plano {meta['plano']} · versão {meta['versao']} · vigência "
                       f"{meta['vigencia_inicio'].strftime('%d/%m/%Y')} a {fim_txt} · {titulo}")
        else:
            prefixo = f"Material comercial (não normativo) · {titulo}"
        chunks.append(dict(meta, id_chunk=f"{nome_arq}#{i:02d}", secao=titulo.strip(),
                           procedimento_codigo=procedimento_codigo_py(titulo),
                           texto_original=corpo, texto_para_ia=f"{prefixo}\n{corpo}"))

schema_chunks = ("documento string, tipo_documento string, normativo boolean, plano string, versao string, "
                 "vigencia_inicio date, vigencia_fim date, id_chunk string, secao string, procedimento_codigo string, "
                 "texto_original string, texto_para_ia string")
df_chunks = (spark.createDataFrame([tuple(c[k] for k in [x.split()[0] for x in schema_chunks.split(", ")])
                                    for c in chunks], schema_chunks)
             .withColumn("vigente_na_referencia",
                         F.col("normativo")
                         & (F.col("vigencia_inicio") <= F.lit(DATA_REFERENCIA))
                         & (F.col("vigencia_fim").isNull() | (F.col("vigencia_fim") >= F.lit(DATA_REFERENCIA)))))

df_chunks = salvar(df_chunks, "silver_documentos_chunks",
                   "Silver - documentos em chunks por secao, com plano, versao, vigencia e flag normativo")
# Change Data Feed: requisito para criar um índice Delta Sync no Vector Search
sql_seguro(f"ALTER TABLE {tabela('silver_documentos_chunks')} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)",
           "habilitar Change Data Feed nos chunks")
display(df_chunks.groupBy("tipo_documento", "plano", "versao", "vigente_na_referencia").count()
        .orderBy("tipo_documento", "plano", "versao"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Regras estruturadas a partir dos regulamentos

# COMMAND ----------

regras = (df_chunks.filter("normativo AND procedimento_codigo IS NOT NULL")
          .withColumn("txt", F.lower("texto_original"))
          .select("plano", "versao", "vigencia_inicio", "vigencia_fim", "vigente_na_referencia", "procedimento_codigo",
                  (~F.col("txt").contains("não cobre")).alias("coberto"),
                  F.when(F.col("txt").contains("não cobre"), F.lit(None).cast("int"))
                   .when(F.col("txt").contains("não há carência"), F.lit(0))
                   .otherwise(F.expr(r"try_cast(regexp_extract(txt, 'carência de (\\d+) dias', 1) AS INT)"))
                   .alias("carencia_dias"),
                  F.expr(r"try_cast(regexp_extract(txt, 'limite de (\\d+) procedimento', 1) AS INT)").alias("limite_anual"),
                  F.col("id_chunk").alias("fonte_chunk")))

regras = salvar(regras, "gold_regras_cobertura",
                "Gold - regras de cobertura por plano, versao e procedimento, extraidas dos regulamentos")

# Toda combinação plano x versão x procedimento precisa existir exatamente uma vez
completude = regras.groupBy("plano", "versao").agg(F.count("*").alias("procedimentos"))
display(completude.orderBy("plano", "versao"))
display(regras.filter("vigente_na_referencia").orderBy("plano", "procedimento_codigo"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Embeddings (opcional)
# MAGIC
# MAGIC Usa o primeiro modelo de embedding disponível (de preferência o Qwen3, que é multilíngue).
# MAGIC Se nenhum estiver disponível, o ato 3 continua funcionando com recuperação por metadados,
# MAGIC que para perguntas de regra é mais precisa que busca semântica.

# COMMAND ----------

modelo_emb = obter_modelo_embedding()
if modelo_emb:
    emb = (ler("silver_documentos_chunks").filter("normativo")
           .select("id_chunk", "plano", "versao", "vigente_na_referencia", "procedimento_codigo", "texto_para_ia")
           .withColumn("embedding", F.expr(f"ai_query('{modelo_emb}', texto_para_ia)"))
           .withColumn("modelo_embedding", F.lit(modelo_emb)))
    salvar(emb, "gold_documentos_embeddings", "Gold - chunks normativos com embedding para busca semantica")
else:
    print("Sem modelo de embedding: etapa pulada.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Próximo passo (fase 2): índice no Vector Search
# MAGIC
# MAGIC O Free Edition permite **um** endpoint de Vector Search com uma unidade, e só índices **Delta Sync**
# MAGIC (Direct Access não é suportado). Com o Change Data Feed já habilitado acima, o índice pode ser criado assim:
# MAGIC
# MAGIC ```python
# MAGIC from databricks.vector_search.client import VectorSearchClient
# MAGIC vsc = VectorSearchClient()
# MAGIC vsc.create_endpoint(name="aidf-endpoint", endpoint_type="STANDARD")
# MAGIC vsc.create_delta_sync_index(
# MAGIC     endpoint_name="aidf-endpoint",
# MAGIC     index_name="workspace.ai_foundation_odonto.idx_documentos",
# MAGIC     source_table_name="workspace.ai_foundation_odonto.silver_documentos_chunks",
# MAGIC     pipeline_type="TRIGGERED",
# MAGIC     primary_key="id_chunk",
# MAGIC     embedding_source_column="texto_para_ia",
# MAGIC     embedding_model_endpoint_name="databricks-qwen3-embedding-0-6b",
# MAGIC )
# MAGIC ```
# MAGIC
# MAGIC Com o índice, a busca pode filtrar por `plano`, `vigente_na_referencia` e `normativo`:
# MAGIC é a combinação de metadado governado com busca semântica.
