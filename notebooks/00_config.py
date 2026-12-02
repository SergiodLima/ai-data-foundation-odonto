# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Configuração
# MAGIC
# MAGIC Parâmetros e funções comuns a todos os notebooks. Os demais notebooks executam este com `%run ./00_config`.
# MAGIC
# MAGIC Ajuste aqui volume de dados, data de referência e modelos de IA.

# COMMAND ----------

import os
import re
import json
from datetime import date, datetime, timedelta

from pyspark.sql import functions as F
from pyspark.sql import types as T

# Só para testes fora do Databricks (tests/rodar_local.py). No Databricks fica False.
MODO_LOCAL = os.environ.get("AIDF_LOCAL") == "1"

# ---------------------------------------------------------------------------
# Onde os dados ficam (Unity Catalog)
# ---------------------------------------------------------------------------
CATALOGO = "workspace"
SCHEMA = "ai_foundation_odonto"
VOLUME = "documentos"

# ---------------------------------------------------------------------------
# Dados sintéticos
# ---------------------------------------------------------------------------
SEED = 42
DATA_REFERENCIA = date(2026, 12, 1)   # o "hoje" do case, fixo para o resultado ser reproduzível
N_PESSOAS = 1500
TAXA_MUDOU_PLANO = 0.25               # beneficiários que trocaram de plano depois da adesão
TAXA_CANCELADO = 0.08                 # contratos cancelados (só o faturamento sabe)
TAXA_HOMONIMOS = 0.03                 # pessoas diferentes com o mesmo nome
N_PERGUNTAS = 60                      # perguntas de atendimento usadas para medir a IA

# ---------------------------------------------------------------------------
# MDM
# ---------------------------------------------------------------------------
LIMIAR_MATCH = 0.65                   # score mínimo para considerar dois registros a mesma pessoa

# ---------------------------------------------------------------------------
# Modelos de IA (Databricks Foundation Model APIs via ai_query)
# ---------------------------------------------------------------------------
MAX_CHAMADAS_IA = 150
TEMPERATURA_IA = 0.0      # resposta reproduzível (é também o padrão do ai_query; aqui fica explícito)
MODELO_IA = None          # None = detectar automaticamente; ou fixe, ex.: "databricks-meta-llama-3-3-70b-instruct"
MODELOS_IA_CANDIDATOS = [
    "databricks-meta-llama-3-3-70b-instruct",
    "databricks-llama-4-maverick",
    "databricks-gpt-oss-120b",
    "databricks-gpt-oss-20b",
]
MODELO_EMBEDDING = None   # None = detectar automaticamente
MODELOS_EMBEDDING_CANDIDATOS = [
    "databricks-qwen3-embedding-0-6b",   # multilíngue, melhor para português
    "databricks-gte-large-en",
    "databricks-bge-large-en",
]

# COMMAND ----------

# ---------------------------------------------------------------------------
# Funções de apoio
# ---------------------------------------------------------------------------

def tabela(nome):
    """Nome completo da tabela no Unity Catalog."""
    if MODO_LOCAL:
        return f"{SCHEMA}.{nome}"
    return f"{CATALOGO}.{SCHEMA}.{nome}"


def caminho_volume():
    """Pasta do volume onde ficam os documentos (regulamentos, material comercial)."""
    if MODO_LOCAL:
        return os.environ.get("AIDF_VOLUME", "/tmp/aidf_volume")
    return f"/Volumes/{CATALOGO}/{SCHEMA}/{VOLUME}"


def sql_seguro(comando, descricao=None):
    """Executa SQL que pode não existir em todo ambiente (tags, máscaras, comentários).
    Em vez de quebrar o notebook, registra o que não foi possível aplicar."""
    rotulo = descricao or comando.strip().split("\n")[0][:90]
    if MODO_LOCAL:
        print(f"[pulado - modo local] {rotulo}")
        return False
    try:
        spark.sql(comando)
        print(f"[ok] {rotulo}")
        return True
    except Exception as e:
        print(f"[não aplicado] {rotulo} -> {str(e).splitlines()[0][:160]}")
        return False


def preparar_ambiente():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {tabela('x').rsplit('.', 1)[0]}")
    if MODO_LOCAL:
        os.makedirs(caminho_volume(), exist_ok=True)
    else:
        spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.{SCHEMA}.{VOLUME}")


def salvar(df, nome, comentario=None):
    """Grava (sobrescreve) uma tabela e devolve o DataFrame lido de volta."""
    (df.write.mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(tabela(nome)))
    if comentario:
        sql_seguro(f"COMMENT ON TABLE {tabela(nome)} IS '{comentario}'", f"comentário em {nome}")
    n = spark.table(tabela(nome)).count()
    print(f"{nome}: {n} linhas")
    return spark.table(tabela(nome))


def ler(nome):
    return spark.table(tabela(nome))


# ---------------------------------------------------------------------------
# Padronização de texto, documentos e datas
# ---------------------------------------------------------------------------
_ACENTOS = "ÁÀÂÃÄÉÈÊËÍÌÎÏÓÒÔÕÖÚÙÛÜÇÑáàâãäéèêëíìîïóòôõöúùûüçñ"
_SEM_ACENTO = "AAAAAEEEEIIIIOOOOOUUUUCNaaaaaeeeeiiiiooooouuuucn"
PARTICULAS = ["DE", "DA", "DO", "DAS", "DOS", "E"]


def col_texto_norm(c):
    """Maiúsculas, sem acento, só letras e espaço simples."""
    c = F.upper(F.translate(c, _ACENTOS, _SEM_ACENTO))
    c = F.regexp_replace(c, r"[^A-Z ]", " ")
    return F.trim(F.regexp_replace(c, r"\s+", " "))


def col_nome_match(c):
    """Nome normalizado sem partículas (DE, DA, DOS...) para comparação."""
    padrao = r"\b(" + "|".join(PARTICULAS) + r")\b"
    return F.trim(F.regexp_replace(F.regexp_replace(col_texto_norm(c), padrao, " "), r"\s+", " "))


def col_digitos(c):
    return F.regexp_replace(c, r"[^0-9]", "")


def col_data(c):
    """Converte texto em data aceitando AAAA-MM-DD e DD/MM/AAAA. Formato inválido vira nulo."""
    return F.coalesce(
        F.expr(f"cast(try_to_timestamp({c}, 'yyyy-MM-dd') as date)"),
        F.expr(f"cast(try_to_timestamp({c}, 'dd/MM/yyyy') as date)"),
    )


def cpf_valido_py(cpf):
    """Valida os dígitos verificadores do CPF."""
    if cpf is None or len(cpf) != 11 or not cpf.isdigit() or cpf == cpf[0] * 11:
        return False
    for i in (9, 10):
        soma = sum(int(cpf[k]) * ((i + 1) - k) for k in range(i))
        dv = (soma * 10) % 11 % 10
        if dv != int(cpf[i]):
            return False
    return True


udf_cpf_valido = F.udf(cpf_valido_py, T.BooleanType())

# Mapa de palavras-chave -> código do procedimento (usado na padronização)
PROCEDIMENTO_CHAVES = [
    ("limpeza", ["LIMPEZA", "PROFILAXIA"]),
    ("restauracao", ["RESTAURACAO"]),
    ("canal", ["CANAL", "ENDODONT"]),
    ("extracao", ["EXTRACAO"]),
    ("ortodontia", ["ORTODONT", "APARELHO"]),
    ("implante", ["IMPLANTE"]),
    ("clareamento", ["CLAREAMENTO"]),
    ("protese", ["PROTESE"]),
]


def col_procedimento_codigo(c):
    norm = col_texto_norm(c)
    expr = None
    for codigo, chaves in PROCEDIMENTO_CHAVES:
        cond = None
        for ch in chaves:
            cond = norm.contains(ch) if cond is None else (cond | norm.contains(ch))
        expr = F.when(cond, F.lit(codigo)) if expr is None else expr.when(cond, F.lit(codigo))
    return expr.otherwise(F.lit(None))


def procedimento_codigo_py(texto):
    t = (texto or "").upper().translate(str.maketrans(_ACENTOS, _SEM_ACENTO))
    for codigo, chaves in PROCEDIMENTO_CHAVES:
        if any(ch in t for ch in chaves):
            return codigo
    return None


# ---------------------------------------------------------------------------
# Modelos de IA
# ---------------------------------------------------------------------------
_cache_modelos = {}


def _detectar(candidatos, texto_teste):
    for m in candidatos:
        try:
            spark.sql(f"SELECT ai_query('{m}', '{texto_teste}') AS r").collect()
            return m
        except Exception:
            continue
    return None


def obter_modelo_ia():
    if "chat" not in _cache_modelos:
        _cache_modelos["chat"] = MODELO_IA or _detectar(MODELOS_IA_CANDIDATOS, "Responda apenas: OK")
        print(f"Modelo de IA: {_cache_modelos['chat'] or 'nenhum disponível'}")
    return _cache_modelos["chat"]


def obter_modelo_embedding():
    if "emb" not in _cache_modelos:
        if MODO_LOCAL:
            _cache_modelos["emb"] = None
        else:
            _cache_modelos["emb"] = MODELO_EMBEDDING or _detectar(MODELOS_EMBEDDING_CANDIDATOS, "teste")
        print(f"Modelo de embedding: {_cache_modelos['emb'] or 'nenhum disponível'}")
    return _cache_modelos["emb"]


SCHEMA_RESPOSTA_IA = "coberto BOOLEAN, dias_carencia_restantes INT, justificativa STRING"


def col_resposta_json(c):
    """Extrai o JSON da resposta do modelo, tolerando texto em volta."""
    bruto = F.regexp_extract(c, r"(?s)(\{.*\})", 1)
    return F.from_json(bruto, SCHEMA_RESPOSTA_IA)


# ---------------------------------------------------------------------------
# Assistente de atendimento: instruções e avaliação IGUAIS nos atos 1 e 3
# (a comparação só é justa se o que muda for apenas o contexto)
# ---------------------------------------------------------------------------
INSTRUCOES_ASSISTENTE = f"""Você é um assistente de atendimento de uma operadora de planos odontológicos.
Data de hoje: {DATA_REFERENCIA.strftime('%d/%m/%Y')}.
Use SOMENTE as informações do contexto. Definições:
- "coberto" = o plano atual do beneficiário cobre o procedimento, o contrato está ativo e o limite anual (se houver) não foi atingido no ano corrente. A carência NÃO altera "coberto": um procedimento em carência continua com "coberto": true.
- "dias_carencia_restantes" = dias que ainda faltam para acabar a carência, contados do início do plano atual; 0 se não houver carência, se ela já acabou ou se não for coberto. A carência é informada somente neste campo.
Responda SOMENTE com um JSON: {{"coberto": true ou false, "dias_carencia_restantes": inteiro, "justificativa": "até 30 palavras"}}"""


def montar_prompt_final(pergunta, contexto):
    return f"{INSTRUCOES_ASSISTENTE}\n\nPergunta: {pergunta}\n\n{contexto}"


def perguntar_ia(df_prompts):
    """Recebe DataFrame com pergunta_id, cenario e prompt; devolve as respostas já interpretadas."""
    modelo = obter_modelo_ia()
    if modelo is None:
        raise Exception("Nenhum modelo de IA disponível. Fixe MODELO_IA no 00_config com um endpoint do seu workspace.")
    if MODO_LOCAL:   # o stub local é uma UDF simples, sem argumento nomeado
        chamada = f"ai_query('{modelo}', prompt)"
    else:
        chamada = f"ai_query('{modelo}', prompt, modelParameters => named_struct('temperature', {TEMPERATURA_IA}))"
    return (df_prompts.limit(MAX_CHAMADAS_IA)
            .withColumn("resposta_bruta", F.expr(chamada))
            .withColumn("r", col_resposta_json(F.col("resposta_bruta")))
            .withColumn("coberto_ia", F.col("r.coberto"))
            .withColumn("dias_carencia_ia", F.col("r.dias_carencia_restantes"))
            .withColumn("justificativa_ia", F.col("r.justificativa"))
            .withColumn("modelo", F.lit(modelo))
            .drop("r"))


def avaliar(df_respostas):
    """Compara respostas (com coluna 'cenario') ao gabarito. Devolve detalhe e resumo por tipo de caso."""
    av = (df_respostas.join(ler("gabarito_perguntas").drop("pergunta", "nome", "data_nascimento", "procedimento_codigo"),
                            "pergunta_id")
          .withColumn("acertou_cobertura", F.coalesce(F.col("coberto_ia") == F.col("coberto_certo"), F.lit(False)))
          .withColumn("acertou_carencia", F.coalesce(
              F.abs(F.col("dias_carencia_ia") - F.col("dias_carencia_certo")) <= 1, F.lit(False)))  # tolerância de 1 dia
          .withColumn("acertou_tudo", F.col("acertou_cobertura") & F.col("acertou_carencia")))

    def agregados():
        return [F.count("*").alias("perguntas"),
                F.round(100 * F.avg(F.col("acertou_cobertura").cast("int")), 1).alias("pct_cobertura"),
                F.round(100 * F.avg(F.col("acertou_carencia").cast("int")), 1).alias("pct_carencia"),
                F.round(100 * F.avg(F.col("acertou_tudo").cast("int")), 1).alias("pct_resposta_certa")]

    resumo = (av.groupBy("cenario", "tipo_caso").agg(*agregados())
              .unionByName(av.groupBy("cenario").agg(*agregados()).withColumn("tipo_caso", F.lit("TOTAL"))))
    return av, resumo


def imprimir_tabela_markdown(resumo):
    linhas = resumo.orderBy("cenario", F.col("tipo_caso") == "TOTAL", "tipo_caso").collect()
    print("| Cenário | Tipo de caso | Perguntas | Cobertura certa | Carência certa | Resposta certa |")
    print("|---|---|---|---|---|---|")
    for l in linhas:
        print(f"| {l.cenario} | {l.tipo_caso} | {l.perguntas} | {l.pct_cobertura}% | {l.pct_carencia}% | {l.pct_resposta_certa}% |")


print(f"Config carregada | destino: {tabela('...')} | referência: {DATA_REFERENCIA}")
