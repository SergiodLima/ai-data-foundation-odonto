# Databricks notebook source
# MAGIC %md
# MAGIC # 08 · Ato 2 · Governança no Unity Catalog
# MAGIC
# MAGIC Uma IA (ou um agente) só usa bem o dado que entende e só deve ver o que precisa:
# MAGIC
# MAGIC 1. **Descrições** de tabelas e colunas: é o que assistentes como o Genie e agentes leem para escolher o dado certo.
# MAGIC 2. **Tags de dado pessoal (LGPD)** nas colunas sensíveis.
# MAGIC 3. **Máscara de CPF** para quem não é administrador.
# MAGIC 4. **Views de consumo para IA** com o mínimo necessário (sem CPF, e-mail ou telefone).
# MAGIC 5. **Linhagem**: o Unity Catalog registra sozinho de qual tabela cada tabela veio (aba *Lineage* do Catalog Explorer).
# MAGIC
# MAGIC Cada comando roda com `sql_seguro`: se algum recurso não estiver disponível no seu workspace,
# MAGIC o notebook registra e segue.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

DESCRICOES = {
    "gold_beneficiario": {
        "_tabela": "Golden record do beneficiario: uma linha por pessoa, consolidada de ERP, adesao e app.",
        "id_beneficiario": "Identificador unico do beneficiario (gerado pelo MDM).",
        "nome": "Nome padronizado (maiusculas, sem acento), preferencialmente do faturamento.",
        "cpf": "CPF validado (digito verificador). Dado pessoal sensivel.",
        "data_nascimento": "Data de nascimento conferida no faturamento.",
        "fontes": "Sistemas de origem que tinham registro desta pessoa.",
    },
    "gold_contrato": {
        "_tabela": "Contrato vigente do beneficiario. Fonte da verdade: ERP de faturamento.",
        "plano": "Plano atual (ESSENCIAL, PLUS, PREMIUM).",
        "data_inicio_plano": "Inicio do plano atual; base de contagem das carencias.",
        "contrato_ativo_na_referencia": "Verdadeiro se o contrato esta ativo na data de referencia.",
    },
    "gold_regras_cobertura": {
        "_tabela": "Regras de cobertura extraidas dos regulamentos, por plano, versao e procedimento.",
        "coberto": "Se o plano cobre o procedimento nesta versao do regulamento.",
        "carencia_dias": "Carencia em dias corridos a partir do inicio do plano.",
        "limite_anual": "Quantidade maxima por ano civil (nulo = sem limite).",
        "vigente_na_referencia": "Verdadeiro para a versao do regulamento valida na data de referencia.",
    },
    "gold_uso_anual": {
        "_tabela": "Quantidade de procedimentos realizados por beneficiario, ano e tipo.",
    },
    "silver_documentos_chunks": {
        "_tabela": "Trechos dos documentos por secao, com plano, versao, vigencia e flag normativo.",
        "normativo": "Falso para material comercial: nao vale como regra.",
        "texto_para_ia": "Texto do trecho com cabecalho de contexto (plano, versao, vigencia).",
    },
}

for tab, cols in DESCRICOES.items():
    for col, desc in cols.items():
        if col == "_tabela":
            sql_seguro(f"COMMENT ON TABLE {tabela(tab)} IS '{desc}'", f"descrição da tabela {tab}")
        else:
            sql_seguro(f"ALTER TABLE {tabela(tab)} ALTER COLUMN {col} COMMENT '{desc}'", f"descrição de {tab}.{col}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tags de dado pessoal e máscara de CPF

# COMMAND ----------

COLUNAS_PESSOAIS = {
    "gold_beneficiario": {"cpf": "cpf", "email": "contato", "telefone": "contato", "data_nascimento": "nascimento"},
    "silver_cadastro_fontes": {"cpf": "cpf", "email": "contato", "telefone": "contato"},
}
for tab, cols in COLUNAS_PESSOAIS.items():
    for col, tipo in cols.items():
        sql_seguro(f"ALTER TABLE {tabela(tab)} ALTER COLUMN {col} SET TAGS ('lgpd' = 'dado_pessoal', 'tipo_pii' = '{tipo}')",
                   f"tag LGPD em {tab}.{col}")

sql_seguro(f"""
CREATE OR REPLACE FUNCTION {tabela('mascara_cpf')}(cpf STRING)
RETURNS STRING
RETURN CASE WHEN is_account_group_member('admins') THEN cpf
            ELSE concat('***.***.', substr(cpf, 7, 3), '-**') END
""", "função de máscara de CPF")
sql_seguro(f"ALTER TABLE {tabela('gold_beneficiario')} ALTER COLUMN cpf SET MASK {tabela('mascara_cpf')}",
           "máscara aplicada em gold_beneficiario.cpf")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Views de consumo para a IA
# MAGIC
# MAGIC O assistente do ato 3 vai ler **somente** estas views. Nenhuma delas expõe CPF, e-mail ou telefone:
# MAGIC a IA não precisa desses dados para responder sobre cobertura.

# COMMAND ----------

views = {
    "vw_ia_beneficiario_contrato": f"""
        SELECT b.id_beneficiario, b.nome, b.nome_match, b.data_nascimento,
               c.plano, c.data_inicio_plano, c.status_contrato, c.data_cancelamento,
               c.contrato_ativo_na_referencia, c.dias_no_plano_atual
        FROM {tabela('gold_beneficiario')} b
        JOIN {tabela('gold_contrato')} c ON b.id_beneficiario = c.id_beneficiario""",
    "vw_ia_regras_vigentes": f"""
        SELECT plano, procedimento_codigo, coberto, carencia_dias, limite_anual, versao, fonte_chunk
        FROM {tabela('gold_regras_cobertura')} WHERE vigente_na_referencia""",
    "vw_ia_uso_ano_corrente": f"""
        SELECT id_beneficiario, procedimento_codigo, quantidade
        FROM {tabela('gold_uso_anual')} WHERE ano = {DATA_REFERENCIA.year}""",
    "vw_ia_documentos_vigentes": f"""
        SELECT id_chunk, plano, procedimento_codigo, texto_para_ia
        FROM {tabela('silver_documentos_chunks')} WHERE normativo AND vigente_na_referencia""",
}
for nome, sql in views.items():
    # views funcionam também no modo local
    spark.sql(f"CREATE OR REPLACE VIEW {tabela(nome)} AS {sql}")
    print(f"[ok] view {nome}: {spark.table(tabela(nome)).count()} linhas")

sql_seguro(f"COMMENT ON VIEW {tabela('vw_ia_beneficiario_contrato')} IS "
           f"'Contexto de beneficiario para IA: sem CPF, e-mail ou telefone.'", "descrição da view de beneficiário")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência
# MAGIC
# MAGIC No Catalog Explorer, abra `gold_beneficiario` e veja as abas **Overview** (descrições e tags) e **Lineage**
# MAGIC (o caminho bronze → silver → gold desenhado automaticamente).

# COMMAND ----------

if not MODO_LOCAL:
    display(spark.sql(f"""
        SELECT table_name, column_name, tag_name, tag_value
        FROM {CATALOGO}.information_schema.column_tags
        WHERE schema_name = '{SCHEMA}' ORDER BY table_name, column_name"""))
