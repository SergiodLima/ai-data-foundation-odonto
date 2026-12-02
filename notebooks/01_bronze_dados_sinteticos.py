# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze: dados sintéticos da operadora OdontoVida (fictícia)
# MAGIC
# MAGIC Gera o "mundo real bagunçado" de uma operadora de planos odontológicos:
# MAGIC
# MAGIC | Fonte | O que tem | Problemas típicos |
# MAGIC |---|---|---|
# MAGIC | `bronze_faturamento` (ERP) | plano atual e status do contrato (**fonte da verdade**) | nome em maiúsculas sem acento |
# MAGIC | `bronze_adesao` (vendas) | dados da proposta original | plano da venda, que pode ter mudado depois |
# MAGIC | `bronze_app` (app do beneficiário) | cadastro digitado pelo usuário | erros de digitação, CPF faltando, data invertida, contas duplicadas, plano em cache desatualizado |
# MAGIC | `bronze_atendimentos` (rede credenciada) | procedimentos realizados | CPF em vários formatos ou ausente, nome com variações |
# MAGIC | Volume `documentos` | regulamentos dos planos (versões 2023 e 2025) e material comercial antigo | nenhum metadado: a vigência está só no texto |
# MAGIC
# MAGIC Também gera o **gabarito** (quem é quem e a resposta certa de cada pergunta), usado **apenas** para medir resultados.
# MAGIC Nenhum notebook do pipeline lê o gabarito para tomar decisões.

# COMMAND ----------

# MAGIC %pip install faker -q

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import random
import unicodedata
from faker import Faker

preparar_ambiente()
fake = Faker("pt_BR")
Faker.seed(SEED)
rnd = random.Random(SEED)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Regras dos planos (a "verdade" que vai virar documento)
# MAGIC
# MAGIC Cada regra é `(coberto, carência em dias, limite por ano)`. A versão 2025 substituiu a 2023 e mudou várias regras,
# MAGIC por exemplo: o Plus passou a cobrir implante, as carências caíram e o limite de limpezas subiu.
# MAGIC Esse dicionário só é usado aqui, para escrever os documentos e calcular o gabarito.
# MAGIC O pipeline (notebook 05) extrai as regras **dos documentos**.

# COMMAND ----------

PLANOS = ["ESSENCIAL", "PLUS", "PREMIUM"]

PROCEDIMENTOS = {
    "limpeza": "consulta e limpeza (profilaxia)",
    "restauracao": "restauração",
    "canal": "tratamento de canal (endodontia)",
    "extracao": "extração",
    "ortodontia": "aparelho ortodôntico",
    "implante": "implante dentário",
    "clareamento": "clareamento dental",
    "protese": "prótese dentária",
}

N = None  # não coberto
REGRAS = {
    "2023": {
        "ESSENCIAL": {"limpeza": (True, 0, 2), "restauracao": (True, 90, N), "canal": (True, 180, N), "extracao": (True, 90, N),
                      "ortodontia": (False, 0, N), "implante": (False, 0, N), "clareamento": (False, 0, N), "protese": (False, 0, N)},
        "PLUS": {"limpeza": (True, 0, 2), "restauracao": (True, 60, N), "canal": (True, 180, N), "extracao": (True, 60, N),
                 "ortodontia": (True, 365, N), "implante": (False, 0, N), "clareamento": (False, 0, N), "protese": (True, 365, N)},
        "PREMIUM": {"limpeza": (True, 0, 3), "restauracao": (True, 30, N), "canal": (True, 120, N), "extracao": (True, 30, N),
                    "ortodontia": (True, 180, N), "implante": (True, 540, N), "clareamento": (True, 180, 1), "protese": (True, 180, N)},
    },
    "2025": {
        "ESSENCIAL": {"limpeza": (True, 0, 2), "restauracao": (True, 60, N), "canal": (True, 120, N), "extracao": (True, 60, N),
                      "ortodontia": (False, 0, N), "implante": (False, 0, N), "clareamento": (False, 0, N), "protese": (False, 0, N)},
        "PLUS": {"limpeza": (True, 0, 3), "restauracao": (True, 30, N), "canal": (True, 90, N), "extracao": (True, 30, N),
                 "ortodontia": (True, 180, N), "implante": (True, 365, N), "clareamento": (False, 0, N), "protese": (True, 180, N)},
        "PREMIUM": {"limpeza": (True, 0, 4), "restauracao": (True, 0, N), "canal": (True, 60, N), "extracao": (True, 0, N),
                    "ortodontia": (True, 90, N), "implante": (True, 270, N), "clareamento": (True, 90, 1), "protese": (True, 90, N)},
    },
}
VERSAO_VIGENTE = "2025"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Funções para "sujar" os dados

# COMMAND ----------

def sem_acento(s):
    return "".join(ch for ch in unicodedata.normalize("NFD", s) if unicodedata.category(ch) != "Mn")


def abreviar_meio(nome):
    p = nome.split()
    meio = [i for i in range(1, len(p) - 1) if p[i].lower() not in ("de", "da", "do", "dos", "das")]
    if not meio:
        return nome
    i = rnd.choice(meio)
    p[i] = p[i][0].upper() + "."
    return " ".join(p)


def remover_meio(nome):
    p = nome.split()
    return f"{p[0]} {p[-1]}" if len(p) > 2 else nome


def erro_digitacao(nome):
    p = nome.split()
    i = rnd.randrange(len(p))
    w = p[i]
    if len(w) > 3:
        j = rnd.randrange(1, len(w) - 1)
        w = w[:j] + w[j + 1] + w[j] + w[j + 2:]
    p[i] = w
    return " ".join(p)


def variar_nome(nome, prob):
    if rnd.random() > prob:
        return nome
    for f in rnd.sample([abreviar_meio, remover_meio, erro_digitacao, sem_acento, str.lower], k=rnd.choice([1, 2])):
        nome = f(nome)
    return nome


def cpf_formatado(d):
    return f"{d[:3]}.{d[3:6]}.{d[6:9]}-{d[9:]}"


def estragar_cpf(d):
    """Troca um dígito: o CPF fica inválido (dígito verificador não bate)."""
    i = rnd.randrange(11)
    novo = str((int(d[i]) + rnd.randint(1, 9)) % 10)
    return d[:i] + novo + d[i + 1:]


def variar_cpf(d, prob_ausente, prob_invalido=0.03):
    if rnd.random() < prob_ausente:
        return None
    if rnd.random() < prob_invalido:
        d = estragar_cpf(d)
    return rnd.choice([d, cpf_formatado(d), d[:9] + "-" + d[9:]])


def telefone_formatos(ddd, numero):
    return rnd.choice([f"({ddd}) {numero[:5]}-{numero[5:]}", f"{ddd}{numero}", f"+55 {ddd} {numero[:5]}-{numero[5:]}"])


def data_br(d):
    return d.strftime("%d/%m/%Y")


def data_iso_talvez_invertida(d, prob):
    if d.day <= 12 and rnd.random() < prob:
        return f"{d.year:04d}-{d.day:02d}-{d.month:02d}"
    return d.isoformat()


def data_aleatoria(inicio, fim):
    return inicio + timedelta(days=rnd.randint(0, (fim - inicio).days))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pessoas e contratos (a verdade)

# COMMAND ----------

pessoas = []
for i in range(N_PESSOAS):
    feminino = rnd.random() < 0.5
    primeiro = fake.first_name_female() if feminino else fake.first_name_male()
    meio = fake.last_name()
    ultimo = fake.last_name()
    nome = f"{primeiro} {meio} {ultimo}"
    cpf = re.sub(r"\D", "", fake.cpf())
    nasc = data_aleatoria(date(1945, 1, 1), date(2006, 12, 31))
    usuario = sem_acento(f"{primeiro}.{ultimo}").lower().replace(" ", "")
    email = f"{usuario}{rnd.randint(1, 999)}@{rnd.choice(['gmail.com', 'hotmail.com', 'outlook.com', 'yahoo.com.br'])}"
    ddd = rnd.choice(["11", "15", "19", "21", "31", "41"])
    tel = "9" + "".join(str(rnd.randint(0, 9)) for _ in range(8))

    plano_original = rnd.choices(PLANOS, weights=[0.5, 0.35, 0.15])[0]
    data_adesao = data_aleatoria(date(2019, 1, 1), DATA_REFERENCIA - timedelta(days=20))
    plano_atual, inicio_plano = plano_original, data_adesao
    mudou = False
    if rnd.random() < TAXA_MUDOU_PLANO and (DATA_REFERENCIA - data_adesao).days > 120:
        plano_atual = rnd.choice([p for p in PLANOS if p != plano_original])
        inicio_plano = data_aleatoria(data_adesao + timedelta(days=90), DATA_REFERENCIA - timedelta(days=10))
        mudou = True
    status, data_cancel = "ATIVO", None
    if rnd.random() < TAXA_CANCELADO:
        status = "CANCELADO"
        data_cancel = data_aleatoria(inicio_plano + timedelta(days=30), DATA_REFERENCIA - timedelta(days=1)) \
            if (DATA_REFERENCIA - inicio_plano).days > 31 else DATA_REFERENCIA - timedelta(days=1)

    pessoas.append(dict(
        pessoa_id=f"P{i:05d}", nome=nome, cpf=cpf, nasc=nasc, email=email, ddd=ddd, tel=tel,
        plano_original=plano_original, data_adesao=data_adesao, plano_atual=plano_atual,
        inicio_plano=inicio_plano, status=status, data_cancel=data_cancel, mudou_plano=mudou, homonimo=False,
    ))

# Homônimos: pessoas diferentes com exatamente o mesmo nome (CPF e nascimento diferentes)
n_homonimos = int(N_PESSOAS * TAXA_HOMONIMOS)
indices = rnd.sample(range(N_PESSOAS), n_homonimos * 2)
for a, b in zip(indices[::2], indices[1::2]):
    pessoas[b]["nome"] = pessoas[a]["nome"]
    pessoas[a]["homonimo"] = pessoas[b]["homonimo"] = True

print(f"{len(pessoas)} pessoas | mudaram de plano: {sum(p['mudou_plano'] for p in pessoas)} | "
      f"cancelados: {sum(p['status'] == 'CANCELADO' for p in pessoas)} | homônimos: {n_homonimos * 2}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fontes (bronze)

# COMMAND ----------

faturamento, adesao, app, atendimentos, gabarito_registros = [], [], [], [], []

for p in pessoas:
    pid = p["pessoa_id"]

    # ERP de faturamento: sempre tem o beneficiário; nome em maiúsculas sem acento
    id_erp = f"ERP{len(faturamento) + 1:06d}"
    faturamento.append(dict(
        id_cliente_erp=id_erp, nome_cliente=sem_acento(p["nome"]).upper(), cpf=cpf_formatado(p["cpf"]),
        dt_nascimento=p["nasc"].isoformat(), plano=p["plano_atual"], dt_inicio_plano=p["inicio_plano"].isoformat(),
        status_contrato=p["status"], dt_cancelamento=p["data_cancel"].isoformat() if p["data_cancel"] else None,
    ))
    gabarito_registros.append(dict(fonte="ERP", id_origem=id_erp, pessoa_id=pid))

    # Sistema de adesão (vendas): plano da venda original
    if rnd.random() < 0.92:
        id_prop = f"PROP{len(adesao) + 1:06d}"
        adesao.append(dict(
            id_proposta=id_prop, nome_titular=variar_nome(p["nome"], 0.35), cpf_titular=variar_cpf(p["cpf"], 0.02),
            data_nascimento=data_br(p["nasc"]), email=p["email"], telefone=telefone_formatos(p["ddd"], p["tel"]),
            plano_contratado=p["plano_original"], data_adesao=data_br(p["data_adesao"]),
            canal_venda=rnd.choice(["CORRETOR", "SITE", "TELEVENDAS", "EMPRESA"]),
        ))
        gabarito_registros.append(dict(fonte="ADESAO", id_origem=id_prop, pessoa_id=pid))

    # App do beneficiário: digitado pelo usuário, plano exibido pode estar em cache antigo
    if rnd.random() < 0.65:
        contas = 2 if rnd.random() < 0.10 else 1
        for c in range(contas):
            id_app = f"APP{len(app) + 1:06d}"
            plano_exibido = p["plano_original"] if (p["mudou_plano"] and rnd.random() < 0.5) else p["plano_atual"]
            email = p["email"] if (c == 0 and rnd.random() < 0.8) else \
                sem_acento(p["nome"].split()[0]).lower() + str(rnd.randint(10, 9999)) + "@gmail.com"
            app.append(dict(
                id_usuario=id_app, nome_usuario=variar_nome(p["nome"], 0.6), cpf=variar_cpf(p["cpf"], 0.35),
                data_nascimento=data_iso_talvez_invertida(p["nasc"], 0.10), email=email,
                celular=telefone_formatos(p["ddd"], p["tel"]) if rnd.random() < 0.85 else None,
                plano_exibido=plano_exibido,
                ultimo_acesso=data_aleatoria(date(2025, 1, 1), DATA_REFERENCIA).isoformat(),
            ))
            gabarito_registros.append(dict(fonte="APP", id_origem=id_app, pessoa_id=pid))

    # Atendimentos na rede credenciada (2025 até a data de referência)
    inicio = max(p["inicio_plano"], date(2025, 1, 1))
    fim = min(DATA_REFERENCIA - timedelta(days=1), p["data_cancel"] or DATA_REFERENCIA)
    if inicio < fim:
        regras_plano = REGRAS[VERSAO_VIGENTE][p["plano_atual"]]
        for ano in (2025, 2026):
            ini_ano, fim_ano = max(inicio, date(ano, 1, 1)), min(fim, date(ano, 12, 31))
            if ini_ano >= fim_ano:
                continue
            fracao = (fim_ano - ini_ano).days / 365
            n_limpezas = round(rnd.choice([0, 1, 1, 2, 2, 3, 3, 4]) * min(1, fracao + 0.3))
            procs = ["limpeza"] * n_limpezas
            for proc in ["restauracao", "canal", "extracao", "protese"]:
                if regras_plano[proc][0] and rnd.random() < 0.15 * fracao:
                    procs.append(proc)
            for proc in procs:
                id_at = f"AT{len(atendimentos) + 1:07d}"
                atendimentos.append(dict(
                    id_atendimento=id_at, cpf_paciente=variar_cpf(p["cpf"], 0.15, 0.02),
                    nome_paciente=variar_nome(p["nome"], 0.3), dt_nascimento_paciente=data_br(p["nasc"]),
                    dt_atendimento=data_br(data_aleatoria(ini_ano, fim_ano)), procedimento=PROCEDIMENTOS[proc],
                    dentista=f"Dr(a). {fake.last_name()}", pessoa_id_gabarito=pid, codigo_gabarito=proc,
                ))

print(f"faturamento={len(faturamento)} adesao={len(adesao)} app={len(app)} atendimentos={len(atendimentos)}")

# COMMAND ----------

def df_texto(linhas, colunas):
    """Cria DataFrame com todas as colunas como texto (é assim que dado cru chega)."""
    schema = T.StructType([T.StructField(c, T.StringType(), True) for c in colunas])
    return spark.createDataFrame([tuple(None if l[c] is None else str(l[c]) for c in colunas) for l in linhas], schema)


salvar(df_texto(faturamento, list(faturamento[0].keys())), "bronze_faturamento",
       "Bronze - ERP de faturamento (fonte da verdade de plano e status)")
salvar(df_texto(adesao, list(adesao[0].keys())), "bronze_adesao", "Bronze - sistema de adesao/vendas")
salvar(df_texto(app, list(app[0].keys())), "bronze_app", "Bronze - cadastro do app do beneficiario")
cols_at = [c for c in atendimentos[0].keys() if not c.endswith("_gabarito")]
salvar(df_texto(atendimentos, cols_at), "bronze_atendimentos", "Bronze - atendimentos da rede credenciada")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Documentos no volume (sem metadados)
# MAGIC
# MAGIC Regulamento de cada plano em duas versões (2023, revogada, e 2025, vigente) e um material comercial antigo
# MAGIC com promessas genéricas. A vigência aparece **só dentro do texto**, como acontece com PDFs reais.

# COMMAND ----------

def frase_regra(proc, regra):
    coberto, carencia, limite = regra
    nome = PROCEDIMENTOS[proc]
    if not coberto:
        return f"Este plano não cobre {nome}. O procedimento pode ser realizado na rede credenciada com pagamento particular."
    partes = [f"O procedimento de {nome} está coberto."]
    partes.append("Não há carência para este procedimento." if carencia == 0
                  else f"Aplica-se carência de {carencia} dias, contados a partir da data de início do plano.")
    partes.append(f"Limite de {limite} procedimento(s) por ano civil." if limite else "Não há limite anual de utilização.")
    return " ".join(partes)


def documento_regulamento(plano, versao):
    if versao == "2023":
        vig = "Vigência: de 01/01/2023 a 31/12/2024. Esta versão foi substituída pela versão 2025."
    else:
        vig = "Vigência: a partir de 01/01/2025, por prazo indeterminado. Substitui a versão 2023."
    linhas = [
        f"REGULAMENTO DO PLANO ODONTOLÓGICO {plano} — OdontoVida (empresa fictícia)",
        f"Versão {versao}.",
        vig,
        "",
        "1. Disposições gerais",
        "Este regulamento define as coberturas, carências e limites de utilização do plano. "
        "As carências são contadas em dias corridos a partir da data de início do plano atual do beneficiário. "
        "Beneficiários com contrato cancelado não têm direito a coberturas a partir da data do cancelamento.",
        "",
        "2. Coberturas por procedimento",
    ]
    for proc in PROCEDIMENTOS:
        linhas += ["", f"### {PROCEDIMENTOS[proc].capitalize()}", frase_regra(proc, REGRAS[versao][plano][proc])]
    linhas += ["", "3. Atendimento", "Dúvidas podem ser esclarecidas na central de atendimento OdontoVida."]
    return "\n".join(linhas)


FAQ = """PERGUNTAS FREQUENTES — Material comercial OdontoVida (empresa fictícia), campanha 2022

### Os planos cobrem implante?
Sim! Os planos OdontoVida oferecem cobertura completa, inclusive implante dentário*.

### As carências são longas?
Não. Temos carências reduzidas: tratamento de canal com apenas 30 dias e restauração sem carência*.

### Quantas limpezas posso fazer?
Limpezas ilimitadas para você manter o sorriso em dia*.

### Aparelho ortodôntico está incluso?
Sim, o aparelho ortodôntico faz parte dos nossos planos*.

* Condições sujeitas ao regulamento do plano contratado.
"""

os.makedirs(caminho_volume(), exist_ok=True)
arquivos = {"faq_comercial_2022.txt": FAQ}
for plano in PLANOS:
    for versao in REGRAS:
        arquivos[f"regulamento_{plano.lower()}_v{versao}.txt"] = documento_regulamento(plano, versao)
for nome_arq, texto in arquivos.items():
    with open(os.path.join(caminho_volume(), nome_arq), "w", encoding="utf-8") as f:
        f.write(texto)
print(f"{len(arquivos)} documentos gravados em {caminho_volume()}")
print(arquivos["regulamento_plus_v2025.txt"][:900])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gabarito (só para avaliação)
# MAGIC
# MAGIC Perguntas de atendimento do tipo *"o beneficiário X tem cobertura para implante hoje? Quantos dias de carência faltam?"*,
# MAGIC com a resposta certa calculada a partir da verdade. A amostra privilegia os casos que costumam enganar:
# MAGIC cancelamento, homônimos, carência ainda correndo, troca de plano e limite anual.

# COMMAND ----------

def uso_no_ano(pid, proc, ano):
    return sum(1 for a in atendimentos
               if a["pessoa_id_gabarito"] == pid and a["codigo_gabarito"] == proc
               and a["dt_atendimento"].endswith(str(ano)))


def resposta_certa(p, proc):
    """Coberto = plano atual cobre, contrato ativo e limite anual não atingido.
    Dias de carência restantes = carência - dias desde o início do plano atual (mínimo 0)."""
    if p["status"] == "CANCELADO" and p["data_cancel"] <= DATA_REFERENCIA:
        return False, 0, "cancelado"
    coberto, carencia, limite = REGRAS[VERSAO_VIGENTE][p["plano_atual"]][proc]
    if not coberto:
        return False, 0, "nao_coberto"
    if limite and uso_no_ano(p["pessoa_id"], proc, DATA_REFERENCIA.year) >= limite:
        return False, 0, "limite_atingido"
    restante = max(0, carencia - (DATA_REFERENCIA - p["inicio_plano"]).days)
    return True, restante, "em_carencia" if restante > 0 else "coberto"


def procs_em_carencia(p):
    """Procedimentos cobertos pelo plano atual cuja carência ainda não terminou."""
    dias = (DATA_REFERENCIA - p["inicio_plano"]).days
    return [proc for proc, (cob, car, _) in REGRAS[VERSAO_VIGENTE][p["plano_atual"]].items() if cob and car > dias]


ativos = [p for p in pessoas if p["status"] == "ATIVO"]
grupos = {
    "cancelado": [p for p in pessoas if p["status"] == "CANCELADO"],
    "homonimo": [p for p in ativos if p["homonimo"]],
    "carencia_recente": [p for p in ativos if not p["homonimo"] and procs_em_carencia(p)],
    "mudou_plano": [p for p in ativos if p["mudou_plano"] and not p["homonimo"]],
    "outros": [p for p in ativos if not (p["mudou_plano"] or p["homonimo"])],
}
cotas = {"cancelado": 0.15, "homonimo": 0.15, "carencia_recente": 0.20, "mudou_plano": 0.25, "outros": 0.25}
procs_peso = {"implante": 3, "canal": 3, "limpeza": 3, "ortodontia": 2, "restauracao": 1,
              "extracao": 1, "clareamento": 1, "protese": 1}

perguntas, usados = [], set()
for grupo, cota in cotas.items():
    candidatos = [p for p in grupos[grupo] if p["pessoa_id"] not in usados]
    for p in rnd.sample(candidatos, min(len(candidatos), round(N_PERGUNTAS * cota))):
        usados.add(p["pessoa_id"])
        if grupo == "carencia_recente":
            proc = rnd.choice(procs_em_carencia(p))
        else:
            proc = rnd.choices(list(procs_peso), weights=list(procs_peso.values()))[0]
        coberto, dias, situacao = resposta_certa(p, proc)
        perguntas.append(dict(
            pergunta_id=f"Q{len(perguntas) + 1:03d}", pessoa_id=p["pessoa_id"], nome=p["nome"],
            data_nascimento=p["nasc"].isoformat(), procedimento_codigo=proc,
            pergunta=(f"O beneficiário {p['nome']} (nascido em {data_br(p['nasc'])}) tem cobertura para "
                      f"{PROCEDIMENTOS[proc]} hoje? Se houver carência, quantos dias ainda faltam?"),
            coberto_certo=coberto, dias_carencia_certo=dias, situacao_certa=situacao, tipo_caso=grupo,
        ))

df_perguntas = spark.createDataFrame(perguntas)
salvar(df_perguntas, "gabarito_perguntas", "Gabarito - perguntas de atendimento e respostas certas (somente avaliacao)")
# O que o assistente recebe: a pergunta e os campos que um formulário de atendimento teria. Sem resposta.
salvar(df_perguntas.select("pergunta_id", "pergunta", "nome", "data_nascimento", "procedimento_codigo"),
       "perguntas_atendimento", "Perguntas de atendimento (entrada dos atos 1 e 3, sem respostas)")
salvar(spark.createDataFrame(gabarito_registros), "gabarito_registros",
       "Gabarito - qual pessoa real esta por tras de cada registro (somente avaliacao)")
display(df_perguntas.groupBy("tipo_caso", "situacao_certa").count().orderBy("tipo_caso"))
