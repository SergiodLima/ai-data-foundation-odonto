"""
Roda os notebooks fora do Databricks, com PySpark local, para testar a lógica.

- `ai_query` é substituída por um stub (resposta fixa): serve para testar o fluxo, não para medir a IA.
- Comandos exclusivos do Unity Catalog (tags, máscaras, comentários, volume) são pulados.

Uso:
    pip install pyspark faker pandas
    python tests/rodar_local.py              # todos os notebooks
    python tests/rodar_local.py 03 04        # só alguns (precisam das tabelas dos anteriores na mesma execução)
"""
import os
import sys
import glob
import shutil

os.environ["AIDF_LOCAL"] = "1"
os.environ.setdefault("AIDF_VOLUME", "/tmp/aidf_volume")

from pyspark.sql import SparkSession  # noqa: E402

AQUI = os.path.dirname(os.path.abspath(__file__))
NOTEBOOKS = os.path.join(AQUI, "..", "notebooks")
WAREHOUSE = "/tmp/aidf_warehouse"

shutil.rmtree(WAREHOUSE, ignore_errors=True)
shutil.rmtree(os.environ["AIDF_VOLUME"], ignore_errors=True)

spark = (SparkSession.builder.master("local[4]").appName("aidf-local")
         .config("spark.sql.warehouse.dir", WAREHOUSE)
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


def ai_query_stub(modelo, prompt):
    """Stub determinístico. Se o contexto traz os cálculos do pipeline (cenário 3b), usa esses valores:
    isso testa se o contexto montado está correto. Nos demais cenários, devolve uma resposta fixa."""
    import re
    m_dias = re.search(r"Dias de carência restantes: (\d+)", prompt or "")
    m_cob = re.search(r"- Coberto \(.*?\): (sim|não)", prompt or "")
    if m_dias and m_cob:
        coberto = m_cob.group(1) == "sim"
        dias = int(m_dias.group(1)) if coberto else 0
        return f'{{"coberto": {str(coberto).lower()}, "dias_carencia_restantes": {dias}, "justificativa": "stub 3b"}}'
    return 'Resposta: {"coberto": true, "dias_carencia_restantes": 0, "justificativa": "stub local"}'


spark.udf.register("ai_query", ai_query_stub)


def display(df):
    df.show(40, truncate=70)


def celulas(caminho):
    with open(caminho, encoding="utf-8") as f:
        texto = f.read()
    for cel in texto.split("# COMMAND ----------"):
        linhas = [l for l in cel.splitlines() if l.strip() and not l.startswith("# Databricks notebook source")]
        if not linhas or all(l.startswith("# MAGIC") for l in linhas):
            continue
        yield cel


def executar(caminho, ambiente):
    for cel in celulas(caminho):
        exec(compile(cel, caminho, "exec"), ambiente)


filtro = sys.argv[1:]
arquivos = sorted(glob.glob(os.path.join(NOTEBOOKS, "[0-9][0-9]_*.py")))
config = os.path.join(NOTEBOOKS, "00_config.py")
for nb in arquivos:
    nome = os.path.basename(nb)
    if nome.startswith("00_") or (filtro and nome[:2] not in filtro):
        continue
    print(f"\n{'=' * 80}\n{nome}\n{'=' * 80}")
    ambiente = {"spark": spark, "display": display, "__name__": "__main__"}
    executar(config, ambiente)
    executar(nb, ambiente)

print("\nOK: todos os notebooks executados.")
