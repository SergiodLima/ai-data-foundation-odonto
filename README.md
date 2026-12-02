# AI Data Foundation · Operadora odontológica (Databricks)

> **English summary.** An end-to-end case showing that enterprise AI fails because of data, not models.
> A support assistant answers dental-plan coverage questions ("is implant covered today, how many waiting-period days are left?")
> first on raw data from three messy systems and unversioned documents (Act 1), then a governed **AI data foundation** is built:
> standardization, MDM golden record, contract source of truth, documents chunked with plan/version/validity metadata,
> coverage rules extracted from regulations, data quality gates and Unity Catalog governance (descriptions, PII tags, CPF masking, AI-only views) (Act 2).
> Act 3 re-runs the same questions, with the same model and prompt, on the foundation: 3a gives the AI governed facts, 3b adds deterministic calculations. Built on **Databricks Free Edition** with synthetic data only, deployed as a Databricks bundle and developed in VS Code with Claude Code.

---

## A história em três atos

Quase todo projeto de IA trava no mesmo lugar: **o dado por trás do modelo**. Este case mede isso com números.

| Ato | O que acontece | Status |
|---|---|---|
| **1. IA sem fundação** | Um assistente de atendimento responde 60 perguntas de cobertura usando os dados como estão: 3 sistemas de cadastro que não conversam e documentos sem versão. | ✅ |
| **2. A fundação** | Padronização, MDM, contrato com fonte da verdade, documentos governados, regras estruturadas, qualidade e governança. | ✅ |
| **3. IA com fundação** | As mesmas 60 perguntas, o mesmo modelo, o mesmo prompt. Muda só o dado. Cenário 3a: fatos governados. Cenário 3b: fatos + cálculos feitos no pipeline. | ✅ |

O cenário é uma operadora de planos odontológicos **fictícia** (OdontoVida). A pergunta típica:

> *"O beneficiário Fulano (nascido em 29/01/1965) tem cobertura para implante dentário hoje? Se houver carência, quantos dias ainda faltam?"*

Para responder certo é preciso saber **quem** é a pessoa (há homônimos e cadastros duplicados), **qual o plano atual** (o app e a venda mostram planos antigos),
**se o contrato está ativo**, **qual versão do regulamento vale hoje** (a de 2025 mudou carências e coberturas), **quanto já foi usado no ano** e fazer a **conta da carência**.

---

## Resultados

### Ato 1 x Ato 3: taxa de resposta certa

Versão 2 (histórico na seção [Histórico de versões](#histórico-de-versões)), tabela `comparativo_atos`:

| Tipo de caso | Ato 1 · sem fundação | Ato 3a · fatos governados | Ato 3b · fatos + cálculos |
|---|---|---|---|
| cancelado | 100% | 100% | 100% |
| carencia_recente | 8,3% | 8,3% | 100% |
| homonimo | 88,9% | 100% | 100% |
| mudou_plano | 73,3% | 73,3% | 100% |
| outros | 86,7% | 93,3% | 100% |
| **TOTAL** | 70% | 73,3% | 100% |

Modelo: `databricks-meta-llama-3-3-70b-instruct` (Databricks Foundation Model APIs via `ai_query`, temperatura 0). Resposta certa = cobertura certa **e** dias de carência certos (tolerância de 1 dia).

Como ler:

- **1 → 3a (efeito do dado):** de 70% para 73,3% no total. O ganho aparece onde o problema era identificar a pessoa: homônimos sobem de 88,9% para 100%.
  Mas dado certo não basta quando a resposta depende de conta: em carência recente, o 3a fica em 8,3%, igual ao ato 1.
- **3a → 3b (efeito de tirar a conta do LLM):** de 73,3% para 100%. Carência recente vai de 8,3% para 100% e mudança de plano, de 73,3% para 100%.
  Com os fatos governados, a IA ainda erra os dias de carência; quando os cálculos chegam prontos do pipeline, ela só interpreta e acerta tudo.
As tabelas por tipo de caso (cobertura e carência separadas) ficam em `ato1_metricas` e `ato3_metricas`.

### Ato 2: antes x depois da fundação

<!-- Números da execução de teste. Atualize com a tabela impressa no fim do notebook 07: podem variar um pouco conforme a versão do Faker. -->

| Aspecto | Antes (bronze) | Depois (gold) |
|---|---|---|
| Registros de cadastro por pessoa | 3.951 registros em 3 sistemas | 1.501 golden records para 1.500 pessoas (F1 do MDM = 0,9999) |
| Registros com CPF ausente ou inválido | 11,7% | 0% no golden record (só CPF válido sobrevive) |
| Plano do app/adesão diferente do faturamento | 18,7% dos registros | 1 plano por beneficiário, vindo do faturamento |
| Pedaços de documento com plano e vigência | 0% (pedaços de tamanho fixo) | 100% dos chunks por seção, com flags de vigente e normativo |
| Atendimentos ligados à pessoa certa | busca por nome (homônimos se misturam) | 96,3% vinculados por CPF ou nome + nascimento |

**Teste de suficiência:** usando apenas as views de consumo para IA criadas no notebook 08, uma consulta SQL determinística responde **60 de 60** perguntas corretamente.
Ou seja, a fundação contém tudo o que o assistente precisa. O ato 3 mede quanto disso a IA aproveita.

**Regras de qualidade:** 10 regras rodam a cada execução. Na base sintética, a regra *"atendimento vinculado a um beneficiário"* falha (3,75% contra tolerância de 2%):
são atendimentos sem CPF válido e com o nome digitado diferente. A regra é de severidade média, então registra mas não bloqueia. É assim que a fundação **mostra** onde ainda há problema, em vez de esconder.

---

## Histórico de versões

### Versão 1

Modelo: `databricks-meta-llama-3-3-70b-instruct`. Taxa de resposta certa (tabela `comparativo_atos`):

| Tipo de caso | Ato 1 · sem fundação | Ato 3a · fatos governados | Ato 3b · fatos + cálculos |
|---|---|---|---|
| cancelado | 100% | 100% | 100% |
| carencia_recente | 8,3% | 0% | 83,3% |
| homonimo | 77,8% | 100% | 100% |
| mudou_plano | 66,7% | 73,3% | 93,3% |
| outros | 86,7% | 93,3% | 100% |
| **TOTAL** | 66,7% | 71,7% | 95% |

**Diagnóstico dos 3 erros do 3b (Q020, Q022, Q040):** a IA acertou os dias de carência, mas respondeu `coberto = false` com a justificativa "carência não expirou".
Não foi erro de cálculo, e sim ambiguidade na definição de cobertura: pela regra do case, um procedimento em carência continua `coberto = true`,
e a carência aparece apenas em `dias_carencia_restantes`. As instruções não deixavam isso explícito.

**Lição:** definições de negócio compartilhadas (glossário) também fazem parte da fundação de dados. Dado certo e conta certa não bastam se o significado do campo for ambíguo.

**Mudanças na versão 2:**
- Instruções do assistente deixam explícito que a carência não altera `coberto` (vale igual para os atos 1, 3a e 3b, então os números da v1 e da v2 não são comparáveis entre si).
- Cenário 3b recebe também o resultado já calculado da cobertura.
- Chamada ao modelo com temperatura 0 explícita.

---

## Arquitetura

```mermaid
flowchart LR
    subgraph Fontes["Bronze · dados como chegam"]
        ERP[(ERP faturamento)]
        ADE[(Adesão / vendas)]
        APP[(App do beneficiário)]
        ATD[(Atendimentos)]
        DOC[/Regulamentos 2023 e 2025<br/>+ material comercial/]
    end

    subgraph Ato1["Ato 1 · IA sem fundação"]
        RAG1[Busca por nome +<br/>pedaços de tamanho fixo] --> LLM1{{LLM}}
    end

    subgraph Fundacao["Ato 2 · Fundação"]
        SIL[Silver<br/>padronização + CPF validado]
        MDM[MDM<br/>golden record]
        CON[Contrato vigente<br/>fonte: faturamento]
        USO[Uso no ano]
        CHK[Chunks por seção<br/>plano · versão · vigência]
        REG[Regras de cobertura<br/>extraídas dos regulamentos]
        DQ[Qualidade<br/>regras com tolerância]
        GOV[Governança UC<br/>descrições · tags LGPD · máscara]
        VW[[Views para IA<br/>sem CPF / contato]]
    end

    subgraph Ato3["Ato 3 · IA com fundação"]
        LLM3{{LLM}}
    end

    ERP & ADE & APP --> RAG1
    ATD --> RAG1
    DOC --> RAG1
    ERP & ADE & APP --> SIL --> MDM --> CON
    ATD --> SIL
    MDM --> USO
    DOC --> CHK --> REG
    CON & USO & REG & CHK --> DQ --> GOV --> VW --> LLM3
```

---

## Notebooks

| # | Notebook | O que faz |
|---|---|---|
| 00 | `00_config` | Parâmetros (volume, data de referência, limiares, modelos) e funções comuns. Detecta automaticamente os modelos de IA disponíveis. |
| 01 | `01_bronze_dados_sinteticos` | Gera 1.500 beneficiários em 3 sistemas com problemas reais (erros de digitação, CPF ausente/inválido, data invertida, contas duplicadas, plano desatualizado, homônimos, cancelamentos), 6 mil atendimentos e 7 documentos. Gera também o gabarito. |
| 02 | `02_ato1_ia_sem_fundacao` | Monta o contexto do jeito "protótipo" e pergunta ao LLM. Mede acerto por tipo de caso. |
| 03 | `03_silver_padronizacao` | Nome, CPF (com dígito verificador), datas, contatos e código de procedimento. |
| 04 | `04_mdm_golden_record` | CPF → blocking + score ponderado → clusters → sobrevivência por campo. Avaliação com precisão, recall e F1. |
| 05 | `05_documentos_para_ia` | Metadados extraídos do cabeçalho, chunks por seção com contexto, flags `vigente` e `normativo`, regras estruturadas e embeddings (opcional). |
| 06 | `06_contratos_e_uso` | Contrato vigente (faturamento), divergências de plano entre sistemas, atendimentos vinculados e uso anual. |
| 07 | `07_qualidade_dados` | Regras de qualidade declaradas como dado, histórico em `dq_resultados`, gate de publicação e quadro antes x depois. |
| 08 | `08_governanca_unity_catalog` | Descrições de tabelas e colunas, tags LGPD, máscara de CPF e views de consumo para IA. |
| 09 | `09_ato3_ia_com_fundacao` | Contexto montado só com as views para IA; cenários 3a e 3b; comparativo com o ato 1. |

### Tabelas geradas (`workspace.ai_foundation_odonto`)

- **Bronze:** `bronze_faturamento`, `bronze_adesao`, `bronze_app`, `bronze_atendimentos`
- **Silver:** `silver_cadastro_fontes`, `silver_atendimentos`, `silver_documentos_chunks`
- **Gold:** `gold_beneficiario`, `gold_xref_beneficiario`, `gold_contrato`, `gold_divergencia_plano`, `gold_atendimento`, `gold_uso_anual`, `gold_regras_cobertura`, `gold_documentos_embeddings`
- **Views para IA:** `vw_ia_beneficiario_contrato`, `vw_ia_regras_vigentes`, `vw_ia_uso_ano_corrente`, `vw_ia_documentos_vigentes`
- **Entrada dos atos:** `perguntas_atendimento` (pergunta e campos de formulário, sem resposta)
- **Controle:** `mdm_pares`, `mdm_metricas`, `dq_resultados`, `quadro_antes_depois`, `ato1_respostas`, `ato1_metricas`, `ato3_respostas`, `ato3_metricas`, `comparativo_atos`
- **Avaliação (nunca usadas pelo pipeline):** `gabarito_registros`, `gabarito_perguntas`

---

## Decisões de projeto

- **Conta é código, não LLM.** Carência e limite anual são calculados em SQL. Lição do case anterior: comparações determinísticas pertencem ao código, e a IA fica com o que exige linguagem.
- **Uma fonte da verdade por informação.** O plano e o status vêm do faturamento. O que o app e a venda dizem vira indicador de divergência, não verdade.
- **Documento é dado.** Plano, versão e vigência viram colunas. Material comercial é marcado como não normativo e fica fora do contexto da IA.
- **Metadado antes de embedding.** Para perguntas de regra, filtrar por plano e vigência acerta mais que busca semântica. O embedding complementa, não substitui.
- **A IA vê o mínimo.** As views de consumo não têm CPF, e-mail nem telefone.
- **Gabarito isolado.** Nenhum notebook do pipeline lê o gabarito para decidir nada: ele só mede.

---

## Como rodar

O projeto é um **bundle do Databricks** (`databricks.yml` + `resources/`) e foi feito para ser desenvolvido no **VS Code com Claude Code**.
Passo a passo completo: **[docs/setup-vscode-claude-code.md](docs/setup-vscode-claude-code.md)**.

Resumo:

```bash
databricks auth login --host https://SEU-WORKSPACE.cloud.databricks.com --profile free
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run ai_data_foundation -t dev     # job serverless: 01 → 09 com dependências
```

Sem CLI: importe a pasta `notebooks/` no workspace e rode de `01` a `09`, em ordem.

**Testar fora do Databricks** (sem IA real; `ai_query` vira um stub que só usa os cálculos do cenário 3b, para conferir que o contexto está certo):

```bash
pip install pyspark faker pandas
python tests/rodar_local.py
```

### Estrutura

```
├── databricks.yml                       bundle (alvo dev, perfil "free")
├── resources/ai_data_foundation.job.yml job com as 9 tarefas e dependências
├── notebooks/                           00_config + 01..09
├── tests/rodar_local.py                 execução local com PySpark
├── docs/setup-vscode-claude-code.md     passo a passo do ambiente
├── CLAUDE.md                            regras do projeto para o Claude Code
└── .vscode/                             extensões recomendadas
```

### Limites do Free Edition considerados

- Só computação serverless; **um** endpoint de Vector Search com uma unidade e somente índice Delta Sync. O Change Data Feed já fica habilitado nos chunks para isso.
- Nem todos os modelos estão disponíveis; por isso há detecção automática com lista de candidatos.
- Uso não comercial: o case usa apenas dados sintéticos, gerados com Faker (pt_BR).
- Tags, máscaras e comentários rodam com tratamento de erro: se algum recurso não existir no workspace, o notebook registra e segue.

---

## Próximos passos

- [ ] Índice no Vector Search (Delta Sync) filtrando por plano, vigência e normativo.
- [ ] Gate de qualidade bloqueando o job antes do ato 3 quando uma regra de severidade alta falhar.
- [ ] GitHub Actions: validar e fazer deploy do bundle a cada push.
- [ ] Documentos em PDF com `ai_parse_document` no lugar da extração por padrão de texto.
- [ ] Reimplementação na AWS (S3, Glue, Athena, Bedrock).

## Relacionado

- [mdm-dedup-ia-databricks](https://github.com/SergiodLima/mdm-dedup-ia-databricks): o MDM completo, com LLM julgando apenas os pares ambíguos.

---

Sergio de Lima · Engenharia de dados · integração, MDM e qualidade de dados
