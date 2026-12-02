# CLAUDE.md · AI Data Foundation (operadora odontológica)

Instruções para o Claude Code neste repositório. Leia antes de qualquer tarefa.

## Como trabalhar comigo

- **Idioma:** sempre em português (respostas, comentários no código, mensagens de commit, README).
- **Só aja quando eu disser "faça".** Se eu fizer uma pergunta, responda e proponha; não edite arquivos, não rode deploy, não faça commit.
- **Antes de agir, explique:** o que vai fazer, por quê, o que está levando em conta e o que eu talvez não esteja vendo (riscos, alternativas, impacto em outros notebooks).
- Mudanças pequenas e revisáveis. Diga quais arquivos vai alterar.

## O projeto

Case de portfólio em três atos, no Databricks Free Edition, com dados 100% sintéticos:

1. **Ato 1** (`02_ato1_ia_sem_fundacao`): IA responde perguntas de cobertura com dados crus.
2. **Ato 2** (`03` a `08`): fundação de dados (silver, MDM, documentos, contrato e uso, qualidade, governança).
3. **Ato 3** (`09_ato3_ia_com_fundacao`): mesmas perguntas, contexto das views governadas, cenários 3a (fatos) e 3b (fatos + cálculos).

Estrutura:

```
databricks.yml                     bundle (alvo dev, perfil "free")
resources/ai_data_foundation.job.yml   job serverless com as 9 tarefas e dependências
notebooks/00_config.py             parâmetros e funções comuns (%run em todos)
notebooks/01..09_*.py              notebooks no formato fonte do Databricks
tests/rodar_local.py               roda tudo em PySpark local com ai_query simulada
docs/                              guias
```

## Regras do projeto (não quebre)

- **Gabarito isolado:** `gabarito_perguntas` e `gabarito_registros` só podem ser lidos para **avaliar**. Nenhuma etapa do pipeline nem a montagem de contexto pode usá-los. A entrada dos atos é `perguntas_atendimento`.
- **Comparação justa:** atos 1 e 3 usam as mesmas `INSTRUCOES_ASSISTENTE`, `montar_prompt_final`, `perguntar_ia` e `avaliar` do `00_config`. Não crie versões separadas.
- **Conta é código:** carência, limite anual e status do contrato são calculados em SQL/PySpark, nunca pedidos ao LLM como fonte da verdade.
- **Uma fonte da verdade:** plano e status vêm do faturamento (ERP).
- **Dados sintéticos apenas.** Nada de cliente, empresa real ou dado pessoal real. A operadora "OdontoVida" é fictícia.
- **Sem credenciais em arquivo:** nunca escreva host com token, PAT ou senha em código, YAML ou notebook. A autenticação fica em `~/.databrickscfg`.
- **Free Edition:** só serverless; Python e SQL (sem R/Scala); 1 endpoint de Vector Search, só Delta Sync. Recursos de governança rodam via `sql_seguro` (não quebram se faltarem).
- **ANSI ligado no serverless:** use `try_cast` / `try_to_timestamp` para conversões que podem falhar.
- Formato dos notebooks: `# Databricks notebook source`, células separadas por `# COMMAND ----------`, markdown com `# MAGIC %md`.

## Comandos

```bash
# opcional: testar a lógica localmente (sem IA real); no Windows o PySpark local não é prático
python tests/rodar_local.py

# bundle
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run ai_data_foundation -t dev
```

Obrigatório antes de propor um commit: `databricks bundle validate` sem erro → `databricks bundle deploy -t dev` → um run do job (`databricks bundle run ai_data_foundation -t dev`) sem falhas. O teste local é opcional.

## Commits

- Mensagens em português, no imperativo e curtas (ex.: `Adiciona cenário 3b ao ato 3`).
- Não faça `git push` sem eu pedir.
