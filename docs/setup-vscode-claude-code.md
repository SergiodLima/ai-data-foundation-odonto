# Passo a passo: desenvolver este projeto no VS Code com Claude Code e Databricks

Fluxo de trabalho:

```
VS Code ── Claude Code (agente que escreve o código com você, em português)
   │
   ├── Databricks CLI + bundle (databricks.yml) ──► deploy no workspace (Free Edition)
   ├── Extensão Databricks ──► rodar e depurar no serverless
   └── Git ──► GitHub (portfólio)
```

---

## 1. Instalar as ferramentas (uma vez)

| Ferramenta | Como instalar | Para que serve |
|---|---|---|
| VS Code | https://code.visualstudio.com (versão 1.104 ou superior) | editor |
| Git | https://git-scm.com | versionamento |
| Python 3.11+ | https://www.python.org | testes locais |
| Databricks CLI | Windows: `winget install Databricks.DatabricksCLI` · macOS: `brew tap databricks/tap && brew install databricks` · Linux: `curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh \| sh` | deploy do bundle |
| Extensão **Databricks** (VS Code) | aba Extensões → "Databricks" → a com selo de verificado | rodar código no workspace |
| Extensão **Claude Code** (VS Code) | aba Extensões → "Claude Code" (Anthropic) | o agente |

Ao abrir esta pasta, o VS Code sugere as extensões listadas em `.vscode/extensions.json`.

Confira a CLI:

```bash
databricks --version
```

## 2. Conectar a CLI ao seu Databricks Free Edition

Copie a URL do seu workspace (algo como `https://dbc-xxxx.cloud.databricks.com`) e rode:

```bash
databricks auth login --host https://SEU-WORKSPACE.cloud.databricks.com --profile free
```

O navegador abre para você entrar. A credencial fica em `~/.databrickscfg` no seu computador. O `databricks.yml` só aponta para o perfil `free`: **nenhuma credencial vai para o GitHub**.

Teste:

```bash
databricks current-user me --profile free
```

## 3. Colocar o projeto no GitHub

1. No GitHub, crie um repositório **vazio** chamado `ai-data-foundation-odonto` (sem README, sem .gitignore).
2. Descompacte o projeto, abra o terminal na pasta e rode:

```bash
git init
git add .
git commit -m "Primeira versão: atos 1, 2 e 3 do AI Data Foundation"
git branch -M main
git remote add origin https://github.com/SergiodLima/ai-data-foundation-odonto.git
git push -u origin main
```

3. Abra a pasta no VS Code: *File → Open Folder*.

## 4. Configurar a extensão Databricks

1. Clique no ícone do Databricks na barra lateral.
2. A extensão reconhece o `databricks.yml` e pede o host e a autenticação: escolha o perfil `free`.
3. Pronto: você pode rodar um notebook ou arquivo Python no serverless direto do editor.

## 5. Ensinar Databricks ao Claude Code

Na pasta do projeto:

```bash
databricks aitools install
```

Isso instala as skills oficiais da Databricks para agentes (padrões atuais de bundles, Unity Catalog, pipelines etc.).
O Claude Code passa a usar a documentação atual, em vez do que lembra de versões antigas.

O arquivo `CLAUDE.md` na raiz já traz as regras deste projeto: português, só agir com "faça", gabarito isolado, conta em código, sem credenciais.

## 6. Primeiro deploy e execução

```bash
databricks bundle validate             # confere a configuração
databricks bundle deploy -t dev        # sobe notebooks e cria o job "[dev seu_usuario] ai-data-foundation-odonto"
databricks bundle run ai_data_foundation -t dev   # roda o pipeline completo (01 → 09)
```

O job roda no serverless e respeita as dependências: bronze → (ato 1 | silver → MDM | documentos) → contrato e uso → qualidade → governança → ato 3.

Os resultados ficam nas tabelas `ato1_metricas`, `ato3_metricas` e `comparativo_atos`, e os notebooks 02 e 09 imprimem as tabelas prontas para colar no README.

## 7. O ciclo do dia a dia com o Claude Code

1. Abra o painel do Claude Code no VS Code e peça em português. Exemplo:
   *"Quero adicionar um índice no Vector Search para os chunks vigentes. Proponha o que mudar."*
2. Ele explica o plano. Você responde **"faça"** quando concordar.
3. Ele altera os arquivos e roda `python tests/rodar_local.py` (teste local, sem IA real).
4. `databricks bundle validate` e `databricks bundle deploy -t dev`.
5. Rode e confira no workspace.
6. Peça o commit (ou faça você): mensagem curta em português. `git push` quando quiser publicar.

Dicas:

- Peça uma coisa por vez e revise o diff antes de aceitar.
- Se o Claude Code sugerir algo que contradiga o `CLAUDE.md`, ele deve avisar; se não avisar, aponte o arquivo.
- Para tarefas grandes, peça primeiro só o plano.

## 8. Opcional, mais adiante

- **GitHub Actions:** deploy automático a cada push na `main` (precisa de um token salvo como *secret* no GitHub, nunca no código).
- **Servidor MCP da Databricks:** dá ao Claude Code acesso direto ao workspace (consultar tabelas, criar recursos). É poderoso, mas o agente passa a executar ações sozinho no Databricks. Comece pela CLI, em que você decide cada deploy.

## Problemas comuns

| Sintoma | O que fazer |
|---|---|
| `profile free not found` | rode de novo o passo 2 com `--profile free` |
| `Nenhum modelo de IA disponível` | no `00_config.py`, fixe `MODELO_IA` com um endpoint que aparece em *Serving* no seu workspace |
| Cota do Free Edition estourada | o compute volta no dia seguinte; dados e tabelas não se perdem |
| Tag ou máscara "não aplicado" no notebook 08 | recurso indisponível no seu workspace; o pipeline segue normalmente |
