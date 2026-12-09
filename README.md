# 🎬 IMDb Medallion — Pipeline de dados de filmes com Apache Airflow

Pipeline em **arquitetura medalhão (Bronze → Silver → Gold)** que transforma os
[datasets públicos do IMDb](https://developer.imdb.com/non-commercial-datasets/) —
milhões de títulos, atualizados todo dia — em métricas analíticas sobre filmes:
melhores filmes por gênero, panorama por década, **filmes em alta** e ranking de diretores.

> Trabalho final da disciplina **Orquestração de Workflows** — Pós-graduação em Engenharia de IA e MLOps (IEC PUC Minas).

📹 **Pitch em vídeo:** _(link a ser adicionado — YouTube não listado / Google Drive)_

---

## 1. O problema

O IMDb publica diariamente arquivos `.tsv.gz` com todo o seu catálogo. Eles são ótimos,
mas difíceis de usar direto:

- **São enormes e misturam tudo**: ~12 milhões de títulos (episódios, curtas, games...) e ~14 milhões de pessoas — só ~5% dos títulos são filmes.
- **São sujos**: `\N` no lugar de nulo, listas dentro de campos (`Crime,Drama`), anos e durações inválidos, aspas soltas em títulos.
- **Só existe o "agora"**: cada arquivo é uma foto do dia. Quem não guarda o histórico **perde para sempre** a evolução de notas e votos — é impossível saber o que está "em alta".
- **Nota média engana**: um filme com nota 9,8 e 40 votos aparece acima de *O Poderoso Chefão*.

O pipeline resolve isso: guarda uma cópia fiel de cada dia, limpa e modela os dados, constrói um
**histórico diário de notas** e publica métricas confiáveis (nota bayesiana ponderada) prontas
para um BI ou para análise em SQL.

## 2. Arquitetura

```mermaid
flowchart LR
    SRC[("datasets.imdbws.com<br/>4 arquivos .tsv.gz<br/>~640 MB/dia")]

    subgraph AIRFLOW["Apache Airflow 2.10 · LocalExecutor · diário às 21h (America/Sao_Paulo)"]
        direction LR
        subgraph B["🥉 Bronze"]
            B1["ingerir × 4<br/>(dynamic task mapping)"] --> B2[aplicar_retencao]
        end
        subgraph S["🥈 Silver"]
            S1[filmes] --> S2[notas]
            S1 --> S3[diretores] --> S4[pessoas]
        end
        Q{{"portão de<br/>qualidade"}}
        subgraph G["🥇 Gold"]
            G1["construir_modelo × 4<br/>(dynamic task mapping)"]
        end
        B --> S --> Q --> G --> R[publicar_resumo]
    end

    SRC --> B1
    B1 -. "data/bronze/imdb/&lt;dataset&gt;/dt=AAAA-MM-DD/" .-> FS[("Disco<br/>arquivos brutos<br/>+ manifesto sha256")]
    S -.-> DW[("Postgres DW<br/>silver.* · gold.* · meta.*")]
    G -.-> DW
    DW --> BI["SQL / DBeaver / BI<br/>views gold.v_*"]
```

### Grafo da DAG

```
preparar_schema → definir_snapshot   (dia novo no IMDb? senão: execução pulada)
  → bronze.ingerir[title.basics | title.ratings | title.crew | name.basics] → bronze.aplicar_retencao
  → silver.filmes → { silver.notas , silver.diretores → silver.pessoas }
  → portao_de_qualidade
  → gold.construir_modelo[top_movies_by_genre | genre_decade_stats | trending_movies | director_ranking]
  → publicar_resumo
```

### O que cada task faz

**Preparação (antes das camadas)**

| Task | O que faz |
|---|---|
| `preparar_schema` | Executa o DDL de [`schema.sql`](dags/imdb/sql/schema.sql) no DW. Tudo é `CREATE ... IF NOT EXISTS`: no primeiro uso cria schemas, tabelas e views; nas execuções seguintes não altera nada. |
| `definir_snapshot` | Decide **qual dia** a execução processa. Faz um `HEAD` no IMDb (sem baixar) e lê o `Last-Modified`: essa data de publicação vira o `snapshot_date`, repassado a todas as tasks via XCom. Se a Gold desse dia já existe, lança `AirflowSkipException` e **a execução inteira é pulada** (tasks em rosa), em vez de reprocessar dados repetidos. Também trata os parâmetros de reprocessamento (`snapshot_date`, `forcar_reprocessamento`). |

**🥉 Bronze: ingestão do dado bruto**

| Task | O que faz |
|---|---|
| `ingerir [4]` | Uma instância por arquivo do IMDb (`title.basics`, `title.ratings`, `title.crew`, `name.basics`), criadas por *dynamic task mapping* e executadas em **paralelo**. Baixa em streaming para um arquivo `.part`, confere tamanho e data de publicação, renomeia de forma atômica para `data/bronze/imdb/<dataset>/dt=<snapshot_date>/` e grava o `_manifest.json` (sha256, ETag, Last-Modified). Se a partição já existe com checksum válido, o download é pulado. Registra cada arquivo em `meta.bronze_files`. |
| `aplicar_retencao` | Remove as partições mais antigas, mantendo as N mais recentes de cada arquivo (padrão 7, `IMDB_BRONZE_RETENTION`). Cada dia ocupa ~640 MB. |

**🥈 Silver: limpeza, tipagem e carga no DW**

Todas usam o pool `dw_pool` e rodam numa única transação cada: leem a Bronze em blocos de 500 mil
linhas, carregam numa tabela temporária via `COPY` e então gravam na tabela final.

| Task | O que faz |
|---|---|
| `filmes` | Lê `title.basics` (~12 milhões de títulos), **mantém só filmes** (~760 mil), converte `\N` em nulo, tipa ano e duração (valores impossíveis viram nulo) e deduplica. Faz **upsert** em `silver.movies`: preserva `first_seen`, atualiza `last_seen` e só muda `updated_at` quando algum campo mudou de fato. Recria `silver.movie_genres` (um registro por filme × gênero). Roda primeiro e tem prioridade maior, porque as demais dependem da lista de filmes. |
| `notas` | Lê `title.ratings`, descarta notas fora de 1–10 ou sem votos e grava em `silver.ratings_history` a nota e os votos **de cada filme naquele dia**, substituindo apenas a partição do `snapshot_date`. É esse histórico diário que permite calcular o "Em alta". Roda **em paralelo** com `diretores`. |
| `diretores` | Lê `title.crew`, separa a lista de diretores de cada título (`nm1,nm2` → uma linha por diretor), mantém só os filmes da Silver e recria `silver.movie_directors`. |
| `pessoas` | Lê `name.basics` (~14 milhões de pessoas) e mantém **só quem dirigiu algum filme** (~290 mil), com upsert em `silver.people`. Depende de `diretores`, porque precisa saber quem procurar. |

**Portão de qualidade**

| Task | O que faz |
|---|---|
| `portao_de_qualidade` | Executa os checks declarados em [`quality.py`](dags/imdb/quality.py) (tabela na seção 6) e grava cada resultado em `meta.quality_checks`. Checks `error` reprovados interrompem o pipeline com `AirflowFailException`, **sem retry** (dado ruim não se corrige tentando de novo), e a Gold não é atualizada; checks `warn` apenas registram. |

**🥇 Gold: métricas para consumo**

| Task | O que faz |
|---|---|
| `construir_modelo [4]` | Uma instância por modelo, cada uma executando um arquivo de [`sql/gold/`](dags/imdb/sql/gold/): `top_movies_by_genre`, `genre_decade_stats`, `trending_movies` e `director_ranking` (descritos acima). Cada modelo apaga e reinsere a partição do `snapshot_date` numa transação. Pelo `dw_pool`, rodam **no máximo 2 ao mesmo tempo**. |

**Encerramento**

| Task | O que faz |
|---|---|
| `publicar_resumo` | Registra o snapshot da execução em `meta.pipeline_runs` e escreve no log um resumo em Markdown: linhas por tabela Gold, top 5 de Drama e os filmes em alta. Tem SLA de 2h: se o pipeline passar disso, o `sla_miss_callback` registra o atraso. |

Em todas as tasks valem os `default_args` da DAG: **3 retries com backoff exponencial**
(1 → 2 → 4 min), `execution_timeout` de 45 min e callbacks que registram retries e falhas em
`meta.task_events`.

### As camadas

| Camada | Armazenamento | Conteúdo | Estratégia de escrita |
|---|---|---|---|
| **🥉 Bronze** | Arquivos em `data/bronze/imdb/<dataset>/dt=AAAA-MM-DD/` | Os 4 `.tsv.gz` **exatamente como vieram** da fonte + `_manifest.json` (sha256, tamanho, ETag, Last-Modified) | Imutável. Download em streaming para `.part` e `rename` atômico. Se a partição do dia já existe e o checksum confere, **pula o download**. Retenção dos últimos 7 dias (configurável). |
| **🥈 Silver** | Postgres, schema `silver` | `movies`, `movie_genres`, `movie_directors`, `people`, **`ratings_history`** | Só filmes; tipagem, `\N`→NULL, valores impossíveis→NULL, deduplicação. Upsert/substituição por tabela (ver seção 6). |
| **🥇 Gold** | Postgres, schema `gold` | `top_movies_by_genre`, `genre_decade_stats`, `trending_movies`, `director_ranking` (+ views `gold.v_*` sempre no último snapshot) | Cada modelo é um arquivo SQL; `DELETE` da partição `snapshot_date` + `INSERT` numa transação. |
| **meta** | Postgres, schema `meta` | `bronze_files`, `quality_checks`, `pipeline_runs`, `task_events` | Auditoria e observabilidade do próprio pipeline. |

### Modelos Gold

| Tabela | Pergunta que responde |
|---|---|
| `top_movies_by_genre` | Quais os 20 melhores filmes de cada gênero? Usa a **nota ponderada bayesiana** do IMDb Top 250: `WR = v/(v+m)·R + m/(v+m)·C` (m = 25.000 votos), que impede filmes com poucos votos de dominarem o ranking. |
| `genre_decade_stats` | Como a produção, a nota média, o engajamento (votos) e a duração mediana evoluíram por década e gênero? |
| `trending_movies` | Quais filmes **mais ganharam votos desde o snapshot anterior**? Só é possível porque a Silver guarda o histórico diário — o IMDb não fornece isso. |
| `director_ranking` | Quais diretores são mais consistentes (≥ 5 filmes com ≥ 10 mil votos cada)? Inclui o melhor filme de cada um. |

## 3. Requisitos mínimos do trabalho — onde cada um está

O enunciado pede seis requisitos mínimos. A tabela mostra **onde cada um está no código** e
**como conferir** com o ambiente rodando.

| Requisito | Como o projeto atende | Onde está | Como conferir |
|---|---|---|---|
| **Agendamento ou trigger** | Cron diário `0 21 * * *` com timezone explícito (America/Sao_Paulo) e `catchup=False`. Também aceita disparo manual (▶ Trigger DAG), com parâmetros para reprocessar um dia. | [`dags/imdb_medallion.py`](dags/imdb_medallion.py) (`@dag(schedule=...)`) | UI → DAG `imdb_medallion` → *Details*: `Schedule` = `0 21 * * *` e o horário da próxima execução. |
| **Resiliência** | Retry com **backoff exponencial** em todas as tasks (3 tentativas, 1 → 2 → 4 min); 5 tentativas no download; `execution_timeout`; **callbacks** `on_retry`, `on_failure`, `on_success` e `sla_miss`; portão de qualidade que **impede dado ruim de chegar à Gold**. | `default_args` em [`dags/imdb_medallion.py`](dags/imdb_medallion.py), [`dags/imdb/callbacks.py`](dags/imdb/callbacks.py), [`dags/imdb/quality.py`](dags/imdb/quality.py) | Passo 8 do roteiro abaixo (simular uma falha) e `SELECT * FROM meta.task_events;` |
| **Idempotência** | Bronze: partição por dia com checksum (pula se já existe). Silver: `UPSERT` e substituição de partição. Gold: `DELETE + INSERT` por `snapshot_date`. Tudo em **uma transação por task**. Um dia já processado não é processado de novo. | [`dags/imdb/bronze.py`](dags/imdb/bronze.py), [`dags/imdb/silver.py`](dags/imdb/silver.py), [`dags/imdb/sql/gold/`](dags/imdb/sql/gold/) | Passo 7 do roteiro abaixo: reprocessar o mesmo dia e comparar as contagens (ficam idênticas). |
| **Modularidade** | A DAG só orquestra; cada camada é um módulo Python; cada modelo Gold é um arquivo SQL; transformações são funções puras com testes. Tasks agrupadas em **TaskGroups** (bronze/silver/gold) e geradas com **dynamic task mapping**. | [`dags/imdb/`](dags/imdb/), [`tests/`](tests/) | UI → *Graph*: três grupos e tasks `[4]`. Testes: comando na seção 5.6. |
| **Persistência** | Bronze: arquivos `.tsv.gz` originais em `data/bronze/`. Silver, Gold e auditoria: Postgres (container `imdb-dw`) com volume Docker. | [`dags/imdb/sql/schema.sql`](dags/imdb/sql/schema.sql), [`docker-compose.yml`](docker-compose.yml) | Passo 6 do roteiro abaixo (consultas SQL) e a pasta `data/bronze/imdb/`. |
| **Observabilidade** | UI do Airflow (Grid, Graph, Gantt, logs, XComs com estatísticas de cada carga) + schema `meta` no banco: arquivos baixados, resultado dos checks de qualidade, execuções e eventos de falha. | [`dags/imdb/callbacks.py`](dags/imdb/callbacks.py), [`dags/imdb/quality.py`](dags/imdb/quality.py) | UI → *Grid* / *Gantt* / *Logs*; `SELECT * FROM meta.pipeline_runs;` e `meta.quality_checks`. |

Requisitos de entrega também atendidos: **dockerizado** (sobe com `docker compose up -d`, sem
instalar nada além do Docker) e **documentação no repositório** (este README).

## 4. Ferramentas e por quê

| Ferramenta | Papel | Por que ela |
|---|---|---|
| **Apache Airflow 2.10** | Orquestrador | O problema é um **batch diário com horário fixo** e dependências bem definidas entre camadas — exatamente o caso de uso clássico do Airflow (agendamento cron com timezone, retries, callbacks, pools, TaskGroups, dynamic task mapping e uma UI madura com Grid, Graph, Gantt e logs). |
| **LocalExecutor** | Execução das tasks | Uma máquina dá conta: o gargalo é I/O (download) e o banco, não CPU. O CeleryExecutor traria Redis e workers só para paralelizar 4 tasks. Como o código da DAG **não muda com o executor**, escalar no futuro é só trocar a configuração. |
| **PostgreSQL 16** (DW) | Silver, Gold e auditoria | `COPY` para carga em massa, `ON CONFLICT` para upsert, transações para cargas atômicas, window functions e `percentile_cont` para a Gold. Banco separado do metadata do Airflow (isolamento: o pipeline não compete com o scheduler). |
| **Arquivos `.tsv.gz` no disco** (Bronze) | Dado bruto | A Bronze tem que ser uma cópia fiel e barata. Guardar o arquivo original (comprimido) permite **reprocessar Silver/Gold de qualquer dia** sem depender da fonte, que só publica o dia atual. |
| **pandas (em chunks)** | Leitura/limpeza | Lê os TSVs em blocos de 500 mil linhas: memória constante mesmo com arquivos de 300 MB comprimidos. |
| **Docker Compose** | Infraestrutura | Um `docker compose up -d` sobe tudo do zero, igual em qualquer máquina. |
| **pytest** | Testes | As transformações da Silver são funções puras (`dags/imdb/transforms.py`), testadas sem Airflow e sem banco. |

**Por que Airflow e não Prefect?** O Prefect brilha em fluxos *event-driven* e dinâmicos
(Automations, `.serve()`), mas aqui não há evento a reagir: o IMDb publica uma vez por dia, e
basta processar no fim do dia. Precisávamos de agendamento robusto, controle de concorrência no banco (**pools**) e
visualização de dependências entre camadas (**TaskGroups** no Graph) — pontos fortes do Airflow.

## 5. Como executar (do zero)

### 5.1 Pré-requisitos

| Item | Detalhe |
|---|---|
| **Docker Desktop** (Windows/macOS) ou Docker Engine + Compose v2 (Linux) | Nada mais precisa ser instalado: Airflow, Postgres e Python rodam em containers. |
| **Memória** | ~4 GB livres para os containers (Docker Desktop → *Settings → Resources*). |
| **Disco** | ~6 GB: cada dia da Bronze ocupa ~640 MB e são mantidos os 7 mais recentes (configurável). |
| **Internet** | Para baixar as imagens Docker (1ª vez) e os arquivos do IMDb (~640 MB por dia). |
| **Portas livres** | **8080** (Airflow) e **5434** (Postgres do DW). A porta do DW pode ser trocada no `.env` (seção 5.7). |

### 5.2 Passo a passo

**Passo 1 — Baixar o projeto**

```bash
git clone https://github.com/VictorFMag/PUC-Minas-Trabalho-Final-Orquestracao-Workflows.git
cd PUC-Minas-Trabalho-Final-Orquestracao-Workflows
```

**Passo 2 — Subir o ambiente**

```bash
docker compose up -d
```

Na primeira vez o Docker baixa as imagens (alguns minutos). São criados 5 containers:

| Container | Função |
|---|---|
| `imdb-airflow-meta` | Postgres com os metadados do Airflow (estado das DAGs e execuções) |
| `imdb-dw` | Postgres do Data Warehouse: schemas `silver`, `gold` e `meta` |
| `imdb-airflow-init` | Roda **uma vez e termina**: cria as tabelas do Airflow, o usuário `admin` e o pool `dw_pool` |
| `imdb-airflow-scheduler` | Agenda e executa as tasks (LocalExecutor) |
| `imdb-airflow-webserver` | Interface web na porta 8080 |

**Passo 3 — Conferir se subiu**

```bash
docker compose ps -a
```

Esperado (depois de ~1 minuto): `imdb-airflow-init` com status **Exited (0)** — é o normal, ele só
inicializa — e os outros quatro **Up (healthy)**.

**Passo 4 — Abrir o Airflow**

Acesse **http://localhost:8080** — usuário **`admin`**, senha **`admin`**.

A DAG **`imdb_medallion`** aparece **ativa** e a **primeira execução começa sozinha** (o Airflow
executa o horário agendado mais recente). Se preferir disparar você mesmo, clique em
▶ **Trigger DAG**.

**Passo 5 — Acompanhar a execução**

Clique no nome da DAG. A primeira execução leva **~3 a 15 minutos** (depende da internet: baixa
~640 MB e carrega ~1,5 milhão de linhas no Postgres).

| Aba | O que mostra |
|---|---|
| **Grid** | Uma coluna por execução, um quadrado por task: verde = sucesso, verde-claro = rodando, cinza = na fila, vermelho = falhou, rosa = pulada |
| **Graph** | O fluxo Bronze → Silver → qualidade → Gold; `[4]` indica tasks geradas dinamicamente |
| **Gantt** | Uma barra por task no tempo; barras sobrepostas = tasks que rodaram **em paralelo** |
| **Logs** (clicando numa task) | O que a task fez; em `publicar_resumo` há um resumo do snapshot com o top 5 de Drama |
| **XCom** (clicando numa task) | Estatísticas de cada carga: linhas lidas, filmes novos, alterados... |

Ao final, todas as tasks ficam verdes. Depois disso, o pipeline roda sozinho **todo dia às 21h**
(horário de Brasília), enquanto o Docker estiver ligado.

**Passo 6 — Consultar os resultados**

Pelo terminal, sem instalar nada:

```bash
docker exec -it imdb-dw psql -U imdb -d imdb
```

Ou por um cliente gráfico (DBeaver, pgAdmin...): host `localhost`, porta `5434`, banco `imdb`,
usuário `imdb`, senha `imdb`.

> A porta 5434 é do **Postgres**, não um site: ela não abre no navegador.

```sql
-- Top 10 de Ficção Científica (nota ponderada)
SELECT rank, title, start_year, average_rating, num_votes, weighted_rating
FROM gold.v_top_movies_by_genre WHERE genre = 'Sci-Fi' AND rank <= 10;

-- Quais dias já foram capturados
SELECT snapshot_date, count(*) AS filmes, sum(num_votes) AS votos
FROM silver.ratings_history GROUP BY 1 ORDER BY 1;

-- Filmes em alta (precisa de 2 dias capturados)
SELECT rank, title, votes_delta, votes_growth_pct, previous_snapshot
FROM gold.v_trending_movies LIMIT 10;

-- Diretores mais consistentes
SELECT rank, director, n_movies, avg_rating, best_title FROM gold.v_director_ranking LIMIT 10;

-- Como o drama evoluiu por década
SELECT decade, n_movies, avg_rating, median_runtime_min
FROM gold.v_genre_decade_stats WHERE genre = 'Drama' ORDER BY decade;

-- Saúde do pipeline
SELECT * FROM meta.pipeline_runs ORDER BY start_date DESC;
SELECT * FROM meta.quality_checks ORDER BY snapshot_date DESC, check_name;
SELECT * FROM meta.bronze_files ORDER BY snapshot_date DESC;
```

Para sair do `psql`: `\q`.

**Passo 7 — Demonstrar a idempotência**

1. Anote as contagens:
   ```bash
   docker exec imdb-dw psql -U imdb -d imdb -c "SELECT (SELECT count(*) FROM silver.movies) filmes, (SELECT count(*) FROM silver.ratings_history) notas, (SELECT count(*) FROM gold.top_movies_by_genre) gold_top"
   ```
2. No Airflow: ▶ **Trigger DAG w/ config** e informe:
   ```json
   {"forcar_reprocessamento": true}
   ```
   Isso reprocessa o dia atual inteiro, mesmo já tendo sido feito. Os downloads são pulados
   (a Bronze do dia já existe e o checksum confere — veja o log de `bronze.ingerir`).
3. Rode o comando do item 1 de novo: **as contagens são idênticas**. Nada foi duplicado.

Sem esse parâmetro, um Trigger num dia já processado é **pulado** em segundos (tasks rosa):
o pipeline percebe que o IMDb ainda não publicou um dia novo.

**Passo 8 — Demonstrar a resiliência (opcional)**

Derrube o banco do DW enquanto uma execução roda e veja o retry agir:

```bash
docker stop imdb-dw     # durante uma execução (ex.: com a task silver.filmes rodando)
# aguarde a task falhar e ficar amarela (up_for_retry) no Grid
docker start imdb-dw
```

A task volta sozinha na próxima tentativa (backoff de 1 → 2 → 4 min) e a execução termina verde.
Como cada carga roda numa transação, a tentativa que falhou não deixou nada pela metade. As
tentativas aparecem no log da task (uma aba por tentativa). O banco do Airflow é outro container,
por isso o orquestrador continua funcionando enquanto o DW está fora do ar.

### 5.3 Reprocessar um dia que já está na Bronze

▶ **Trigger DAG w/ config**:

```json
{"snapshot_date": "2026-12-08"}
```

Refaz Silver e Gold daquele dia a partir dos arquivos guardados (útil depois de mudar uma regra da
Gold). Se a Bronze daquele dia não existir mais, a execução falha com uma mensagem clara: o IMDb
só publica o dia atual, então o pipeline não pode buscar o passado.

### 5.4 Uso diário

- O pipeline roda **todo dia às 21h**. Basta o **computador ligado** e o **Docker Desktop aberto**
  (os containers voltam sozinhos quando o Docker abre). Não é preciso deixar navegador ou terminal abertos.
- Se o computador estiver desligado às 21h, a execução roda **assim que o Docker voltar**.
- Dica: no Docker Desktop, ative *Settings → General → Start Docker Desktop when you sign in*.

### 5.5 Desligar e limpar

| Comando | Efeito |
|---|---|
| `docker compose stop` | Para os containers; tudo é mantido |
| `docker compose down` | Remove os containers; **mantém** os bancos (volumes) e a Bronze |
| `docker compose down -v` | ⚠️ **Apaga os bancos**: histórico do Airflow, Silver, Gold e os dias acumulados. A Bronze em `./data` continua |

### 5.6 Rodar os testes

```bash
docker compose run --rm --no-deps airflow-scheduler bash -c "pip install -q pytest && python -m pytest -q /opt/airflow/tests"
```

Esperado: `6 passed`.

### 5.7 Configuração opcional

Copie `.env.example` para `.env` e ajuste:

| Variável | Padrão | Para quê |
|---|---|---|
| `DW_PORT` | `5434` | Porta do Postgres do DW no seu computador |
| `DW_USER` / `DW_PASSWORD` / `DW_DB` | `imdb` | Credenciais do DW |
| `IMDB_BRONZE_RETENTION` | `7` | Quantos dias de arquivos brutos manter |
| `IMDB_DAG_PAUSED` | `false` | `true` faz a DAG subir pausada (para disparar só manualmente) |

Depois: `docker compose up -d`.

### 5.8 Problemas comuns

| Sintoma | Causa e solução |
|---|---|
| `port is already allocated` ao subir | Outra aplicação usa a porta 8080 ou 5434. Pare a outra aplicação ou troque `DW_PORT` no `.env`. |
| `imdb-airflow-init` com `Exited (1)` | Veja o motivo com `docker compose logs airflow-init`. Normalmente é o banco que ainda não subiu: rode `docker compose up -d` de novo. |
| A DAG não aparece na UI | Espere ~30 s e recarregue. Se persistir: `docker exec imdb-airflow-scheduler airflow dags list-import-errors`. |
| Execução com todas as tasks **rosa** (skipped) | Não é erro: o dia publicado pelo IMDb já foi processado. Para forçar, use o Passo 7. |
| Task vermelha em `bronze.ingerir` | Falha de rede ao baixar do IMDb mesmo após 5 tentativas. Verifique a internet e clique em *Clear* na task. |
| Containers reiniciando / lentidão | Pouca memória. Aumente a memória do Docker Desktop (*Settings → Resources*) para pelo menos 4 GB. |
| Linux: erro de permissão em `logs/` ou `data/` | `sudo chown -R 50000:0 logs data` e suba de novo. |

## 6. Decisões técnicas

### Idempotência — reexecutar nunca duplica

Cada camada tem a estratégia que faz sentido para o seu tipo de dado:

| Onde | Estratégia | Por quê |
|---|---|---|
| Bronze | Partição por dia + manifesto com **sha256**; se existe e é íntegra, pula | Reexecutar um dia usa **os mesmos bytes** → Silver e Gold reprodutíveis. Escrita em `.part` + `os.replace` (atômico): nunca há arquivo pela metade com o nome final. |
| `silver.movies`, `silver.people` | **UPSERT** (`INSERT ... ON CONFLICT DO UPDATE`) | São entidades: o filme é o mesmo, os atributos mudam. O upsert preserva `first_seen` e só atualiza `updated_at` quando algum campo **realmente mudou** (`IS DISTINCT FROM`) — dá para saber o que mudou em cada dia. |
| `silver.movie_genres`, `silver.movie_directors` | **Substituição completa** (`TRUNCATE` + `INSERT`) na mesma transação | São 100% derivadas do snapshot atual; recalcular é mais simples e correto que diff. |
| `silver.ratings_history` | **DELETE + INSERT da partição `snapshot_date`** | É uma série temporal: cada dia é uma partição que pode ser reescrita sem afetar os outros dias. |
| Gold | **DELETE + INSERT por `snapshot_date`**, numa transação | Mesmo contrato para todos os modelos. Graças ao MVCC do Postgres, quem consulta durante a carga continua vendo a versão anterior completa. |

Toda carga Silver/Gold roda **numa única transação**: se a task cair no meio, é feito rollback e
o retry recomeça de um estado consistente. (Veja o Passo 7 da seção 5: reprocessar o mesmo dia mantém as contagens idênticas.)

### Resiliência

- **Retry com backoff exponencial** em todas as tasks: 3 tentativas, 1 → 2 → 4 min (máx. 20 min). As tasks de download têm 5 tentativas a partir de 30 s — falhas de rede são as mais prováveis.
- **Download verificado**: compara bytes recebidos com o `Content-Length`; download incompleto vira exceção → retry.
- **Portão de qualidade sem retry** (`retries=0` + `AirflowFailException`): se o dado está ruim, tentar de novo não resolve, e **a Gold não é atualizada com dado ruim** — as views continuam mostrando o último snapshot bom.
- **Callbacks de ciclo de vida** (`on_retry`, `on_failure`, `on_success` na DAG e nas tasks, e `sla_miss_callback`) gravam em `meta.task_events` / `meta.pipeline_runs`. São blindados com `try/except`: **observabilidade nunca derruba o pipeline**. É o ponto de integração para Slack/e-mail.
- **`execution_timeout`** de 45 min por task: nada fica travado para sempre.
- **SLA** de 2h no fim do pipeline.

### Controle de concorrência

- **Pool `dw_pool` (2 slots)**: as cargas pesadas da Silver e os modelos Gold disputam o mesmo Postgres. O pool garante no máximo 2 simultâneas, evitando esgotar memória e conexões do banco. `silver.filmes` tem `priority_weight` maior porque todo o resto depende dele.
- **`max_active_runs=1`**: duas execuções ao mesmo tempo brigariam pelas mesmas partições.

### Agendamento e o "snapshot_date" — sempre um dia novo, nunca um dia falso

O IMDb publica os arquivos **uma vez por dia, mas o horário varia**. Se o dia do snapshot fosse
"a data em que o pipeline rodou", uma execução feita antes da publicação gravaria os dados de
ontem com a data de hoje — um **dia falso**, que zeraria o "Em alta".

Por isso a task `definir_snapshot` faz um `HEAD` (sem baixar nada) e usa o header
**`Last-Modified`** da fonte: **o dia do snapshot é a data em que o IMDb publicou os arquivos**
(no fuso de São Paulo).

| Situação | O que acontece |
|---|---|
| IMDb publicou um dia que ainda não foi processado | Processa esse dia (Bronze → Silver → Gold) |
| Esse dia já foi processado (a Gold daquele dia já existe) | `AirflowSkipException`: a execução inteira é pulada em segundos e registrada como `sem_dado_novo` |
| O IMDb publica no meio da execução | O download confere o `Last-Modified` de novo; se mudou de dia, falha em vez de misturar dias |
| `{"snapshot_date": "AAAA-MM-DD"}` no Trigger | Reprocessa aquele dia a partir da Bronze guardada (recusa se a Bronze não existe) |
| `{"forcar_reprocessamento": true}` no Trigger | Refaz o dia atual mesmo já processado (demonstra a idempotência) |

- **Cron `0 21 * * *`** em America/Sao_Paulo (timezone explícito): o IMDb publica pela manhã, em
  horário variável; rodar no fim do dia dá folga de sobra para o arquivo novo já estar disponível.
  Se ainda assim não houver dia novo, a execução é pulada — nunca grava um dia falso.
- **`catchup=False`**: a fonte só publica o dia atual, então não existe dado para backfill.

### Modularidade

```
dags/
├── imdb_medallion.py        # só a orquestração: tasks, dependências, retries, pools
└── imdb/
    ├── config.py            # parâmetros (fonte, retenção, regras de negócio)
    ├── bronze.py            # download, manifesto, retenção
    ├── transforms.py        # transformações puras (testadas com pytest)
    ├── silver.py            # cargas Silver (staging temporária + COPY + upsert)
    ├── quality.py           # portão de qualidade declarativo
    ├── gold.py              # executor dos modelos Gold
    ├── callbacks.py         # auditoria e alertas
    ├── db.py                # conexão, transação, COPY
    └── sql/
        ├── schema.sql       # DDL idempotente
        └── gold/*.sql       # um arquivo por modelo Gold
```

A DAG não contém regra de negócio; os módulos não conhecem o Airflow (exceto callbacks). Para
**adicionar um modelo Gold**: crie `sql/gold/<nome>.sql`, a tabela em `schema.sql` e acrescente o
nome em `config.GOLD_MODELS` — o *dynamic task mapping* cria a task sozinho.

### Volume e desempenho

- Leitura em **chunks de 500 mil linhas** com `usecols`: memória constante.
- Filtragem cedo: só filmes entram na Silver (~5% dos títulos); de `name.basics` (~14 mi de pessoas) só entram **diretores de filmes**.
- Carga via **`COPY`** numa tabela temporária + `INSERT ... SELECT` / `ON CONFLICT` — ordens de grandeza mais rápido que inserts linha a linha.

### Observabilidade

- **UI do Airflow**: Grid (estado por execução), Graph com TaskGroups por camada, Gantt (onde está o tempo), logs de cada task, XComs com as estatísticas de cada carga (lidas, novos, alterados...).
- **Log de `publicar_resumo`**: um resumo em Markdown do snapshot (linhas por tabela Gold, top 5, em alta).
- **Schema `meta`**: `bronze_files` (o que foi baixado, checksum, ETag), `quality_checks` (resultado de cada regra por dia), `pipeline_runs` (duração e estado), `task_events` (retries, falhas, SLA).

### Portão de qualidade

| Check | Severidade | Regra |
|---|---|---|
| `filmes_volume_minimo` | error | ≥ 100.000 filmes na Silver |
| `filmes_sem_titulo` | error | = 0 |
| `ratings_volume_minimo` | error | ≥ 100.000 notas no snapshot |
| `ratings_fora_do_intervalo` | error | = 0 notas fora de 1–10 ou com 0 votos |
| `ratings_variacao_vs_snapshot_anterior` | error | snapshot não pode encolher mais de 10% vs. o anterior |
| `votos_diminuiram_pct` | warn | ≤ 5% dos filmes perderam votos |
| `filmes_sem_genero_pct` | warn | ≤ 15% |
| `diretores_sem_cadastro` | warn | ≤ 1.000 diretores sem registro em `people` |

### Limitações conhecidas e próximos passos

- **Tendência precisa de histórico**: `trending_movies` fica vazio até existirem 2 snapshots em dias diferentes (o IMDb não publica histórico). Com o Docker ligado, cada dia publicado é capturado automaticamente.
- Filmes removidos do IMDb **não são apagados** da Silver (`last_seen` mostra a última aparição) — preferimos preservar o histórico.
- Bronze em disco local; em produção iria para um object storage (S3/MinIO) com o mesmo layout `dt=`.
- Próximos passos: Metabase/Superset sobre as views `gold.v_*`, alertas no Slack nos callbacks, e CeleryExecutor caso o número de fontes cresça.

## 7. Fonte e licença dos dados

Dados: **IMDb Non-Commercial Datasets** — https://developer.imdb.com/non-commercial-datasets/ .
Uso pessoal e não comercial (este é um projeto acadêmico). *Information courtesy of IMDb (https://www.imdb.com). Used with permission.*
