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

### As camadas

| Camada | Armazenamento | Conteúdo | Estratégia de escrita |
|---|---|---|---|
| **🥉 Bronze** | Arquivos em `data/bronze/imdb/<dataset>/dt=AAAA-MM-DD/` | Os 4 `.tsv.gz` **exatamente como vieram** da fonte + `_manifest.json` (sha256, tamanho, ETag, Last-Modified) | Imutável. Download em streaming para `.part` e `rename` atômico. Se a partição do dia já existe e o checksum confere, **pula o download**. Retenção das últimas N partições. |
| **🥈 Silver** | Postgres, schema `silver` | `movies`, `movie_genres`, `movie_directors`, `people`, **`ratings_history`** | Só filmes; tipagem, `\N`→NULL, valores impossíveis→NULL, deduplicação. Upsert/substituição por tabela (ver §5). |
| **🥇 Gold** | Postgres, schema `gold` | `top_movies_by_genre`, `genre_decade_stats`, `trending_movies`, `director_ranking` (+ views `gold.v_*` sempre no último snapshot) | Cada modelo é um arquivo SQL; `DELETE` da partição `snapshot_date` + `INSERT` numa transação. |
| **meta** | Postgres, schema `meta` | `bronze_files`, `quality_checks`, `pipeline_runs`, `task_events` | Auditoria e observabilidade do próprio pipeline. |

### Modelos Gold

| Tabela | Pergunta que responde |
|---|---|
| `top_movies_by_genre` | Quais os 20 melhores filmes de cada gênero? Usa a **nota ponderada bayesiana** do IMDb Top 250: `WR = v/(v+m)·R + m/(v+m)·C` (m = 25.000 votos), que impede filmes com poucos votos de dominarem o ranking. |
| `genre_decade_stats` | Como a produção, a nota média, o engajamento (votos) e a duração mediana evoluíram por década e gênero? |
| `trending_movies` | Quais filmes **mais ganharam votos desde o snapshot anterior**? Só é possível porque a Silver guarda o histórico diário — o IMDb não fornece isso. |
| `director_ranking` | Quais diretores são mais consistentes (≥ 5 filmes com ≥ 10 mil votos cada)? Inclui o melhor filme de cada um. |

## 3. Ferramentas e por quê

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
(Automations, `.serve()`), mas aqui não há evento: o IMDb publica uma vez por dia, num horário
conhecido. Precisávamos de agendamento robusto, controle de concorrência no banco (**pools**) e
visualização de dependências entre camadas (**TaskGroups** no Graph) — pontos fortes do Airflow.

## 4. Como executar (do zero)

**Pré-requisitos:** Docker Desktop com ~4 GB de memória livre e ~3 GB de disco
(cada snapshot Bronze ocupa ~640 MB; são mantidos 3 por padrão). Portas livres: **8080** e **5434**.

```bash
git clone <url-deste-repositorio>
cd imdb-medallion
docker compose up -d
```

Pronto. Em ~1 minuto:

- **Airflow:** http://localhost:8080 — usuário `admin`, senha `admin`.
- A DAG `imdb_medallion` já sobe **ativa** e a primeira execução começa sozinha
  (o Airflow executa o intervalo agendado mais recente). Ela leva **~3–15 min**
  (download de ~640 MB + carga). Depois, roda **todo dia às 21h** e processa o dia novo publicado
  pelo IMDb — basta deixar o Docker ligado nesse horário.
- Para disparar manualmente: botão ▶ **Trigger DAG**. Se o IMDb ainda não publicou um dia novo, a
  execução termina em segundos com as tasks em *skipped* (cor-de-rosa) — é o comportamento esperado.

**Consultar os resultados** (DBeaver, psql, etc.): `localhost:5434`, banco `imdb`, usuário `imdb`, senha `imdb`.

```bash
docker exec -it imdb-dw psql -U imdb -d imdb
```
```sql
-- Top 10 de Ficção Científica
SELECT rank, title, start_year, average_rating, num_votes, weighted_rating
FROM gold.v_top_movies_by_genre WHERE genre = 'Sci-Fi' AND rank <= 10;

-- Quais dias já foram capturados
SELECT snapshot_date, count(*) AS filmes, sum(num_votes) AS votos
FROM silver.ratings_history GROUP BY 1 ORDER BY 1;

-- Filmes em alta (precisa de 2 snapshots em dias diferentes)
SELECT rank, title, votes_delta, votes_growth_pct FROM gold.v_trending_movies LIMIT 10;

-- Diretores mais consistentes
SELECT rank, director, n_movies, avg_rating, best_title FROM gold.v_director_ranking LIMIT 10;

-- Como o drama evoluiu por década
SELECT decade, n_movies, avg_rating, median_runtime_min
FROM gold.v_genre_decade_stats WHERE genre = 'Drama' ORDER BY decade;

-- Saúde do pipeline
SELECT * FROM meta.pipeline_runs ORDER BY start_date DESC;
SELECT * FROM meta.quality_checks ORDER BY snapshot_date DESC, check_name;
```

**Rodar os testes:**
```bash
docker compose run --rm --no-deps airflow-scheduler bash -c "pip install -q pytest && python -m pytest -q /opt/airflow/tests"
```

**Desligar:** `docker compose down` (mantém os dados) ou `docker compose down -v` (apaga os bancos; a Bronze fica em `./data`).

**Configuração opcional:** copie `.env.example` para `.env` para trocar porta, senhas ou retenção da Bronze.

## 5. Decisões técnicas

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
o retry recomeça de um estado consistente. (Experimente: dispare a DAG duas vezes no mesmo dia e
compare os `count(*)` — são idênticos.)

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
| Esse dia já foi processado (`meta.pipeline_runs`) | `AirflowSkipException`: a execução inteira é pulada em segundos e registrada como `sem_dado_novo` |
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

## 6. Fonte e licença dos dados

Dados: **IMDb Non-Commercial Datasets** — https://developer.imdb.com/non-commercial-datasets/ .
Uso pessoal e não comercial (este é um projeto acadêmico). *Information courtesy of IMDb (https://www.imdb.com). Used with permission.*
