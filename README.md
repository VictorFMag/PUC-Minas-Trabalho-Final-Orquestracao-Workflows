# IMDb Medallion: pipeline de dados de filmes orquestrado com Apache Airflow

Este projeto implementa um pipeline de dados baseado na arquitetura medalhão (Bronze, Silver e
Gold), que processa os [conjuntos de dados públicos do IMDb](https://developer.imdb.com/non-commercial-datasets/)
e produz métricas analíticas sobre filmes: classificação dos melhores filmes por gênero, panorama
por década, filmes em ascensão e classificação de diretores.

> Trabalho final da disciplina Orquestração de Workflows, do curso de Pós-graduação em Engenharia de Inteligência Artificial e MLOps (IEC PUC Minas).

Pitch em vídeo: (link a ser adicionado)

---

## 1. Contexto e problema

O IMDb disponibiliza diariamente arquivos no formato `.tsv.gz` contendo a totalidade do seu
catálogo. Embora valiosos, esses arquivos apresentam limitações que dificultam o seu uso direto:

- Volume elevado e conteúdo heterogêneo: cerca de 12 milhões de títulos (filmes, episódios, curtas-metragens, jogos, entre outros) e cerca de 14 milhões de pessoas. Apenas aproximadamente 5% dos títulos correspondem a filmes.
- Inconsistências de formato: valores nulos representados por `\N`, listas armazenadas em um único campo (por exemplo, `Crime,Drama`), anos e durações inválidos e aspas não balanceadas em títulos.
- Ausência de histórico: cada publicação substitui a anterior. Sem o armazenamento periódico dos arquivos, a evolução de notas e votos é perdida, o que inviabiliza a identificação de filmes em ascensão.
- Distorção da nota média: um filme com nota 9,8 e apenas 40 votos seria classificado acima de obras amplamente avaliadas, como *O Poderoso Chefão*.

O pipeline proposto endereça essas limitações por meio do armazenamento de uma cópia fiel de cada
publicação, da limpeza e modelagem dos dados, da construção de um histórico diário de notas e da
publicação de métricas confiáveis, calculadas com nota ponderada bayesiana e prontas para consumo
analítico via SQL ou ferramentas de BI.

## 2. Arquitetura

```mermaid
flowchart LR
    SRC[("datasets.imdbws.com<br/>4 arquivos .tsv.gz<br/>~640 MB/dia")]

    subgraph AIRFLOW["Apache Airflow 2.10 · LocalExecutor · diário às 21h (America/Sao_Paulo)"]
        direction LR
        subgraph B["Bronze"]
            B1["ingerir × 4<br/>(dynamic task mapping)"] --> B2[aplicar_retencao]
        end
        subgraph S["Silver"]
            S1[filmes] --> S2[notas]
            S1 --> S3[diretores] --> S4[pessoas]
        end
        Q{{"portão de<br/>qualidade"}}
        subgraph G["Gold"]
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

### 2.1 Grafo da DAG

```
preparar_schema → definir_snapshot   (há publicação nova no IMDb? caso contrário, a execução é ignorada)
  → bronze.ingerir[title.basics | title.ratings | title.crew | name.basics] → bronze.aplicar_retencao
  → silver.filmes → { silver.notas , silver.diretores → silver.pessoas }
  → portao_de_qualidade
  → gold.construir_modelo[top_movies_by_genre | genre_decade_stats | trending_movies | director_ranking]
  → publicar_resumo
```

### 2.2 Descrição das tasks

Preparação

| Task | Descrição |
|---|---|
| `preparar_schema` | Executa o DDL definido em [`schema.sql`](dags/imdb/sql/schema.sql) no Data Warehouse. O script é composto exclusivamente por comandos `CREATE ... IF NOT EXISTS`: na primeira execução, cria os schemas, tabelas e views; nas execuções subsequentes, não realiza alterações. |
| `definir_snapshot` | Determina a data de referência (`snapshot_date`) processada pela execução. Realiza uma requisição `HEAD` ao IMDb, sem efetuar download, e obtém o cabeçalho `Last-Modified`; a data de publicação assim obtida é repassada às demais tasks via XCom. Caso a camada Gold correspondente a essa data já exista, a task lança `AirflowSkipException` e a execução é integralmente ignorada (tasks exibidas em rosa), evitando o reprocessamento de dados repetidos. A task também interpreta os parâmetros de reprocessamento (`snapshot_date` e `forcar_reprocessamento`). |

Camada Bronze: ingestão dos dados brutos

| Task | Descrição |
|---|---|
| `ingerir [4]` | Gera uma instância por arquivo do IMDb (`title.basics`, `title.ratings`, `title.crew` e `name.basics`) por meio de *dynamic task mapping*; as instâncias são executadas em paralelo. Cada instância realiza o download em streaming para um arquivo temporário `.part`, verifica o tamanho e a data de publicação, renomeia o arquivo de forma atômica para `data/bronze/imdb/<dataset>/dt=<snapshot_date>/` e grava o arquivo `_manifest.json` (sha256, ETag e Last-Modified). Caso a partição já exista com checksum válido, o download não é repetido. Cada arquivo é registrado em `meta.bronze_files`. |
| `aplicar_retencao` | Remove as partições mais antigas, mantendo as N mais recentes de cada arquivo (valor padrão: 7, configurável por `IMDB_BRONZE_RETENTION`). Cada dia ocupa aproximadamente 640 MB. |

Camada Silver: limpeza, tipagem e carga no Data Warehouse

As tasks desta camada utilizam o pool `dw_pool` e são executadas, cada uma, em uma única
transação. Os arquivos da Bronze são lidos em blocos de 500 mil linhas, carregados em uma tabela
temporária via `COPY` e, em seguida, gravados na tabela de destino.

| Task | Descrição |
|---|---|
| `filmes` | Lê `title.basics` (cerca de 12 milhões de títulos), mantém apenas os filmes (cerca de 760 mil), converte `\N` em nulo, aplica tipagem a ano e duração (valores impossíveis são convertidos em nulo) e remove duplicidades. Realiza upsert em `silver.movies`, preservando `first_seen`, atualizando `last_seen` e alterando `updated_at` somente quando algum atributo é efetivamente modificado. Recria `silver.movie_genres`, com um registro por par filme e gênero. É executada primeiro e possui prioridade superior, pois as demais tasks dependem da relação de filmes. |
| `notas` | Lê `title.ratings`, descarta notas fora do intervalo de 1 a 10 ou sem votos e grava em `silver.ratings_history` a nota e o número de votos de cada filme na data de referência, substituindo apenas a partição correspondente ao `snapshot_date`. Esse histórico diário viabiliza o cálculo dos filmes em ascensão. É executada em paralelo com a task `diretores`. |
| `diretores` | Lê `title.crew`, decompõe a lista de diretores de cada título (`nm1,nm2` resulta em um registro por diretor), mantém apenas os filmes presentes na Silver e recria `silver.movie_directors`. |
| `pessoas` | Lê `name.basics` (cerca de 14 milhões de pessoas) e mantém somente aquelas que dirigiram ao menos um filme (cerca de 290 mil), com upsert em `silver.people`. Depende da task `diretores`, da qual obtém a relação de pessoas a selecionar. |

Portão de qualidade

| Task | Descrição |
|---|---|
| `portao_de_qualidade` | Executa as verificações declaradas em [`quality.py`](dags/imdb/quality.py) (relacionadas na seção 6.6) e registra cada resultado em `meta.quality_checks`. Verificações de severidade `error` reprovadas interrompem o pipeline com `AirflowFailException`, sem novas tentativas, uma vez que dados inconsistentes não são corrigidos por reexecução; nesse caso, a camada Gold não é atualizada. Verificações de severidade `warn` são apenas registradas. |

Camada Gold: métricas para consumo analítico

| Task | Descrição |
|---|---|
| `construir_modelo [4]` | Gera uma instância por modelo, cada qual executando um arquivo de [`sql/gold/`](dags/imdb/sql/gold/): `top_movies_by_genre`, `genre_decade_stats`, `trending_movies` e `director_ranking` (descritos na seção 2.4). Cada modelo exclui e reinsere a partição do `snapshot_date` em uma única transação. Em razão do `dw_pool`, no máximo duas instâncias são executadas simultaneamente. |

Encerramento

| Task | Descrição |
|---|---|
| `publicar_resumo` | Registra a data de referência da execução em `meta.pipeline_runs` e grava no log um resumo em Markdown, composto pela quantidade de linhas de cada tabela Gold, pelos cinco filmes de Drama mais bem classificados e pelos filmes em ascensão. O resumo também é disponibilizado na aba XCom da task. Possui SLA de duas horas: caso o pipeline exceda esse prazo, o `sla_miss_callback` registra o atraso. |

Todas as tasks herdam os `default_args` da DAG: três novas tentativas com backoff exponencial
(1, 2 e 4 minutos), `execution_timeout` de 45 minutos e callbacks que registram novas tentativas
e falhas em `meta.task_events`.

### 2.3 Camadas

| Camada | Armazenamento | Conteúdo | Estratégia de escrita |
|---|---|---|---|
| Bronze | Arquivos em `data/bronze/imdb/<dataset>/dt=AAAA-MM-DD/` | Os quatro arquivos `.tsv.gz` em seu formato original, acompanhados de `_manifest.json` (sha256, tamanho, ETag e Last-Modified) | Imutável. Download em streaming para arquivo `.part` e renomeação atômica. Caso a partição do dia já exista com checksum válido, o download não é repetido. Retenção dos sete dias mais recentes (configurável). |
| Silver | Postgres, schema `silver` | `movies`, `movie_genres`, `movie_directors`, `people` e `ratings_history` | Somente filmes; tipagem, conversão de `\N` em nulo, conversão de valores impossíveis em nulo e remoção de duplicidades. Upsert ou substituição, conforme a tabela (seção 6.1). |
| Gold | Postgres, schema `gold` | `top_movies_by_genre`, `genre_decade_stats`, `trending_movies` e `director_ranking`, além das views `gold.v_*`, que apresentam sempre a data de referência mais recente | Cada modelo corresponde a um arquivo SQL; exclusão da partição `snapshot_date` seguida de inserção, em uma única transação. |
| meta | Postgres, schema `meta` | `bronze_files`, `quality_checks`, `pipeline_runs` e `task_events` | Auditoria e observabilidade do pipeline. |

### 2.4 Modelos da camada Gold

| Tabela | Questão analítica respondida |
|---|---|
| `top_movies_by_genre` | Quais são os 20 filmes mais bem avaliados de cada gênero? Utiliza a nota ponderada bayesiana adotada pelo IMDb Top 250, `WR = v/(v+m)·R + m/(v+m)·C` (m = 25.000 votos), que impede que filmes com poucos votos dominem a classificação. |
| `genre_decade_stats` | Como evoluíram, por década e gênero, a produção, a nota média, o engajamento (votos) e a duração mediana? |
| `trending_movies` | Quais filmes receberam mais votos desde a data de referência anterior? O cálculo é possível porque a camada Silver mantém o histórico diário, informação não fornecida pelo IMDb. |
| `director_ranking` | Quais diretores apresentam maior consistência (no mínimo 5 filmes, cada um com ao menos 10 mil votos)? Inclui o filme mais bem avaliado de cada diretor. |

## 3. Atendimento aos requisitos mínimos

O enunciado estabelece seis requisitos mínimos. A tabela a seguir indica, para cada requisito, a
forma de atendimento, a localização no código e o procedimento de verificação com o ambiente em
execução.

| Requisito | Forma de atendimento | Localização | Verificação |
|---|---|---|---|
| Agendamento ou trigger | Agendamento cron diário `0 21 * * *`, com fuso horário explícito (America/Sao_Paulo) e `catchup=False`. A DAG também admite disparo manual (Trigger DAG), com parâmetros para reprocessamento de uma data específica. | [`dags/imdb_medallion.py`](dags/imdb_medallion.py) (`@dag(schedule=...)`) | Interface do Airflow, DAG `imdb_medallion`, aba Details: campo Schedule igual a `0 21 * * *` e horário da próxima execução. |
| Resiliência | Novas tentativas com backoff exponencial em todas as tasks (3 tentativas: 1, 2 e 4 minutos); 5 tentativas nas tasks de download; `execution_timeout`; callbacks `on_retry`, `on_failure`, `on_success` e `sla_miss`; portão de qualidade que impede a propagação de dados inconsistentes para a camada Gold. | `default_args` em [`dags/imdb_medallion.py`](dags/imdb_medallion.py), [`dags/imdb/callbacks.py`](dags/imdb/callbacks.py) e [`dags/imdb/quality.py`](dags/imdb/quality.py) | Passo 8 da seção 5.2 (simulação de falha) e consulta `SELECT * FROM meta.task_events;`. |
| Idempotência | Bronze: partição diária com verificação de checksum, sem repetição de download. Silver: upsert e substituição de partição. Gold: exclusão seguida de inserção por `snapshot_date`. Cada task é executada em uma única transação, e uma data já processada não é processada novamente. | [`dags/imdb/bronze.py`](dags/imdb/bronze.py), [`dags/imdb/silver.py`](dags/imdb/silver.py) e [`dags/imdb/sql/gold/`](dags/imdb/sql/gold/) | Passo 7 da seção 5.2: reprocessamento da mesma data e comparação das contagens, que permanecem idênticas. |
| Modularidade | A DAG é responsável apenas pela orquestração; cada camada corresponde a um módulo Python; cada modelo Gold corresponde a um arquivo SQL; as transformações são funções puras cobertas por testes. As tasks são agrupadas em TaskGroups (bronze, silver e gold) e geradas por *dynamic task mapping*. | [`dags/imdb/`](dags/imdb/) e [`tests/`](tests/) | Aba Graph: três grupos e tasks identificadas com `[4]`. Testes: comando da seção 5.6. |
| Persistência | Bronze: arquivos `.tsv.gz` originais em `data/bronze/`. Silver, Gold e auditoria: Postgres (container `imdb-dw`) com volume Docker. | [`dags/imdb/sql/schema.sql`](dags/imdb/sql/schema.sql) e [`docker-compose.yml`](docker-compose.yml) | Passo 6 da seção 5.2 (consultas SQL) e diretório `data/bronze/imdb/`. |
| Observabilidade | Interface do Airflow (Grid, Graph, Gantt, logs e XComs com estatísticas de cada carga) e schema `meta` no banco de dados, que registra os arquivos obtidos, os resultados das verificações de qualidade, as execuções e os eventos de falha. | [`dags/imdb/callbacks.py`](dags/imdb/callbacks.py) e [`dags/imdb/quality.py`](dags/imdb/quality.py) | Abas Grid, Gantt e Logs; consultas `SELECT * FROM meta.pipeline_runs;` e `SELECT * FROM meta.quality_checks;`. |

Os requisitos de entrega também são atendidos: o projeto é inteiramente conteinerizado, sendo
inicializado por `docker compose up -d` sem dependências além do Docker, e a documentação
encontra-se no próprio repositório.

## 4. Ferramentas e justificativas

| Ferramenta | Função | Justificativa |
|---|---|---|
| Apache Airflow 2.10 | Orquestrador | O problema consiste em um processamento em lote diário, com horário definido e dependências explícitas entre camadas, cenário típico de uso do Airflow, que oferece agendamento cron com fuso horário, novas tentativas, callbacks, pools, TaskGroups, *dynamic task mapping* e interface consolidada (Grid, Graph, Gantt e logs). |
| LocalExecutor | Execução das tasks | Uma única máquina é suficiente, uma vez que os gargalos são a transferência de dados e o banco de dados, e não o processamento. O CeleryExecutor acrescentaria Redis e workers dedicados para paralelizar apenas quatro tasks. Como o código da DAG independe do executor, eventual escalonamento requer somente alteração de configuração. |
| PostgreSQL 16 (Data Warehouse) | Camadas Silver e Gold e auditoria | Oferece `COPY` para carga em massa, `ON CONFLICT` para upsert, transações para cargas atômicas, funções de janela e `percentile_cont` para a camada Gold. Utiliza-se uma instância separada do banco de metadados do Airflow, de modo que o pipeline não concorra com o scheduler. |
| Arquivos `.tsv.gz` em disco (Bronze) | Dados brutos | A camada Bronze deve constituir uma cópia fiel e de baixo custo. A preservação do arquivo original comprimido permite reprocessar as camadas Silver e Gold de qualquer data armazenada, sem dependência da fonte, que disponibiliza apenas a publicação mais recente. |
| pandas (leitura em blocos) | Leitura e limpeza | Os arquivos são lidos em blocos de 500 mil linhas, o que mantém o consumo de memória constante mesmo com arquivos de 300 MB comprimidos. |
| Docker Compose | Infraestrutura | O comando `docker compose up -d` inicializa todo o ambiente de forma reprodutível em qualquer máquina. |
| pytest | Testes | As transformações da camada Silver são funções puras ([`transforms.py`](dags/imdb/transforms.py)), testadas sem dependência do Airflow ou do banco de dados. |

Escolha do Airflow em relação ao Prefect: o Prefect é especialmente adequado a fluxos orientados
a eventos e dinâmicos (Automations, `.serve()`). No presente caso, não há evento a ser tratado: o
IMDb realiza uma publicação diária, e o processamento ao final do dia é suficiente. Os requisitos
determinantes foram agendamento robusto, controle de concorrência sobre o banco de dados (pools) e
visualização das dependências entre camadas (TaskGroups na aba Graph), aspectos nos quais o
Airflow se destaca.

## 5. Instruções de execução

### 5.1 Pré-requisitos

| Item | Especificação |
|---|---|
| Docker Desktop (Windows/macOS) ou Docker Engine com Compose v2 (Linux) | Nenhuma outra instalação é necessária: Airflow, Postgres e Python são executados em containers. |
| Memória | Aproximadamente 4 GB disponíveis para os containers (Docker Desktop, Settings, Resources). |
| Disco | Aproximadamente 6 GB: cada dia da camada Bronze ocupa cerca de 640 MB, e são mantidos os sete mais recentes (configurável). |
| Conexão com a internet | Necessária para obter as imagens Docker (na primeira execução) e os arquivos do IMDb (cerca de 640 MB por dia). |
| Portas disponíveis | 8080 (Airflow) e 5434 (Postgres do Data Warehouse). A porta do Data Warehouse pode ser alterada no arquivo `.env` (seção 5.7). |

### 5.2 Procedimento

Passo 1. Obtenção do projeto

```bash
git clone https://github.com/VictorFMag/PUC-Minas-Trabalho-Final-Orquestracao-Workflows.git
cd PUC-Minas-Trabalho-Final-Orquestracao-Workflows
```

Passo 2. Inicialização do ambiente

```bash
docker compose up -d
```

Na primeira execução, o Docker obtém as imagens necessárias, o que pode levar alguns minutos.
São criados cinco containers:

| Container | Função |
|---|---|
| `imdb-airflow-meta` | Postgres com os metadados do Airflow (estado das DAGs e das execuções) |
| `imdb-dw` | Postgres do Data Warehouse, com os schemas `silver`, `gold` e `meta` |
| `imdb-airflow-init` | Executado uma única vez: cria as tabelas do Airflow, o usuário `admin` e o pool `dw_pool`, e é encerrado em seguida |
| `imdb-airflow-scheduler` | Agenda e executa as tasks (LocalExecutor) |
| `imdb-airflow-webserver` | Interface web, disponível na porta 8080 |

Passo 3. Verificação da inicialização

```bash
docker compose ps -a
```

Resultado esperado, após aproximadamente um minuto: `imdb-airflow-init` com status `Exited (0)`,
comportamento normal de um container de inicialização, e os demais quatro containers com status
`Up (healthy)`.

Passo 4. Acesso ao Airflow

Acessar http://localhost:8080 com usuário `admin` e senha `admin`.

A DAG `imdb_medallion` é exibida ativa, e a primeira execução é iniciada automaticamente, uma vez
que o Airflow executa o horário agendado mais recente. Alternativamente, a execução pode ser
disparada manualmente pelo botão Trigger DAG.

Passo 5. Acompanhamento da execução

Selecionar o nome da DAG. A primeira execução leva entre 3 e 15 minutos, a depender da conexão,
pois realiza o download de cerca de 640 MB e a carga de aproximadamente 1,5 milhão de linhas no
Postgres.

| Aba | Conteúdo |
|---|---|
| Grid | Uma coluna por execução e um quadrado por task. Cores: verde (sucesso), verde-claro (em execução), cinza (em fila), vermelho (falha) e rosa (ignorada) |
| Graph | Fluxo Bronze, Silver, portão de qualidade e Gold; a indicação `[4]` identifica tasks geradas dinamicamente |
| Gantt | Uma barra por task ao longo do tempo; barras sobrepostas correspondem a tasks executadas em paralelo |
| Logs (ao selecionar a task de uma execução) | Registro das operações da task; em `publicar_resumo`, consta o resumo da data de referência |
| XCom (ao selecionar a task de uma execução) | Estatísticas de cada carga, como linhas lidas, filmes novos e filmes alterados |

Ao término, todas as tasks são exibidas em verde. A partir de então, o pipeline é executado
automaticamente todos os dias às 21h (horário de Brasília), desde que o Docker esteja em execução.

Passo 6. Consulta aos resultados

Via terminal, sem instalações adicionais:

```bash
docker exec -it imdb-dw psql -U imdb -d imdb
```

Alternativamente, por meio de cliente gráfico (DBeaver, pgAdmin ou similar): host `localhost`,
porta `5434`, banco `imdb`, usuário `imdb` e senha `imdb`.

> A porta 5434 corresponde ao Postgres e não a uma aplicação web; portanto, não é acessível pelo navegador.

```sql
-- Dez filmes de ficção científica mais bem avaliados (nota ponderada)
SELECT rank, title, start_year, average_rating, num_votes, weighted_rating
FROM gold.v_top_movies_by_genre WHERE genre = 'Sci-Fi' AND rank <= 10;

-- Datas de referência já capturadas
SELECT snapshot_date, count(*) AS filmes, sum(num_votes) AS votos
FROM silver.ratings_history GROUP BY 1 ORDER BY 1;

-- Filmes em ascensão (requer ao menos duas datas capturadas)
SELECT rank, title, votes_delta, votes_growth_pct, previous_snapshot
FROM gold.v_trending_movies LIMIT 10;

-- Diretores com maior consistência
SELECT rank, director, n_movies, avg_rating, best_title FROM gold.v_director_ranking LIMIT 10;

-- Evolução do gênero Drama por década
SELECT decade, n_movies, avg_rating, median_runtime_min
FROM gold.v_genre_decade_stats WHERE genre = 'Drama' ORDER BY decade;

-- Monitoramento do pipeline
SELECT * FROM meta.pipeline_runs ORDER BY start_date DESC;
SELECT * FROM meta.quality_checks ORDER BY snapshot_date DESC, check_name;
SELECT * FROM meta.bronze_files ORDER BY snapshot_date DESC;
```

Para encerrar o `psql`, utilizar o comando `\q`.

Passo 7. Demonstração da idempotência

1. Registrar as contagens atuais:
   ```bash
   docker exec imdb-dw psql -U imdb -d imdb -c "SELECT (SELECT count(*) FROM silver.movies) filmes, (SELECT count(*) FROM silver.ratings_history) notas, (SELECT count(*) FROM gold.top_movies_by_genre) gold_top"
   ```
2. No Airflow, selecionar Trigger DAG w/ config e informar:
   ```json
   {"forcar_reprocessamento": true}
   ```
   O parâmetro determina o reprocessamento integral da data de referência atual, ainda que já
   processada. Os downloads não são repetidos, pois a partição Bronze correspondente já existe
   com checksum válido, conforme registrado no log de `bronze.ingerir`.
3. Executar novamente o comando do item 1. As contagens permanecem idênticas, o que confirma a
   ausência de duplicidade.

Na ausência desse parâmetro, um disparo manual em uma data já processada é ignorado em poucos
segundos (tasks em rosa), uma vez que o pipeline identifica que o IMDb ainda não publicou dados
novos.

Passo 8. Demonstração da resiliência (opcional)

Interromper o banco do Data Warehouse durante uma execução, de modo a observar o mecanismo de
novas tentativas:

```bash
docker stop imdb-dw     # durante uma execução (por exemplo, com a task silver.filmes em andamento)
# aguardar a falha da task e a sua exibição em amarelo (up_for_retry) na aba Grid
docker start imdb-dw
```

A task é reexecutada automaticamente na tentativa seguinte (backoff de 1, 2 e 4 minutos), e a
execução é concluída com sucesso. Como cada carga é executada em uma transação, a tentativa
malsucedida não deixa dados parciais. As tentativas são exibidas no log da task, em abas
distintas. O banco de metadados do Airflow é executado em outro container, razão pela qual o
orquestrador permanece operante enquanto o Data Warehouse está indisponível.

### 5.3 Reprocessamento de uma data armazenada na camada Bronze

Selecionar Trigger DAG w/ config e informar:

```json
{"snapshot_date": "2026-12-08"}
```

As camadas Silver e Gold da data informada são reconstruídas a partir dos arquivos armazenados,
procedimento útil após a alteração de uma regra da camada Gold. Caso a partição Bronze dessa data
não exista mais, a execução é encerrada com falha e mensagem explicativa, uma vez que o IMDb
disponibiliza apenas a publicação mais recente.

### 5.4 Operação diária

- O pipeline é executado todos os dias às 21h. Para tanto, o computador deve estar ligado e o Docker Desktop em execução; os containers são reiniciados automaticamente quando o Docker é iniciado. Não é necessário manter navegador ou terminal abertos.
- Caso o computador esteja desligado às 21h, a execução ocorre assim que o Docker for iniciado.
- Recomenda-se habilitar, no Docker Desktop, a opção Settings, General, Start Docker Desktop when you sign in.

### 5.5 Encerramento e limpeza

| Comando | Efeito |
|---|---|
| `docker compose stop` | Interrompe os containers, preservando todos os dados |
| `docker compose down` | Remove os containers, preservando os bancos de dados (volumes) e a camada Bronze |
| `docker compose down -v` | Remove também os bancos de dados: histórico do Airflow, camadas Silver e Gold e as datas acumuladas. A camada Bronze, em `./data`, é preservada |

### 5.6 Execução dos testes

```bash
docker compose run --rm --no-deps airflow-scheduler bash -c "pip install -q pytest && python -m pytest -q /opt/airflow/tests"
```

Resultado esperado: `6 passed`.

### 5.7 Configuração opcional

Copiar `.env.example` para `.env` e ajustar as variáveis desejadas:

| Variável | Valor padrão | Finalidade |
|---|---|---|
| `DW_PORT` | `5434` | Porta do Postgres do Data Warehouse na máquina local |
| `DW_USER` / `DW_PASSWORD` / `DW_DB` | `imdb` | Credenciais do Data Warehouse |
| `IMDB_BRONZE_RETENTION` | `7` | Quantidade de dias de arquivos brutos mantidos |
| `IMDB_DAG_PAUSED` | `false` | Quando `true`, a DAG é criada pausada, para execução exclusivamente manual |

Em seguida, executar `docker compose up -d`.

### 5.8 Solução de problemas

| Sintoma | Causa e solução |
|---|---|
| Mensagem `port is already allocated` na inicialização | Outra aplicação utiliza a porta 8080 ou 5434. Encerrar a aplicação ou alterar `DW_PORT` no arquivo `.env`. |
| `imdb-airflow-init` com status `Exited (1)` | Consultar o motivo com `docker compose logs airflow-init`. Geralmente, o banco de dados ainda não estava disponível; executar `docker compose up -d` novamente. |
| A DAG não é exibida na interface | Aguardar cerca de 30 segundos e recarregar a página. Persistindo o problema, executar `docker exec imdb-airflow-scheduler airflow dags list-import-errors`. |
| Execução com todas as tasks em rosa (skipped) | Não se trata de erro: a publicação mais recente do IMDb já foi processada. Para forçar o reprocessamento, seguir o Passo 7. |
| Task `bronze.ingerir` com falha | Falha de rede no download do IMDb após cinco tentativas. Verificar a conexão e utilizar a opção Clear na task. |
| Containers reiniciando ou lentidão | Memória insuficiente. Aumentar a memória do Docker Desktop (Settings, Resources) para no mínimo 4 GB. |
| Linux: erro de permissão em `logs/` ou `data/` | Executar `sudo chown -R 50000:0 logs data` e reinicializar o ambiente. |

## 6. Decisões técnicas

### 6.1 Idempotência

Cada camada adota a estratégia adequada à natureza de seus dados:

| Objeto | Estratégia | Justificativa |
|---|---|---|
| Bronze | Partição diária e manifesto com sha256; a partição existente e íntegra não é baixada novamente | A reexecução de uma data utiliza exatamente os mesmos arquivos, o que garante a reprodutibilidade das camadas Silver e Gold. A gravação em arquivo `.part` seguida de `os.replace` (operação atômica) impede a existência de arquivos incompletos com o nome definitivo. |
| `silver.movies` e `silver.people` | Upsert (`INSERT ... ON CONFLICT DO UPDATE`) | Trata-se de entidades: o registro permanece o mesmo, enquanto seus atributos podem variar. O upsert preserva `first_seen` e atualiza `updated_at` apenas quando algum atributo é efetivamente alterado (`IS DISTINCT FROM`), o que permite identificar as modificações ocorridas em cada data. |
| `silver.movie_genres` e `silver.movie_directors` | Substituição integral (`TRUNCATE` seguido de `INSERT`) na mesma transação | Essas tabelas derivam integralmente da publicação corrente; o recálculo é mais simples e confiável do que a aplicação de diferenças. |
| `silver.ratings_history` | Exclusão e reinserção da partição `snapshot_date` | Trata-se de uma série temporal: cada data constitui uma partição que pode ser reescrita sem afetar as demais. |
| Gold | Exclusão e reinserção por `snapshot_date`, em uma única transação | Contrato uniforme para todos os modelos. Em razão do MVCC do Postgres, consultas realizadas durante a carga continuam a visualizar a versão anterior completa. |

Todas as cargas das camadas Silver e Gold são executadas em uma única transação: em caso de
interrupção, a transação é revertida e a nova tentativa parte de um estado consistente. O Passo 7
da seção 5.2 demonstra que o reprocessamento de uma mesma data mantém as contagens inalteradas.

### 6.2 Resiliência

- Novas tentativas com backoff exponencial em todas as tasks: três tentativas, com intervalos de 1, 2 e 4 minutos (máximo de 20 minutos). As tasks de download possuem cinco tentativas, a partir de 30 segundos, por serem as mais suscetíveis a falhas de rede.
- Verificação do download: a quantidade de bytes recebidos é comparada ao cabeçalho `Content-Length`; downloads incompletos geram exceção e, consequentemente, nova tentativa.
- Portão de qualidade sem novas tentativas (`retries=0` e `AirflowFailException`): dados inconsistentes não são corrigidos por reexecução, e a camada Gold não é atualizada com esses dados; as views continuam a apresentar a última data de referência válida.
- Callbacks de ciclo de vida (`on_retry`, `on_failure` e `on_success`, na DAG e nas tasks, além de `sla_miss_callback`) registram os eventos em `meta.task_events` e `meta.pipeline_runs`. Os callbacks são protegidos por tratamento de exceções, de modo que falhas no registro de observabilidade não interrompam o pipeline. Constituem, ainda, o ponto de integração para notificações externas, como Slack ou e-mail.
- `execution_timeout` de 45 minutos por task, o que impede execuções indefinidamente bloqueadas.
- SLA de duas horas para a conclusão do pipeline.

### 6.3 Controle de concorrência

- Pool `dw_pool` (duas vagas): as cargas da camada Silver e os modelos da camada Gold compartilham o mesmo Postgres. O pool limita a duas operações simultâneas, evitando o esgotamento de memória e de conexões do banco. A task `silver.filmes` possui `priority_weight` superior, pois as demais dependem dela.
- `max_active_runs=1`: execuções simultâneas disputariam as mesmas partições.

### 6.4 Agendamento e definição da data de referência

O IMDb realiza uma publicação diária, porém em horário variável. Caso a data de referência
correspondesse à data de execução do pipeline, uma execução anterior à publicação gravaria os
dados do dia anterior com a data corrente, gerando uma data de referência inválida e anulando o
cálculo dos filmes em ascensão.

Por esse motivo, a task `definir_snapshot` realiza uma requisição `HEAD`, sem efetuar download, e
utiliza o cabeçalho `Last-Modified` da fonte: a data de referência corresponde à data em que o
IMDb publicou os arquivos, no fuso horário de São Paulo.

| Situação | Comportamento |
|---|---|
| O IMDb publicou uma data ainda não processada | A data é processada (Bronze, Silver e Gold) |
| A data já foi processada (a camada Gold correspondente existe) | `AirflowSkipException`: a execução é integralmente ignorada em poucos segundos e registrada como `sem_dado_novo` |
| O IMDb realiza uma publicação durante a execução | O download verifica novamente o `Last-Modified`; havendo alteração de data, a task falha, evitando a mistura de datas |
| Parâmetro `{"snapshot_date": "AAAA-MM-DD"}` no disparo manual | A data informada é reprocessada a partir da camada Bronze armazenada; a execução é recusada caso a partição não exista |
| Parâmetro `{"forcar_reprocessamento": true}` no disparo manual | A data de referência atual é reprocessada, ainda que já processada, o que permite demonstrar a idempotência |

- Agendamento cron `0 21 * * *` no fuso America/Sao_Paulo (definido explicitamente): o IMDb publica no período da manhã, em horário variável; a execução ao final do dia assegura margem suficiente para a disponibilidade do arquivo. Na ausência de nova publicação, a execução é ignorada, sem gravação de data inválida.
- `catchup=False`: a fonte disponibiliza apenas a publicação mais recente, não havendo dados para backfill.
- Data de início da DAG em 08/12/2026, às 21h: evita que a ativação da DAG gere execuções retroativas de horários anteriores.

### 6.5 Modularidade

```
dags/
├── imdb_medallion.py        # orquestração: tasks, dependências, novas tentativas e pools
└── imdb/
    ├── config.py            # parâmetros (fonte, retenção e regras de negócio)
    ├── bronze.py            # download, manifesto e retenção
    ├── transforms.py        # transformações puras (cobertas por testes)
    ├── silver.py            # cargas da camada Silver (tabela temporária, COPY e upsert)
    ├── quality.py           # portão de qualidade declarativo
    ├── gold.py              # execução dos modelos da camada Gold
    ├── callbacks.py         # auditoria e alertas
    ├── db.py                # conexão, transação e COPY
    └── sql/
        ├── schema.sql       # DDL idempotente
        └── gold/*.sql       # um arquivo por modelo da camada Gold
```

A DAG não contém regras de negócio, e os módulos não dependem do Airflow, com exceção dos
callbacks. A inclusão de um novo modelo na camada Gold requer a criação do arquivo
`sql/gold/<nome>.sql`, a definição da tabela em `schema.sql` e a inclusão do nome em
`config.GOLD_MODELS`; o *dynamic task mapping* gera a task correspondente automaticamente.

### 6.6 Portão de qualidade

| Verificação | Severidade | Regra |
|---|---|---|
| `filmes_volume_minimo` | error | No mínimo 100.000 filmes na camada Silver |
| `filmes_sem_titulo` | error | Nenhum filme sem título |
| `ratings_volume_minimo` | error | No mínimo 100.000 notas na data de referência |
| `ratings_fora_do_intervalo` | error | Nenhuma nota fora do intervalo de 1 a 10 ou sem votos |
| `ratings_variacao_vs_snapshot_anterior` | error | Redução máxima de 10% no volume em relação à data de referência anterior |
| `votos_diminuiram_pct` | warn | No máximo 5% dos filmes com redução de votos |
| `filmes_sem_genero_pct` | warn | No máximo 15% dos filmes sem gênero |
| `diretores_sem_cadastro` | warn | No máximo 1.000 diretores sem registro em `people` |

### 6.7 Volume e desempenho

- Leitura em blocos de 500 mil linhas, restrita às colunas necessárias (`usecols`), com consumo de memória constante.
- Filtragem antecipada: apenas filmes são incluídos na camada Silver (cerca de 5% dos títulos); de `name.basics` (cerca de 14 milhões de pessoas), são mantidos apenas os diretores de filmes.
- Carga via `COPY` em tabela temporária, seguida de `INSERT ... SELECT` ou `ON CONFLICT`, procedimento significativamente mais eficiente que inserções individuais.

### 6.8 Observabilidade

- Interface do Airflow: Grid (estado de cada execução), Graph (TaskGroups por camada), Gantt (distribuição do tempo), logs de cada task e XComs com as estatísticas de cada carga (linhas lidas, registros novos e alterados).
- Log e XCom da task `publicar_resumo`: resumo em Markdown da data de referência, composto pela quantidade de linhas por tabela Gold, pelos cinco filmes mais bem classificados e pelos filmes em ascensão.
- Schema `meta`: `bronze_files` (arquivos obtidos, checksum e ETag), `quality_checks` (resultado de cada verificação por data), `pipeline_runs` (duração e estado das execuções) e `task_events` (novas tentativas, falhas e violações de SLA).

### 6.9 Limitações e trabalhos futuros

- O cálculo de tendências depende de histórico: a tabela `trending_movies` permanece vazia até que existam duas datas de referência distintas, uma vez que o IMDb não disponibiliza dados históricos. Com o Docker em execução, cada publicação é capturada automaticamente.
- Filmes removidos do IMDb não são excluídos da camada Silver; a coluna `last_seen` indica a última ocorrência. Optou-se pela preservação do histórico.
- A camada Bronze é armazenada em disco local; em ambiente produtivo, seria armazenada em object storage (S3 ou MinIO), mantendo o particionamento `dt=`.
- Trabalhos futuros: painéis em Metabase ou Superset sobre as views `gold.v_*`, notificações via Slack a partir dos callbacks e adoção do CeleryExecutor em caso de aumento do número de fontes.

## 7. Fonte e licença dos dados

Dados: IMDb Non-Commercial Datasets, disponíveis em https://developer.imdb.com/non-commercial-datasets/.
Uso pessoal e não comercial, em contexto acadêmico. *Information courtesy of IMDb (https://www.imdb.com). Used with permission.*
