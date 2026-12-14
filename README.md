# IMDb Medallion: pipeline de dados de filmes orquestrado com Apache Airflow

Este projeto implementa um pipeline de dados baseado na arquitetura medalhão (Bronze, Silver e
Gold), que processa os [conjuntos de dados públicos do IMDb](https://developer.imdb.com/non-commercial-datasets/)
e produz métricas analíticas sobre filmes: classificação dos melhores filmes por gênero, panorama
por década, filmes em ascensão e classificação de diretores.

> Trabalho final da disciplina Orquestração de Workflows, do curso de Pós-graduação em Engenharia de Inteligência Artificial e MLOps (IEC PUC Minas).

Pitch em vídeo: [https://youtu.be/docFJNu1hD4](https://youtu.be/docFJNu1hD4)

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
forma de atendimento e a sua localização no código.

| Requisito | Forma de atendimento | Localização |
|---|---|---|
| Agendamento ou trigger | Agendamento cron diário `0 21 * * *`, com fuso horário explícito (America/Sao_Paulo) e `catchup=False`. A DAG também admite disparo manual (Trigger DAG), com parâmetros para reprocessamento de uma data específica. | [`dags/imdb_medallion.py`](dags/imdb_medallion.py) (`@dag(schedule=...)`) |
| Resiliência | Novas tentativas com backoff exponencial em todas as tasks (3 tentativas: 1, 2 e 4 minutos); 5 tentativas nas tasks de download; `execution_timeout`; callbacks `on_retry`, `on_failure`, `on_success` e `sla_miss`; portão de qualidade que impede a propagação de dados inconsistentes para a camada Gold. | `default_args` em [`dags/imdb_medallion.py`](dags/imdb_medallion.py), [`dags/imdb/callbacks.py`](dags/imdb/callbacks.py) e [`dags/imdb/quality.py`](dags/imdb/quality.py) |
| Idempotência | Bronze: partição diária com verificação de checksum, sem repetição de download. Silver: upsert e substituição de partição. Gold: exclusão seguida de inserção por `snapshot_date`. Cada task é executada em uma única transação, e uma data já processada não é processada novamente. | [`dags/imdb/bronze.py`](dags/imdb/bronze.py), [`dags/imdb/silver.py`](dags/imdb/silver.py) e [`dags/imdb/sql/gold/`](dags/imdb/sql/gold/) |
| Modularidade | A DAG é responsável apenas pela orquestração; cada camada corresponde a um módulo Python; cada modelo Gold corresponde a um arquivo SQL; as transformações são funções puras cobertas por testes. As tasks são agrupadas em TaskGroups (bronze, silver e gold) e geradas por *dynamic task mapping*. | [`dags/imdb/`](dags/imdb/) e [`tests/`](tests/) |
| Persistência | Bronze: arquivos `.tsv.gz` originais em `data/bronze/`. Silver, Gold e auditoria: Postgres (container `imdb-dw`) com volume Docker. | [`dags/imdb/sql/schema.sql`](dags/imdb/sql/schema.sql) e [`docker-compose.yml`](docker-compose.yml) |
| Observabilidade | Interface do Airflow (Grid, Graph, Gantt, logs e XComs com estatísticas de cada carga) e schema `meta` no banco de dados, que registra os arquivos obtidos, os resultados das verificações de qualidade, as execuções e os eventos de falha. | [`dags/imdb/callbacks.py`](dags/imdb/callbacks.py) e [`dags/imdb/quality.py`](dags/imdb/quality.py) |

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
| Portas disponíveis | 8080 (Airflow) e 5434 (Postgres do Data Warehouse). A porta do Data Warehouse pode ser alterada pela variável `DW_PORT` em um arquivo `.env` (modelo em `.env.example`). |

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

### 5.3 Operação diária

- O pipeline é executado todos os dias às 21h. Para tanto, o computador deve estar ligado e o Docker Desktop em execução; os containers são reiniciados automaticamente quando o Docker é iniciado. Não é necessário manter navegador ou terminal abertos.
- Caso o computador esteja desligado às 21h, a execução ocorre assim que o Docker for iniciado.
- Recomenda-se habilitar, no Docker Desktop, a opção Settings, General, Start Docker Desktop when you sign in.

### 5.4 Encerramento e limpeza

| Comando | Efeito |
|---|---|
| `docker compose stop` | Interrompe os containers, preservando todos os dados |
| `docker compose down` | Remove os containers, preservando os bancos de dados (volumes) e a camada Bronze |
| `docker compose down -v` | Remove também os bancos de dados: histórico do Airflow, camadas Silver e Gold e as datas acumuladas. A camada Bronze, em `./data`, é preservada |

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
interrupção, a transação é revertida e a nova tentativa parte de um estado consistente. O
reprocessamento de uma mesma data mantém as contagens de todas as tabelas inalteradas.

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

O IMDb publica os arquivos em horários variáveis, não necessariamente todos os dias e não de forma simultânea entre os quatro arquivos. Caso a data de referência
correspondesse à data de execução do pipeline, uma execução anterior à publicação gravaria os
dados do dia anterior com a data corrente, gerando uma data de referência inválida e anulando o
cálculo dos filmes em ascensão.

Por esse motivo, a task `definir_snapshot` realiza uma requisição `HEAD`, sem efetuar download, e
utiliza o cabeçalho `Last-Modified` da fonte: a data de referência corresponde à data em que o
IMDb publicou o arquivo de notas (`title.ratings`), no fuso horário de São Paulo. Datas sem nova
publicação não geram data de referência.

| Situação | Comportamento |
|---|---|
| O IMDb publicou uma data ainda não processada | A data é processada (Bronze, Silver e Gold) |
| A data já foi processada (a camada Gold correspondente existe) | `AirflowSkipException`: a execução é integralmente ignorada em poucos segundos e registrada como `sem_dado_novo` |
| O IMDb publica um novo arquivo de notas durante a execução | O download de `title.ratings` verifica novamente o `Last-Modified`; havendo alteração de data, a task falha, evitando a gravação de notas de uma data na partição de outra |
| Os demais arquivos possuem datas de publicação distintas | Comportamento esperado: o IMDb não publica os quatro arquivos simultaneamente, podendo haver horas de diferença entre eles. Por se tratar de cadastros de baixa variação, utiliza-se a versão mais recente de cada um, e a data de publicação correspondente é registrada no manifesto e em `meta.bronze_files` |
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

## 7. Resultados

As imagens e tabelas a seguir foram obtidas na execução local do pipeline. Até o momento, foram
processadas as datas de referência de 08/12/2026, 09/12/2026 e 10/12/2026.

### 7.1 Grafo da execução

![Aba Graph da execução](docs/img/graph-2026-12-10.png)

Aba Graph da execução agendada de 11/12/2026, às 21h, que processou a data de referência de
10/12/2026. Todas as tasks foram concluídas com sucesso. O grafo evidencia os três TaskGroups (bronze, silver e gold), as tasks geradas por
*dynamic task mapping* (identificadas por `[4]`) e o portão de qualidade entre as camadas Silver
e Gold. À esquerda, a grade apresenta o histórico de execuções: a execução manual inicial (verde),
a execução agendada ignorada por ausência de nova publicação (rosa), a execução que falhou em
razão das datas de publicação distintas entre os arquivos (vermelho), posteriormente corrigida,
o reprocessamento bem-sucedido da data de 09/12/2026 e a execução agendada de 11/12/2026,
já com a correção aplicada.

### 7.2 Falha registrada e recuperação

![Aba Graph da execução com falha](docs/img/falha-bronze.png)

Aba Graph da execução agendada de 10/12/2026, encerrada com falha na task `bronze.ingerir`. A
task `definir_snapshot` identificou a data de publicação do arquivo de notas (`title.ratings`)
como 09/12/2026 e definiu essa data como referência. Durante a ingestão, cada download foi
validado quanto à data de publicação, de modo a impedir a gravação de arquivos de uma data na
partição de outra. Os arquivos `title.ratings`, `title.crew` e `name.basics` correspondiam a
09/12/2026, enquanto `title.basics` já havia sido atualizado para 10/12/2026. A validação
interrompeu a ingestão com `AirflowFailException`, sem novas tentativas, uma vez que um novo
download retornaria o mesmo arquivo. As tasks subsequentes foram marcadas como
`upstream_failed` (laranja), e nenhum dado foi gravado nas camadas Silver e Gold.

A execução revelou uma característica da fonte não documentada pelo IMDb: os quatro arquivos
não são atualizados simultaneamente, podendo haver horas de diferença entre eles. A
validação foi então restrita ao arquivo de notas, que define a data de referência e alimenta o
cálculo dos filmes em ascensão. Os demais arquivos, por constituírem cadastros de baixa
variação, passaram a ser obtidos na versão mais recente, com a respectiva data de publicação
registrada no manifesto (seção 6.4). Em seguida, a data de 09/12/2026 foi reprocessada a partir
dos arquivos preservados na camada Bronze, com sucesso.

O episódio evidencia o comportamento esperado do pipeline diante de dados inconsistentes: a
execução foi interrompida antes da gravação, nenhum dado incorreto alcançou o Data Warehouse e
a data afetada foi recuperada posteriormente, sem novo download dos arquivos já armazenados.

### 7.3 Distribuição do tempo de execução

![Aba Gantt da execução](docs/img/gantt-2026-12-10.png)

Aba Gantt da execução agendada de 11/12/2026, com duração total de aproximadamente 2 minutos e
40 segundos. A
ingestão da camada Bronze ocorre em paralelo. Na camada Silver, a task `filmes` é executada
primeiro; em seguida, `notas` e `diretores` são executadas simultaneamente, e `pessoas` inicia
após a conclusão de `diretores`. As tasks mais longas são `diretores` e `pessoas`, que processam
os arquivos de maior volume (`title.crew` e `name.basics`). Os modelos da camada Gold são
executados em paralelo, limitados pelo pool `dw_pool`.

### 7.4 Resumo publicado ao final da execução

![Log da task publicar_resumo](docs/img/resumo-publicar-2026-12-10.png)

Log da task `publicar_resumo` referente à data de 10/12/2026. O resumo apresenta a quantidade de
linhas de cada tabela Gold, os cinco filmes de Drama mais bem classificados pela nota ponderada e
os cinco filmes com maior ganho de votos desde a data de referência anterior.

### 7.5 Filmes em ascensão

![Consulta à view gold.v_trending_movies](docs/img/em-alta-2026-12-10.png)

Consulta à view `gold.v_trending_movies`, que apresenta os 20 filmes com maior ganho de votos
entre 09/12/2026 e 10/12/2026. A coluna `votes_delta` indica o número absoluto de votos ganhos, e
`votes_growth_pct`, o crescimento percentual. Lançamentos recentes, como *The Odyssey* e
*Clayface*, mantêm-se entre os primeiros em números absolutos, enquanto filmes com base menor de
votos, como *Boat* e *Oru Kanniyum Moonu Kalavaanikalum*, apresentam os maiores crescimentos
percentuais. Esse resultado
somente é possível em razão do histórico diário mantido pela camada Silver, uma vez que o IMDb
disponibiliza apenas a publicação mais recente.

### 7.6 Evolução entre as datas de referência

| Data de referência | Filmes com nota | Total de votos | Variação em relação à data anterior |
|---|---|---|---|
| 08/12/2026 | 353.242 | 1.313.367.629 | — |
| 09/12/2026 | 353.402 | 1.313.604.031 | +160 filmes e +236.402 votos |
| 10/12/2026 | 353.437 | 1.313.746.885 | +35 filmes e +142.854 votos |

Comparação entre os dez filmes em ascensão de cada data de referência (`gold.trending_movies`):

| Posição | 09/12/2026 (em relação a 08/12) | Votos ganhos | 10/12/2026 (em relação a 09/12) | Votos ganhos |
|---|---|---|---|---|
| 1 | Clayface | +2.474 (3,60%) | Boat | +1.419 (84,51%) |
| 2 | You Can See Everything | +2.207 (2,75%) | The Odyssey | +1.228 (0,20%) |
| 3 | The Man with the Bag | +1.683 (12,87%) | Clayface | +1.165 (1,63%) |
| 4 | The Hunger Games: Sunrise on the Reaping | +1.623 (2,68%) | You Can See Everything | +1.146 (1,39%) |
| 5 | Spider-Man: Brand New Day | +1.604 (0,39%) | Oru Kanniyum Moonu Kalavaanikalum | +1.007 (79,60%) |
| 6 | The Odyssey | +1.414 (0,23%) | How to Rob a Bank | +856 (12,34%) |
| 7 | Wildwood | +1.268 (3,40%) | The Man with the Bag | +770 (5,22%) |
| 8 | Project Hail Mary | +1.147 (0,19%) | The Hunger Games: Sunrise on the Reaping | +745 (1,20%) |
| 9 | Resident Evil | +1.052 (0,55%) | Spider-Man: Brand New Day | +717 (0,17%) |
| 10 | Obsession | +974 (0,22%) | Wildwood | +607 (1,57%) |

Sete dos dez filmes da data de 09/12 permanecem entre os dez primeiros em 10/12, o que indica
interesse contínuo por lançamentos recentes, como *Clayface*, *You Can See Everything* e *The
Odyssey*. Em 10/12, entretanto, surgem dois títulos com base reduzida de votos e crescimento
percentual elevado: *Boat* (84,51%) e *Oru Kanniyum Moonu Kalavaanikalum* (79,60%),
característicos de filmes recém-lançados ou recém-cadastrados que recebem grande volume de
avaliações em curto período. O ganho total de votos foi inferior na segunda comparação
(142.854, ante 236.402), o que é compatível com o intervalo de publicação do IMDb, uma vez que
as datas de referência refletem o momento de publicação de cada arquivo, e não intervalos
regulares de 24 horas.

## 8. Fonte e licença dos dados

Dados: IMDb Non-Commercial Datasets, disponíveis em https://developer.imdb.com/non-commercial-datasets/.
Uso pessoal e não comercial, em contexto acadêmico. *Information courtesy of IMDb (https://www.imdb.com). Used with permission.*
