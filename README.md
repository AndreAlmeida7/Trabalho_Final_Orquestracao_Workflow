# Medalhão de Indicadores Econômicos do BCB · Apache Airflow 3

Trabalho final de **Orquestração de Workflow** (PUC Minas): pipeline em arquitetura **Medalhão**
(Bronze → Silver → Gold) que ingere séries oficiais do Banco Central (API SGS), trata e
deduplica os dados e calcula indicadores prontos para consumo (Selic, CDI, IPCA, juro real e dólar).
Orquestrado pelo Apache Airflow 3 e rodando inteiro em Docker.

**Autor:** André Almeida  
**Vídeo (pitch):** _inserir o link aqui_ (ver [Vídeo de apresentação](#vídeo-de-apresentação))

---

## Sumário

1. [Problema](#1-problema)
2. [Arquitetura](#2-arquitetura)
3. [Ferramentas e justificativas](#3-ferramentas-e-justificativas)
4. [Como executar do zero](#4-como-executar-do-zero)
5. [Roteiro de demonstração](#5-roteiro-de-demonstração)
6. [Decisões técnicas](#6-decisões-técnicas)
7. [Requisitos do trabalho × implementação](#7-requisitos-do-trabalho--implementação)
8. [Testes automatizados](#8-testes-automatizados)
9. [Estrutura do repositório](#9-estrutura-do-repositório)
10. [Vídeo de apresentação](#vídeo-de-apresentação)

---

## 1. Problema

Áreas de produto, tesouraria e risco de uma instituição financeira usam indicadores macro todos os
dias: CDI para precificar produtos atrelados ("% do CDI"), IPCA para calcular retorno real, Selic
para cenários de juros e dólar para exposição cambial. O jeito comum de obter esses números é
baixar planilhas do site do BCB e colar à mão, o que traz quatro problemas:

- **sem histórico confiável**: quando o BCB revisa um valor, a planilha antiga some e ninguém sabe o que mudou;
- **sem garantia de qualidade**: um valor errado ou vazio passa direto para o relatório;
- **retrabalho**: CDI acumulado no mês, IPCA 12 meses e juro real são recalculados por cada analista;
- **sem rastreabilidade**: não dá para dizer de qual extração saiu um número.

Este pipeline resolve isso de forma automatizada: coleta incremental diária na fonte oficial,
guarda o dado bruto imutável e versionado, aplica limpeza e validação com quarentena, mantém o
histórico de revisões e publica tabelas Gold com os indicadores já calculados.

**Fonte:** API SGS do Banco Central (`https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados`), pública e sem chave.

| Código SGS | Série | Unidade | Periodicidade |
|---|---|---|---|
| 432 | Meta Selic definida pelo Copom | % a.a. | diária |
| 11 | Taxa Selic | % a.d. | diária |
| 12 | Taxa CDI | % a.d. | diária |
| 1 | Dólar comercial (venda) | R$/US$ | diária (dias úteis) |
| 433 | IPCA, variação mensal | % a.m. | mensal |

O catálogo fica em `plugins/medalhao/config.py`. Para incluir uma série basta adicioná-la ali: o
fan-out da Bronze e da Silver é derivado da lista (Dynamic Task Mapping), sem alterar as DAGs.

---

## 2. Arquitetura

```mermaid
flowchart LR
    API[("API SGS<br/>Banco Central")]
    subgraph AF["Apache Airflow 3 · LocalExecutor"]
        B["DAG medalhao_bronze_sgs<br/>cron 08:30 dias úteis"]
        S["DAG medalhao_silver_sgs<br/>schedule = Asset bronze_sgs"]
        G["DAG medalhao_gold_indicadores<br/>schedule = Asset silver_observacoes"]
    end
    subgraph MINIO["MinIO (S3) · versionado"]
        BR[("Bronze<br/>JSON bruto por série/data/janela")]
    end
    subgraph DW["Postgres DW"]
        SV[("Silver<br/>silver.observacao<br/>quarentena · controle CDC")]
        GD[("Gold<br/>indicadores_mensais<br/>dolar_diario · vw_painel_atual")]
        OPS[("ops.auditoria_execucao")]
    end
    API -->|HTTPS, janela incremental| B --> BR
    B -. "Asset bronze_sgs" .-> S
    BR --> S --> SV
    S -. "Asset silver_observacoes<br/>(só se algo mudou)" .-> G
    SV --> G --> GD
    B & S & G --> OPS
```

### Camadas

| Camada | Onde | Conteúdo | Garantia |
|---|---|---|---|
| **Bronze** | MinIO `s3://medalhao-bronze/sgs/serie=<cod>/dt=<data>/<inicio>_<fim>.json` | Payload **bruto** da API + envelope (janela, modo, run_id, SHA-256, quando extraiu) | Imutável por partição; bucket versionado guarda reexecuções |
| **Silver** | `silver.observacao` (+ `serie`, `observacao_rejeitada`, `controle_bronze`) | Tipado (`DATE`, `NUMERIC`), validado por faixa, deduplicado, 1 linha por série/data, `valor_anterior` em revisões | PK `(codigo_serie, data_ref)` + merge com detecção de mudança |
| **Gold** | `gold.indicadores_mensais`, `gold.dolar_diario`, `gold.vw_painel_atual` | CDI/Selic acumulados no mês, IPCA e CDI 12 meses, juro real (Fisher), dólar médio/fim/variação, médias móveis 21/63 e volatilidade anualizada | Recálculo integral transacional |

### DAGs e tasks

```
medalhao_bronze_sgs   (cron "30 8 * * 1-5", America/Sao_Paulo)
  preparar_auditoria ─┐
  extracao.selecionar_series ──► extracao.extrair_serie[×5]  (BcbSgsToS3Operator, pool bcb_api)
                                       └──► publicar_bronze  ──► Asset bronze_sgs

medalhao_silver_sgs   (schedule=[bronze_sgs])
  preparacao.preparar_schema ─► preparacao.sincronizar_catalogo
  ─► transformacao.listar_pendentes ─► transformacao.processar_serie[×N] ─► transformacao.consolidar
  ─► qualidade.{checar_colunas_observacao, checar_tabela_observacao, checar_taxa_rejeicao}
  ─► publicar_silver  ──► Asset silver_observacoes   (pulada se nada mudou)

medalhao_gold_indicadores   (schedule=[silver_observacoes])
  preparar_schema ─► agregacao.recalcular[indicadores_mensais, dolar_diario]
  ─► qualidade.{checar_indicadores_mensais, checar_dolar_diario} ─► publicar_gold ──► Asset gold_indicadores
```

### Serviços do Docker Compose

| Serviço | Papel | Porta no host |
|---|---|---|
| `airflow-apiserver` | UI e API do Airflow 3 | 8080 |
| `airflow-scheduler` | Agenda e executa as tasks (LocalExecutor) | – |
| `airflow-dag-processor` | Faz o parse das DAGs | – |
| `airflow-triggerer` | Executa os callbacks assíncronos dos Deadline Alerts | – |
| `airflow-init` | Migra o metadata DB, cria usuário, pool `bcb_api` e bucket versionado | – |
| `postgres` | Metadata DB do Airflow | – |
| `dw` | Postgres analítico (Silver, Gold, auditoria) | 5433 |
| `minio` | Object storage S3 da Bronze (API e console) | 9000 / 9001 |

---

## 3. Ferramentas e justificativas

| Ferramenta | Por que |
|---|---|
| **Apache Airflow 3.4** | Pipeline batch agendado com dependência entre conjuntos de dados. Os **Assets** do Airflow 3 dão o encadeamento orientado a dados entre camadas; a UI dá Grid, Graph, Asset graph, Clear e Trigger com params para demonstrar idempotência e reprocesso. Providers prontos para S3 e Postgres e operadores de qualidade (`common.sql`). |
| **LocalExecutor** | Cinco séries e poucos milhares de linhas por dia cabem numa máquina. Celery/Redis acrescentaria quatro serviços sem ganho. Escalar é trocar o executor sem mexer nas DAGs (como no trabalho Calango Investimentos, com CeleryExecutor e autoscaling). |
| **MinIO (S3)** | A Bronze é um data lake: arquivo bruto, barato e imutável, separado do banco. API S3 = o mesmo código roda em AWS S3. **Versionamento do bucket** guarda cada reexecução. Imagem usada: `cgr.dev/chainguard/minio` (ver decisão 6.9). |
| **PostgreSQL 16** | Silver e Gold precisam de PK, transação, `ON CONFLICT`, funções de janela e advisory locks. É um DW separado do metadata DB do Airflow, como em produção. |
| **API SGS/BCB** | Fonte oficial, pública e sem chave, com dado real que muda todo dia e sofre revisões: exercita incremental, dedup e merge de verdade. |
| **pytest + responses** | Testes do cliente HTTP, das regras de janela, da transformação e da integridade das DAGs, sem depender da API real. |
| **Docker Compose** | `docker compose up -d --build` sobe tudo. Imagem própria (`Dockerfile`) fixa as dependências pelo arquivo de constraints oficial do Airflow. |

**MLflow não foi usado**: o tema é engenharia de dados (Medalhão), sem treino de modelo. O PDF deixa o MLflow como opcional.

---

## 4. Como executar do zero

**Pré-requisitos:** Docker Desktop (Windows/macOS) ou Docker Engine + Compose v2, com **≥ 4 GB de RAM**
para o Docker e acesso à internet (API do BCB e download das imagens).

```bash
git clone https://github.com/AndreAlmeida7/Trabalho_Final_Orquestracao_Workflow.git
cd Trabalho_Final_Orquestracao_Workflow
cp .env.example .env        # opcional: sem .env os mesmos defaults são usados

docker compose up -d --build
docker compose ps           # aguarde os serviços ficarem "healthy" (1 a 3 min na 1ª vez)
```

> Linux/macOS: rode `echo "AIRFLOW_UID=$(id -u)" >> .env` antes do `up` para os logs ficarem com o seu usuário.

| Acesso | URL | Usuário / senha |
|---|---|---|
| Airflow | http://localhost:8080 | `airflow` / `airflow` |
| Console MinIO | http://localhost:9001 | `medalhao` / `medalhao123` |
| DW Postgres | `localhost:5433`, banco `medalhao` | `medalhao` / `medalhao` |

### Primeira execução

As DAGs nascem pausadas. Despause as três (na UI, ou pelo terminal) e dispare a Bronze;
Silver e Gold rodam sozinhas em seguida, disparadas pelos Assets:

```bash
docker compose exec airflow-scheduler bash -c \
  "for d in medalhao_bronze_sgs medalhao_silver_sgs medalhao_gold_indicadores; do airflow dags unpause \$d; done"

docker compose exec airflow-scheduler airflow dags trigger medalhao_bronze_sgs
```

A primeira run faz a **carga histórica** automática (desde `INICIO_HISTORICO`, padrão 2016-01-01) em
blocos de 5 anos, abaixo do limite de 10 anos por consulta da API. As seguintes são incrementais.
Depois disso o pipeline roda sozinho às 08:30 dos dias úteis.

### Conferindo o resultado

```bash
docker compose exec -T dw psql -U medalhao -d medalhao < scripts/consultas_demo.sql
```

ou só o painel:

```bash
docker compose exec dw psql -U medalhao -d medalhao -c "SELECT * FROM gold.vw_painel_atual;"
```

### Desligar

```bash
docker compose down        # mantém os dados
docker compose down -v     # apaga bancos e bucket (volta ao zero)
```

---

## 5. Roteiro de demonstração

### 5.1 Fluxo completo e observabilidade
1. Dispare `medalhao_bronze_sgs` (Trigger). Na aba **Graph**, as tasks `extrair_serie` aparecem rotuladas
   por série (`12 · cdi_diario`, `433 · ipca_mensal`...).
2. Em **Assets**, veja o evento `bronze_sgs` disparar a Silver, e `silver_observacoes` disparar a Gold.
3. No console do MinIO, abra `medalhao-bronze/sgs/` e veja os JSON brutos particionados.
4. No DW: `SELECT * FROM gold.vw_painel_atual;` e `SELECT * FROM ops.auditoria_execucao;`.

### 5.2 Idempotência
- **Bronze:** na Grid, selecione a run da Bronze e use **Clear**. O objeto é **sobrescrito na mesma chave**:
  continua 1 arquivo por série e partição, e a versão anterior fica guardada pelo versionamento do bucket:
  ```bash
  docker compose exec airflow-scheduler python /opt/airflow/scripts/versoes_bronze.py
  ```
- **Silver:** a Clear da Bronze gera um objeto com ETag novo e a Silver reprocessa, mas o merge só
  altera linhas cujo valor mudou. Resultado: `inseridos=0, atualizados=0`, a task `publicar_silver`
  fica **skipped** e a Gold **não** é disparada.
- **Reprocessamento total:** Trigger da Silver com `{"reprocessar_tudo": true}`. Reaplica todos os
  objetos da Bronze: mesmo resultado, nenhuma duplicata.
- **Gold:** Clear na Gold recalcula as tabelas inteiras numa transação; a contagem não muda.
- Prova no banco (consulta 4 de `scripts/consultas_demo.sql`): `linhas = datas_distintas` para toda série.

### 5.3 Resiliência
- **Falha transitória e recuperação:** Trigger da Bronze com `{"falhas_simuladas": 2}`. Cada série
  falha nas duas primeiras tentativas com `SGSIndisponivel`, a `retry_policy` decide **retry**
  (o log mostra `Retry policy decision action=retry`), o backoff exponencial dobra a espera a cada
  tentativa (base de 20 s), o `on_retry_callback` registra e a 3ª tentativa passa.
- **API fora do ar:** em `.env`, troque `SGS_BASE_URL` por `https://api.bcb.invalid/dados/serie`, rode
  `docker compose up -d` e dispare a Bronze. As tasks esgotam os retries, o `on_failure_callback`
  emite o **[ALERTA SIMULADO]** (ou envia ao webhook, se `ALERTA_WEBHOOK_URL` estiver preenchido),
  o callback de DAG avisa a falha da run e a Silver **não** roda.
- **Contrato quebrado:** um HTTP 4xx ou payload fora do formato vira `SGSRequisicaoInvalida`: a política
  decide **fail** na hora, sem gastar retries.
- **Prazo:** cada DAG tem um **Deadline Alert** (Bronze 20 min, Silver 15, Gold 10). Se a run passar do
  prazo, o triggerer executa o callback e dispara o alerta.

### 5.4 Incremental e revisões do BCB
- Runs seguintes extraem só `marca d'água − lookback` até a data de referência (15 dias nas diárias,
  100 no IPCA, que sai cerca de 10 dias depois do fim do mês).
- Se o BCB revisar um valor dentro do lookback, a Silver atualiza a linha e guarda o
  `valor_anterior` (consulta 5).
- Reprocesso de um período específico: Trigger da Bronze com
  `{"data_inicio": "2020-01-01", "data_fim": "2020-12-31"}`.

---

## 6. Decisões técnicas

**6.1 Por que Airflow e não Prefect.** O pipeline é batch, com horário fixo e dependência entre conjuntos
de dados: exatamente o caso de uso central do Airflow. Com Assets, o Airflow 3 cobre a parte orientada a
eventos (a Silver roda quando a Bronze publica), sem um serviço de automations à parte. A UI permite
Clear, Trigger com params e acompanhar os Assets, o que torna a idempotência demonstrável. Prefect seria
a escolha para fluxos dinâmicos em Python puro ou disparados por eventos externos, que não é o caso.

**6.2 Três DAGs ligadas por Assets em vez de uma DAG.** Cada camada tem seu ciclo: a Bronze depende da API
externa e do horário; Silver e Gold dependem só de dado novo. Separadas, cada uma pode ser reprocessada
sozinha (ex.: corrigir uma regra da Gold sem bater na API), têm prazo e alerta próprios, e o
encadeamento aparece no grafo de linhagem da UI. A Silver só emite o Asset se alguma linha mudou: Gold
não recalcula à toa.

**6.3 Idempotência da Bronze: chave determinística.** A chave é `serie/dt/janela`. A janela é calculada
olhando só partições com `dt` **anterior** à da run, então reexecutar a mesma run toma a mesma decisão e
sobrescreve o mesmo objeto. O versionamento do bucket mantém a auditoria sem duplicar dado "vigente".

**6.4 Incremental por marca d'água com lookback.** Em vez de "últimos N dias a partir de hoje", a janela
parte da maior data já extraída (marca d'água) menos um lookback. O lookback captura revisões e
publicações atrasadas; partir da marca d'água fecha buracos quando o pipeline fica dias parado. Sem
histórico, a primeira run faz carga histórica automática, em blocos de 5 anos (limite da API: 10 anos).

**6.5 CDC por objeto na Silver.** `silver.controle_bronze` guarda chave e ETag de cada objeto aplicado.
A Silver processa só o que é novo ou mudou, sem depender do conteúdo do evento: funciona com trigger
manual, com eventos perdidos e com `reprocessar_tudo`.

**6.6 Merge com detecção de mudança.** `INSERT ... ON CONFLICT DO UPDATE ... WHERE valor IS DISTINCT FROM`:
linhas iguais não são tocadas. `RETURNING (xmax = 0)` separa inserts de updates para a auditoria. Os
objetos pendentes de uma série são consolidados em memória (a extração mais recente vence) antes de um
único merge, para que reprocessar tudo conte só a mudança líquida.

**6.7 Gold com recálculo integral.** IPCA 12 meses, CDI 12 meses e médias de 63 pregões dependem de
janelas históricas: um incremental teria de recalcular a janela inteira de qualquer forma, e o volume é
pequeno. `DELETE + INSERT` na mesma transação, sob advisory lock: leitores nunca veem a tabela vazia (MVCC).

**6.8 Resiliência em camadas.**

| Camada | Mecanismo |
|---|---|
| Transporte | Retry curto do `urllib3` (2 tentativas) para soluço de rede, 429 e 5xx |
| Task | `retries` + `retry_exponential_backoff=2.0` + `max_retry_delay`, `execution_timeout` |
| Classificação | `retry_policy` (`ExceptionRetryPolicy`, Airflow 3): `SGSIndisponivel` → retry; `SGSRequisicaoInvalida` → falha imediata |
| Contrato de dados | Quarentena + tolerância de 20% de rejeição por objeto; acima disso, `AirflowFailException` (sem retry) |
| Quality gate | `SQLColumnCheckOperator`/`SQLTableCheckOperator` entre transformação e publicação: Gold só roda com Silver consistente |
| Ciclo de vida | `on_success`/`on_retry`/`on_failure_callback` nas tasks, callbacks de DAG e Deadline Alert (substitui o SLA removido no Airflow 3) |
| Concorrência | `max_active_runs=1`, pool `bcb_api` (2 slots) e `pg_advisory_xact_lock` por série/tabela |

**6.9 Imagem do MinIO.** A MinIO parou de publicar a imagem community (`minio/minio`) em outubro de 2025
e o pull oficial deixou de funcionar. O projeto usa `cgr.dev/chainguard/minio:latest`, build gratuita da
Chainguard a partir do código-fonte oficial. Como ela é distroless (sem shell nem `mc`), o bucket e o
versionamento são criados pelo `airflow-init` com boto3 (`scripts/preparar_bucket.py`). A imagem é
configurável por `MINIO_IMAGE` no `.env`.

**6.10 Pacote de apoio em `plugins/`.** No Airflow 3, `plugins/` é a pasta que entra no `sys.path` de todos
os componentes. O callback do Deadline Alert roda no **triggerer**, que precisa importar
`medalhao.callbacks`; com o código em `dags/` ele não encontraria o módulo.

**6.11 XCom só com metadados.** Os dados trafegam MinIO → Postgres; o XCom carrega chaves, janelas e contagens.

**6.12 Fuso e data de referência.** Tudo em `America/Sao_Paulo`. A data de referência é a logical date
da run no fuso de SP (ou `run_after` em runs manuais sem logical date).

---

## 7. Requisitos do trabalho × implementação

| Requisito (PDF, seção 5) | Onde está |
|---|---|
| **Agendamento ou trigger** | Bronze: cron `30 8 * * 1-5` (SP). Silver e Gold: data-aware scheduling por Assets. Trigger manual com params |
| **Resiliência** | Retry com backoff exponencial, `retry_policy` por tipo de erro, callbacks de sucesso/retry/falha (task e DAG), Deadline Alerts, quality gate, demo `falhas_simuladas` |
| **Idempotência** | Bronze com chave determinística + bucket versionado; Silver com CDC por ETag + merge por PK com detecção de mudança; Gold com recálculo transacional; auditoria com upsert por `(camada, run_id)` |
| **Modularidade** | Pacote `plugins/medalhao/` (cliente SGS, Bronze, Silver, DB, callbacks, política de retry, operador customizado, SQL em arquivos); DAGs com TaskGroups e tasks pequenas |
| **Persistência** | MinIO (Bronze) e Postgres DW (Silver, Gold, quarentena, controle, auditoria) |
| **Observabilidade** | UI do Airflow (Grid, Graph, Assets, logs com rótulo por série), `ops.auditoria_execucao`, `silver.controle_bronze`, console do MinIO, alertas |
| **Dockerizado** | `docker compose up -d --build` |

Recursos do Airflow vistos na disciplina e usados aqui: TaskFlow API, operador customizado
(`BcbSgsToS3Operator`), Dynamic Task Mapping (`.partial().expand()` e `.expand()`) com `map_index_template`,
fan-out/fan-in, TaskGroups, Pools, Params com validação de schema, Variables e Connections por variável de
ambiente, Hooks (`S3Hook`, `PostgresHook`), XCom leve, `trigger_rule`, `AirflowSkipException`/`AirflowFailException`,
callbacks de ciclo de vida, Deadline Alerts, Assets com `outlet_events` e `doc_md`.

---

## 8. Testes automatizados

```bash
docker compose run --rm airflow-cli bash -c "pytest -q -p no:cacheprovider tests"
```

| Arquivo | Cobre |
|---|---|
| `tests/test_sgs_client.py` | Quebra em blocos ≤ limite da API, formato de datas, classificação de erros (404 = sem dados, 5xx/rede/HTML = transitório, 4xx/payload = definitivo) |
| `tests/test_bronze.py` | Layout da chave, janela histórica/incremental/manual, buraco após parada, lookback do IPCA, determinismo (idempotência) |
| `tests/test_silver.py` | Tipagem, vírgula decimal, dedup (última vence), quarentena com motivo, taxa de rejeição |
| `tests/test_dags.py` | DAGs carregam sem erro, retries/callbacks/deadline em todas, encadeamento por Assets, pool e `retry_policy` |

---

## 9. Estrutura do repositório

```
├── docker-compose.yaml          # Airflow 3 (LocalExecutor) + Postgres metadata + DW + MinIO
├── Dockerfile                   # imagem do Airflow com dependências fixadas por constraints
├── requirements.txt / requirements-dev.txt
├── .env.example
├── dags/
│   ├── medalhao_bronze_sgs.py
│   ├── medalhao_silver_sgs.py
│   └── medalhao_gold_indicadores.py
├── plugins/medalhao/
│   ├── config.py                # catálogo de séries, conn ids, tolerâncias, prazos
│   ├── assets.py                # Assets que ligam as camadas
│   ├── sgs_client.py            # cliente da API SGS + classificação de erros
│   ├── bronze.py                # layout, marca d'água, planejamento da janela, S3
│   ├── operators.py             # BcbSgsToS3Operator (operador customizado)
│   ├── silver.py                # transformação pura + merge idempotente
│   ├── db.py                    # transação, advisory lock, DDL, auditoria
│   ├── resiliencia.py           # ExceptionRetryPolicy
│   ├── callbacks.py             # callbacks, alertas, Deadline Alert
│   ├── padroes.py               # default_args e prazo compartilhados
│   └── sql/                     # ops.sql, silver.sql, gold.sql, gold_*.sql
├── scripts/
│   ├── preparar_bucket.py       # bucket + versionamento (airflow-init)
│   ├── versoes_bronze.py        # lista objetos e versões da Bronze
│   └── consultas_demo.sql       # consultas para a demo
└── tests/
```

---

## Vídeo de apresentação

- **Link:** _inserir o link aqui_
- **Acesso:** _descrever como acessar (ex.: YouTube não listado,)_
- **Duração:** 5 a 10 minutos: problema, arquitetura, pipeline rodando e decisões técnicas.
