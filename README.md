# 🛡️ Microsserviço de Auditoria de Logs 2.0 - Ateliê Digital

## 📖 Sobre o Projeto
O **Ateliê Digital** é um sistema web que funciona como um marketplace exclusivo para produtos artesanais. O objetivo da plataforma é conectar diretamente os artesãos independentes aos consumidores, oferecendo ferramentas para que os vendedores gerenciem seus negócios e os clientes encontrem produtos com facilidade e segurança.

Neste repositório encontra-se o microsserviço de **Auditoria de Logs 2.0**. Dentro da arquitetura orientada a eventos do sistema, este serviço é o principal responsável por garantir a rastreabilidade, compliance e segurança operacional. Ele opera de forma desacoplada, escutando eventos e mensagens disparadas pelo serviço do core do projeto através de mensageria assíncrona, registrando cada alteração crítica de forma imutável e estruturada em banco de dados.

Apesar de ser um serviço passivo no fluxo da jornada de compra do usuário, a Auditoria desempenha um papel fundamental para o ecossistema, consolidando o histórico de alterações do serviço core com os módulos *Accounts*, *Store*, *Product* e *Orders*, além de fornecer uma interface administrativa para consulta e geração de relatórios de auditoria.

---

## 🎯 Escopo de Auditoria

O serviço monitora eventos emitidos pelos módulos fundamentais do core do **Ateliê Digital**. Abaixo estão detalhadas as tabelas, ações e atributos monitorados em cada contexto:

### 👤 1. Accounts (Usuários e Autenticação)
Gerencia a identidade, autenticação dos usuários e as transações financeiras das carteiras dos artesãos.
* **`Account`** — `INSERT` e `UPDATE`  
  *Auditoria de criação de contas e atualizações de dados de perfil.*
* **`Addresses`** — `INSERT`, `UPDATE` e `Delete`
  *Registro da criação, alteração e deleção de endereços.*
* **`Subaccounts`** - `INSERT` e `UPDATE`
  *Registro da criação e alteração da conta do artesão no Abacate Pay.*
* **`Withdrawal`** - `INSERT` e `UPDATE`
  *Registro do recebimento de dinheiro e os status* 

### 🛍️ 2. Store (Catálogo de lojas)
Responsável pelo cadastro, exibição e gerenciamento das lojas dos artesãos. 
* **`Address`** — `UPDATE`  
  *Monitoramento de alterações no endereço cadastrado para a loja do artesão.*

### 🛍️ 3. Product (Catálogo de Produtos)
Responsável pelo cadastro, exibição e gerenciamento dos produtos artesanais 
* **`ProductVariation`** — `UPDATE` *(Atributo monitorado: **stock**)*  
  *Rastreabilidade de movimentação e alteração no estoque dos produtos.*
* **`ProductVariation`** — `UPDATE` *(Atributo monitorado: **price**)*  
  *Registro do histórico de variação de preços das variações.*
* **`Product`** — `UPDATE` *(Atributo monitorado: **is_deleted**)*  
  *Auditoria de exclusão lógica (Soft Delete) de produtos do catálogo.*

### 📦 4. Orders (Pedidos)
Gerencia o fluxo de carrinho de compras, checkout e processamento dos pedidos dos clientes.
* **`Order`** — `INSERT`  
  *Auditoria de criação de novos pedidos na plataforma.*
* **`Order`** — `UPDATE` *(Atributo monitorado: **status**)*  
  *Rastreamento das mudanças de ciclo de vida do pedido (ex: Pendente, Pago, Enviado, Entregue, Cancelado).*

---

## 🏗️ Estrutura de Armazenamento da Auditoria

Os logs recebidos são estruturados e persistidos no banco de dados relacional tirando proveito de tipos avançados como `JSONB` para flexibilidade nos deltas de alteração, mantendo índices otimizados para consultas temporais e por entidade.

Abaixo está a definição dos dados da tabela de auditoria implementada com **SQLAlchemy 2.0**:

```python
    log_id: Mapped[int] 
    event_id: Mapped[str] # log_id único do evento
    user_id: Mapped[str] # ID do autor da ação 
    entity_type: Mapped[str] # Nome do recurso auditado 
    entity_id: Mapped[str] # ID do recurso alterado 
    service_source: Mapped[str] # Origem do evento 
    action: Mapped[str] # Tipo de operação (INSERT, UPDATE, SELECT, DELETE)
    delta: Mapped[Dict[str, Any]] # Objeto JSON com as mudanças 
    reason: Mapped[str] # Motivo ou contexto da operação
    event_timestamp: Mapped[datetime] # Data/hora original do evento
    ingested_at: Mapped[datetime] # Data/hora de processamento no serviço

    Index('ix_audit_logs_user_entity', 'user_id', 'entity_type'),
    Index('ix_audit_logs_time_service', 'event_timestamp', 'service_source')
    
```

---

## 📊 Dashboard Administrativo e Relatórios

Para possibilitar a análise visual e a extração de evidências, o serviço disponibiliza uma interface administrativa interativa utilizando **Starlette Admin**.

* **Acesso:** pelo Ateliê, abra `/audit/`. O Nginx encaminha a rota ao serviço e a entrada abre a listagem de auditoria.
* **Autenticação:** o painel usa o Keycloak do realm `atelie`, client público `atelie-web` e Authorization Code com PKCE. Somente usuários com a role de realm `ADMIN` podem entrar. Ao acessar `/audit/`, usuários sem sessão são enviados ao login do Keycloak e voltam direto para os registros.
* **Navegação:** o menu do painel tem o link **Voltar ao Ateliê**; o botão de logout local foi removido.
* **Funcionalidades:**
  * **Visualização Avançada:** Navegação intuitiva com suporte a filtros dinâmicos por serviço de origem (`service_source`), tipo de entidade (`entity_type`), identificador da entendidade (`entity_id`), usuário (`user_id`), ação (`action`) e intervalos de data (`event_timestamp`).
  * **Inspeção de Diferenciais (Deltas):** Visualização clara do payload em formato JSON demonstrando exatamente o estado anterior e posterior das propriedades alteradas.
  * **Exportação de Relatórios:** Capacidade nativa de extrair os registros de logs filtrados em múltiplos formatos de arquivo para fins de compliance e relatórios externos:
    * 📑 **.PDF** (Documentos paginados para relatórios formais)
    * 📈 **.XLSX** (Planilhas Excel para auditorias analíticas)
    * 📄 **.CSV** (Arquivos de texto separado por vírgula para processamento em outras ferramentas)

---

## 📈 Observabilidade e Saúde do Banco

O serviço integra-se à stack **atelie-observability** (Prometheus + Grafana + Loki), onde o dashboard **10 · Saúde do banco de auditoria** acompanha disponibilidade ponta a ponta, ingestão, atraso, entidades/operações auditadas, integridade append-only, anatomia de armazenamento (heap/TOAST/índices), exaustão de sequence, cache I/O, queries SQL (consumidor + painel admin) e sessões/locks.

### Porta de gerenciamento (`8081`, apenas rede interna)
| Rota | Descrição |
|---|---|
| `GET /health/liveness` | Processo vivo (não consulta dependências). |
| `GET /health/readiness` | `200 {"status":"UP"}` se o banco responde ao `SELECT 1`; `503` em até `HEALTH_DB_TIMEOUT_SECONDS`. |
| `GET /metrics` | Métricas Prometheus. |

Principais famílias de métricas da aplicação (labels de domínio fechado; nunca `log_id`, `user_id` ou `entity_id`):
* `atelie_audit_ingested_total` / `atelie_audit_rejected_total` — gravados (`stored`), duplicados (`duplicate`) e rejeitados na fila principal por `microservice` e `outcome` (`data_error`, `integrity_error`, `db_unavailable`, `validation_error`, `error`).
* `atelie_audit_messages_total` / `atelie_audit_inflight_messages` — processamento por `queue` (`main`, `dlq`), `microservice`, `action` e `outcome`.
* `atelie_audit_event_lag_seconds` / `atelie_audit_payload_bytes` — atraso ponta a ponta (`event_timestamp` → gravação) e tamanho em bytes do payload (`delta` JSON + `reason`) por `microservice`.
* `atelie_audit_db_write_duration_seconds` — duração de insert + commit por `queue` e `outcome`.
* `atelie_audit_db_queries_total`, `atelie_audit_db_query_duration_seconds`, `atelie_audit_db_slow_queries_total`, `atelie_audit_db_errors_total`, `atelie_audit_db_transactions_total` — instrumentação SQLAlchemy completa cobrindo tanto consumidores RabbitMQ quanto consultas/exportações do painel `/audit/` (`source`, `operation`, `error_class` SQLSTATE).
* `atelie_audit_db_pool_*` (`size`, `checked_out`, `checked_in`, `overflow`, `max`, `checkout_duration_seconds`, `events_total`) — estado, espera por checkout e ciclo de vida do pool SQLAlchemy.
* `atelie_audit_admin_requests_total` / `atelie_audit_admin_request_duration_seconds` — requisições HTTP RED do painel `/audit/` e exportações de relatórios.
* `atelie_audit_db_up`, `atelie_audit_db_ping_duration_seconds` — verificação periódica do banco (`HEALTH_DB_CHECK_INTERVAL_SECONDS`).

Variáveis: `MANAGEMENT_ENABLED`, `MANAGEMENT_PORT`, `HEALTH_DB_TIMEOUT_SECONDS`, `HEALTH_DB_CHECK_INTERVAL_SECONDS`, `DB_POOL_*`, `DB_STATEMENT_TIMEOUT_MS`, `DB_SLOW_QUERY_THRESHOLD_SECONDS`, `MESSAGING_RETRY_DELAY_MS`, `MESSAGING_MAX_ATTEMPTS`, `OBS_MONITOR_PASSWORD` (ver `.env.example`).

### Monitoramento do banco sem acesso aos dados sensíveis (LGPD)
As migrações (`alembic upgrade head`) criam o índice `ix_audit_log_ingested_at`, as views agregadas (`obs_audit_freshness`, `obs_audit_ingestion_5m`, `obs_audit_ingestion_lag_5m`, `obs_audit_window_summary`, `obs_audit_breakdown_24h`) e as funções `SECURITY DEFINER` de diagnóstico sem PII (`obs_audit_historical_distribution()`, `obs_audit_column_profile()`, `obs_audit_statement_stats()`). O usuário `obs_monitor` acessa **somente** essas visões/funções, `alembic_version` e a sequence `audit_log_log_id_seq` — **nunca** a tabela `audit_log`:

```bash
psql "postgresql://<admin>@<host>:5432/<banco-auditoria>" \
  -v obs_password='<senha>' -v audit_schema='<DATABASE_SCHEMA>' \
  -f scripts/observability/setup-obs-monitor.sql
```

*(Em ambiente Docker de desenvolvimento, definir `OBS_MONITOR_PASSWORD` no `.env` executa `scripts/observability/setup_obs_monitor.py` automaticamente no `entrypoint.sh`.)*

Use a mesma senha em `AUDIT_POSTGRES_EXPORTER_DSN` no `.env` da stack de observabilidade.

### Subindo conectado à observabilidade e validando
Com a stack de observabilidade já de pé (ela cria a rede `atelie-observability-net`):

```bash
docker compose -f docker-compose.yaml -f docker-compose.observability.yaml up -d --build
uv run python scripts/observability/test_db_observability.py
```

O container entra na rede com o alias `atelie-logs`; na observabilidade, `make targets-dev` ativa `services.yml` (`atelie-logs:8081/metrics`) e `blackbox-health.yml` (`http://atelie-logs:8081/health/readiness`).

---

## 🚀 Tecnologias e Recursos
Este microsserviço foi construído focando em alta performance de ingestão assíncrona e confiabilidade no armazenamento, utilizando as seguintes tecnologias:

* **FastStream com RabbitMQ:** Framework moderno e ultrarrápido para mensageria assíncrona, responsável por consumir os eventos emitidos nas filas do RabbitMQ sem bloquear a thread principal.
* **FastAPI:** Framework web para estruturação da aplicação e disponibilização do painel admin.
* **PostgreSQL:** Banco de dados relacional robusto para armazenamento permanente dos registros de auditoria.
* **psycopg:** Driver PostgreSQL moderno e de altíssimo desempenho para Python, com excelente suporte ao tipo nativo JSONB.
* **itsdangerous:** Biblioteca para envio de dados com segurança.
* **Starlette Admin:** Biblioteca para geração do dashboard administrativo de visualização e exportação de relatórios.
* **Ferramentas de Suporte:**
    * **uv:** Gerenciador de pacotes e ambientes virtuais ultrarrápido.
    * **Alembic:** Ferramenta robusta de migração de banco de dados
    * **Ruff:** Linter e formatador de código para manter o padrão de qualidade e PEP 8.
    * **Taskipy:** Executor de tarefas para automatizar scripts e comandos rotineiros no terminal.

---

## ⚙️ Configuração do Ambiente

Para rodar este projeto no seu ambiente local, utilizaremos o **uv** para gerenciar as dependências e o ambiente virtual de forma otimizada.

### 1. Instalação do uv
Caso ainda não tenha o `uv` instalado em sua máquina, abra o terminal e execute o comando de acordo com o seu sistema operacional:

**No Linux (ou macOS):**
```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

**No Windows (PowerShell):**
```powershell
powershell -c "irm https://astral.sh/uv/install.ps1 | iex"
```

### 2. Criando o Ambiente Virtual
Na pasta raiz do projeto de auditoria, crie um ambiente virtual limpo executando:
```bash
uv venv
```

Após a criação, **ative o ambiente virtual**:
* **Linux / macOS:**
    ```bash
    source .venv/bin/activate
    ```
* **Windows:**
    ```cmd
    .venv\Scripts\activate
    ```

### 3. Instalando as Bibliotecas
Com o ambiente virtual ativo, instale todas as dependências do projeto com o comando:

```bash
uv sync
```

*Caso deseje instalar as principais bibliotecas manualmente, execute:*
```bash
uv pip install faststream[rabbitmq] fastapi uvicorn sqlalchemy psycopg starlette-admin pytest ruff taskipy alembic
```

---

## ▶️ Como Executar o Serviço

Você pode rodar o serviço em modo local de desenvolvimento diretamente via terminal ou de forma conteinerizada utilizando o Docker Compose para emular o ecossistema completo do Ateliê Digital.

### Opção 1: Execução Local 
Com o ambiente virtual ativado e as variáveis de ambiente (como conexão do banco de dados e URL do RabbitMQ) configuradas no arquivo `.env`, execute o comando:

```bash
fastapi dev main.py
```

### Opção 2: Execução via Docker Compose (Recomendado)
Para integrar o serviço de auditoria aos demais microsserviços do **Ateliê Digital** (como o RabbitMQ e o banco de dados PostgreSQL), a execução via Docker Compose garante que todos os containers compartilhem a mesma rede de comunicação interna.

1. **Crie a rede de comunicação global do projeto** (caso ainda não tenha sido criada no seu ambiente docker):
   ```bash
   docker network create atelie-network
   ```

2. **Inicie o serviço construindo a imagem do container**:
   Na raiz do repositório, execute o comando abaixo para realizar o build da imagem Docker e subir o serviço em background ou anexado ao terminal:
   ```bash
   docker compose up --build
   ```

Com o container em execução, o serviço começará automaticamente a escutar os eventos do RabbitMQ na rede `atelie_default`. No ambiente integrado, abra `http://localhost/audit/` pelo Nginx. Configure `AUDIT_PUBLIC_ORIGIN`, `KEYCLOAK_PUBLIC_BASE_URL` e `KEYCLOAK_INTERNAL_BASE_URL` no `.env`; em produção HTTPS, use `SESSION_COOKIE_SECURE=true`.
