# Pipeline de Auditoria de Gastos Públicos

Pipeline de dados de ponta a ponta, em **Arquitetura Medalhão** (Bronze, Silver e Gold), que extrai os gastos do Governo Federal pela API do Portal da Transparência, bloqueia registros anômalos com **Great Expectations**, modela os dados em **Star Schema** no **PostgreSQL** e roda todos os dias sozinho no **Apache Airflow**, tudo em contêineres **Docker** e com custo zero.

Projeto Aplicado (curso XPE) · Autor: Jorge

## Sumário

1. [O problema](#1-o-problema)
2. [Canvas do Projeto Aplicado](#2-canvas-do-projeto-aplicado)
3. [Persona e mapa de empatia](#3-persona-e-mapa-de-empatia)
4. [Proposta de valor](#4-proposta-de-valor)
5. [Matriz de hipóteses (GUT)](#5-matriz-de-hipóteses-gut)
6. [Objetivo SMART e requisitos](#6-objetivo-smart-e-requisitos)
7. [Arquitetura](#7-arquitetura)
8. [Resultados](#8-resultados)
9. [Experimentos](#9-experimentos)
10. [Como executar](#10-como-executar)
11. [Estrutura do repositório](#11-estrutura-do-repositório)
12. [Limitações e próximos passos](#12-limitações-e-próximos-passos)

---

## 1. O problema

O monitoramento dos gastos públicos federais envolve um volume enorme de dados transacionais. A transparência ativa é exigida por lei, mas consumir esses dados crus é inviável para análises rápidas. Três gargalos aparecem:

- **Instabilidade na origem:** a API do governo sofre com sobrecarga e gera timeouts e erros 502/504, o que inviabiliza a extração manual.
- **Baixa qualidade e padronização:** estornos lançados como valores negativos, CNPJs nulos por sigilo e valores em texto brasileiro (`"2.420,00"`) corrompem os cálculos se não houver um filtro prévio.
- **Inadequação para BI:** o JSON da API é otimizado para o sistema transacional do governo, e não para consultas analíticas rápidas.

---

## 2. Canvas do Projeto Aplicado

![Canvas do Projeto Aplicado](docs/img/canvas-projeto-aplicado.png)

*Canvas de planejamento. Os campos Resultado, Solução e Lições aprendidas foram preenchidos ao final do projeto, logo abaixo.*

| Bloco | Conteúdo |
|---|---|
| **Análise de contexto** | O Portal da Transparência federal disponibiliza um grande volume de dados, mas enfrenta instabilidade nas APIs, arquivos complexos e inconsistências nos registros, o que gera lentidão, retrabalho e compromete a confiabilidade. |
| **Persona** | Carlos Eduardo, analista de dados e auditor em uma ONG de combate à corrupção, que perde horas com planilhas pesadas e falhas na API. |
| **Premissas** | A API do Portal da Transparência permanece pública e gratuita, mantendo o formato JSON. O hardware local suporta o volume da amostra definida. |
| **Restrições** | Prazo de 5 semanas (3 sprints) e orçamento financeiro zero (apenas ferramentas open source e infraestrutura local). |
| **Benefícios e justificativas** | Automação de ponta a ponta, integridade matemática dos dados e alta performance em consultas analíticas. Elimina riscos e falhas e devolve dezenas de horas produtivas mensais à equipe de auditoria. |
| **Hipóteses** | Os testes do Great Expectations identificam e bloqueiam registros anômalos críticos. A modelagem dimensional reduz o tempo das consultas analíticas em comparação com o uso direto de arquivos JSON ou planilhas. |
| **Objetivo SMART** | Desenvolver e automatizar um pipeline de dados end-to-end em Arquitetura Medalhão para o Portal da Transparência em até 5 semanas, garantindo extração diária automatizada e qualidade de dados mapeados e a modelagem em Star Schema. |
| **Backlog** | **Sprint 1:** infraestrutura e ingestão (Bronze). **Sprint 2:** governança e armazenamento analítico (Silver e Gold). **Sprint 3:** orquestração e vitrine (automação e portfólio). |
| **Área de experimentação** | Teste de estresse da API (quedas de rede e timeouts), injeção de dados corrompidos (valores negativos e favorecidos sem CNPJ) e benchmark de SQL em volume. |

### Resultado, Solução e Lições aprendidas (preenchidos ao final)

**Resultado**

- Pipeline operando de ponta a ponta pelo Airflow, com agendamento diário às 05h (fuso de Fortaleza): `extrair_bronze` → `ha_dados` → `transformar_silver` → `carregar_gold`.
- Extração resiliente: sob falhas simuladas (queda de conexão, timeout, 502 e 504), a extração se recuperou sozinha com backoff exponencial e salvou todas as páginas.
- Portão de qualidade: 8 expectativas do Great Expectations. Com 100% dos dados corrompidos, o fluxo foi interrompido na Silver e a Gold não recebeu nada.
- Star Schema respondendo consultas em menos de 60 ms, contra cerca de 3 s para ler e consultar o JSON direto (100 mil registros sintéticos).

**Solução**

Arquitetura medalhão orquestrada pelo Apache Airflow, com extração paginada e resiliente (Bronze), tipagem e validação com quarentena das linhas reprovadas (Silver) e Star Schema com carga incremental por UPSERT (Gold), tudo reproduzível com `docker compose`.

**Lições aprendidas**

- Os dados reais eram quase planos, ao contrário da hipótese de "JSON aninhado"; o esforço real foi na tipagem (valores e datas em formato brasileiro).
- A API exige filtros mínimos (data, fase e unidade gestora ou gestão), algo que o planejamento não previa.
- Erro de qualidade de dados não se resolve tentando de novo: retry serve para falha de rede, não para dado inválido.
- Quarentena em vez de descarte preserva a rastreabilidade e permite investigar possíveis fraudes.
- Em volumes pequenos, o pandas com os dados já na memória é um adversário forte; o ganho do Star Schema aparece contra reler e reconverter o JSON a cada análise.

---

## 3. Persona e mapa de empatia

**Carlos Eduardo, 33 anos.** Analista de dados e auditor em uma ONG de combate à corrupção. Formado em Ciências Econômicas, fez a transição de carreira para a área de dados para modernizar investigações.

- **Rotina:** abre múltiplas abas no navegador e roda scripts manuais para baixar arquivos do Portal da Transparência. Passa a manhã lidando com quedas de conexão, descompactando arquivos zipados, tratando vírgulas no Excel ou no Pandas e subindo arquivos manualmente para o Power BI.
- **Dores:** perde cerca de 70% do expediente limpando dados e corrigindo formatos de data quebrados; a API do governo dá timeout e o obriga a trabalhar fora do horário; teme esquecer de filtrar um estorno e apresentar um relatório com o somatório de gastos errado.
- **Objetivo:** ter um banco PostgreSQL atualizado de forma silenciosa e automática todos os dias antes do expediente, com a garantia de que os dados passaram por testes de qualidade.

![Mapa de empatia](docs/img/mapa-de-empatia.png)

---

## 4. Proposta de valor

![Canvas de proposta de valor](docs/img/proposta-de-valor.png)

| | |
|---|---|
| **Dores** | Infraestrutura frágil (API que cai ou dá timeout) e falta de confiabilidade (estornos como valores negativos e CNPJs em branco). |
| **Remédios** | Retry automático com backoff exponencial, "alfândega" de dados com Great Expectations e orquestração com Airflow. |
| **Ganhos** | Dados prontos ao acordar, base atualizada e estruturada, e colunas já tratadas pelo pipeline. |

O cruzamento de dados com a API da Receita Federal (ganho "insights avançados" do canvas) ficou como próximo passo; veja a [seção 12](#12-limitações-e-próximos-passos).

---

## 5. Matriz de hipóteses (GUT)

![Matriz de observação e hipóteses](docs/img/matriz-de-hipoteses.png)

| # | Observação | Hipótese e ação planejada | G | U | T | Soma | Risco | Status no projeto |
|---|---|---|---|---|---|---|---|---|
| 1 | O script falha por timeout na API do governo de forma recorrente | Retry com espera exponencial no código Python da camada Bronze | 5 | 5 | 5 | 15 | Alto | Implementado e testado (extração com retry, backoff e falhas simuladas) |
| 2 | Muitos registros com valor negativo ou R$ 0,00 | Teste no Great Expectations para separar estornos de novas compras | 4 | 4 | 3 | 11 | Alto | Parcial: valores negativos vão para a quarentena; a distinção estorno x nova compra depende de outras fases da despesa |
| 3 | Contratos sem licitação concentrados em poucos CNPJs recém-criados | Cruzar a data do contrato com a data de abertura do CNPJ (API da Receita Federal) | 5 | 2 | 4 | 11 | Médio | Não implementado (próximo passo) |
| 4 | Favorecidos com CNPJ/CPF nulo ou "Sigiloso" | Aceitar CNPJ nulo apenas para órgãos de segurança nacional | 3 | 2 | 2 | 7 | Baixo | Parcial: favorecido nulo ou "Sigiloso" vai para a quarentena; a exceção por órgão ainda não existe |
| 5 | Picos de gasto nas duas últimas semanas de dezembro | Visão que compare dezembro com o resto do ano por ministério | 3 | 1 | 1 | 5 | Baixo | Não implementado (a dimensão de tempo já suporta a análise) |

---

## 6. Objetivo SMART e requisitos

**Específico:** pipeline orquestrado pelo Apache Airflow que extrai dados da API do Portal da Transparência, aplica regras de governança com o Great Expectations e carrega em um PostgreSQL em Star Schema.
**Mensurável:** (1) zero intervenção manual para baixar os arquivos diários; (2) 100% de aprovação nos testes do Great Expectations antes da camada Gold; (3) consultas SQL em menos de 3 segundos.
**Atingível:** ferramentas open source em contêineres; escopo inicial restrito a um recorte de dias.
**Relevante:** elimina o trabalho analítico manual e a exposição a erros de dados e de infraestrutura.
**Temporal:** 5 semanas, em 3 sprints.

| Requisito | Descrição | Onde está |
|---|---|---|
| RF01 | Extração paginada da API, salvando o JSON bruto (Bronze) | `src/bronze/extract.py` |
| RF02 | Achatamento e tipagem (Silver) | `src/silver/transform.py` |
| RF03 | Validação com Great Expectations, bloqueando negativos e favorecidos nulos | `src/silver/qualidade.py` |
| RF04 | Carga em Star Schema com UPSERT (Gold) | `src/gold/ddl.sql`, `src/gold/load.sql` |
| RF05 | Orquestração diária automática | `dags/pipeline_auditoria_dag.py` |
| RNF01 | Retry com Exponential Backoff | `src/bronze/extract.py` |
| RNF02 | Consultas analíticas em menos de 3 s | `src/gold/consultas.sql` e [resultados](#8-resultados) |
| RNF03 | Custo zero (só open source) | `docker-compose.yml` |
| RNF04 | Rastreabilidade por camada nos logs | Uma task do Airflow por camada |

---

## 7. Arquitetura

### Fluxo dos dados

```mermaid
flowchart LR
    A["API Portal da Transparência<br/>JSON paginado"] -->|"retry + backoff exponencial"| B[("Bronze<br/>JSON bruto")]
    B -->|"Pandas: achatamento e tipagem"| C{"Great Expectations<br/>portão de qualidade"}
    C -->|"aprovadas"| D[("Silver<br/>despesas_documentos")]
    C -->|"reprovadas"| Q[("Quarentena<br/>com o motivo")]
    D -->|"UPSERT"| E[("Gold<br/>Star Schema")]
    E --> F["Consultas SQL / BI"]
```

### Orquestração (DAG `pipeline_auditoria_gastos`, todos os dias às 05h)

```mermaid
flowchart LR
    T1["extrair_bronze"] --> T2{"ha_dados"}
    T2 -->|"há documentos"| T3["transformar_silver"]
    T3 --> T4["carregar_gold"]
    T2 -->|"dia sem documentos"| S["Silver e Gold: skipped"]
```

Cada camada é uma task separada: o grafo do Airflow mostra de forma visual qual etapa falhou. Dias sem documentos (fins de semana e feriados) deixam as camadas seguintes como `skipped`, e não como erro.

### Modelo dimensional (Gold)

Grão da tabela fato: **um documento por fase**.

```mermaid
erDiagram
    DIM_TEMPO ||--o{ FATO_DESPESA : sk_tempo
    DIM_FAVORECIDO ||--o{ FATO_DESPESA : sk_favorecido
    DIM_ORGAO ||--o{ FATO_DESPESA : sk_orgao
    DIM_CLASSIFICACAO ||--o{ FATO_DESPESA : sk_classificacao

    FATO_DESPESA {
        bigint sk_fato PK
        text documento
        text fase
        numeric valor
        text especie
        text numero_processo
    }
    DIM_TEMPO {
        int sk_tempo PK
        date data
        smallint ano
        smallint trimestre
        smallint mes
        smallint dia
        smallint dia_semana
    }
    DIM_FAVORECIDO {
        int sk_favorecido PK
        text codigo_favorecido
        text nome_favorecido
        text uf_favorecido
    }
    DIM_ORGAO {
        int sk_orgao PK
        text codigo_ug
        text ug
        text orgao
        text orgao_superior
    }
    DIM_CLASSIFICACAO {
        int sk_classificacao PK
        text funcao
        text subfuncao
        text programa
        text acao
        text elemento
    }
```

### Decisões de projeto

- **Quarentena em vez de descarte:** linhas reprovadas vão para `silver.despesas_quarentena` com o motivo, preservando a rastreabilidade.
- **Limite de reprovação:** se mais de 30% das linhas forem reprovadas, o fluxo é interrompido (o dado de origem parece corrompido).
- **Extração retomável:** páginas já salvas são puladas, e a gravação é atômica (nunca deixa arquivo pela metade).
- **Cargas idempotentes:** reexecutar o mesmo lote na Silver ou na Gold não duplica registros.
- **Falha de qualidade não repete:** a task da Silver falha na hora quando o dado é inválido, sem novas tentativas.

---

## 8. Resultados

Dados reais: empenhos (`fase = 1`) da gestão `00001` no dia 04/11/2026, 75 registros.

| Etapa | Resultado |
|---|---|
| Bronze | 5 páginas de 15 registros, mais um `_manifest.json` por execução |
| Silver | 8 expectativas do Great Expectations, 75 aprovadas e 0 em quarentena |
| Gold | `dim_tempo` 1, `dim_favorecido` 70, `dim_orgao` 55, `dim_classificacao` 42 e `fato_despesa` 75 linhas |
| Desempenho | `EXPLAIN ANALYZE`: 0,485 ms de execução (meta: 3 s) |

### Benchmark em volume (100 mil registros sintéticos)

Mediana de 5 repetições. O JSON e o Star Schema contêm exatamente os mesmos dados.

| Consulta | Star Schema (SQL) | JSON direto (ler + consultar) | pandas já na memória | Star x JSON direto |
|---|---|---|---|---|
| Gasto por UF do favorecido | 44,7 ms | 3,04 s | 12,6 ms | 68x mais rápido |
| Gasto por órgão superior e mês | 59,7 ms | 3,05 s | 28,3 ms | 51x mais rápido |
| 10 maiores favorecidos | 57,3 ms | 3,10 s | 79,6 ms | 54x mais rápido |

- Construir o Star Schema levou 26,1 s (uma vez). Ler e preparar os 71 MB de JSON levou 3,0 s a cada análise.
- O pandas com os dados já na memória foi mais rápido em duas das três consultas. O ganho do Star Schema aparece contra reler e reconverter o JSON a cada análise, e, por estimativa, a construção se paga depois de cerca de 9 análises.
- Limitações: dados sintéticos com distribuição inventada, e agregações por UF, órgão superior e favorecido porque a API não traz o município.

---

## 9. Experimentos

1. **Estresse da API.** Com `SIMULATE_FAILURE_RATE` ligada, a extração sofre quedas de conexão, timeouts e erros 502 e 504 simulados. O log registra as tentativas com esperas crescentes e a task termina com sucesso.
2. **Injeção de dados corrompidos.** `python -m experimentos.gerar_dados_corrompidos --cenario total` gera uma partição Bronze com negativos, favorecidos sem CNPJ e "Sigiloso". O Great Expectations acusa as violações, o fluxo é interrompido na Silver e a Gold não roda. O cenário `parcial` mostra a quarentena segurando poucas linhas e o fluxo continuando.
3. **Benchmark em volume.** `python -m experimentos.benchmark_volume` compara o Star Schema com a leitura direta do JSON (resultados na seção anterior).

---

## 10. Como executar

**Pré-requisitos:** Docker Desktop (no Windows, com WSL2) e uma chave gratuita da API do Portal da Transparência (cadastro com login gov.br).

```bash
git clone <URL-DO-REPOSITORIO>
cd <PASTA-DO-REPOSITORIO>

cp .env.example .env        # preencha as senhas e a PORTAL_API_KEY
docker compose up -d --build
```

A interface do Airflow abre em `http://localhost:8080` (usuário e senha: `AIRFLOW_ADMIN_USER` e `AIRFLOW_ADMIN_PASSWORD` do `.env`). Se a porta 8080 estiver ocupada, troque o número da esquerda em `ports` no `docker-compose.yml`.

### Rodar o pipeline

No Airflow, abra a DAG `pipeline_auditoria_gastos` e use **Trigger DAG w/ config**. A API exige data, fase e gestão (ou unidade gestora), então use um **dia útil**:

| Parâmetro | Exemplo | Descrição |
|---|---|---|
| `data_emissao` | `19/11/2026` | dd/mm/aaaa. Vazio = dia da execução |
| `gestao` | `00001` | código da gestão |
| `fase` | `1` | 1 empenho, 2 liquidação, 3 pagamento |
| `max_pages` | `5` | teto de páginas por execução |

Sem intervenção, a DAG roda sozinha todos os dias às 05h, desde que o computador e o Docker estejam ligados.

### Rodar camada por camada (linha de comando)

```bash
# Bronze
docker compose exec -T airflow-webserver python -m bronze.extract \
  --endpoint /despesas/documentos \
  --param dataEmissao=19/11/2026 --param fase=1 --param gestao=00001 --max-pages 5

# Silver (use a pasta de data gerada na Bronze)
docker compose exec -T airflow-webserver python -m silver.transform --partition 2026-11-19

# Gold
docker compose exec -T airflow-webserver python -m gold.load
```

### Testes e consultas

```bash
docker compose exec airflow-webserver python -m pytest tests -v
docker compose exec postgres psql -U <POSTGRES_USER> -d gastos_publicos   # consultas em src/gold/consultas.sql
```

### Pausar e retomar

```bash
docker compose stop        # pausa, mantendo o banco e o histórico do Airflow
docker compose up -d       # retoma
```

Evite `docker compose down -v`: o `-v` apaga o volume do banco.

---

## 11. Estrutura do repositório

```
.
├── dags/
│   ├── pipeline_auditoria_dag.py      # DAG diária: Bronze → Silver → Gold
│   └── bronze_extract_dag.py          # DAG da Sprint 1 (extração sob demanda)
├── src/
│   ├── bronze/extract.py              # extração paginada com retry e backoff
│   ├── silver/
│   │   ├── transform.py               # achatamento, tipagem e quarentena
│   │   └── qualidade.py               # portão de qualidade (Great Expectations)
│   ├── gold/
│   │   ├── ddl.sql                    # Star Schema
│   │   ├── load.sql                   # carga incremental (UPSERT)
│   │   ├── load.py
│   │   └── consultas.sql              # consultas analíticas
│   ├── common/db.py                   # conexão com o warehouse
│   └── experimentos/                  # dados corrompidos e benchmark em volume
├── tests/                             # testes automatizados (pytest)
├── docker/postgres/init-db.sql        # cria o banco do warehouse
├── docs/img/                          # imagens do Canvas, empatia e matriz
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
└── .env.example
```

Os dados (`data/`) e o arquivo `.env` ficam fora do repositório.

---

## 12. Limitações e próximos passos

**Limitações**

- A amostra real é pequena (um dia, uma gestão e só empenhos). A quarentena foi validada por testes e experimentos com dados injetados, e não com estornos reais.
- O benchmark usa dados sintéticos em 100 mil registros, e não o volume total do Portal. A API não traz o município, então a agregação é por UF, órgão superior e favorecido.
- 8 dos 75 documentos reais têm valor zero e passaram pelo portão, porque a regra bloqueia apenas valores negativos.
- O agendamento diário depende de a máquina estar ligada. Operação contínua exigiria um servidor, o que ficou fora do escopo de custo zero.

**Próximos passos**

- Extrair outras fases da despesa (liquidação e pagamento) e mais gestões e dias, para observar estornos reais (hipótese 2).
- Cruzar a data do contrato com a data de abertura do CNPJ pela API da Receita Federal (hipótese 3).
- Tratar valores zero e a exceção de CNPJ nulo para órgãos de segurança nacional (hipótese 4).
- Criar a visão de dezembro contra o resto do ano por ministério (hipótese 5).
- Atualizar as estatísticas do banco (`ANALYZE`) ao final de cada carga da Gold e repetir o benchmark com volume maior.
- Conectar um painel de BI (Power BI) ao PostgreSQL.
