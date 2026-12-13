# 🚚 Logistics Cloud-Native Data Lakehouse & 3D Control Tower



Pipeline end-to-end de Engenharia de Dados, Análise de Grafos, Machine Learning e Inteligência Artificial Generativa construído sobre uma arquitetura **Medallion Cloud-Native (Bronze • Silver • Gold)** com armazenamento compatível com Amazon S3 (`SeaweedFS` via Docker), processamento vetorial em `Polars` e `DuckDB`, Data Warehouse em `Google BigQuery Sandbox` e **Torre de Controle 3D interativa** publicada no GitHub Pages.



🌐 **Live Demo (Torre de Controle 3D — Mapa do Brasil):**  

👉 [https://amisadaimodesto.github.io/logistics-cloud-lakehouse/](https://amisadaimodesto.github.io/logistics-cloud-lakehouse/)



---



## 🎯 Problema de Negócio Resolvido



Operações de transporte rodoviário e centros de distribuição (CDs) sofrem com perda de margem por divergências fiscais em CT-es, gargalos de estadia (*dwell time*) nas docas, retorno vazio de veículos (*empty backhaul*) e falta de visibilidade preventiva sobre atrasos de SLA.



Este projeto consolida fontes heterogêneas de operação logística e resolve cinco frentes críticas:

1. **Auditoria Fiscal Automatizada de CT-e:** Reconciliação determinística entre fretes cobrados e tabelas contratuais, bloqueando glosas indevidas.

2. **Eficiência de Docas WMS (*Dwell Time*):** Identificação de gargalos operacionais (`> 120 min`) cruzando tempo de fila e movimentação por tipo de carga (`PALETIZADA` vs. `BATIDA`).

3. **Otimização Geoespacial de Backhaul:** Cruzamento por distância de Haversine (`< 50 km`) para casar entregas concluídas com coletas de retorno, capturando receita adicional em viagens que voltariam vazias.

4. **Topologia de Rede & Risco Preditivo de SLA:** Modelagem da malha logística em grafo direcionado (`NetworkX` PageRank) combinada com um classificador `Random Forest` (`scikit-learn`) para calcular preventivamente a probabilidade de atraso antes do fechamento da entrega.

5. **Enriquecimento Semântico de Ocorrências via GenAI:** Classificação estruturada (`Pydantic` + `Gemini 3.5 Flash-Lite`) de relatos não estruturados de motoristas para identificar causa raiz, responsável e necessidade de logística reversa, com *fallback* determinístico local.



---



## 🏗️ Arquitetura Medallion & Stack Tecnológica



* **Object Storage S3 Local:** `SeaweedFS` containerizado via `Docker Compose`, simulando buckets isolados (`bronze`, `silver`, `gold`) com particionamento estilo Hive (`dt=YYYY-MM-DD`).

* **Camada Bronze (`src/ingestion/`):** Ingestão imutável de dados brutos de CT-es, eventos WMS de doca, telemetria GPS/SLA, oportunidades de coleta (*backhaul*) e logs textuais de ocorrências.

* **Camada Silver (`src/processing/silver_*.py`):** Limpeza, tipagem estrita, auditoria fiscal vetorial em `Polars` e enriquecimento semântico via API `Gemini 3.5 Flash-Lite` com *Structured Outputs* e resiliência a falhas (`503` fallback).

* **Camada Gold — Data Warehouse & ML (`src/warehouse/build_gold.py` & `src/processing/gold_predictive_graph.py`):**

  * Modelagem dimensional (`fact_torre_controle` e `mart_kpis_executivos`) via `DuckDB`.

  * Extração de centralidade estrutural dos Hubs (**PageRank** e **Out-Degree** via `NetworkX`).

  * Predição de risco de quebra de SLA (**RandomForestClassifier** via `scikit-learn`).

  * Carga analítica no **Google BigQuery Sandbox** (`logistics_control_tower`) e exportação automática de snapshot JSON (`docs/data.json`) para o front-end.

* **Visualização Interativa 3D (`docs/index.html`):** Aplicação Single-Page em `Three.js` + `Tailwind CSS` renderizando o relevo GeoJSON dos 27 estados do Brasil em 3D, torres verticais proporcionais ao *dwell time* dos Hubs, anéis de centralidade PageRank, arcos de rota com partículas animadas de *backhaul*, filtros dinâmicos por Hub/UF e alternância **Light / Dark Mode**.



---



## 📊 Principais Resultados & Métricas da Partição



* **OTIF Global (SLA):** `70,0%` (`28/40` entregas dentro do prazo).

* **Glosa Fiscal CT-e Evitada:** `R$ 3.613,51` recuperados em `18` conhecimentos de transporte divergentes.

* **Receita de Backhaul Capturável (`< 50 km`):** `R$ 88.900,75` identificados em `31` oportunidades de retorno casado.

* **Gargalos de Doca (`> 120 min`):** `21` operações críticas sinalizadas (média global de `143,4 min`).

* **Logística Reversa (Gemini IA):** `18` ocorrências textuais classificadas semanticamente, detectando `7` casos que exigem acionamento imediato de reversa.



---



## 📂 Estrutura do Repositório



```

logistics-cloud-lakehouse/

├── docker-compose.yml                  # Infraestrutura S3 local (SeaweedFS)

├── requirements.txt                    # Dependências Python (Polars, DuckDB, GenAI, NetworkX, Scikit-Learn)

├── src/

│   ├── config.py                       # Configuração de buckets S3, variáveis de ambiente e clientes

│   ├── pipeline.py                     # Orquestrador end-to-end (Bronze -> Silver -> Gold -> BigQuery -> JSON)

│   ├── ingestion/

│   │   └── generate_bronze.py          # Geração e upload de dados logísticos brutos para o bucket Bronze

│   ├── processing/

│   │   ├── silver_transform.py         # Auditoria CT-e, SLA/OTIF, dwell time WMS e backhaul geoespacial

│   │   ├── silver_llm_occurrences.py   # Classificação semântica com Gemini 3.5 Flash-Lite + Pydantic

│   │   └── gold_predictive_graph.py    # Grafo NetworkX (PageRank) + Random Forest de risco SLA

│   └── warehouse/

│       ├── build_gold.py               # Modelagem dimensional DuckDB e exportação para GitHub Pages

│       └── load_bigquery.py            # Carga das tabelas Gold Parquet no Google BigQuery Sandbox

└── docs/

    ├── index.html                      # Torre de Controle 3D interativa (Three.js + Light/Dark Mode)

    ├── br-states.json                  # Malha GeoJSON dos 27 estados do Brasil para extrusão 3D

    └── data.json                       # Snapshot atualizado da camada Gold consumido pelo front-end

```



---



## ⚡ Como Executar Localmente



### 1. Clonar o repositório e configurar o ambiente Python

```bash

git clone https://github.com/amisadaimodesto/logistics-cloud-lakehouse.git

cd logistics-cloud-lakehouse

python3 -m venv .venv

source .venv/bin/activate

pip install -r requirements.txt

```



### 2. Configurar variáveis de ambiente (`.env`)

Crie um arquivo `.env` na raiz do projeto (ignorado pelo `.gitignore`):

```env

GEMINI_API_KEY=sua_chave_google_ai_studio

GCP_PROJECT_ID=seu_projeto_bigquery

```



### 3. Subir o armazenamento S3 local (`SeaweedFS`) e rodar o pipeline completo

```bash

docker compose up -d

export $(grep -v '^#' .env | xargs)

python -m src.pipeline

```



### 4. Visualizar a Torre de Controle 3D localmente

```bash

python3 -m http.server 8080 --directory docs

```

Acesse `http://localhost:8080` no navegador.



---



## 📄 Licença



Este projeto está licenciado sob a **Creative Commons Attribution-NonCommercial 4.0 International (CC BY-NC 4.0)** — você pode compartilhar e adaptar o código livremente mediante atribuição de crédito, vedado o uso para fins comerciais.