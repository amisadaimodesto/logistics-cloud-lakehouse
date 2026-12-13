# Torre de Controle Logística — Cloud-Native Data Lakehouse (Custo Zero)



Pipeline unificado de Engenharia de Dados projetado para resolver **5 gargalos operacionais críticos do setor logístico** utilizando arquitetura **Medallion (Bronze, Silver, Gold)** sobre Object Storage compatível com S3, processamento vetorial com Polars e DuckDB, enriquecimento semântico via LLM (Gemini) e sincronização com Data Warehouse em nuvem (Google BigQuery).



---



## Arquitetura do Sistema



```mermaid

flowchart LR

    subgraph Fontes["Fontes Operacionais (5 Gargalos)"]

        A1[XML CT-e / NF-e]

        A2[WMS & Portaria CD]

        A3[Telemetria GPS]

        A4[App Mobile Motorista]

        A5[Carteira de Coletas]

    end



    subgraph S3["Object Storage S3 (SeaweedFS / MinIO)"]

        B[(Bronze\nDados Brutos Particionados)]

        S[(Silver\nParquet Auditado + LLM)]

        G[(Gold\nStar Schema & Data Mart)]

    end



    subgraph Engine["Processamento & IA"]

        P[Polars + Regras Fiscais/Geo]

        LLM[Gemini 3.5 Flash-Lite\nStructured Outputs + Fallback]

        D[DuckDB httpfs\nSQL Analytical Engine]

    end



    subgraph Cloud["Cloud DW & BI"]

        BQ[(Google BigQuery\nFree Tier / Sandbox)]

    end



    A1 & A2 & A3 & A4 & A5 --> B

    B --> P & LLM --> S

    S --> D --> G

    G --> BQ

```



---



## Problemas de Negócio Resolvidos



1. **Auditoria Fiscal de Frete & Recuperação de Glosas (`CT-e` vs. `ERP`):** Parsing automatizado de XMLs fiscais confrontando peso cubado contratado, pedágio em dobro e cobrança indevida de TDE, bloqueando vazamento de receita (*revenue leakage*).

2. **Gestão de SLA & OTIF (*On-Time In-Full*):** Cruzamento entre janelas agendadas, timestamps reais de telemetria GPS e integridade da entrega para cálculo de pontualidade por corredor e cliente.

3. **Classificação Inteligente de Ocorrências & Logística Reversa:** Estruturação de relatos em texto livre enviados pelos motoristas via **Gemini 3.5 Flash-Lite** (com validação Pydantic e *fallback* determinístico local), identificando causa-raiz, responsável e necessidade de logística reversa.

4. **Otimização de Retorno Vazio (*Backhaul* Geoespacial):** Cálculo de distância Haversine em raio de 50 km entre veículos vazios após descarga e pedidos de coleta pendentes para captura de frete de retorno.

5. **Eficiência de Docas & Estadia (*Dwell Time*):** Monitoramento do tempo de fila na portaria e operação em doca por perfil de carga (`PALETIZADA` vs. `BATIDA`), gerando alertas de gargalo acima de 120 minutos.



---



## Stack Tecnológica



* **Linguagem & Runtime:** Python 3.14, Pydantic v2

* **Processamento & Query Engine:** Polars, DuckDB (`httpfs`), Apache Arrow / Parquet

* **Object Storage S3:** SeaweedFS via Docker Compose

* **IA Generativa:** Google GenAI SDK (`gemini-3.5-flash-lite` com *Structured Outputs*)

* **Cloud Data Warehouse:** Google BigQuery Sandbox



---



## Como Executar Localmente



### 1. Subir o Object Storage S3 via Docker

```bash

docker compose up -d

```



### 2. Configurar Ambiente Virtual e Dependências

```bash

python3 -m venv .venv

.venv/bin/pip install -r requirements.txt

```



### 3. Configurar Variáveis de Ambiente (Opcional)

Crie um arquivo `.env` na raiz do projeto:

```env

GEMINI_API_KEY=sua_chave_google_ai_studio

GCP_PROJECT_ID=seu_id_projeto_gcp

```

*(Caso `GEMINI_API_KEY` ou credenciais GCP não estejam configuradas, o pipeline aciona automaticamente o motor de fallback local e exporta os Parquets consolidados em `data/gold_export/`).*



### 4. Executar o Pipeline End-to-End

```bash

export $(grep -v '^#' .env | xargs)

.venv/bin/python -m src.pipeline

```



---



## Estrutura do Projeto



```text

logistics-cloud-lakehouse/

├── docker-compose.yml                  # Infraestrutura Object Storage S3 local

├── requirements.txt                    # Dependências Python

├── src/

│   ├── config.py                       # Conexão S3 e inicialização dos buckets

│   ├── pipeline.py                     # Orquestrador end-to-end

│   ├── ingestion/

│   │   └── generate_bronze_data.py     # Ingestão bruta dos 5 domínios logísticos

│   ├── processing/

│   │   ├── silver_core.py              # Auditoria CT-e, Docas, SLA e Backhaul (Polars)

│   │   └── silver_llm_occurrences.py   # Classificação de ocorrências via Gemini + Pydantic

│   └── warehouse/

│       ├── build_gold.py               # Modelagem dimensional Star Schema via DuckDB

│       └── sync_bigquery.py            # Exportação e carga no Google BigQuery

└── README.md

```