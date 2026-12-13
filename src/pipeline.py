import time
from datetime import datetime, timezone
from src.ingestion.generate_bronze_data import run_ingestion
from src.processing.silver_core import process_silver
from src.processing.silver_llm_occurrences import process_occurrences
from src.warehouse.build_gold import build_gold_layer, export_frontend_json
from src.warehouse.sync_bigquery import sync_gold_to_bigquery


def main():
    t0 = time.perf_counter()
    dt_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    print(f"Iniciando Pipeline Torre de Controle Logística | Partição: dt={dt_str}\n")

    print("[1/5] Ingestão Camada Bronze (XML CT-e, Docas WMS, GPS, Ocorrências, Coletas)...")
    run_ingestion(num_trips=40)

    print("\n[2/5] Processamento Camada Silver Core (Auditoria Fiscal, Docas, SLA, Backhaul)...")
    process_silver(dt_str=dt_str)

    print("\n[3/5] Enriquecimento Camada Silver LLM (Classificação de Ocorrências Mobile)...")
    process_occurrences(dt_str=dt_str)

    print("\n[4/5] Modelagem Camada Gold (Star Schema & Data Mart Executivo via DuckDB)...")
    build_gold_layer(dt_str=dt_str)
    export_frontend_json(dt_str=dt_str)

    print("\n[5/5] Preparação / Sincronização Google BigQuery Free Tier...")
    sync_gold_to_bigquery(dt_str=dt_str)

    elapsed = time.perf_counter() - t0
    print(f"\nPipeline end-to-end concluído com sucesso em {elapsed:.2f}s!")


if __name__ == "__main__":
    main()
