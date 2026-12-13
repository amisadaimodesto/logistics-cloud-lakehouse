import os
from datetime import datetime, timezone
from src.config import get_s3_client


def sync_gold_to_bigquery(dt_str: str = None):
    if not dt_str:
        dt_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    s3 = get_s3_client()
    os.makedirs("data/gold_export", exist_ok=True)

    tables = {
        "fact_torre_controle": f"fact_torre_controle/dt={dt_str}/fact_viagens.parquet",
        "mart_kpis_executivos": f"mart_kpis_executivos/dt={dt_str}/kpis_resumo.parquet",
    }

    local_files = {}
    for table_name, s3_key in tables.items():
        local_path = f"data/gold_export/{table_name}_{dt_str}.parquet"
        s3.download_file("gold", s3_key, local_path)
        local_files[table_name] = local_path

    project_id = os.getenv("GCP_PROJECT_ID")
    if not project_id:
        print("=== EXPORTAÇÃO GOLD PRONTA (GCP_PROJECT_ID NÃO DEFINIDO) ===")
        for tbl, path in local_files.items():
            print(f" - Tabela '{tbl}': {path}")
        return

    try:
        from google.cloud import bigquery
        from google.auth.exceptions import DefaultCredentialsError

        client = bigquery.Client(project=project_id)
        dataset_id = f"{project_id}.logistics_control_tower"
        dataset = bigquery.Dataset(dataset_id)
        dataset.location = "US"
        client.create_dataset(dataset, exists_ok=True)

        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        )

        for table_name, local_path in local_files.items():
            table_ref = f"{dataset_id}.{table_name}"
            with open(local_path, "rb") as f:
                job = client.load_table_from_file(f, table_ref, job_config=job_config)
            job.result()
            print(f"[BigQuery] Tabela carregada com sucesso: {table_ref}")
    except DefaultCredentialsError:
        print("=== EXPORTAÇÃO GOLD SALVA LOCALMENTE (SEM ADC CONFIGURADO) ===")
        print("Arquivos Parquet prontos em data/gold_export/ para upload no BigQuery Console:")
        for tbl, path in local_files.items():
            print(f" - Tabela '{tbl}': {path}")


if __name__ == "__main__":
    sync_gold_to_bigquery()
