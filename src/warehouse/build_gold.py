from src.processing.gold_predictive_graph import enrich_with_graph_and_ml
from datetime import datetime, timezone
import duckdb
import polars as pl
from src.config import get_s3_client, S3_ACCESS_KEY, S3_SECRET_KEY


def build_gold_layer(dt_str: str = None):
    if not dt_str:
        dt_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    con = duckdb.connect(":memory:")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"""
        CREATE SECRET s3_local (
            TYPE S3,
            KEY_ID '{S3_ACCESS_KEY}',
            SECRET '{S3_SECRET_KEY}',
            ENDPOINT 'localhost:8333',
            URL_STYLE 'path',
            USE_SSL false
        );
    """)

    # Consolidação dos 5 gargalos na Tabela Fato Central (Star Schema)
    fact_query = f"""
        SELECT
            f.trip_id,
            '{dt_str}' AS data_referencia,
            f.cliente_id,
            f.origem_cidade,
            f.origem_uf,
            f.destino_cidade,
            f.destino_uf,
            -- Gargalo 1: Auditoria Fiscal CT-e
            f.valor_total_cte,
            f.valor_total_auditado,
            f.glosa_valor,
            f.status_auditoria,
            f.motivos_glosa,
            -- Gargalo 5: Eficiência de Docas CD
            d.hub_id,
            d.doca_id,
            d.tipo_carga,
            d.tempo_fila_min,
            d.tempo_operacao_doca_min,
            d.dwell_time_total_min,
            d.alerta_gargalo_doca,
            -- Gargalo 2: SLA & OTIF
            t.placa,
            t.on_time,
            t.atraso_sla_min,
            COALESCE(o.in_full, TRUE) AS in_full,
            (t.on_time AND COALESCE(o.in_full, TRUE)) AS otif_atingido,
            -- Gargalo 3: Ocorrências Classificadas (LLM / NLP)
            COALESCE(o.categoria_causa, 'SEM_OCORRENCIA') AS categoria_ocorrencia,
            COALESCE(o.responsavel_causa, 'N/A') AS responsavel_ocorrencia,
            COALESCE(o.requer_logistica_reversa, FALSE) AS requer_logistica_reversa,
            -- Gargalo 4: Oportunidade de Retorno (Backhaul)
            b.coleta_id AS backhaul_coleta_id,
            b.destino_hub AS backhaul_destino_hub,
            COALESCE(b.distancia_vazio_km, 0.0) AS backhaul_dist_km,
            COALESCE(b.receita_potencial_retorno, 0.0) AS backhaul_receita_potencial,
            -- Margem Operacional Líquida Estimada (Frete Auditado + Backhaul - Penalidade Estadia)
            ROUND(
                f.valor_total_auditado
                + COALESCE(b.receita_potencial_retorno, 0.0)
                - CASE WHEN d.alerta_gargalo_doca THEN 180.0 ELSE 0.0 END,
                2
            ) AS margem_operacional_estimada
        FROM read_parquet('s3://silver/fiscal_audited/dt={dt_str}/cte_audited.parquet') f
        LEFT JOIN read_parquet('s3://silver/dock_performance/dt={dt_str}/dock_metrics.parquet') d
            ON f.trip_id = d.trip_id
        LEFT JOIN read_parquet('s3://silver/telemetry_sla/dt={dt_str}/trip_sla.parquet') t
            ON f.trip_id = t.trip_id
        LEFT JOIN read_parquet('s3://silver/occurrences_classified/dt={dt_str}/occurrences.parquet') o
            ON f.trip_id = o.trip_id
        LEFT JOIN read_parquet('s3://silver/backhaul_matches/dt={dt_str}/matches.parquet') b
            ON f.trip_id = b.trip_id
    """

    con.execute(f"CREATE TABLE fact_torre_controle AS ({fact_query})")

    # Grava Tabela Fato diretamente no bucket Gold (S3)
    con.execute(f"""
        COPY fact_torre_controle
        TO 's3://gold/fact_torre_controle/dt={dt_str}/fact_viagens.parquet'
        (FORMAT PARQUET, OVERWRITE_OR_IGNORE true);
    """)

    # Cria Data Mart Executivo por Rota / Hub
    mart_query = """
        SELECT
            hub_id,
            destino_uf,
            COUNT(*) AS total_viagens,
            ROUND(AVG(CASE WHEN otif_atingido THEN 100.0 ELSE 0.0 END), 1) AS pct_otif,
            ROUND(SUM(glosa_valor), 2) AS economia_auditoria_frete,
            SUM(CASE WHEN alerta_gargalo_doca THEN 1 ELSE 0 END) AS qtd_gargalos_doca,
            SUM(CASE WHEN requer_logistica_reversa THEN 1 ELSE 0 END) AS qtd_reversa,
            ROUND(SUM(backhaul_receita_potencial), 2) AS receita_backhaul_capturavel,
            ROUND(SUM(margem_operacional_estimada), 2) AS margem_total_corredor
        FROM fact_torre_controle
        GROUP BY hub_id, destino_uf
        ORDER BY margem_total_corredor DESC
    """
    con.execute(f"CREATE TABLE mart_kpis_executivos AS ({mart_query})")
    con.execute(f"""
        COPY mart_kpis_executivos
        TO 's3://gold/mart_kpis_executivos/dt={dt_str}/kpis_resumo.parquet'
        (FORMAT PARQUET, OVERWRITE_OR_IGNORE true);
    """)

    print("=== CAMADA GOLD CONSOLIDADA NO DATA LAKE (S3) ===")
    df_mart = pl.from_arrow(con.execute("SELECT * FROM mart_kpis_executivos").to_arrow_table())
    print(df_mart)

    s3 = get_s3_client()
    gold_objs = s3.list_objects_v2(Bucket="gold").get("Contents", [])
    print("\nArquivos gravados no bucket GOLD:")
    for obj in gold_objs:
        print(f" - s3://gold/{obj['Key']} ({obj['Size']} bytes)")


if __name__ == "__main__":
    build_gold_layer()


def export_frontend_json(dt_str: str = None):
    import json
    import os
    from datetime import datetime, timezone
    import duckdb
    import polars as pl
    from src.config import get_s3_client

    if not dt_str:
        dt_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    s3 = get_s3_client()
    os.makedirs("docs", exist_ok=True)
    tmp_fact = f"/tmp/fact_viagens_{dt_str}.parquet"
    tmp_mart = f"/tmp/kpis_resumo_{dt_str}.parquet"
    s3.download_file("gold", f"fact_torre_controle/dt={dt_str}/fact_viagens.parquet", tmp_fact)
    s3.download_file("gold", f"mart_kpis_executivos/dt={dt_str}/kpis_resumo.parquet", tmp_mart)

    con = duckdb.connect()
    mart_rows = pl.from_arrow(con.sql(f"SELECT * FROM read_parquet('{tmp_mart}')").to_arrow_table()).to_dicts()
    df_fact_pl = pl.from_arrow(con.sql(f"SELECT * FROM read_parquet('{tmp_fact}')").to_arrow_table())
    if "risco_sla_pct" not in df_fact_pl.columns:
        df_fact_pl = enrich_with_graph_and_ml(df_fact_pl)
    fact_rows = df_fact_pl.to_dicts()

    def clean_records(rows):
        cleaned = []
        for r in rows:
            item = {}
            for k, v in r.items():
                if hasattr(v, "isoformat"):
                    v = v.isoformat()
                elif type(v).__name__ == "Decimal":
                    v = float(v)
                item[k] = v
            cleaned.append(item)
        return cleaned

    payload = {
        "partition_dt": dt_str,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "mart_kpis": clean_records(mart_rows),
        "viagens": clean_records(fact_rows),
    }

    with open("docs/data.json", "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    print(f"[GitHub Pages] Snapshot Gold exportado para docs/data.json ({len(fact_rows)} viagens)")
