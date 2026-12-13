import io
import json
import math
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
import polars as pl
from src.config import get_s3_client

# Cadastro mestre de clientes (regra contratual de TDE)
CLIENTES_TDE_PERMITIDA = {"CLI-102", "CLI-105"}


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2) ** 2
    return round(2 * r * math.atan2(math.sqrt(a), math.sqrt(1 - a)), 2)


def upload_parquet(s3, df: pl.DataFrame, key: str):
    buf = io.BytesIO()
    df.write_parquet(buf)
    buf.seek(0)
    s3.put_object(Bucket="silver", Key=key, Body=buf.getvalue(), ContentType="application/octet-stream")


def process_silver(dt_str: str = None):
    s3 = get_s3_client()
    if not dt_str:
        dt_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    # 1. GARGALO 1: Parsing de XMLs de CT-e e Auditoria de Frete
    xml_objs = s3.list_objects_v2(Bucket="bronze", Prefix=f"fiscal_cte_nfe/dt={dt_str}/").get("Contents", [])
    cte_rows = []
    for obj in xml_objs:
        xml_bytes = s3.get_object(Bucket="bronze", Key=obj["Key"])["Body"].read()
        root = ET.fromstring(xml_bytes)
        trip_id = root.findtext(".//ide/tripId")
        cliente_id = root.findtext(".//dest/clienteId")
        peso_erp = float(root.findtext(".//infCarga/pesoERP"))
        peso_cte = float(root.findtext(".//infCarga/pesoCobradoCTe"))
        pedagio_cobrado = float(root.findtext(".//vPrest/vPedagioCobrado"))
        pedagio_tabela = float(root.findtext(".//vPrest/vPedagioTabela"))
        tde_cobrada = float(root.findtext(".//vPrest/vTDECobrada"))
        valor_total_cte = float(root.findtext(".//vPrest/vTPrest"))

        frete_devido = round(peso_erp * 0.18 + 350.0, 2)
        tde_devida = 145.00 if cliente_id in CLIENTES_TDE_PERMITIDA else 0.00
        valor_total_auditado = round(frete_devido + pedagio_tabela + tde_devida, 2)
        glosa_valor = round(max(0.0, valor_total_cte - valor_total_auditado), 2)

        motivos = []
        if peso_cte > peso_erp:
            motivos.append("CUBAGEM_INFLADA")
        if pedagio_cobrado > pedagio_tabela:
            motivos.append("PEDAGIO_DUPLICADO")
        if tde_cobrada > tde_devida:
            motivos.append("TDE_INDEVIDA")

        cte_rows.append({
            "trip_id": trip_id,
            "cliente_id": cliente_id,
            "origem_cidade": root.findtext(".//ide/xMunIni"),
            "origem_uf": root.findtext(".//ide/UFIni"),
            "destino_cidade": root.findtext(".//ide/xMunFim"),
            "destino_uf": root.findtext(".//ide/UFFim"),
            "peso_erp_kg": peso_erp,
            "peso_cte_kg": peso_cte,
            "valor_total_cte": valor_total_cte,
            "valor_total_auditado": valor_total_auditado,
            "glosa_valor": glosa_valor,
            "status_auditoria": "DIVERGENTE" if glosa_valor > 0 else "APROVADO",
            "motivos_glosa": "|".join(motivos) if motivos else "NENHUM",
        })

    df_cte = pl.DataFrame(cte_rows)
    upload_parquet(s3, df_cte, f"fiscal_audited/dt={dt_str}/cte_audited.parquet")

    # 2. GARGALO 5: Portaria e Docas CD (Dwell Time)
    dock_raw = json.loads(
        s3.get_object(Bucket="bronze", Key=f"dock_wms_events/dt={dt_str}/dock_events.json")["Body"].read()
    )
    df_dock = (
        pl.DataFrame(dock_raw)
        .with_columns([
            pl.col("checkin_portaria").str.to_datetime(time_zone="UTC"),
            pl.col("entrada_doca").str.to_datetime(time_zone="UTC"),
            pl.col("saida_cd").str.to_datetime(time_zone="UTC"),
        ])
        .with_columns([
            ((pl.col("entrada_doca") - pl.col("checkin_portaria")).dt.total_minutes()).alias("tempo_fila_min"),
            ((pl.col("saida_cd") - pl.col("entrada_doca")).dt.total_minutes()).alias("tempo_operacao_doca_min"),
            ((pl.col("saida_cd") - pl.col("checkin_portaria")).dt.total_minutes()).alias("dwell_time_total_min"),
        ])
        .with_columns(
            (pl.col("dwell_time_total_min") > 120).alias("alerta_gargalo_doca")
        )
    )
    upload_parquet(s3, df_dock, f"dock_performance/dt={dt_str}/dock_metrics.parquet")

    # 3. GARGALO 2 & 4: Telemetria GPS, SLA On-Time e Match Geoespacial de Backhaul
    gps_lines = (
        s3.get_object(Bucket="bronze", Key=f"gps_telemetry/dt={dt_str}/telemetry.jsonl")["Body"]
        .read()
        .decode("utf-8")
        .splitlines()
    )
    df_gps_final = (
        pl.DataFrame([json.loads(line) for line in gps_lines])
        .filter(pl.col("seq") == 3)
        .with_columns([
            pl.col("janela_sla_fim").str.to_datetime(time_zone="UTC"),
            pl.col("chegada_destino_real").str.to_datetime(time_zone="UTC"),
        ])
        .with_columns([
            (pl.col("chegada_destino_real") <= pl.col("janela_sla_fim")).alias("on_time"),
            ((pl.col("chegada_destino_real") - pl.col("janela_sla_fim")).dt.total_minutes())
            .clip(lower_bound=0)
            .alias("atraso_sla_min"),
        ])
    )
    upload_parquet(s3, df_gps_final, f"telemetry_sla/dt={dt_str}/trip_sla.parquet")

    pickups_raw = json.loads(
        s3.get_object(Bucket="bronze", Key=f"backhaul_demand/dt={dt_str}/pending_pickups.json")["Body"].read()
    )
    veiculos_vazios = df_gps_final.filter(pl.col("status_veiculo") == "VAZIO_DISPONIVEL").to_dicts()

    matches = []
    for v in veiculos_vazios:
        melhor_coleta = None
        menor_dist = 9999.0
        for p in pickups_raw:
            dist = haversine_km(v["lat"], v["lon"], p["lat"], p["lon"])
            if dist <= 50.0 and dist < menor_dist:
                menor_dist = dist
                melhor_coleta = p
        if melhor_coleta:
            matches.append({
                "trip_id": v["trip_id"],
                "placa": v["placa"],
                "coleta_id": melhor_coleta["coleta_id"],
                "cidade_coleta": melhor_coleta["cidade_origem"],
                "destino_hub": melhor_coleta["destino_hub"],
                "distancia_vazio_km": menor_dist,
                "receita_potencial_retorno": melhor_coleta["receita_frete_retorno"],
            })

    df_backhaul = pl.DataFrame(matches) if matches else pl.DataFrame(
        schema={"trip_id": pl.String, "placa": pl.String, "coleta_id": pl.String, "cidade_coleta": pl.String,
                "destino_hub": pl.String, "distancia_vazio_km": pl.Float64, "receita_potencial_retorno": pl.Float64}
    )
    upload_parquet(s3, df_backhaul, f"backhaul_matches/dt={dt_str}/matches.parquet")

    print("=== RESUMO PROCESSAMENTO SILVER ===")
    print(f"1. Auditoria CT-e: {df_cte.height} viagens | Divergentes: {df_cte.filter(pl.col('glosa_valor') > 0).height} | Glosa Total: R$ {df_cte['glosa_valor'].sum():.2f}")
    print(f"2. Docas CD: {df_dock.height} operações | Gargalos (>120min): {df_dock.filter(pl.col('alerta_gargalo_doca')).height} | Tempo Médio: {df_dock['dwell_time_total_min'].mean():.1f} min")
    print(f"3. SLA Entregas: {df_gps_final.height} viagens | On-Time: {df_gps_final.filter(pl.col('on_time')).height}/{df_gps_final.height}")
    print(f"4. Backhaul (Raio 50km): {df_backhaul.height} matches encontrados | Receita Potencial: R$ {df_backhaul['receita_potencial_retorno'].sum():.2f}")


if __name__ == "__main__":
    process_silver()
