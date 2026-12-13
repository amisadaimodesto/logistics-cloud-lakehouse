import json
import random
from datetime import datetime, timedelta, timezone
from src.config import get_s3_client, ensure_buckets

random.seed(42)

HUBS = [
    {"hub_id": "CD-SP-01", "cidade": "São Paulo", "uf": "SP", "lat": -23.5505, "lon": -46.6333},
    {"hub_id": "CD-CPS-02", "cidade": "Campinas", "uf": "SP", "lat": -22.9099, "lon": -47.0626},
    {"hub_id": "CD-SOR-03", "cidade": "Sorocaba", "uf": "SP", "lat": -23.5015, "lon": -47.4526},
    {"hub_id": "CD-CWB-04", "cidade": "Curitiba", "uf": "PR", "lat": -25.4284, "lon": -49.2733},
]

DESTINOS = [
    {"cliente_id": "CLI-101", "nome": "Atacadão Sul", "cidade": "Curitiba", "uf": "PR", "lat": -25.4411, "lon": -49.2768, "exige_tde": False},
    {"cliente_id": "CLI-102", "nome": "Varejo Centro", "cidade": "Campinas", "uf": "SP", "lat": -22.9056, "lon": -47.0608, "exige_tde": True},
    {"cliente_id": "CLI-103", "nome": "Indústria Metal", "cidade": "Sorocaba", "uf": "SP", "lat": -23.4980, "lon": -47.4490, "exige_tde": False},
    {"cliente_id": "CLI-104", "nome": "Supermercado Bom Preço", "cidade": "Joinville", "uf": "SC", "lat": -26.3045, "lon": -48.8487, "exige_tde": False},
    {"cliente_id": "CLI-105", "nome": "Distribuidora Vale", "cidade": "São José dos Campos", "uf": "SP", "lat": -23.1896, "lon": -45.8841, "exige_tde": True},
]

OCORRENCIAS_TEXTO_LIVRE = [
    "cx molhada e amassada no bau, cliente recusou 3 volumes",
    "portaria fechou as 17h00, fiscal mandou voltar amanha",
    "endereco nao localizado, numero inexistente na rodovia",
    "fila enorme na doca do cliente, aguardando mais de 4h",
    "pedido duplicado segundo comprador, recusa total da nf",
    "bloqueio na br-116 por acidente, sem rota alternativa",
]


def build_cte_xml(trip_id, origem, destino, peso_erp, peso_cte, frete_base, pedagio_erp, pedagio_cte, tde_cobrada):
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<cteProc versao="4.00">
  <CTe>
    <infCte Id="CTe{trip_id}">
      <ide>
        <tripId>{trip_id}</tripId>
        <xMunIni>{origem['cidade']}</xMunIni>
        <UFIni>{origem['uf']}</UFIni>
        <xMunFim>{destino['cidade']}</xMunFim>
        <UFFim>{destino['uf']}</UFFim>
      </ide>
      <dest>
        <clienteId>{destino['cliente_id']}</clienteId>
        <xNome>{destino['nome']}</xNome>
      </dest>
      <vPrest>
        <vFreteBase>{frete_base:.2f}</vFreteBase>
        <vPedagioCobrado>{pedagio_cte:.2f}</vPedagioCobrado>
        <vPedagioTabela>{pedagio_erp:.2f}</vPedagioTabela>
        <vTDECobrada>{tde_cobrada:.2f}</vTDECobrada>
        <vTPrest>{frete_base + pedagio_cte + tde_cobrada:.2f}</vTPrest>
      </vPrest>
      <infCarga>
        <pesoERP>{peso_erp:.2f}</pesoERP>
        <pesoCobradoCTe>{peso_cte:.2f}</pesoCobradoCTe>
      </infCarga>
    </infCte>
  </CTe>
</cteProc>"""


def run_ingestion(num_trips: int = 40):
    ensure_buckets()
    s3 = get_s3_client()
    dt_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    base_time = datetime.now(timezone.utc) - timedelta(days=1)

    dock_events = []
    gps_events = []
    occurrences = []
    backhaul_orders = []

    for i in range(1, num_trips + 1):
        trip_id = f"TRP2026{i:04d}"
        placa = f"ABC{random.randint(1,9)}D{random.randint(10,99)}"
        origem = random.choice(HUBS)
        destino = random.choice(DESTINOS)
        saida_planejada = base_time + timedelta(hours=i * 0.5)

        # --- GARGALO 1: Fiscal CT-e vs Tabela ERP (Revenue Leakage) ---
        peso_erp = round(random.uniform(1200.0, 14000.0), 2)
        # 25% de chance de cubagem inflada indevidamente no CT-e
        peso_cte = round(peso_erp * random.uniform(1.12, 1.25), 2) if random.random() < 0.25 else peso_erp
        frete_base = round(peso_cte * 0.18 + 350.0, 2)
        pedagio_erp = round(random.uniform(45.0, 180.0), 2)
        # 20% de chance de pedágio cobrado em dobro
        pedagio_cte = round(pedagio_erp * 2, 2) if random.random() < 0.20 else pedagio_erp
        # 30% de chance de TDE indevida quando cliente não exige TDE
        if destino["exige_tde"]:
            tde_cobrada = 145.00
        else:
            tde_cobrada = 145.00 if random.random() < 0.30 else 0.00

        xml_content = build_cte_xml(
            trip_id, origem, destino, peso_erp, peso_cte, frete_base, pedagio_erp, pedagio_cte, tde_cobrada
        )
        s3.put_object(
            Bucket="bronze",
            Key=f"fiscal_cte_nfe/dt={dt_str}/{trip_id}.xml",
            Body=xml_content.encode("utf-8"),
            ContentType="application/xml",
        )

        # --- GARGALO 5: Portaria & Docas CD ---
        tipo_carga = random.choice(["PALETIZADA", "BATIDA"])
        checkin_portaria = saida_planejada - timedelta(minutes=random.randint(90, 240))
        fila_min = random.randint(45, 160) if tipo_carga == "BATIDA" else random.randint(10, 45)
        entrada_doca = checkin_portaria + timedelta(minutes=fila_min)
        operacao_min = random.randint(60, 140) if tipo_carga == "BATIDA" else random.randint(25, 55)
        saida_cd = entrada_doca + timedelta(minutes=operacao_min)

        dock_events.append({
            "trip_id": trip_id,
            "hub_id": origem["hub_id"],
            "doca_id": f"DOCA-{random.randint(1, 8):02d}",
            "placa": placa,
            "tipo_carga": tipo_carga,
            "checkin_portaria": checkin_portaria.isoformat(),
            "entrada_doca": entrada_doca.isoformat(),
            "saida_cd": saida_cd.isoformat(),
        })

        # --- GARGALO 2 & 4: Telemetria GPS, Janela SLA/OTIF e Disponibilidade Backhaul ---
        transito_horas = random.uniform(2.5, 9.0)
        janela_fim = saida_planejada + timedelta(hours=transito_horas + 1.5)
        atraso_cd = max(0, (saida_cd - saida_planejada).total_seconds() / 3600.0)
        chegada_real = saida_cd + timedelta(hours=transito_horas + random.uniform(-0.5, 2.0))
        entregue_no_prazo = chegada_real <= janela_fim

        # Gera 3 pings de telemetria por viagem (origem, meio da rota, destino)
        for step, frac in enumerate([0.0, 0.5, 1.0]):
            lat = origem["lat"] + (destino["lat"] - origem["lat"]) * frac + random.uniform(-0.02, 0.02)
            lon = origem["lon"] + (destino["lon"] - origem["lon"]) * frac + random.uniform(-0.02, 0.02)
            ping_ts = saida_cd + timedelta(hours=transito_horas * frac)
            gps_events.append({
                "trip_id": trip_id,
                "placa": placa,
                "seq": step + 1,
                "timestamp": ping_ts.isoformat(),
                "lat": round(lat, 6),
                "lon": round(lon, 6),
                "velocidade_kmh": 0 if frac == 1.0 else random.randint(55, 82),
                "janela_sla_fim": janela_fim.isoformat(),
                "chegada_destino_real": chegada_real.isoformat() if frac == 1.0 else None,
                "status_veiculo": "VAZIO_DISPONIVEL" if (frac == 1.0 and random.random() < 0.65) else "EM_TRANSITO",
            })

        # --- GARGALO 3: Ocorrências Mobile com Texto Livre ---
        if not entregue_no_prazo or random.random() < 0.20:
            occurrences.append({
                "occurrence_id": f"OCR-{i:04d}",
                "trip_id": trip_id,
                "cliente_id": destino["cliente_id"],
                "timestamp": chegada_real.isoformat(),
                "texto_motorista": random.choice(OCORRENCIAS_TEXTO_LIVRE),
                "in_full": False if random.random() < 0.4 else True,
            })

    # --- GARGALO 4: Pedidos de Coleta Pendentes (Oportunidades de Backhaul) ---
    for j in range(1, 16):
        local_coleta = random.choice(DESTINOS)
        backhaul_orders.append({
            "coleta_id": f"COL-2026-{j:03d}",
            "cidade_origem": local_coleta["cidade"],
            "uf_origem": local_coleta["uf"],
            "lat": round(local_coleta["lat"] + random.uniform(-0.08, 0.08), 6),
            "lon": round(local_coleta["lon"] + random.uniform(-0.08, 0.08), 6),
            "destino_hub": random.choice(HUBS)["hub_id"],
            "receita_frete_retorno": round(random.uniform(1800.0, 4500.0), 2),
        })

    s3.put_object(
        Bucket="bronze",
        Key=f"dock_wms_events/dt={dt_str}/dock_events.json",
        Body=json.dumps(dock_events, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    s3.put_object(
        Bucket="bronze",
        Key=f"gps_telemetry/dt={dt_str}/telemetry.jsonl",
        Body="\n".join(json.dumps(e, ensure_ascii=False) for e in gps_events).encode("utf-8"),
        ContentType="application/x-ndjson",
    )
    s3.put_object(
        Bucket="bronze",
        Key=f"mobile_occurrences/dt={dt_str}/occurrences.json",
        Body=json.dumps(occurrences, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    s3.put_object(
        Bucket="bronze",
        Key=f"backhaul_demand/dt={dt_str}/pending_pickups.json",
        Body=json.dumps(backhaul_orders, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )

    resp = s3.list_objects_v2(Bucket="bronze")
    objs = resp.get("Contents", [])
    print(f"Ingestão Bronze concluída! Total de arquivos gravados: {len(objs)}")
    for obj in objs[:6]:
        print(f" - s3://bronze/{obj['Key']} ({obj['Size']} bytes)")


if __name__ == "__main__":
    run_ingestion(num_trips=40)
