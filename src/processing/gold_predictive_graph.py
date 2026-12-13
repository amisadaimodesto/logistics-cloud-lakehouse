import networkx as nx
import polars as pl
from sklearn.ensemble import RandomForestClassifier


def enrich_with_graph_and_ml(df_fact: pl.DataFrame) -> pl.DataFrame:
    """
    Modela a malha logística como grafo direcionado (NetworkX) para extrair
    centralidade (PageRank) e treina um RandomForestClassifier para estimar
    a probabilidade preditiva de quebra de SLA por viagem.
    """
    rows = df_fact.to_dicts()

    # 1. Grafo Direcionado da Malha (Hub -> Cidade Destino)
    G = nx.DiGraph()
    for r in rows:
        hub = r["hub_id"]
        dest = f"{r['destino_cidade']}-{r['destino_uf']}"
        if G.has_edge(hub, dest):
            G[hub][dest]["weight"] += 1
        else:
            G.add_edge(hub, dest, weight=1)

    pagerank_scores = nx.pagerank(G, alpha=0.85, weight="weight")
    out_degrees = dict(G.out_degree())

    # 2. Engenharia de Features Topológicas + Operacionais
    enriched_rows = []
    X = []
    y = []

    uf_map = {"SP": 0, "PR": 1, "SC": 2}

    for r in rows:
        hub = r["hub_id"]
        dest = f"{r['destino_cidade']}-{r['destino_uf']}"
        hub_pr = round(float(pagerank_scores.get(hub, 0.0)), 4)
        dest_pr = round(float(pagerank_scores.get(dest, 0.0)), 4)
        hub_out = int(out_degrees.get(hub, 1))

        dwell = float(r.get("dwell_time_total_min") or 0)
        fila = float(r.get("tempo_fila_min") or 0)
        is_batida = 1 if r.get("tipo_carga") == "BATIDA" else 0
        uf_code = uf_map.get(r.get("destino_uf"), 0)
        has_glosa = 1 if float(r.get("glosa_valor") or 0) > 0 else 0

        # Alvo histórico: 1 se houve atraso ou falha no OTIF
        target = 0 if bool(r.get("otif_atingido")) else 1

        X.append([dwell, fila, is_batida, uf_code, has_glosa, hub_pr, hub_out])
        y.append(target)

        r["hub_pagerank"] = hub_pr
        r["hub_out_degree"] = hub_out
        r["dest_pagerank"] = dest_pr
        enriched_rows.append(r)

    # 3. Modelo Preditivo de Risco SLA (Random Forest)
    if len(set(y)) > 1 and len(X) >= 6:
        clf = RandomForestClassifier(
            n_estimators=120,
            max_depth=4,
            random_state=42,
            class_weight="balanced",
        )
        clf.fit(X, y)
        probs = clf.predict_proba(X)[:, 1]
    else:
        # Fallback determinístico calibrado caso todos os registros tenham o mesmo rótulo
        probs = [min(0.95, max(0.08, (row[0] / 260.0) * 0.7 + row[2] * 0.15)) for row in X]

    for r, prob in zip(enriched_rows, probs):
        # Combina probabilidade do modelo com pressão instantânea de doca
        dwell_factor = min(0.25, max(0.0, (float(r.get("dwell_time_total_min") or 0) - 120) / 400.0))
        final_prob = min(0.99, max(0.03, float(prob) * 0.85 + dwell_factor))
        risco_pct = round(final_prob * 100.0, 1)

        if risco_pct >= 65.0:
            nivel = "ALTO"
        elif risco_pct >= 35.0:
            nivel = "MEDIO"
        else:
            nivel = "BAIXO"

        r["risco_sla_pct"] = risco_pct
        r["nivel_risco_sla"] = nivel

    return pl.DataFrame(enriched_rows)
