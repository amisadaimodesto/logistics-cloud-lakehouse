import io
import json
import os
from datetime import datetime, timezone
from typing import Literal
import polars as pl
from pydantic import BaseModel, Field
from src.config import get_s3_client

CategoriaCausa = Literal[
    "AVARIA_TRANSPORTE",
    "JANELA_RECEBIMENTO_FECHADA",
    "ENDERECO_NAO_LOCALIZADO",
    "GARGALO_DOCA_CLIENTE",
    "RECUSA_COMERCIAL",
    "BLOQUEIO_RODOVIA",
    "OUTROS",
]

ResponsavelCausa = Literal["TRANSPORTADORA", "CLIENTE", "COMERCIAL_EMBARCADOR", "EXTERNO"]


class ClassificacaoOcorrencia(BaseModel):
    categoria: CategoriaCausa = Field(description="Categoria padronizada da ocorrência logística")
    responsavel: ResponsavelCausa = Field(description="Parte responsável pelo atraso ou falha")
    acao_recomendada: str = Field(description="Ação operacional curta (máx 10 palavras) para torre de controle")
    requer_logistica_reversa: bool = Field(description="True se a carga precisa retornar ao CD de origem")


def fallback_classify(texto: str) -> ClassificacaoOcorrencia:
    t = texto.lower()
    if "amassada" in t or "molhada" in t or "avariada" in t:
        return ClassificacaoOcorrencia(
            categoria="AVARIA_TRANSPORTE",
            responsavel="TRANSPORTADORA",
            acao_recomendada="Abrir sinistro, acionar seguro e programar reposição",
            requer_logistica_reversa=True,
        )
    if "portaria fechou" in t or "sem recebimento" in t:
        return ClassificacaoOcorrencia(
            categoria="JANELA_RECEBIMENTO_FECHADA",
            responsavel="CLIENTE",
            acao_recomendada="Reagendar entrega na primeira janela do dia seguinte",
            requer_logistica_reversa=False,
        )
    if "endereco" in t or "inexistente" in t:
        return ClassificacaoOcorrencia(
            categoria="ENDERECO_NAO_LOCALIZADO",
            responsavel="COMERCIAL_EMBARCADOR",
            acao_recomendada="Validar coordenadas e CNPJ junto ao cadastro comercial",
            requer_logistica_reversa=False,
        )
    if "fila" in t or "doca" in t:
        return ClassificacaoOcorrencia(
            categoria="GARGALO_DOCA_CLIENTE",
            responsavel="CLIENTE",
            acao_recomendada="Registrar comprovante de espera para cobrança de estadia",
            requer_logistica_reversa=False,
        )
    if "duplicado" in t or "recusa total" in t:
        return ClassificacaoOcorrencia(
            categoria="RECUSA_COMERCIAL",
            responsavel="COMERCIAL_EMBARCADOR",
            acao_recomendada="Emitir NF de devolução e retornar carga ao CD",
            requer_logistica_reversa=True,
        )
    if "bloqueio" in t or "acidente" in t or "br-" in t:
        return ClassificacaoOcorrencia(
            categoria="BLOQUEIO_RODOVIA",
            responsavel="EXTERNO",
            acao_recomendada="Recalcular rota alternativa e notificar SLA ao cliente",
            requer_logistica_reversa=False,
        )
    return ClassificacaoOcorrencia(
        categoria="OUTROS",
        responsavel="TRANSPORTADORA",
        acao_recomendada="Contatar motorista para detalhamento da ocorrência",
        requer_logistica_reversa=False,
    )


def classify_with_gemini(client, texto: str) -> ClassificacaoOcorrencia:
    prompt = (
        "Você é um analista sênior de Torre de Controle Logística no Brasil. "
        "Classifique a ocorrência relatada pelo motorista no aplicativo mobile:\n"
        f"Relato: '{texto}'"
    )
    response = client.models.generate_content(
        model="gemini-3.5-flash-lite",
        contents=prompt,
        config={
            "response_mime_type": "application/json",
            "response_schema": ClassificacaoOcorrencia,
            "temperature": 0.1,
        },
    )
    return ClassificacaoOcorrencia.model_validate_json(response.text)


def process_occurrences(dt_str: str = None):
    s3 = get_s3_client()
    if not dt_str:
        dt_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    raw_bytes = s3.get_object(Bucket="bronze", Key=f"mobile_occurrences/dt={dt_str}/occurrences.json")["Body"].read()
    occurrences = json.loads(raw_bytes)

    api_key = os.getenv("GEMINI_API_KEY")
    gemini_client = None
    modo = "FALLBACK_LOCAL"

    if api_key:
        from google import genai
        gemini_client = genai.Client(api_key=api_key)
        modo = "GEMINI_3.5_FLASH_LITE_API"

    enriched = []
    for item in occurrences:
        if gemini_client:
            try:
                res = classify_with_gemini(gemini_client, item["texto_motorista"])
            except Exception as e:
                print(f"[Aviso API] Falha no item {item['occurrence_id']}, usando fallback: {e}")
                res = fallback_classify(item["texto_motorista"])
        else:
            res = fallback_classify(item["texto_motorista"])

        enriched.append({
            **item,
            "categoria_causa": res.categoria,
            "responsavel_causa": res.responsavel,
            "acao_recomendada": res.acao_recomendada,
            "requer_logistica_reversa": res.requer_logistica_reversa,
            "motor_classificacao": modo,
        })

    df_occ = pl.DataFrame(enriched)
    buf = io.BytesIO()
    df_occ.write_parquet(buf)
    buf.seek(0)
    s3.put_object(
        Bucket="silver",
        Key=f"occurrences_classified/dt={dt_str}/occurrences.parquet",
        Body=buf.getvalue(),
        ContentType="application/octet-stream",
    )

    print(f"=== OCORRÊNCIAS CLASSIFICADAS ({modo}) ===")
    print(f"Total processado: {df_occ.height} ocorrências | Reversa necessária: {df_occ.filter(pl.col('requer_logistica_reversa')).height}")
    print(df_occ.select(["trip_id", "categoria_causa", "responsavel_causa", "requer_logistica_reversa"]).head(5))


if __name__ == "__main__":
    process_occurrences()
