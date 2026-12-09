"""
flows/coleta.py — pipeline de COLETA climática da Calango Agro.

Para cada município da carteira (consultado uma única vez):
  - Open-Meteo: chuva acumulada nos 30 dias anteriores a hoje, chuva prevista
    de hoje até +6 dias (7 dias) e temperatura atual;
  - OpenWeatherMap: temperatura atual (chave no Secret Block "owm-api-key").

As capturas rodam em paralelo via .map() e têm retries. Um município que
falha não derruba os outros; se mais de 20% falharem, a coleta termina Failed
(e por isso a Automation NÃO dispara a indenização).

O resultado de cada município é gravado no Postgres de auditoria, identificado
pela data de referência. No sucesso, a data vai para a Variable
"calango_ultima_coleta", que a indenização lê.
"""

import json
import sys
from datetime import date, timedelta
from pathlib import Path

import requests
from prefect import flow, get_run_logger, task
from prefect.artifacts import create_markdown_artifact
from prefect.blocks.system import Secret
from prefect.context import get_run_context
from prefect.variables import Variable

sys.path.insert(0, str(Path(__file__).resolve().parent))
from comum import (  # noqa: E402
    VARIABLE_ULTIMA_COLETA,
    conectar,
    garantir_tabelas,
    hoje_sp,
    ler_carteira,
    municipios_unicos,
)

LIMITE_DIVERGENCIA_C = 3.0      # °C entre as duas fontes
LIMITE_FALHAS = 0.20            # > 20% de municípios com falha → coleta Failed
SECRET_OWM = "owm-api-key"

# Retries com espera crescente: falhas pontuais da API se resolvem sozinhas.
RETRY = dict(retries=3, retry_delay_seconds=[5, 15, 30])


def _get_json(url: str, params: dict, fonte: str) -> dict:
    """GET que nunca expõe a URL (que pode conter a API key) em erros/logs."""
    try:
        resp = requests.get(url, params=params, timeout=15)
    except requests.RequestException as e:
        # A mensagem das exceções do requests inclui a URL com a query string.
        # "from None" descarta a exceção original do traceback que vai pro log.
        raise RuntimeError(f"{fonte}: erro de rede ({type(e).__name__})") from None
    if not resp.ok:
        # Sem raise_for_status(): a mensagem dele traz a URL completa.
        try:
            detalhe = resp.json().get("message") or resp.json().get("reason")
        except ValueError:
            detalhe = resp.reason
        raise RuntimeError(f"{fonte} respondeu {resp.status_code}: {detalhe}")
    return resp.json()


@task(name="captura-open-meteo", task_run_name="open-meteo-{m[chave]}", **RETRY)
def capturar_open_meteo(m: dict, data_ref: str) -> dict:
    dados = _get_json(
        "https://api.open-meteo.com/v1/forecast",
        {
            "latitude": m["latitude"],
            "longitude": m["longitude"],
            "past_days": 30,
            "forecast_days": 7,
            "daily": "precipitation_sum",
            "current": "temperature_2m",
            "timezone": "America/Sao_Paulo",
        },
        "Open-Meteo",
    )
    hoje = date.fromisoformat(data_ref)
    inicio_passado = hoje - timedelta(days=30)
    fim_previsao = hoje + timedelta(days=6)

    passado, previsao = [], []
    for dia, mm in zip(dados["daily"]["time"], dados["daily"]["precipitation_sum"]):
        d = date.fromisoformat(dia)
        if inicio_passado <= d < hoje:
            passado.append(mm)
        elif hoje <= d <= fim_previsao:
            previsao.append(mm)

    return {
        "chuva_30d_mm": passado,
        "previsao_7d_mm": previsao,
        "temp": dados.get("current", {}).get("temperature_2m"),
        "bruto": dados,
    }


@task(name="captura-openweathermap", task_run_name="owm-{m[chave]}", **RETRY)
def capturar_owm(m: dict) -> dict:
    api_key = Secret.load(SECRET_OWM).get()   # carregado em runtime, nunca logado
    dados = _get_json(
        "https://api.openweathermap.org/data/2.5/weather",
        {"lat": m["latitude"], "lon": m["longitude"], "units": "metric", "appid": api_key},
        "OpenWeatherMap",
    )
    return {"temp": dados["main"]["temp"], "bruto": dados}


def _avaliar(m: dict, om_state, owm_state) -> dict:
    """Junta as duas fontes e classifica o município: ok | suspeito | falha."""
    r = {"municipio": m["chave"], "status": "ok", "motivo": None,
         "chuva_30d_mm": None, "previsao_7d_mm": None,
         "temp_open_meteo": None, "temp_owm": None,
         "bruto_open_meteo": None, "bruto_owm": None}

    erros = []
    if not om_state.is_completed():
        erros.append(str(om_state.result(raise_on_failure=False)))
    if not owm_state.is_completed():
        erros.append(str(owm_state.result(raise_on_failure=False)))
    if erros:
        r.update(status="falha", motivo="; ".join(erros))
        return r

    om, owm = om_state.result(), owm_state.result()
    r.update(temp_open_meteo=om["temp"], temp_owm=owm["temp"],
             bruto_open_meteo=om["bruto"], bruto_owm=owm["bruto"])

    # Validação dos dados de chuva: série incompleta ou valor impossível não
    # vira indenização; vai para conferência manual.
    passado, previsao = om["chuva_30d_mm"], om["previsao_7d_mm"]
    if len(passado) != 30 or len(previsao) != 7:
        r.update(status="suspeito", motivo=f"série incompleta ({len(passado)}d passado, {len(previsao)}d previsão)")
        return r
    if any(v is None or v < 0 for v in passado + previsao):
        r.update(status="suspeito", motivo="chuva com valor nulo ou negativo")
        return r
    r.update(chuva_30d_mm=round(sum(passado), 1), previsao_7d_mm=round(sum(previsao), 1))

    if om["temp"] is None or owm["temp"] is None:
        r.update(status="suspeito", motivo="temperatura ausente em uma das fontes")
        return r
    dif = abs(om["temp"] - owm["temp"])
    if dif > LIMITE_DIVERGENCIA_C:
        r.update(status="suspeito",
                 motivo=f"temperaturas divergem {dif:.1f} °C (Open-Meteo {om['temp']} x OWM {owm['temp']})")
    return r


@task(name="gravar-coleta")
def gravar_coleta(data_ref: str, flow_run_id: str, resultados: list[dict], status: str) -> None:
    garantir_tabelas()
    with conectar() as conn:
        for r in resultados:
            conn.execute(
                """
                INSERT INTO coleta_municipio (data_referencia, municipio, status, motivo,
                    chuva_30d_mm, previsao_7d_mm, temp_open_meteo, temp_owm,
                    bruto_open_meteo, bruto_owm, flow_run_id)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (data_referencia, municipio) DO UPDATE SET
                    status=EXCLUDED.status, motivo=EXCLUDED.motivo,
                    chuva_30d_mm=EXCLUDED.chuva_30d_mm, previsao_7d_mm=EXCLUDED.previsao_7d_mm,
                    temp_open_meteo=EXCLUDED.temp_open_meteo, temp_owm=EXCLUDED.temp_owm,
                    bruto_open_meteo=EXCLUDED.bruto_open_meteo, bruto_owm=EXCLUDED.bruto_owm,
                    flow_run_id=EXCLUDED.flow_run_id, coletado_em=now()
                """,
                (data_ref, r["municipio"], r["status"], r["motivo"],
                 r["chuva_30d_mm"], r["previsao_7d_mm"], r["temp_open_meteo"], r["temp_owm"],
                 json.dumps(r["bruto_open_meteo"]) if r["bruto_open_meteo"] else None,
                 json.dumps(r["bruto_owm"]) if r["bruto_owm"] else None,
                 flow_run_id),
            )
        conn.execute(
            """
            INSERT INTO coleta_execucao (flow_run_id, data_referencia, status,
                total_municipios, ok, suspeitos, falhas)
            VALUES (%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (flow_run_id) DO UPDATE SET status=EXCLUDED.status, registrado_em=now()
            """,
            (flow_run_id, data_ref, status, len(resultados),
             sum(r["status"] == "ok" for r in resultados),
             sum(r["status"] == "suspeito" for r in resultados),
             sum(r["status"] == "falha" for r in resultados)),
        )


@flow(name="coleta-climatica", log_prints=True)
def coleta_climatica(data_referencia: str | None = None):
    logger = get_run_logger()
    data_ref = data_referencia or hoje_sp()
    flow_run_id = str(get_run_context().flow_run.id)

    municipios = municipios_unicos(ler_carteira())
    logger.info(f"Data de referência {data_ref}: {len(municipios)} municípios a consultar")

    # Fan-out: uma task run por município e por fonte, concorrentes.
    fut_om = capturar_open_meteo.map(municipios, data_ref=data_ref)
    fut_owm = capturar_owm.map(municipios)

    # Fan-in: espera cada future e lê o ESTADO (não .result()), para que a
    # falha de um município não interrompa a avaliação dos demais.
    fut_om.wait()
    fut_owm.wait()
    resultados = [
        _avaliar(m, f_om.state, f_owm.state)
        for m, f_om, f_owm in zip(municipios, fut_om, fut_owm)
    ]

    falhas = [r for r in resultados if r["status"] == "falha"]
    suspeitos = [r for r in resultados if r["status"] == "suspeito"]
    taxa_falha = len(falhas) / len(resultados)
    status = "falha" if taxa_falha > LIMITE_FALHAS else "sucesso"

    for r in suspeitos:
        logger.warning(f"SUSPEITO {r['municipio']}: {r['motivo']}")
    for r in falhas:
        logger.error(f"FALHA {r['municipio']}: {r['motivo']}")
    logger.info(f"Resumo: {len(resultados) - len(falhas) - len(suspeitos)} ok, "
                f"{len(suspeitos)} suspeitos, {len(falhas)} com falha ({taxa_falha:.0%})")

    # Grava sempre, inclusive quando a coleta vai falhar: é a prova do dia.
    gravar_coleta(data_ref, flow_run_id, resultados, status)

    linhas = "\n".join(
        f"| {r['municipio']} | {r['status']} | {r['chuva_30d_mm']} | {r['previsao_7d_mm']} "
        f"| {r['temp_open_meteo']} | {r['temp_owm']} | {r['motivo'] or ''} |"
        for r in resultados
    )
    create_markdown_artifact(
        key="coleta-climatica",
        description=f"Coleta de {data_ref}",
        markdown=(f"# Coleta {data_ref} — {status}\n\n"
                  "| Município | Status | Chuva 30d (mm) | Previsão 7d (mm) | Temp Open-Meteo | Temp OWM | Motivo |\n"
                  "|---|---|---|---|---|---|---|\n" + linhas),
    )

    if status == "falha":
        raise RuntimeError(
            f"{len(falhas)} de {len(resultados)} municípios falharam ({taxa_falha:.0%} > 20%): "
            "problema sistêmico (API fora do ar ou chave inválida?). Indenização não será disparada."
        )

    # Só no sucesso: a data vai para a Variable que a indenização lê.
    Variable.set(VARIABLE_ULTIMA_COLETA, data_ref, overwrite=True)
    return {"data_referencia": data_ref, "ok": len(resultados) - len(falhas) - len(suspeitos),
            "suspeitos": len(suspeitos), "falhas": len(falhas)}


if __name__ == "__main__":
    coleta_climatica()
