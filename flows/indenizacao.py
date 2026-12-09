"""
Pipeline de indenização da Calango Agro.

Não possui agendamento próprio. É disparado pela Automation "Calango - dispara
indenização" somente quando uma execução do flow "coleta-climatica" termina
com sucesso.

A Automation não transmite os dados da coleta. O pipeline lê a data de
referência na Variable "calango_ultima_coleta", consulta no banco de auditoria
os dados daquele dia e grava a decisão de cada apólice.

Regras aplicadas a cada apólice:
  - município suspeito, com falha ou sem dados: conferência manual, sem
    indenização nem alerta;
  - chuva acumulada inferior ao limite: indenização de valor_segurado × fator;
  - chuva acumulada entre o limite e 1,2 vez o limite, com previsão de 7 dias
    inferior a 5 mm: alerta;
  - demais casos: nenhuma ação.
"""

import sys
from pathlib import Path

from prefect import flow, get_run_logger, task
from prefect.artifacts import create_markdown_artifact
from prefect.context import get_run_context
from prefect.variables import Variable

sys.path.insert(0, str(Path(__file__).resolve().parent))
from comum import VARIABLE_ULTIMA_COLETA, conectar, garantir_tabelas, ler_carteira  # noqa: E402

FAIXA_ALERTA = 1.2        # faixa de alerta: até 20% acima do limite
PREVISAO_SECA_MM = 5.0    # previsão de 7 dias abaixo da qual há risco de estiagem


@task(name="ler-coleta-do-dia")
def ler_coleta(data_ref: str) -> dict[str, dict]:
    garantir_tabelas()
    with conectar() as conn:
        execucao = conn.execute(
            "SELECT status FROM coleta_execucao WHERE data_referencia = %s "
            "ORDER BY registrado_em DESC LIMIT 1", (data_ref,)).fetchone()
        if not execucao or execucao[0] != "sucesso":
            raise RuntimeError(f"Não há coleta com sucesso para {data_ref}: indenização abortada.")
        linhas = conn.execute(
            "SELECT municipio, status, motivo, chuva_30d_mm, previsao_7d_mm "
            "FROM coleta_municipio WHERE data_referencia = %s", (data_ref,)).fetchall()
    return {
        mun: {"status": st, "motivo": mot,
              "chuva_30d_mm": float(ch) if ch is not None else None,
              "previsao_7d_mm": float(pv) if pv is not None else None}
        for mun, st, mot, ch, pv in linhas
    }


def decidir(apolice: dict, coleta: dict | None) -> dict:
    d = {"decisao": "sem_acao", "valor_indenizacao": 0.0, "motivo": None,
         "chuva_30d_mm": None, "previsao_7d_mm": None}
    if coleta is None:
        d.update(decisao="conferencia", motivo="município sem dado na coleta")
        return d
    d.update(chuva_30d_mm=coleta["chuva_30d_mm"], previsao_7d_mm=coleta["previsao_7d_mm"])
    if coleta["status"] != "ok":
        d.update(decisao="conferencia", motivo=f"município {coleta['status']}: {coleta['motivo']}")
        return d

    limite = apolice["limite_chuva_mm"]
    chuva = coleta["chuva_30d_mm"]
    if chuva < limite:
        d.update(decisao="indenizar",
                 valor_indenizacao=round(apolice["valor_segurado"] * apolice["fator"], 2),
                 motivo=f"{chuva} mm < limite {limite:g} mm")
    elif chuva <= FAIXA_ALERTA * limite and coleta["previsao_7d_mm"] < PREVISAO_SECA_MM:
        d.update(decisao="alerta",
                 motivo=f"{chuva} mm a menos de 20% do limite {limite:g} mm; "
                        f"previsão 7d {coleta['previsao_7d_mm']} mm")
    return d


@task(name="gravar-decisoes")
def gravar_decisoes(data_ref: str, flow_run_id: str, decisoes: list[dict]) -> None:
    with conectar() as conn:
        for a in decisoes:
            conn.execute(
                """
                INSERT INTO decisao_apolice (data_referencia, apolice, municipio, cultura,
                    limite_chuva_mm, chuva_30d_mm, previsao_7d_mm, valor_segurado, fator,
                    decisao, valor_indenizacao, motivo, flow_run_id)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (data_referencia, apolice) DO UPDATE SET
                    chuva_30d_mm=EXCLUDED.chuva_30d_mm, previsao_7d_mm=EXCLUDED.previsao_7d_mm,
                    decisao=EXCLUDED.decisao, valor_indenizacao=EXCLUDED.valor_indenizacao,
                    motivo=EXCLUDED.motivo, flow_run_id=EXCLUDED.flow_run_id, decidido_em=now()
                """,
                (data_ref, a["apolice"], a["municipio_uf"], a["cultura"], a["limite_chuva_mm"],
                 a["chuva_30d_mm"], a["previsao_7d_mm"], a["valor_segurado"], a["fator"],
                 a["decisao"], a["valor_indenizacao"], a["motivo"], flow_run_id),
            )


@flow(name="indenizacao", log_prints=True)
def indenizacao(data_referencia: str | None = None):
    logger = get_run_logger()
    data_ref = data_referencia or Variable.get(VARIABLE_ULTIMA_COLETA)
    if not data_ref:
        raise RuntimeError(f"Variable '{VARIABLE_ULTIMA_COLETA}' vazia: nenhuma coleta concluída.")
    flow_run_id = str(get_run_context().flow_run.id)
    logger.info(f"Calculando indenizações da data de referência {data_ref}")

    coleta = ler_coleta(data_ref)

    decisoes = []
    for a in ler_carteira():
        chave = f"{a['municipio']}/{a['uf']}"
        decisoes.append({**a, "municipio_uf": chave, **decidir(a, coleta.get(chave))})

    gravar_decisoes(data_ref, flow_run_id, decisoes)

    por_tipo = {t: [d for d in decisoes if d["decisao"] == t]
                for t in ("indenizar", "alerta", "conferencia", "sem_acao")}
    total = sum(d["valor_indenizacao"] for d in por_tipo["indenizar"])

    print(f"=== INDENIZAÇÕES {data_ref}: {len(por_tipo['indenizar'])} apólices, total R$ {total:,.2f} ===")
    for d in por_tipo["indenizar"]:
        print(f"  {d['apolice']} {d['municipio_uf']} ({d['cultura']}): R$ {d['valor_indenizacao']:,.2f} — {d['motivo']}")
    print(f"=== ALERTAS: {len(por_tipo['alerta'])} ===")
    for d in por_tipo["alerta"]:
        print(f"  {d['apolice']} {d['municipio_uf']} ({d['cultura']}): {d['motivo']}")
    print(f"=== CONFERÊNCIA MANUAL: {len(por_tipo['conferencia'])} ===")
    for d in por_tipo["conferencia"]:
        print(f"  {d['apolice']} {d['municipio_uf']}: {d['motivo']}")
    print(f"Sem ação: {len(por_tipo['sem_acao'])} apólices")

    linhas = "\n".join(
        f"| {d['apolice']} | {d['municipio_uf']} | {d['cultura']} | {d['limite_chuva_mm']:g} "
        f"| {d['chuva_30d_mm']} | {d['previsao_7d_mm']} | {d['decisao']} "
        f"| {d['valor_indenizacao']:,.2f} | {d['motivo'] or ''} |"
        for d in decisoes
    )
    create_markdown_artifact(
        key="indenizacao",
        description=f"Decisões de {data_ref}",
        markdown=(f"# Indenização {data_ref}\n\nTotal a pagar: **R$ {total:,.2f}** "
                  f"({len(por_tipo['indenizar'])} apólices) · alertas: {len(por_tipo['alerta'])} "
                  f"· conferência manual: {len(por_tipo['conferencia'])}\n\n"
                  "| Apólice | Município | Cultura | Limite | Chuva 30d | Previsão 7d | Decisão | Indenização (R$) | Motivo |\n"
                  "|---|---|---|---|---|---|---|---|---|\n" + linhas),
    )
    return {"data_referencia": data_ref, "total": total,
            **{t: len(v) for t, v in por_tipo.items()}}


if __name__ == "__main__":
    indenizacao()
