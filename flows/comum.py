"""
flows/comum.py — código compartilhado pelos dois pipelines da Calango Agro.

- leitura da carteira de apólices (carteira.csv, dentro da imagem do worker);
- data de referência no fuso America/Sao_Paulo;
- acesso ao banco de auditoria (Postgres "calango_agro"), que todos os
  workers enxergam: a coleta e a indenização podem rodar em containers
  diferentes e mesmo assim ler/gravar o mesmo resultado do dia.
"""

import csv
import os
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg

FUSO = ZoneInfo("America/Sao_Paulo")

# Dentro da imagem: /opt/prefect/carteira.csv (um nível acima de flows/).
CARTEIRA = Path(os.environ.get("CALANGO_CARTEIRA", Path(__file__).resolve().parent.parent / "carteira.csv"))

# Variable do Prefect com a data da última coleta concluída com sucesso.
# É o único dado que trafega da coleta para a indenização (poucos bytes).
VARIABLE_ULTIMA_COLETA = "calango_ultima_coleta"


def hoje_sp() -> str:
    """Data de referência (YYYY-MM-DD) no fuso de São Paulo."""
    return datetime.now(FUSO).date().isoformat()


def ler_carteira() -> list[dict]:
    """Lê o carteira.csv e converte os campos numéricos."""
    with open(CARTEIRA, encoding="utf-8", newline="") as f:
        apolices = []
        for linha in csv.DictReader(f):
            linha["latitude"] = float(linha["latitude"])
            linha["longitude"] = float(linha["longitude"])
            linha["limite_chuva_mm"] = float(linha["limite_chuva_mm"])
            linha["valor_segurado"] = float(linha["valor_segurado"])
            linha["fator"] = float(linha["fator"])
            apolices.append(linha)
    return apolices


def municipios_unicos(apolices: list[dict]) -> list[dict]:
    """Um item por município: cada município é consultado UMA vez só."""
    vistos: dict[str, dict] = {}
    for a in apolices:
        chave = f"{a['municipio']}/{a['uf']}"
        vistos.setdefault(chave, {
            "chave": chave,
            "municipio": a["municipio"],
            "uf": a["uf"],
            "latitude": a["latitude"],
            "longitude": a["longitude"],
        })
    return list(vistos.values())


# ── Banco de auditoria ──────────────────────────────────────────────────────

DDL = """
CREATE TABLE IF NOT EXISTS coleta_execucao (
    flow_run_id      TEXT PRIMARY KEY,
    data_referencia  DATE NOT NULL,
    status           TEXT NOT NULL,          -- sucesso | falha
    total_municipios INT  NOT NULL,
    ok               INT  NOT NULL,
    suspeitos        INT  NOT NULL,
    falhas           INT  NOT NULL,
    registrado_em    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS coleta_municipio (
    data_referencia  DATE NOT NULL,
    municipio        TEXT NOT NULL,          -- "Municipio/UF"
    status           TEXT NOT NULL,          -- ok | suspeito | falha
    motivo           TEXT,
    chuva_30d_mm     NUMERIC,
    previsao_7d_mm   NUMERIC,
    temp_open_meteo  NUMERIC,
    temp_owm         NUMERIC,
    bruto_open_meteo JSONB,                  -- resposta original, para prova
    bruto_owm        JSONB,
    flow_run_id      TEXT NOT NULL,
    coletado_em      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (data_referencia, municipio)
);

CREATE TABLE IF NOT EXISTS decisao_apolice (
    data_referencia  DATE NOT NULL,
    apolice          TEXT NOT NULL,
    municipio        TEXT NOT NULL,
    cultura          TEXT NOT NULL,
    limite_chuva_mm  NUMERIC NOT NULL,
    chuva_30d_mm     NUMERIC,
    previsao_7d_mm   NUMERIC,
    valor_segurado   NUMERIC NOT NULL,
    fator            NUMERIC NOT NULL,
    decisao          TEXT NOT NULL,          -- indenizar | alerta | conferencia | sem_acao
    valor_indenizacao NUMERIC NOT NULL DEFAULT 0,
    motivo           TEXT,
    flow_run_id      TEXT NOT NULL,
    decidido_em      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (data_referencia, apolice)
);
"""


def conectar() -> psycopg.Connection:
    """Conexão com o banco de auditoria. A URL vem do ambiente do worker."""
    return psycopg.connect(os.environ["CALANGO_DB_URL"])


def garantir_tabelas() -> None:
    with conectar() as conn:
        conn.execute(DDL)
