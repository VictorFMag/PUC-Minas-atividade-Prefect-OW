"""
deploy.py — registra os dois deployments e a Automation que liga um ao outro.

Roda DENTRO da imagem do worker, para o caminho do código (/opt/prefect) ser o
mesmo que os workers usam:

    docker compose -f docker-compose.worker.yml run --rm prefect-worker python deploy.py

Idempotente: pode rodar de novo após mudar o código (atualiza tudo).
"""

from pathlib import Path

from prefect import flow
from prefect.automations import Automation, EventTrigger, Posture, ResourceSpecification, RunDeployment
from prefect.schedules import Cron

POOL = "calango-agro"
AUTOMATION = "Calango - dispara indenização"
AQUI = str(Path(__file__).parent)

if __name__ == "__main__":
    # Coleta: todo dia às 06:00 no horário de Brasília (America/Sao_Paulo).
    flow.from_source(source=AQUI, entrypoint="flows/coleta.py:coleta_climatica").deploy(
        name="coleta-diaria",
        work_pool_name=POOL,
        schedule=Cron("0 6 * * *", timezone="America/Sao_Paulo"),
        tags=["calango-agro", "coleta"],
    )

    # Indenização: SEM agendamento próprio; só a Automation a dispara.
    id_indenizacao = flow.from_source(source=AQUI, entrypoint="flows/indenizacao.py:indenizacao").deploy(
        name="indenizacao-por-evento",
        work_pool_name=POOL,
        tags=["calango-agro", "indenizacao"],
    )

    # Recria a Automation (se já existir) para o deploy ser repetível.
    try:
        Automation.read(name=AUTOMATION).delete()
    except Exception:
        pass

    Automation(
        name=AUTOMATION,
        description="Quando a coleta-climatica termina Completed, roda a indenização. "
                    "Coleta Failed (>20% de falhas) não dispara nada.",
        trigger=EventTrigger(
            expect={"prefect.flow-run.Completed"},
            match_related=ResourceSpecification({
                "prefect.resource.role": "flow",
                "prefect.resource.name": "coleta-climatica",
            }),
            posture=Posture.Reactive,
            threshold=1,
        ),
        # Sem parâmetros: a indenização lê a data da Variable calango_ultima_coleta.
        actions=[RunDeployment(source="selected", deployment_id=id_indenizacao)],
    ).create()

    print("Deployments 'coleta-climatica/coleta-diaria' e 'indenizacao/indenizacao-por-evento' "
          f"registrados no pool '{POOL}', e Automation '{AUTOMATION}' criada.")
    print("Veja na UI: http://localhost:4200/deployments")
