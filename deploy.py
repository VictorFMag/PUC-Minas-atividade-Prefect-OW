"""
Registra os deployments de coleta e de indenização e a Automation que os relaciona.

Deve ser executado dentro da imagem dos workers, para que o caminho do código
registrado (/opt/prefect) seja o mesmo utilizado na execução:

    docker compose -f docker-compose.worker.yml run --rm prefect-worker python deploy.py

Pode ser executado novamente após alterações no código, atualizando o registro.
"""

from pathlib import Path

from prefect import flow
from prefect.automations import Automation, EventTrigger, Posture, ResourceSpecification, RunDeployment
from prefect.schedules import Cron

POOL = "calango-agro"
AUTOMATION = "Calango - dispara indenização"
AQUI = str(Path(__file__).parent)

if __name__ == "__main__":
    # Coleta diária às 06:00, no fuso America/Sao_Paulo.
    flow.from_source(source=AQUI, entrypoint="flows/coleta.py:coleta_climatica").deploy(
        name="coleta-diaria",
        work_pool_name=POOL,
        schedule=Cron("0 6 * * *", timezone="America/Sao_Paulo"),
        tags=["calango-agro", "coleta"],
    )

    # Indenização sem agendamento próprio, disparada apenas pela Automation.
    id_indenizacao = flow.from_source(source=AQUI, entrypoint="flows/indenizacao.py:indenizacao").deploy(
        name="indenizacao-por-evento",
        work_pool_name=POOL,
        tags=["calango-agro", "indenizacao"],
    )

    # A Automation existente é removida e recriada, para que o registro possa ser repetido.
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
        # Nenhum parâmetro é enviado: a indenização obtém a data na Variable calango_ultima_coleta.
        actions=[RunDeployment(source="selected", deployment_id=id_indenizacao)],
    ).create()

    print("Deployments 'coleta-climatica/coleta-diaria' e 'indenizacao/indenizacao-por-evento' "
          f"registrados no pool '{POOL}', e Automation '{AUTOMATION}' criada.")
    print("Veja na UI: http://localhost:4200/deployments")
