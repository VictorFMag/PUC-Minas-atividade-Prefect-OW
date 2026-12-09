# Calango Agro: monitoramento climático para seguro paramétrico com Prefect

Atividade 03 da disciplina Orquestração de Workflows do curso de Pós-graduação em Engenharia de Inteligência Artificial e MLOps da Pontifícia Universidade Católica de Minas Gerais (PUC Minas).

## 1. Apresentação

Este projeto substitui o script de coleta climática executado no computador de um analista por dois pipelines orquestrados no Prefect 3.7.6 e executados em containers Docker.

| Pipeline | Deployment | Execução | Responsabilidade |
|---|---|---|---|
| `coleta-climatica` | `coleta-diaria` | Diariamente às 06:00, no fuso America/Sao_Paulo | Consultar o Open-Meteo e o OpenWeatherMap para cada município, comparar as duas fontes e gravar o resultado do dia |
| `indenizacao` | `indenizacao-por-evento` | Sem agendamento próprio; disparado por uma Automation quando a coleta termina com sucesso | Decidir a situação de cada apólice (indenização, alerta, conferência manual ou nenhuma ação) e gravar a decisão |

## 2. Arquitetura

```
             ┌───────────────── scheduler/ (docker-compose.scheduler.yml) ─────────────────┐
             │  calango-postgres (5433)             calango-prefect-server (4200)          │
             │   ├─ banco "prefect"      ◄──────────  API + UI + scheduler + Automations    │
             │   └─ banco "calango_agro" (auditoria)   Secret Block "owm-api-key"           │
             │                                         Variable "calango_ultima_coleta"     │
             └───────────▲─────────────────────────────────────▲──────────────────────────┘
                         │ grava e lê o resultado do dia        │ consulta o work pool "calango-agro"
             ┌───────────┴─────────────────────────────────────┴──────────────────────────┐
             │  docker-compose.worker.yml  →  prefect-worker × N (imagem com flows/)        │
             └─────────────────────────────────────────────────────────────────────────────┘

06:00  coleta-climatica
   leitura do carteira.csv → 20 municípios únicos
   ├─ captura-open-meteo.map(municípios)      ┐ em paralelo, com 3 novas tentativas (5 s, 15 s, 30 s)
   └─ captura-openweathermap.map(municípios)  ┘
   avaliação: ok | suspeito (diferença > 3 °C ou série de chuva inválida) | falha
   gravação no Postgres (coleta_municipio e coleta_execucao) e artifact na interface
   falhas > 20%?  sim → exceção → run Failed → nenhuma ação é disparada
                  não → Variable calango_ultima_coleta = "AAAA-MM-DD" → run Completed
                                   │
                    Automation "Calango - dispara indenização"
                    (evento prefect.flow-run.Completed do flow coleta-climatica)
                                   ▼
        indenizacao: lê a data na Variable → lê a coleta do dia no Postgres
        decide cada apólice → grava decisao_apolice, artifact e log
```

A arquitetura separa a orquestração da execução. O scheduler, composto pelo Prefect server e pelo Postgres, armazena os deployments, os agendamentos, os Blocks, as Variables e o estado das execuções, sem executar o código dos flows. Os workers consultam o work pool `calango-agro` e executam as runs. O código dos flows é copiado para a imagem dos workers.

Estrutura do repositório:

```
prefect-calango-agro/
├── carteira.csv                      # 40 apólices em 20 municípios
├── flows/
│   ├── comum.py                      # leitura da carteira, data de referência e acesso ao banco de auditoria
│   ├── coleta.py                     # flow coleta-climatica
│   └── indenizacao.py                # flow indenizacao
├── deploy.py                         # registro dos dois deployments e da Automation
├── Dockerfile.worker                 # imagem dos workers: Prefect 3.7.6, bibliotecas e flows
├── docker-compose.worker.yml         # workers, escaláveis com --scale
├── requirements.txt
├── scheduler/
│   ├── docker-compose.scheduler.yml  # Postgres, Prefect server e criação do work pool
│   ├── .env                          # credenciais do Postgres local (não contém a API key)
│   └── initdb/01-calango-agro.sql    # criação do banco de auditoria calango_agro
├── evidencias.pdf                    # relatório de evidências no padrão ABNT
└── evidencias-latex/                 # fonte LaTeX (abnTeX2) do relatório
```

## 3. Execução

Pré-requisitos: Docker Desktop em execução e uma API key ativa do OpenWeatherMap. Os comandos devem ser executados a partir da raiz do projeto.

Caso o ambiente do laboratório do Encontro 05 esteja em execução, ele deve ser encerrado antes, pois utiliza a mesma porta 4200.

### 3.1. Iniciar o scheduler

```powershell
cd scheduler
docker compose -f docker-compose.scheduler.yml up -d
docker compose -f docker-compose.scheduler.yml ps -a
cd ..
```

O serviço `calango-prefect-init` deve terminar com status `Exited (0)`, e os serviços `calango-postgres` e `calango-prefect-server` devem estar com status `healthy`. A interface fica disponível em http://localhost:4200.

### 3.2. Cadastrar a API key

A chave não é armazenada em nenhum arquivo do repositório. Na interface do Prefect, acesse Blocks, adicione um Block do tipo Secret com o nome `owm-api-key` e informe a chave como valor.

### 3.3. Construir a imagem e registrar os deployments

```powershell
docker compose -f docker-compose.worker.yml build
docker compose -f docker-compose.worker.yml run --rm prefect-worker python deploy.py
```

O script `deploy.py` é executado dentro da própria imagem dos workers, para que o caminho registrado no deployment (`/opt/prefect`) seja o mesmo utilizado na execução. Ele registra os dois deployments e cria a Automation, e pode ser executado novamente após alterações no código.

### 3.4. Iniciar os workers

```powershell
docker compose -f docker-compose.worker.yml up -d --scale prefect-worker=3
```

### 3.5. Executar a coleta manualmente

A coleta pode ser disparada pela interface, em Deployments, `coleta-diaria`, opção Run e Quick run, ou pelo terminal:

```powershell
docker compose -f docker-compose.worker.yml run --rm prefect-worker prefect deployment run "coleta-climatica/coleta-diaria"
```

Quando a coleta termina com status Completed, a Automation dispara o deployment `indenizacao/indenizacao-por-evento`. Para reprocessar uma data específica, a indenização pode ser executada manualmente com o parâmetro `data_referencia`, no formato `AAAA-MM-DD`.

### 3.6. Consultar a auditoria

```powershell
docker exec -it calango-postgres psql -U calango -d calango_agro
```

```sql
SELECT * FROM coleta_execucao ORDER BY registrado_em DESC;
SELECT data_referencia, municipio, status, motivo, chuva_30d_mm, previsao_7d_mm, temp_open_meteo, temp_owm
  FROM coleta_municipio WHERE data_referencia = CURRENT_DATE;
SELECT apolice, municipio, decisao, valor_indenizacao, motivo
  FROM decisao_apolice WHERE data_referencia = CURRENT_DATE ORDER BY decisao;
```

O banco também pode ser acessado por um cliente gráfico, com host `localhost`, porta `5433`, banco `calango_agro`, usuário `calango` e senha `calango-local`.

### 3.7. Alterações no código

Como o código está dentro da imagem, qualquer alteração nos flows exige a reconstrução da imagem (`build`), a recriação dos workers (`up -d --scale prefect-worker=3`) e uma nova execução do `deploy.py`.

### 3.8. Encerrar o ambiente

Os workers devem ser encerrados antes do scheduler:

```powershell
docker compose -f docker-compose.worker.yml down
docker compose -f scheduler/docker-compose.scheduler.yml down
```

A opção `-v` não deve ser utilizada, pois remove o volume do Postgres e, com ele, o histórico de auditoria, os deployments e o Secret Block.

## 4. Regras de negócio

### 4.1. Coleta

Cada município é consultado uma única vez, ainda que possua várias apólices.

- Open-Meteo: parâmetros `past_days=30`, `forecast_days=7`, `daily=precipitation_sum`, `current=temperature_2m` e `timezone=America/Sao_Paulo`. A soma dos 30 dias anteriores à data de referência corresponde à chuva acumulada, e a soma dos 7 dias a partir da data de referência corresponde à previsão.
- OpenWeatherMap: endpoint `/data/2.5/weather`, com `units=metric`, para a temperatura atual.
- O município é classificado como suspeito quando as temperaturas das duas fontes diferem em mais de 3 °C, ou quando a série de chuva está incompleta ou contém valores nulos ou negativos.
- O município é classificado com falha quando uma das capturas não é concluída após as novas tentativas.
- Se mais de 20% dos municípios apresentarem falha, a coleta grava os dados obtidos com status `falha` e termina com status Failed.

### 4.2. Indenização

| Condição | Decisão |
|---|---|
| Município suspeito, com falha ou sem dados | `conferencia`: a apólice não gera indenização nem alerta |
| Chuva acumulada menor que o limite | `indenizar`: valor segurado multiplicado pelo fator |
| Chuva acumulada entre o limite e 1,2 vez o limite, e previsão de 7 dias inferior a 5 mm | `alerta` |
| Demais casos | `sem_acao` |

## 5. Decisões adotadas para a situação-problema

| Problema | Decisão adotada | Justificativa |
|---|---|---|
| Tempo de execução insuficiente, com consultas sequenciais e meta de 400 municípios | Criação de uma task run por município e por fonte com `.map()`, executadas de forma concorrente pelo task runner do Prefect. Os municípios são deduplicados antes da coleta, de modo que 40 apólices resultam em 20 consultas por fonte. Os workers podem ser escalados com `--scale`. | As consultas são operações de entrada e saída de rede, cujo tempo total diminui com a execução concorrente. A deduplicação evita consultas repetidas. Para 400 municípios, a capacidade pode ser ampliada com mais workers, observando o limite de 60 chamadas por minuto do plano gratuito do OpenWeatherMap, que pode ser controlado por um limite de concorrência global do Prefect. |
| Interrupção de toda a execução por um erro | As tasks de captura têm três novas tentativas automáticas, com intervalos de 5, 15 e 30 segundos. O flow avalia o estado de cada execução em vez de obter diretamente o resultado, de modo que a falha de um município é registrada no log e no banco sem interromper os demais. Se mais de 20% dos municípios falharem, a coleta termina com status Failed. | Falhas pontuais são recuperadas pelas novas tentativas ou isoladas no município afetado. Falhas generalizadas, como indisponibilidade da API ou chave inválida, indicam um problema sistêmico, situação em que o processamento com dados parciais é menos adequado do que a interrupção da coleta. |
| Perda de dados por indisponibilidade do computador do analista | O agendamento é mantido no servidor (cron `0 6 * * *`, fuso America/Sao_Paulo), a execução ocorre em workers Docker configurados com `restart: unless-stopped` e o estado é armazenado no Postgres. | A solução não depende de um computador pessoal. Se os workers estiverem indisponíveis no horário agendado, a run fica com status Late e é executada quando um worker volta a operar. Também é possível reprocessar uma data pela interface. |
| Pagamento indevido causado por estação com defeito | As temperaturas de duas fontes independentes, Open-Meteo e OpenWeatherMap, são comparadas. Divergências superiores a 3 °C, séries de chuva incompletas ou valores nulos ou negativos classificam o município como suspeito. As apólices de municípios suspeitos ou com falha são encaminhadas para conferência manual e não geram indenização nem alerta. | Um sensor com defeito tende a produzir dados incoerentes com os de outra fonte. Nesses casos, o adiamento do pagamento para conferência é preferível ao pagamento de uma indenização indevida. |
| Ausência de comprovação dos dados utilizados | O resultado de cada dia é gravado no banco `calango_agro`, identificado pela data de referência, nas tabelas `coleta_municipio` (valores utilizados e resposta original de cada API, em JSONB), `coleta_execucao` (resumo de cada run) e `decisao_apolice` (decisão, valor e motivo de cada apólice, com o identificador da run). Cada run também publica um artifact na interface do Prefect. | Em caso de contestação, é possível demonstrar quais dados foram utilizados em determinada data, qual foi sua origem e qual regra fundamentou a decisão. O Postgres é acessível a qualquer worker, o que permite que a coleta e a indenização sejam executadas em containers distintos. As Variables do Prefect não seriam adequadas, pois aceitam no máximo 5.000 caracteres. |
| Exposição da chave da API | A chave é armazenada no Secret Block `owm-api-key` e carregada somente em tempo de execução, dentro da task. Nenhum arquivo do repositório contém a chave. Os erros HTTP são tratados sem `raise_for_status()`, e os erros de rede são relançados sem a mensagem original (`raise ... from None`), pois ambas as mensagens incluem a URL com o parâmetro `appid`. | A troca da chave passa a exigir apenas a edição do Block, sem alteração no código. O código pode ser compartilhado sem expor a credencial, e os logs também não a exibem, o que foi verificado em uma execução com a chave ainda não ativada, na qual a API respondeu com erro 401 para todos os municípios. |

### 5.1. Outras decisões de projeto

- Os pipelines não se chamam diretamente. A ligação entre eles é feita apenas pela Automation, que reage ao evento `prefect.flow-run.Completed` do flow `coleta-climatica`. O único dado transmitido é a data de referência, gravada na Variable `calango_ultima_coleta` somente quando a coleta termina com sucesso. Os dados volumosos permanecem no Postgres.
- Antes de calcular as decisões, a indenização verifica na tabela `coleta_execucao` se a coleta da data de referência terminou com sucesso.
- As gravações utilizam `ON CONFLICT ... DO UPDATE` pelas chaves (data, município) e (data, apólice). O reprocessamento de uma data substitui o resultado anterior sem gerar duplicidade.
- O código dos flows está dentro da imagem dos workers, conforme exigido no enunciado, e a Automation é criada pelo `deploy.py`, o que torna o registro reproduzível.

## 6. Evidências

O arquivo `evidencias.pdf`, elaborado no padrão ABNT, reúne as evidências de execução solicitadas: serviços e workers em execução, Secret Block com o valor mascarado, agendamento com fuso horário, coleta com as capturas em paralelo e os municípios suspeitos, Automation e indenização disparada por ela, coleta com falha sem disparo da indenização e resultado gravado para auditoria. O código-fonte do relatório está na pasta `evidencias-latex/`.
