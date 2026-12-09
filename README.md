# Calango Agro: monitoramento climático para seguro paramétrico (Prefect)

Atividade 03 da disciplina Orquestração de Workflows (PUC Minas, Pós em Engenharia de IA e MLOps).

O projeto troca o script que rodava no notebook do analista por dois pipelines no Prefect 3.7.6, executados em Docker:

| Pipeline | Deployment | Quando roda | O que faz |
|---|---|---|---|
| `coleta-climatica` | `coleta-diaria` | todo dia às **06:00, America/Sao_Paulo** | Consulta o Open-Meteo e o OpenWeatherMap de cada município, compara as duas fontes e grava o resultado do dia |
| `indenizacao` | `indenizacao-por-evento` | **não tem agendamento.** É disparado pela Automation quando a coleta termina Completed | Decide cada apólice (indenizar, alerta, conferência ou sem ação) e grava a decisão |

---

## 1. Arquitetura

```
             ┌───────────────── scheduler/ (docker-compose.scheduler.yml) ─────────────────┐
             │  calango-postgres (5433)             calango-prefect-server (4200)          │
             │   ├─ banco "prefect"      ◄──────────  API + UI + scheduler + Automations    │
             │   └─ banco "calango_agro" (auditoria)   Secret Block "owm-api-key"           │
             │                                         Variable "calango_ultima_coleta"     │
             └───────────▲─────────────────────────────────────▲──────────────────────────┘
                         │ grava/lê o resultado do dia          │ polling do work pool "calango-agro"
             ┌───────────┴─────────────────────────────────────┴──────────────────────────┐
             │  docker-compose.worker.yml  →  prefect-worker × N (imagem com flows/)        │
             └─────────────────────────────────────────────────────────────────────────────┘

06:00  coleta-climatica
   ler carteira.csv → 20 municípios únicos
   ├─ captura-open-meteo.map(municípios)      ┐ em paralelo, com retries (3x: 5s, 15s, 30s)
   └─ captura-openweathermap.map(municípios)  ┘
   avaliar: ok | suspeito (|ΔT| > 3 °C ou série de chuva inválida) | falha
   gravar no Postgres (coleta_municipio + coleta_execucao) + artifact na UI
   falhas > 20%?  sim → raise → run Failed → nada é disparado
                  não → Variable calango_ultima_coleta = "AAAA-MM-DD" → run Completed
                                   │
                    Automation "Calango - dispara indenização"
                    (evento prefect.flow-run.Completed do flow coleta-climatica)
                                   ▼
        indenizacao: lê a data da Variable → lê a coleta do dia no Postgres
        decide cada apólice → grava decisao_apolice + artifact + log
```

**Arquivos**

```
prefect-calango-agro/
├── carteira.csv                      # 40 apólices em 20 municípios
├── flows/
│   ├── comum.py                      # carteira, data em SP, acesso ao banco de auditoria
│   ├── coleta.py                     # flow coleta-climatica
│   └── indenizacao.py                # flow indenizacao
├── deploy.py                         # 2 deployments + Automation (idempotente)
├── Dockerfile.worker                 # Prefect 3.7.6 + libs + flows (código na imagem)
├── docker-compose.worker.yml         # workers (escala com --scale)
├── requirements.txt
└── scheduler/
    ├── docker-compose.scheduler.yml  # postgres + prefect-server + prefect-init (pool)
    ├── .env                          # credenciais do Postgres local (não há API key aqui)
    └── initdb/01-calango-agro.sql    # cria o banco de auditoria calango_agro
```

---

## 2. Como subir e executar

Pré-requisitos: Docker Desktop aberto e uma API key do OpenWeatherMap. Os comandos partem da raiz do projeto.

> Se o ambiente do laboratório do Encontro 05 ainda estiver no ar, desligue antes, porque ele usa a mesma porta 4200: `docker compose -f docker-compose.scheduler.yml down` na pasta do lab.

**1. Scheduler (Postgres, server e work pool)**

```powershell
cd scheduler
docker compose -f docker-compose.scheduler.yml up -d
docker compose -f docker-compose.scheduler.yml ps -a   # init Exited (0); postgres e server healthy
cd ..
```

A UI fica em http://localhost:4200, e o pool `calango-agro` aparece em Work Pools.

**2. Secret Block com a API key.** Ela não fica em nenhum arquivo do repositório.

Pela UI: **Blocks › + › Secret**, com Block Name = `owm-api-key` e Value = a sua chave.

**3. Imagem, deployments e Automation**

```powershell
docker compose -f docker-compose.worker.yml build
docker compose -f docker-compose.worker.yml run --rm prefect-worker python deploy.py
```

**4. Workers**

```powershell
docker compose -f docker-compose.worker.yml up -d --scale prefect-worker=3
```

**5. Executar sem esperar as 06:00.** Na UI: Deployments › `coleta-diaria` › Run › Quick run. Pelo terminal, com um Prefect 3.7.6 apontando para o server:

```powershell
prefect deployment run "coleta-climatica/coleta-diaria"
```

Quando a coleta termina Completed, a Automation dispara `indenizacao/indenizacao-por-evento`. Para reprocessar um dia específico, rode a indenização manualmente com o parâmetro `data_referencia` (`AAAA-MM-DD`).

**6. Consultar a auditoria**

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

**Mudou o código?** Rode `build`, `up -d --scale prefect-worker=3` e o `deploy.py` de novo. O código fica dentro da imagem, como pede o enunciado.

**Desligar**: primeiro os workers (`docker compose -f docker-compose.worker.yml down`), depois o scheduler (`cd scheduler; docker compose -f docker-compose.scheduler.yml down`). Não use `-v`, porque isso apaga o histórico de auditoria.

---

## 3. Regras de negócio

**Coleta (por município, cada um consultado uma vez só):**
- **Open-Meteo**: `past_days=30`, `forecast_days=7`, `daily=precipitation_sum`, `current=temperature_2m` e `timezone=America/Sao_Paulo`. Os dias anteriores a hoje (30) somam a chuva acumulada. De hoje até hoje+6 (7 dias) somam a previsão.
- **OpenWeatherMap**: `/data/2.5/weather`, com `units=metric`, devolve a temperatura atual.
- O município fica **suspeito** quando as temperaturas das duas fontes diferem em mais de 3 °C. Também fica suspeito quando a série de chuva vem incompleta ou com valor nulo ou negativo.
- O município fica com **falha** quando alguma das duas capturas falha depois dos retries.
- Se **mais de 20%** dos municípios falharem, a coleta grava o que conseguiu (status `falha`) e termina **Failed**.

**Indenização (por apólice):**

| Condição | Decisão |
|---|---|
| Município suspeito, com falha ou sem dado | `conferencia`: não indeniza nem alerta |
| acumulado < limite | `indenizar`: valor_segurado × fator |
| limite ≤ acumulado ≤ 1,2 × limite **e** previsão 7d < 5 mm | `alerta` |
| demais casos | `sem_acao` |

---

## 4. Situação-problema: decisão tomada e por quê

| Problema | Decisão | Por quê |
|---|---|---|
| **Não termina a tempo** (consulta um município por vez; meta de 400) | Uma task run por município e por fonte, com `.map()`, executadas em concorrência pelo task runner do Prefect. Os municípios são deduplicados antes da coleta (40 apólices viram 20 consultas). Os workers escalam com `--scale` | As chamadas são I/O de rede, então threads concorrentes reduzem o tempo de forma quase linear. A deduplicação evita consultas repetidas. Para 400 municípios, basta subir mais workers e ajustar a concorrência, respeitando o limite do plano gratuito do OWM (60 chamadas/min), por exemplo com um *global concurrency limit* do Prefect |
| **Um erro para tudo** | Retries automáticos nas tasks de captura (3 tentativas: 5s, 15s, 30s). O flow lê o **estado** de cada future em vez de `.result()`, então a falha de um município fica registrada (`FALHA <município>: <motivo>` no log e `status='falha'` no banco) e não derruba os demais. Acima de 20% de falhas, o flow termina Failed | Falha pontual é recuperada pelo retry ou isolada no município. Falha generalizada (API fora do ar, chave inválida) indica um problema sistêmico, e nesse caso pagar com base em dados parciais seria pior do que não rodar |
| **Dados perdidos** (notebook desligado) | O agendamento fica no **server** (Cron `0 6 * * *`, America/Sao_Paulo), a execução fica em workers Docker com `restart: unless-stopped`, e o estado mora no Postgres | Nenhuma peça depende de uma máquina pessoal. Se os workers ficarem fora do ar, a run fica Late e é executada quando um worker volta. Também é possível reprocessar um dia pela UI |
| **Pagamento indevido** (estação com 0 mm) | Conferência cruzada de duas fontes independentes (Open-Meteo e OWM). Divergência > 3 °C, série de chuva incompleta ou valor nulo/negativo marcam o município como suspeito. Apólices de município suspeito ou com falha vão para **conferência manual**: não geram indenização nem alerta | Um sensor com defeito costuma produzir dados incoerentes com a outra fonte. Nesses casos a empresa prefere atrasar o pagamento para conferência a pagar uma indenização errada |
| **Sem prova** | Cada dia fica gravado no banco `calango_agro`, chaveado pela data de referência: `coleta_municipio` (valores usados **e a resposta bruta de cada API** em JSONB), `coleta_execucao` (resumo de cada run) e `decisao_apolice` (decisão, valor e motivo de cada apólice, com o `flow_run_id`). Cada run também publica um artifact Markdown na UI | Se um produtor contestar, a empresa mostra exatamente quais números foram usados naquele dia, de qual fonte, e qual regra levou à decisão. O Postgres é acessível a qualquer worker, então coleta e indenização podem rodar em containers ou máquinas diferentes. Uma Variable não serviria, porque aceita só 5.000 caracteres |
| **Chave exposta** | A API key fica no **Secret Block `owm-api-key`** e é carregada só em runtime, dentro da task. Nenhum arquivo do repositório contém a chave. Os erros HTTP são tratados sem `raise_for_status()`, e os erros de rede são relançados sem a mensagem original (`raise ... from None`), porque as duas mensagens incluem a URL com `appid=` | Trocar a chave passa a ser uma edição do Block, sem mexer no código. O código pode circular, porque não carrega a chave, e os logs também não a expõem (testado com uma chave inválida: a string da chave não aparece em nenhuma linha de log) |

**Outras decisões de projeto**
- **Os pipelines não se chamam.** A ligação entre eles é só a Automation, que reage ao evento `prefect.flow-run.Completed` do flow `coleta-climatica`. O único dado que passa de um para o outro é a data de referência, na Variable `calango_ultima_coleta`, gravada apenas quando a coleta tem sucesso. Os dados volumosos ficam no Postgres.
- **A indenização confere de novo.** Antes de calcular, ela verifica em `coleta_execucao` se a coleta daquela data terminou com sucesso.
- **Gravação idempotente.** Os registros usam `ON CONFLICT ... DO UPDATE` por (data, município) e (data, apólice). Reprocessar um dia sobrescreve o resultado dele, sem duplicar.
- **Código dentro da imagem**, como o enunciado exige. O `deploy.py` roda dentro da própria imagem para que o caminho registrado (`/opt/prefect`) seja o mesmo que os workers usam. Ele cria a Automation por código, e por isso o deploy pode ser repetido.

---

## 5. Evidências

O arquivo `evidencias.pdf` reúne os prints: serviços e workers Online, Secret mascarado, agendamento com timezone, run da coleta em paralelo com suspeitos e falhas, Automation e indenização disparada, coleta com falha sem indenização, e consulta à auditoria no Postgres.
