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

Esta seção relaciona cada problema descrito na situação-problema à decisão de projeto adotada e aos fundamentos que a justificam. As decisões se apoiam em princípios recorrentes na literatura de sistemas distribuídos e de engenharia de dados: paralelismo de tarefas independentes, tolerância a falhas, desacoplamento entre componentes, validação cruzada de fontes, rastreabilidade dos dados e segregação de credenciais.

### 5.1. Tempo de execução insuficiente

Problema: as consultas eram realizadas de forma sequencial, um município por vez, o que inviabiliza a meta de 400 municípios na próxima safra.

Decisão: a captura foi decomposta em uma tarefa por município e por fonte de dados, executadas de forma concorrente por meio do mecanismo de mapeamento do Prefect (`.map()`). Antes da coleta, os municípios são deduplicados, de modo que as 40 apólices da carteira resultam em 20 consultas por fonte. A capacidade de execução pode ser ampliada horizontalmente pelo aumento do número de workers.

Justificativa: as consultas às APIs são independentes entre si e limitadas pela latência de rede, e não pelo processamento local. Nesse tipo de carga, a execução concorrente reduz o tempo total, que deixa de corresponder à soma das latências e passa a se aproximar da latência da consulta mais lenta. A deduplicação elimina trabalho redundante, e a escalabilidade horizontal permite acompanhar o crescimento da carteira sem alteração no código. Como limitação, o plano gratuito do OpenWeatherMap restringe o número de chamadas por minuto, o que, em escala maior, exigiria um controle de concorrência.

### 5.2. Interrupção de toda a execução por um erro

Problema: a falha da API em um único município interrompia o script inteiro, e nenhuma lista era produzida no dia.

Decisão: as tarefas de captura realizam novas tentativas automáticas com intervalos crescentes. O resultado de cada município é avaliado de forma isolada, de modo que uma falha é registrada sem interromper os demais. Foi definido, ainda, um limite de tolerância: se mais de 20% dos municípios falharem, a coleta é encerrada como malsucedida.

Justificativa: a decisão aplica o princípio da tolerância a falhas, que distingue falhas transitórias de falhas sistêmicas. Falhas transitórias, como instabilidades momentâneas de rede, tendem a ser resolvidas por novas tentativas, e o isolamento impede que um erro local se propague para todo o processo. Uma taxa elevada de falhas, por outro lado, indica um problema estrutural, como a indisponibilidade da API ou uma credencial inválida. Nesse cenário, interromper o processamento é mais seguro do que produzir decisões financeiras a partir de dados parciais.

### 5.3. Perda de dados por indisponibilidade do computador do analista

Problema: a coleta dependia do computador de um analista e deixou de ocorrer durante uma semana em que o equipamento esteve desligado.

Decisão: o agendamento passou a ser mantido pelo servidor de orquestração, diariamente às 06:00 no fuso de São Paulo, e a execução foi transferida para workers em containers, com reinício automático. O estado das execuções é persistido em banco de dados.

Justificativa: a decisão elimina um ponto único de falha associado a um equipamento pessoal e separa a responsabilidade de orquestrar da responsabilidade de executar. Como o agendamento e o histórico ficam centralizados, a indisponibilidade temporária de um worker não causa perda silenciosa: a execução permanece pendente e é retomada quando há capacidade disponível, e uma data específica pode ser reprocessada quando necessário.

### 5.4. Pagamento indevido causado por estação com defeito

Problema: uma estação meteorológica com defeito registrou 0 mm de chuva, e a indenização foi paga sem conferência.

Decisão: os dados climáticos passaram a ser obtidos de duas fontes independentes, Open-Meteo e OpenWeatherMap, e confrontados entre si. Divergências de temperatura superiores a 3 °C, séries de chuva incompletas ou valores inválidos classificam o município como suspeito. As apólices de municípios suspeitos ou com falha são encaminhadas para conferência manual e não geram indenização nem alerta.

Justificativa: a decisão aplica a validação cruzada de fontes, prática de qualidade de dados baseada na redundância. Um sensor defeituoso tende a produzir medições incoerentes com as de uma fonte independente, e a divergência funciona como indicador de anomalia. Diante da incerteza, adotou-se uma postura conservadora: o adiamento do pagamento para verificação humana tem custo menor do que o pagamento indevido, que, no seguro paramétrico, dificilmente é revertido.

### 5.5. Ausência de comprovação dos dados utilizados

Problema: um produtor contestou uma indenização negada, e a empresa não conseguiu demonstrar quais dados havia utilizado naquele dia.

Decisão: o resultado de cada dia é armazenado em um banco de auditoria, identificado pela data de referência. São registrados os valores utilizados, a resposta original de cada API, o resumo de cada execução e a decisão tomada para cada apólice, com a regra que a fundamentou e o identificador da execução.

Justificativa: a decisão atende aos requisitos de rastreabilidade e proveniência dos dados, que permitem reconstituir a origem de uma informação e o caminho até a decisão final. Em um produto no qual a indenização é determinada exclusivamente por um índice, essa trilha de auditoria é a principal evidência da empresa em caso de contestação. O armazenamento em um banco acessível a todos os workers também viabiliza a execução da coleta e da indenização em ambientes distintos, o que não seria possível com as Variables do Prefect, limitadas a 5.000 caracteres.

### 5.6. Exposição da chave da API

Problema: a chave da API estava escrita no código, que circulava por e-mail entre a equipe.

Decisão: a chave foi transferida para um repositório de segredos do orquestrador (Secret Block) e passou a ser carregada somente no momento da execução. Nenhum arquivo do projeto contém a credencial, e as mensagens de erro foram tratadas para não reproduzir o endereço da requisição, que incluiria a chave.

Justificativa: a decisão aplica o princípio da segregação entre código e credenciais, recomendado pelas boas práticas de segurança da informação. Mantida fora do código, a credencial não se propaga com ele e pode ser substituída sem alterações no sistema. O tratamento das mensagens de erro reconhece que os registros de execução também são um canal de vazamento, de modo que a proteção do segredo deve abranger todo o seu ciclo de uso, e não apenas o armazenamento. Esse comportamento foi verificado em uma execução real com a chave ainda não ativada, na qual nenhum registro expôs a credencial.

### 5.7. Outras decisões de projeto

- Os pipelines não se chamam diretamente. A ligação entre eles é feita apenas pela Automation, que reage ao evento `prefect.flow-run.Completed` do flow `coleta-climatica`. O único dado transmitido é a data de referência, gravada na Variable `calango_ultima_coleta` somente quando a coleta termina com sucesso. Os dados volumosos permanecem no Postgres.
- Antes de calcular as decisões, a indenização verifica na tabela `coleta_execucao` se a coleta da data de referência terminou com sucesso.
- As gravações utilizam `ON CONFLICT ... DO UPDATE` pelas chaves (data, município) e (data, apólice). O reprocessamento de uma data substitui o resultado anterior sem gerar duplicidade.
- O código dos flows está dentro da imagem dos workers, conforme exigido no enunciado, e a Automation é criada pelo `deploy.py`, o que torna o registro reproduzível.

## 6. Evidências

O arquivo `evidencias.pdf`, elaborado no padrão ABNT, reúne as evidências de execução solicitadas: serviços e workers em execução, Secret Block com o valor mascarado, agendamento com fuso horário, coleta com as capturas em paralelo e os municípios suspeitos, Automation e indenização disparada por ela, coleta com falha sem disparo da indenização e resultado gravado para auditoria. O código-fonte do relatório está na pasta `evidencias-latex/`.
