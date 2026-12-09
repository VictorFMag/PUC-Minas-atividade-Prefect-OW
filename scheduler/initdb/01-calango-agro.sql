-- Roda só na primeira vez que o volume do Postgres é criado.
-- Banco separado do metadado do Prefect: guarda o resultado de cada dia
-- (coleta por município e decisão por apólice) para auditoria.
-- As tabelas são criadas pelos próprios flows (CREATE TABLE IF NOT EXISTS).
CREATE DATABASE calango_agro;
