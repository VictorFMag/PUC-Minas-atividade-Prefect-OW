-- Executado apenas na criação do volume do Postgres.
-- Cria o banco de auditoria, separado dos metadados do Prefect, que armazena o
-- resultado de cada dia. As tabelas são criadas pelos próprios flows.
CREATE DATABASE calango_agro;
