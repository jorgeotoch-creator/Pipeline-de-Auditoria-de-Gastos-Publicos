-- Roda só na primeira inicialização do volume.
-- O banco "airflow" (metadados) já é criado por POSTGRES_DB; aqui criamos o warehouse (Gold).
CREATE DATABASE gastos_publicos;
