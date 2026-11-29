-- Executado pelo postgres na primeira subida (volume novo).
-- Cria o banco de negócio do Calango e as 3 tabelas da captura.
CREATE DATABASE calango;

\connect calango

CREATE TABLE IF NOT EXISTS users (
    id          INTEGER PRIMARY KEY,
    dados       JSONB NOT NULL,
    run_id      TEXT NOT NULL,
    coletado_em TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS products (
    id          INTEGER PRIMARY KEY,
    dados       JSONB NOT NULL,
    run_id      TEXT NOT NULL,
    coletado_em TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS carts (
    id          INTEGER PRIMARY KEY,
    dados       JSONB NOT NULL,
    run_id      TEXT NOT NULL,
    coletado_em TIMESTAMPTZ NOT NULL DEFAULT now()
);
