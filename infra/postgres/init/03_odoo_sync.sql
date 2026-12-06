-- =====================================================================
-- 03_odoo_sync.sql : tables d'échange entre l'entrepôt factory_dw et Odoo (Phase 4)
-- Tout est en CREATE ... IF NOT EXISTS : le script peut être relancé sans risque.
-- Pas de clé étrangère vers ref.* : les référentiels sont créés plus tard par DBT seeds.
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS odoo_sync;  -- au cas où 01_schemas.sql n'aurait pas encore tourné

-- ---------------------------------------------------------------------
-- 1) equipment_map : machine de l'usine <-> équipement Odoo (module Maintenance)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS odoo_sync.equipment_map (
    machine_id          text PRIMARY KEY,               -- identifiant usine, ex. L1-RB03
    odoo_equipment_id   integer NOT NULL UNIQUE,        -- id de maintenance.equipment dans Odoo
    synced_at           timestamptz NOT NULL DEFAULT now()  -- dernière synchronisation
);

-- ---------------------------------------------------------------------
-- 2) production_orders : ordres de fabrication Odoo (mrp.production), lus par Airflow
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS odoo_sync.production_orders (
    odoo_id           integer PRIMARY KEY,              -- id de l'ordre dans Odoo (sert d'upsert)
    name              text NOT NULL,                    -- numéro lisible, ex. WH/MO/00012
    product_name      text,                             -- produit fabriqué
    variant           text CHECK (variant IN ('BERLINE', 'SUV')),  -- variante produite
    line_id           text,                             -- ligne concernée (L1, L2, L3)
    qty_planned       numeric(12, 2),                   -- quantité prévue
    qty_produced      numeric(12, 2) NOT NULL DEFAULT 0,  -- quantité déjà produite
    state             text NOT NULL,                    -- état Odoo : draft, confirmed, progress, done, cancel
    scheduled_start   timestamptz,                      -- début planifié
    date_finished     timestamptz,                      -- fin réelle (NULL si en cours)
    odoo_write_date   timestamptz,                      -- dernière modification côté Odoo (synchro incrémentale)
    synced_at         timestamptz NOT NULL DEFAULT now()  -- dernière lecture par Airflow
);
CREATE INDEX IF NOT EXISTS idx_po_state ON odoo_sync.production_orders (state);

-- ---------------------------------------------------------------------
-- 3) maintenance_requests : demandes à envoyer à Odoo (module Maintenance)
--    source_key = clé d'idempotence : la même panne ne crée jamais 2 demandes.
--    Exemples : 'stop:<stop_id>' pour une panne, 'ml:<id_alerte>' pour une alerte IA.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS odoo_sync.maintenance_requests (
    request_id     bigserial PRIMARY KEY,               -- identifiant interne
    source_key     text NOT NULL UNIQUE,                -- clé d'idempotence (voir plus haut)
    machine_id     text NOT NULL,                       -- machine concernée
    line_id        text,                                -- ligne de la machine
    request_type   text NOT NULL CHECK (request_type IN ('corrective', 'preventive', 'predictive')),
    source         text NOT NULL CHECK (source IN ('FAULT', 'ML', 'MANUAL')),  -- d'où vient la demande
    title          text NOT NULL,                       -- titre de la demande dans Odoo
    description    text,                                -- détails (code d'arrêt, score IA...)
    priority       smallint NOT NULL DEFAULT 1 CHECK (priority BETWEEN 0 AND 3),  -- 0 faible ... 3 urgente (échelle Odoo)
    status         text NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'PUSHED', 'FAILED', 'DONE')),
    odoo_id        integer UNIQUE,                      -- id de maintenance.request une fois créée dans Odoo
    odoo_stage     text,                                -- étape Odoo (Nouvelle demande, En cours, Réparée...)
    error_message  text,                                -- dernière erreur d'envoi, si FAILED
    created_at     timestamptz NOT NULL DEFAULT now(),  -- création côté entrepôt
    pushed_at      timestamptz,                         -- envoi réussi vers Odoo
    closed_at      timestamptz                          -- clôture dans Odoo
);
CREATE INDEX IF NOT EXISTS idx_mr_status ON odoo_sync.maintenance_requests (status);
CREATE INDEX IF NOT EXISTS idx_mr_machine ON odoo_sync.maintenance_requests (machine_id);

-- ---------------------------------------------------------------------
-- 4) shift_reports : bilan de fin de poste par ligne, envoyé à Odoo
--    La clé (jour, poste, ligne) garantit un seul bilan par poste et par ligne (idempotence).
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS odoo_sync.shift_reports (
    date_day          date NOT NULL,                    -- jour de production
    shift_id          text NOT NULL,                    -- MATIN ou APRES_MIDI
    line_id           text NOT NULL,                    -- ligne (L1, L2, L3)
    good_qty          integer NOT NULL DEFAULT 0,       -- pièces bonnes
    scrap_qty         integer NOT NULL DEFAULT 0,       -- pièces rebutées
    oee               numeric(5, 4),                    -- TRS moyen de la ligne sur le poste
    unplanned_stop_s  integer NOT NULL DEFAULT 0,       -- secondes d'arrêts non planifiés
    status            text NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'PUSHED', 'FAILED')),
    odoo_ref          text,                             -- référence créée dans Odoo (ex. nom de l'ordre mis à jour)
    error_message     text,                             -- dernière erreur d'envoi, si FAILED
    created_at        timestamptz NOT NULL DEFAULT now(),  -- création du bilan
    pushed_at         timestamptz,                      -- envoi réussi vers Odoo
    PRIMARY KEY (date_day, shift_id, line_id)           -- un bilan par poste et par ligne
);

-- ---------------------------------------------------------------------
-- Droits : le compte lecture seule (Power BI, chatbot) peut lire ce schéma, s'il existe
-- ---------------------------------------------------------------------
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bi_reader') THEN
        GRANT USAGE ON SCHEMA odoo_sync TO bi_reader;                    -- accès au schéma
        GRANT SELECT ON ALL TABLES IN SCHEMA odoo_sync TO bi_reader;     -- lecture des tables
    END IF;
END
$$;