# Power BI — Phase 6 (Smart Factory)

Ce dossier contient le guide de connexion, les mesures DAX prêtes à l'emploi ([dax_measures.dax](dax_measures.dax)), le fichier `.pbix` et les captures des **3 pages de dashboard**.

---

## 1. Connexion à PostgreSQL (`factory_dw`)

1. Ouvrir **Power BI Desktop** → **Obtenir des données** → **Base de données PostgreSQL**.
2. Renseigner :
   - **Serveur** : `localhost:5432`
   - **Base de données** : `factory_dw`
   - **Mode de connectivité** : *Importer* (recommandé pour la rapidité) ou *DirectQuery*.
3. **Authentification (Base de données)** :
   - **Nom d'utilisateur** : `bi_reader`
   - **Mot de passe** : valeur de `READONLY_PASSWORD` dans votre `.env`
4. Sélectionner les tables en lecture seule :
   - **Dimensions (`marts`)** : `dim_machines`, `dim_dates`, `dim_stop_reasons`
   - **Faits & KPI (`marts`)** : `oee_by_machine_shift`, `oee_by_line_day`, `mtbf_mttr_by_machine`, `pareto_stops_by_code`, `pareto_defects_by_code`, `fct_stops`, `fct_production`, `fct_telemetry_5min`
   - **IA (`ml`)** : `machine_health_latest`, `anomaly_scores`, `failure_predictions`
   - **Odoo (`odoo_sync`)** : `maintenance_requests`, `manufacturing_orders`, `shift_reports`

---

## 2. Modèle en étoile (Relations à configurer dans Vue Modèle)

- `dim_machines[machine_id]` (1) → (*) `oee_by_machine_shift[machine_id]`
- `dim_machines[machine_id]` (1) → (*) `mtbf_mttr_by_machine[machine_id]`
- `dim_machines[machine_id]` (1) → (*) `fct_stops[machine_id]`
- `dim_machines[machine_id]` (1) → (*) `fct_production[machine_id]`
- `dim_machines[machine_id]` (1) → (*) `fct_telemetry_5min[machine_id]`
- `dim_machines[machine_id]` (1) → (1) `machine_health_latest[machine_id]`
- `dim_stop_reasons[stop_code]` (1) → (*) `fct_stops[stop_code]`
- `dim_dates[date_day]` (1) → (*) `oee_by_line_day[date_day]`

> **Note fuseau horaire** : tous les horodatages en base sont en UTC (`timestamptz`). Convertissez en heure locale dans Power Query uniquement pour les courbes horaires (`fct_telemetry_5min[bucket_5min]`).

---

## 3. Les 3 pages de dashboard (livrable Phase 6)

### Page 1 — Synthèse Direction & TRS/OEE
- **Cartes KPI** : TRS/OEE Global (`[TRS OEE]`, cible `85 %`), Disponibilité (`[Disponibilite]`), Performance (`[Performance]`), Qualité (`[Qualite]`), Pièces produites (`[Total Pieces]`), Taux de rebut (`[Taux de Rebut]`).
- **Courbe / Histogramme** : `avg_oee` par `date_day` et par `line_id` (`L1`, `L2`, `L3`) depuis `oee_by_line_day`.
- **Comparaison postes** : TRS par `shift_id` (`MATIN` vs `APRES_MIDI`) et segments (`line_id`, `date_day`).

### Page 2 — Maintenance, Fiabilité & IA Prédictive
- **Tableau / Barres** : `mtbf_min` et `mttr_min` par machine (`mtbf_mttr_by_machine`).
- **Graphique Pareto** : `pareto_stops_by_code` (`stop_description` en axe X, `stop_count` en barres, `cum_pct` en courbe).
- **Santé IA des 27 machines** : matrice `machine_health_latest` colorée par `risk_level` (`low`, `medium`, `high`) avec `fail_proba` et `anomalies_last_hour`.
- **Suivi Odoo** : tableau `odoo_sync.maintenance_requests` filtré par `source` (`FAULT` vs `ML`) et `status` (`PENDING`, `PUSHED`, `DONE`).

### Page 3 — Qualité & Capteurs
- **Graphique Pareto Qualité** : `pareto_defects_by_code` (`defect_description`, `scrap_count`, `cum_pct`).
- **Répartition rebuts** : taux de rebut par ligne et par `product_variant` (`BERLINE` vs `SUV` depuis `fct_production`).
- **Courbes capteurs (5 min)** : `avg_temperature_c`, `avg_vibration_mms`, `avg_current_a`, `avg_pressure_bar` (`fct_telemetry_5min`) avec segment par `machine_id` et mise en avant des points où `is_anomaly = TRUE` (`anomaly_scores`).

---

## 4. Livrables à déposer ici
- `powerbi/smart_factory.pbix`
- `powerbi/screenshots/` (captures des 3 pages pour le rapport et la soutenance)
