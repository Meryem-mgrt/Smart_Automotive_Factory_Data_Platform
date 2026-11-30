# simulator

Simulateur IoT des **27 machines** de l'usine (`L1`, `L2`, `L3`) publiant sur Mosquitto en **MQTT QoS 1**.

## Ce qui est simulé
- Référentiels lus depuis `dbt/seeds/` (`machines.csv`, `sensor_profiles.csv`, `products.csv`, `defect_codes.csv`).
- Calendrier usine `06h00–22h00` (pauses `10h00–10h30` et `18h00–18h30` avec code `S08`, arrêt la nuit).
- Rotation des variantes `BERLINE` / `SUV` toutes les 2 heures simulées.
- Micro-arrêts `S05` (~1/h/machine) et 5 scénarios d'anomalies étiquetées (`temp_drift`, `bearing_wear`, `overcurrent`, `pressure_leak`, `quality_burst`) avec objet `sim` de vérité terrain.

## Variables d'environnement
- `SIM_INTERVAL_SECONDS` (défaut `5`) : pas de télémétrie simulé.
- `SIM_SPEEDUP` (défaut `60`) : accélération temporelle (`60` = 1 h simulée / min).
- `SIM_ANOMALY_RATE` (défaut `0.02`) : probabilité horaire d'anomalie par machine.
- `SIM_SEEDS_DIR` (défaut `/app/seeds`).

## Lancement
```bash
docker compose up -d --build simulator
```
