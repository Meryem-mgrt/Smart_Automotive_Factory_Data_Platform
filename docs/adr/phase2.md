# Phase 2 — Simulation des machines et ingestion des données

## Ce qui a été ajouté
- `simulator/` : programme Python qui simule les 27 machines et publie des messages sur MQTT.
- `api/` : FastAPI qui s'abonne à MQTT, valide chaque message et l'écrit dans PostgreSQL (couche `raw`).
- `docker-compose.yml` : deux nouveaux services, `api` et `simulator`.

## Le trajet d'un message
```
simulator ──MQTT (QoS 1)──> Mosquitto ──> api (validation Pydantic) ──> raw.* (PostgreSQL)
                                              └─ message invalide ──> raw.rejected_messages
```

## Les 4 types de messages (topic `usine/{ligne}/{machine}/{type}`)
| Type | Quand | Contenu principal |
| --- | --- | --- |
| `telemetry` | toutes les 5 s simulées | `mesures` (température, vibration, courant, pression), `cadence`, `etat`, `sim` |
| `state` | à chaque changement d'état | `etat` (RUN, IDLE, STOP, FAULT), `code_arret` (S01...S08) |
| `production` | à chaque pièce terminée | `variante`, `resultat` (BON ou REBUT), `code_defaut` |
| `alarm` | quand une mesure sort de sa plage | `gravite` (WARNING, CRITICAL), `code_alarme` |

## Ce que simule le programme
- **Calendrier** : usine ouverte de 06h à 22h (heure locale), pauses de 10h00 à 10h30 et de 18h00 à 18h30 (arrêt planifié S08). Fermée la nuit : plus de télémétrie.
- **Production** : chaque machine termine une pièce toutes les 45 à 62 secondes (cycle théorique de `machines.csv` + 0 à 12 % de perte), avec 1 à 2,5 % de rebuts selon la ligne. La variante change toutes les 2 heures (BERLINE, SUV).
- **Micro-arrêts** (S05) : environ un par heure et par machine, 30 à 120 secondes.
- **Anomalies injectées** (paramètre `SIM_ANOMALY_RATE`) :

| Scénario | Ce qui dérive | Fin du scénario |
| --- | --- | --- |
| `temp_drift` | la température monte pendant 20 à 60 min | panne électrique (S02) de 10 à 40 min |
| `bearing_wear` | la vibration monte | panne mécanique (S01) |
| `overcurrent` | le courant monte | panne électrique (S02) |
| `pressure_leak` | la pression baisse | panne mécanique (S01) |
| rafale de rebuts | 30 % de rebuts pendant 15 à 30 min | retour à la normale (aucune panne) |

- **Vérité terrain** : chaque message de télémétrie contient un objet `sim` (`scenario`, `phase`, `minutes_to_fault`, `quality_burst`). Il sert à entraîner et à évaluer les modèles d'IA de la Phase 5. Il n'y aura aucune triche : les modèles n'utiliseront pas ce champ comme entrée.

## Accélérer le temps
En temps réel, il faut une journée pour obtenir une journée de données. Avec `SIM_SPEEDUP=60` dans `.env`, une heure d'usine passe en une minute. Les messages gardent toujours 5 secondes simulées d'écart, mais leur horodatage avance plus vite que l'heure réelle.

## Endpoints de l'API (http://localhost:8000/docs)
| Endpoint | Rôle |
| --- | --- |
| `GET /health` | base de données, broker MQTT, taille de la file d'attente |
| `GET /machines` | les 27 machines |
| `GET /measures/latest?machine_id=L1-RB03` | dernières mesures d'une machine |
| `GET /stats` | nombre de lignes dans chaque table `raw` |

## Garanties de l'ingestion
- Un message reçu deux fois n'est enregistré qu'une fois (`message_id` unique + `ON CONFLICT DO NOTHING`).
- Un message invalide n'est jamais perdu : il est enregistré dans `raw.rejected_messages` avec la raison.
- Si l'API est arrêtée un moment, Mosquitto garde les messages (session persistante) et les lui renvoie à son retour.
- Les messages sont écrits par paquets (jusqu'à 1000) pour que PostgreSQL suive même avec le temps accéléré.
