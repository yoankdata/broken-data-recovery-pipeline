# Broken Data Recovery Pipeline

Ce projet implémente un pipeline de données résilient capable d'ingérer des données "cassées" (champs manquants, types erronés, corruption simulée) et de garantir l'intégrité des données même en cas de crash du processus.

## Objectif

Ingérer un flux de données JSON simulé contenant des erreurs, nettoyer les données valides, rejeter les données invalides avec une explication, et assurer qu'aucune donnée n'est perdue ni dupliquée en cas d'interruption.

## Architecture

![Prefect UI](prefect_ui.png)
*Proof of Reliability : Ingestion quotidienne avec retries, backoff et safe failure.*

Le pipeline est orchestré par **Prefect** et utilise **PostgreSQL** pour le stockage.

1.  **Génération de données** : Un générateur simule des lots de données avec un taux de corruption configurable.
2.  **Ingestion & Routage** :
    *   Chaque ligne est hashée pour garantir l'idempotence.
    *   Les données brutes sont stockées dans `raw_events`.
    *   Les données sont validées.
    *   Les données valides vont dans `clean_events`.
    *   Les données invalides vont dans `rejected_events` avec le motif du rejet.
3.  **Suivi des exécutions** : La table `ingestion_runs` suit l'état de chaque lot (RUNNING, SUCCEEDED, FAILED).

## Stack Technique

*   **Langage** : Python 3.10+
*   **Orchestration** : Prefect
*   **Base de données** : PostgreSQL (via Docker)
*   **Librairies** : `psycopg` (DB), `pydantic` (Validation)

## Installation & Démarrage

### Prérequis

*   Docker & Docker Compose
*   Python 3.10+

### Installation

1.  Cloner le dépôt.
2.  Créer un environnement virtuel et installer les dépendances :
    ```bash
    python -m venv .venv
    .\.venv\Scripts\Activate  # Windows
    pip install -r requirements.txt
    ```
3.  Démarrer la base de données :
    ```bash
    docker-compose up -d
    ```

### Exécution

Lancez le pipeline avec :
```bash
python run_pipeline.py
```

## Règles de Gestion (Data Quality)

*   **Champs obligatoires** : `event_id`, `timestamp`, `sensor_id`, `value`.
*   **Types** : `value` doit être un nombre (int/float).
*   **Valeurs** : `value` doit être comprise entre -50 et 150.
*   **Format de date** : ISO 8601.

Si une règle n'est pas respectée, la ligne est rejetée sans bloquer le reste du lot.

## Crash & Recovery Test — Passed

Le pipeline a été soumis à un test de résilience simulant un crash brutal au milieu du traitement d'un lot.

1.  **Simulation de Crash** : Le pipeline a été configuré pour lever une exception `RuntimeError` après l'insertion de 10 lignes (sur 50).
2.  **Relance** : Le pipeline a été relancé sans modification manuelle des données. Le mécanisme d'idempotence a détecté les lignes déjà insérées.
3.  **Vérification** : Une requête SQL a confirmé l'absence de doublons dans toutes les tables.

**Résultat :**
*   Doublons Raw : **0**
*   Doublons Clean : **0**
*   Doublons Rejected : **0**

L'intégrité des données est garantie.

## Scénarios de Test

*   **Cas nominal** : Ingestion complète, 0 rejets si données propres.
*   **Cas "Dirty Data"** : Taux de corruption élevé -> les tables `clean` et `rejected` se remplissent en conséquence.
*   **(Bonus) Crash Recovery** : Interruption brutale -> Relance -> Pas de doublons, reprise là où ça s'est arrêté.

## Proof of reliability (V1)

### 1) Idempotence (no duplicates)
Run the pipeline multiple times, then execute:
```sql
select
  (select count(*) - count(distinct row_hash) from raw_events) as raw_dupes,
  (select count(*) - count(distinct row_hash) from clean_events) as clean_dupes,
  (select count(*) - count(distinct row_hash) from rejected_events) as rejected_dupes;
```

**Expected:**
*   `raw_dupes = 0`
*   `clean_dupes = 0`
*   `rejected_dupes = 0`

### 2) Dead-letter (no loss, fail loud)
```sql
select reason_code, count(*) as n
from rejected_events
group by reason_code
order by n desc;
```

### 3) Reproducibility (seeded runs)
Set env vars and run:
*   `SEED`
*   `N_ROWS`
*   `CORRUPTION_RATE`

The run stores parameters in `ingestion_runs.error_summary->params`.
