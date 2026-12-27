BEGIN;

CREATE SCHEMA IF NOT EXISTS governance;
REVOKE ALL ON SCHEMA governance FROM PUBLIC;

CREATE TABLE IF NOT EXISTS governance.dataset_catalog (
    dataset_id text PRIMARY KEY,
    location text NOT NULL,
    source text NOT NULL,
    key_fields text[] NOT NULL CHECK (cardinality(key_fields) > 0),
    transformations text NOT NULL,
    responsible_role text NOT NULL,
    retention_period text NOT NULL,
    retention_status text NOT NULL CHECK (retention_status IN ('effective', 'proposed')),
    retention_notes text NOT NULL
);

REVOKE ALL ON governance.dataset_catalog FROM PUBLIC;

INSERT INTO governance.dataset_catalog (
    dataset_id, location, source, key_fields, transformations, responsible_role,
    retention_period, retention_status, retention_notes
)
VALUES
    (
        'live_telemetry', 'PostgreSQL public.telemetry', 'simulation/load-demo.mjs',
        ARRAY['broadcast_id', 'stream_id', 'elapsed_s'],
        'Insère un relevé par caméra et par seconde, contrôle les plages et ignore les clés déjà enregistrées.',
        'Ingestion, lakehouse et qualité',
        '30 jours après ingestion', 'proposed', 'Aucune expiration des lignes dans PostgreSQL.'
    ),
    (
        'telemetry_cdc', 'Kafka video.public.telemetry', 'WAL de PostgreSQL public.telemetry via Debezium',
        ARRAY['topic', 'partition', 'offset'],
        'Encapsule les changements avec la clé métier et les métadonnées CDC. Une reprise peut répéter des changements.',
        'Ingestion, lakehouse et qualité',
        '7 jours', 'effective', 'retention.ms=604800000 et cleanup.policy=delete, appliqués par segment.'
    ),
    (
        'parquet_history', 'history/ sous la racine du projet', 'simulation/generate_history.py',
        ARRAY['broadcast_id', 'stream_id', 'elapsed_s'],
        'Simule des directs avec des chutes variables et écrit des fichiers Parquet reproductibles.',
        'Ingestion, lakehouse et qualité',
        '90 jours après génération', 'proposed', 'Conservation locale sans suppression automatique.'
    ),
    (
        'bronze_telemetry', 'Volume bronze_data, Delta telemetry', 'Topic video.public.telemetry et fichiers historiques Parquet',
        ARRAY['source', 'topic', 'partition', 'offset', 'broadcast_id', 'stream_id', 'elapsed_s'],
        'Conserve les enveloppes Kafka et les relevés Parquet sérialisés en JSON, avec source et heure d''ingestion. Les clés métier Parquet se trouvent dans raw_value.',
        'Ingestion, lakehouse et qualité',
        '90 jours après ingestion Bronze', 'proposed', 'Les points de reprise évitent le rejeu des entrées traitées. Aucune purge des lignes.'
    ),
    (
        'silver_telemetry', 'Volume bronze_data, Delta silver/telemetry', 'Delta Bronze telemetry',
        ARRAY['broadcast_id', 'stream_id', 'elapsed_s'],
        'Type les mesures, applique Great Expectations et déduplique avec priorité à Kafka, puis au relevé le plus récent.',
        'Ingestion, lakehouse et qualité',
        '90 jours après ingestion Bronze', 'proposed', 'Aucune purge des enregistrements Silver.'
    ),
    (
        'gold_stream_freezes', 'Volume bronze_data, Delta gold/stream_freezes', 'Delta Silver telemetry',
        ARRAY['broadcast_id', 'stream_id', 'priority'],
        'Compte les relevés et les épisodes de gel consécutif et cumule les durées par caméra et priorité.',
        'Analytics et ML',
        'Durée de conservation des relevés Silver associés, cible de 90 jours', 'proposed', 'Le calcul repart de la version disponible de Silver.'
    ),
    (
        'gold_live_freeze_scores', 'Volume bronze_data, Delta gold/live_freeze_scores', 'Kafka telemetry et relevés validés par PostgreSQL public.telemetry',
        ARRAY['broadcast_id', 'stream_id', 'elapsed_s'],
        'Score le risque tous les cinq relevés par caméra et calcule le bilan provisoire. Conserve le run MLflow utilisé.',
        'Analytics et ML',
        '90 jours après le direct', 'proposed', 'Conserve les scores après la clôture. Aucun délai de suppression automatisé.'
    ),
    (
        'published_live_freeze_scores', 'PostgreSQL analytics.live_freeze_scores', 'Delta Gold live_freeze_scores',
        ARRAY['broadcast_id', 'stream_id', 'elapsed_s'],
        'Publie les scores, le franchissement du seuil, les bilans provisoires et leur heure de publication pour Grafana.',
        'Orchestration, visualisation et gouvernance',
        'Durée de conservation de la table Gold live, cible de 90 jours', 'proposed', 'Les clés empêchent les doublons lors des reprises.'
    ),
    (
        'reconciled_stream_freezes', 'PostgreSQL analytics.reconciled_stream_freezes', 'PostgreSQL analytics.live_freeze_scores et analytics.stream_freezes',
        ARRAY['broadcast_id', 'stream_id', 'priority'],
        'Expose le dernier bilan provisoire jusqu''à la publication du bilan batch du direct, puis expose le bilan final.',
        'Analytics et ML',
        'Durée de conservation des tables sources, cible de 90 jours', 'proposed', 'Vue sans copie indépendante.'
    ),
    (
        'published_stream_freezes', 'PostgreSQL analytics.stream_freezes', 'Delta Gold stream_freezes',
        ARRAY['broadcast_id', 'stream_id', 'priority'],
        'Publie un instantané Gold complet en une transaction et mémorise sa version.',
        'Analytics et ML',
        'Durée de conservation des lignes Gold associées, cible de 90 jours', 'proposed', 'La publication remplace les lignes par la version Gold courante.'
    ),
    (
        'published_broadcast_freezes', 'PostgreSQL analytics.broadcast_freezes', 'PostgreSQL analytics.stream_freezes',
        ARRAY['broadcast_id'],
        'Agrège les résultats par direct et convertit les durées de gel de la caméra principale de millisecondes en secondes.',
        'Analytics et ML',
        'Durée de conservation de la table source, cible de 90 jours', 'proposed', 'Vue calculée à la lecture, sans copie ni purge indépendante.'
    ),
    (
        'freeze_training_examples', 'DataFrames Spark temporaires', 'Historique Parquet',
        ARRAY['broadcast_id', 'stream_id', 'elapsed_s'],
        'Construit les variables à partir du présent et du passé et calcule une étiquette sur les 30 secondes suivantes. Sépare les directs entiers entre train et test.',
        'Analytics et ML',
        'Durée du traitement Spark', 'effective', 'Les exemples et prédictions ne sont pas matérialisés en tables.'
    ),
    (
        'mlflow_freeze_runs', 'Volume mlflow_data, expérience telemetry-freeze-30s', 'Entraînement et test Spark MLlib',
        ARRAY['experiment_id', 'run_id'],
        'Enregistre les paramètres, les métriques comparatives, les identifiants du découpage et le modèle Spark.',
        'Analytics et ML',
        '180 jours après l''exécution', 'proposed', 'Aucune suppression planifiée dans MLflow.'
    ),
    (
        'operational_logs', 'Journaux Docker et volume airflow_data', 'Services Docker et tâches Airflow',
        ARRAY['service', 'timestamp', 'dag_id', 'run_id', 'task_id'],
        'Consigne les états, messages techniques et erreurs. Les clés Airflow s''appliquent aux journaux des tâches.',
        'Orchestration, visualisation et gouvernance',
        '30 jours après émission', 'proposed', 'Aucun délai de purge configuré pour ces journaux.'
    )
ON CONFLICT (dataset_id) DO UPDATE SET
    location = EXCLUDED.location,
    source = EXCLUDED.source,
    key_fields = EXCLUDED.key_fields,
    transformations = EXCLUDED.transformations,
    responsible_role = EXCLUDED.responsible_role,
    retention_period = EXCLUDED.retention_period,
    retention_status = EXCLUDED.retention_status,
    retention_notes = EXCLUDED.retention_notes;

COMMIT;
