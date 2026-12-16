# Télémétrie vidéo

La démo simule trois caméras qui partagent la connexion d'un direct. Delta Bronze reçoit les relevés live depuis Kafka et les relevés historiques depuis des fichiers Parquet.

## Organisation du projet

| Emplacement | Rôle |
| --- | --- |
| [`simulation/`](simulation/) | Génère les scénarios et charge les relevés dans PostgreSQL. |
| [`infra/postgres/`](infra/postgres/) | Schéma de la base `telemetry`. |
| [`infra/debezium/`](infra/debezium/) | Configuration du connecteur PostgreSQL vers Kafka. |
| [`lakehouse/`](lakehouse/) | Traitement Spark et ingestion dans Delta Bronze. |
| `history/` | Fichiers Parquet locaux à importer. Ce dossier est ignoré par Git. |

Le fichier [`compose.yaml`](compose.yaml) démarre les services. Les commandes `node simulate.mjs` et `node load-demo.mjs` sont accessibles à la racine.

## Comparer les scénarios dans PostgreSQL

Ouvre Docker Desktop et lance les commandes depuis la racine du projet, dans PowerShell. Si la base a déjà été initialisée, utilise son mot de passe actuel.

```powershell
$env:POSTGRES_PASSWORD = 'demo-local'
docker compose up -d --wait postgres
node load-demo.mjs baseline batch
node load-demo.mjs mitigated batch
```

Chaque scénario charge 360 relevés. La caméra principale cumule 10 secondes de gel dans `baseline` et 0 dans `mitigated`.

## Vérifier le trajet du direct jusqu'à Bronze

Démarre Kafka et Kafka Connect. Attends que l'API réponde en relançant la deuxième commande si nécessaire.

```powershell
docker compose up -d kafka connect
Invoke-RestMethod -Uri 'http://127.0.0.1:8083/connectors'
```

Enregistre le connecteur et attends que le connecteur et sa tâche passent à l'état `RUNNING`.

```powershell
$connector = 'http://127.0.0.1:8083/connectors/telemetry'
Invoke-RestMethod -Method Put -Uri "$connector/config" -ContentType 'application/json' -InFile '.\infra\debezium\telemetry-connector.json' | Out-Null
Invoke-RestMethod -Uri "$connector/status" | ConvertTo-Json -Depth 5
```

Envoie trois secondes de nouvelles données, puis fais lire les événements Kafka disponibles par Spark. La dernière commande résume le contenu de Bronze.

```powershell
node load-demo.mjs mitigated live 3
docker compose --profile lakehouse run --rm --no-deps bronze /opt/project/bronze.py --available-now
docker compose --profile lakehouse run --rm --no-deps bronze /opt/project/bronze.py --inspect
```

## Importer l'historique dans Bronze

Place les fichiers `.parquet` directement dans le dossier `history/` à la racine du projet. Chaque ligne représente un relevé, avec les mêmes champs que la sortie de `node simulate.mjs`.

Dans PowerShell, avec Docker Desktop prêt et `POSTGRES_PASSWORD` défini dans la session, exécute l'import puis affiche le nombre de lignes par source.

```powershell
docker compose --profile lakehouse run --rm --no-deps bronze /opt/project/bronze.py --parquet
docker compose --profile lakehouse run --rm --no-deps bronze /opt/project/bronze.py --inspect
```

L'import s'arrête après avoir traité les fichiers disponibles. Utilise de nouveaux noms pour les fichiers ajoutés lors de chaque import. Spark mémorise les chemins déjà traités dans le volume `bronze_data`. Les lignes de l'historique portent la source `parquet`, et leurs champs réservés aux métadonnées Kafka restent vides.
