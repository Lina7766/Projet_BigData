# Télémétrie vidéo

La démo simule trois caméras qui partagent la connexion d'un direct. Delta Bronze reçoit les relevés live depuis Kafka et les relevés historiques depuis des fichiers Parquet.

## Organisation du projet

| Emplacement | Rôle |
| --- | --- |
| [`simulation/`](simulation/) | Génère les scénarios et charge les relevés dans PostgreSQL. |
| [`infra/postgres/`](infra/postgres/) | Schéma de la base `telemetry`. |
| [`infra/debezium/`](infra/debezium/) | Configuration du connecteur PostgreSQL vers Kafka. |
| [`lakehouse/`](lakehouse/) | Ingestion dans Delta Bronze, validation dans Silver et agrégats dans Gold. |
| [`reporting/`](reporting/) | Publication des agrégats Gold dans PostgreSQL. |
| `history/` | Fichiers Parquet locaux à importer. Ce dossier est ignoré par Git. |

Le fichier [`compose.yaml`](compose.yaml) démarre les services. Les commandes `node simulate.mjs` et `node load-demo.mjs` sont accessibles à la racine.

## Comparer les scénarios dans PostgreSQL

Ouvre Docker Desktop et lance les commandes depuis la racine du projet, dans PowerShell. Renseigne `POSTGRES_PASSWORD` dans le fichier local `.env`, ignoré par Git. Pour une base existante, conserve son mot de passe actuel. `setup-roles.mjs` installe les schémas et les rôles PostgreSQL, puis ajoute les mots de passe des services à ce fichier. Tu peux relancer ce script sur la base existante.

```powershell
docker compose up -d --wait postgres
node infra/postgres/setup-roles.mjs
node load-demo.mjs baseline batch
node load-demo.mjs mitigated batch
```

Chaque scénario charge 360 relevés. La caméra principale cumule 10 secondes de gel dans `baseline` et 0 dans `mitigated`.

## Vérifier le trajet du direct jusqu'à Bronze

Démarre Kafka et Kafka Connect après avoir configuré les rôles PostgreSQL. Attends que l'API réponde en relançant la deuxième commande si nécessaire.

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

Le générateur crée des directs fictifs avec des chutes de débit de durée et de gravité variables. Chaque ligne représente un relevé avec les mêmes champs que la sortie de `node simulate.mjs`. Spark écrit le résultat en Parquet dans un sous-dossier de `history/`.

Avec Docker Desktop prêt et `POSTGRES_PASSWORD` défini dans PowerShell, génère d'abord un historique de 10 800 relevés (12 directs × 300 secondes × 3 caméras).

```powershell
docker compose --profile lakehouse run --rm --no-deps history
```

Pour générer les 7,2 millions de relevés prévus (100 directs × 7 200 secondes × 10 caméras), utilise cette commande.

```powershell
docker compose --profile lakehouse run --rm --no-deps history /opt/project/generate_history.py --broadcasts 100 --seconds 7200 --streams 10
```

Chaque combinaison de paramètres produit un dossier distinct. Une relance avec les mêmes paramètres réutilise le résultat. Si tu génères les deux volumes, l'import ci-dessous les lira tous les deux.

Le [test de charge historique](docs/benchmark-historique.md) détaille les mesures et la configuration Docker utilisée pour isoler les 7,2 millions de relevés de la démonstration.

Lance ensuite l'import et affiche le nombre de lignes par source.

```powershell
docker compose --profile lakehouse run --rm --no-deps bronze /opt/project/bronze.py --parquet
docker compose --profile lakehouse run --rm --no-deps bronze /opt/project/bronze.py --inspect
```

L'import s'arrête après avoir traité les fichiers disponibles. Utilise de nouveaux noms pour les fichiers ajoutés lors de chaque import. Spark mémorise les chemins déjà traités dans le volume `bronze_data`. Les lignes de l'historique portent la source `parquet`, et leurs champs réservés aux métadonnées Kafka restent vides.

## Valider les relevés dans Silver

Après une ingestion dans Bronze, construis l'image Silver au premier lancement, traite les données disponibles puis affiche le nombre de relevés et de clés distinctes par source.

```powershell
docker compose --profile lakehouse build silver
docker compose --profile lakehouse run --rm silver
docker compose --profile lakehouse run --rm silver /opt/project/silver.py --inspect
```

Spark convertit les mesures en types numériques, puis Great Expectations contrôle les champs obligatoires, les plages et la cohérence entre débit cible et débit reçu. Un lot invalide reste dans Bronze et bloque la publication de ce lot. Le journal indique les contrôles qui ont échoué.

Silver conserve un relevé par triplet `broadcast_id`, `stream_id` et `elapsed_s`. En cas de doublon, Kafka a priorité sur Parquet, puis le traitement retient le relevé le plus récent selon les métadonnées Bronze. Les suppressions et messages de contrôle Kafka restent dans Bronze. Le traitement reprend les nouvelles données à chaque lancement et écrit la table Delta dans `silver/telemetry`, dans le volume `bronze_data`.

## Calculer les indicateurs de gel dans Gold

Après avoir alimenté Silver, lance le calcul et consulte les résultats par caméra et par direct.

```powershell
docker compose --profile lakehouse run --rm gold
docker compose --profile lakehouse run --rm gold /opt/project/gold.py --inspect
```

Un épisode regroupe des secondes consécutives où une caméra signale un gel. Une seconde sans gel ou une mesure manquante sépare deux épisodes. Les durées additionnent les millisecondes réellement signalées. Si la priorité change pendant un épisode, l'épisode est compté dans sa priorité de départ et chaque durée reste attribuée à la priorité du relevé.

Les totaux par direct additionnent les gels des caméras. Le résumé présente aussi les indicateurs des caméras principales pour suivre le flux à l'antenne. Gold publie les agrégats des relevés disponibles dans `gold/stream_freezes`, dans le volume `bronze_data`. Une relance sur la même version de Silver ne republie pas les agrégats.

## Vérifier les deux scénarios de bout en bout

Avec le connecteur Debezium à l'état `RUNNING` et l'image Silver construite, rejoue les deux scénarios complets. Chaque replay dure environ deux minutes et affiche son identifiant de direct.

```powershell
node load-demo.mjs baseline live 120
node load-demo.mjs mitigated live 120
docker compose --profile lakehouse run --rm --no-deps bronze /opt/project/bronze.py --available-now
docker compose --profile lakehouse run --rm silver
docker compose --profile lakehouse run --rm gold
docker compose --profile lakehouse run --rm gold /opt/project/gold.py --inspect
```

Chaque direct doit compter 360 relevés, soit 120 par caméra. Pour la caméra principale, attends-toi à un épisode de 10 secondes dans `baseline` et à 0 épisode dans `mitigated`. Dans le résumé Gold, retrouve les deux lignes à l'aide des identifiants affichés au début des replays.

## Publier Gold dans PostgreSQL

Après le calcul Gold, construis l'image au premier lancement, puis exécute la publication. Le rôle `telemetry_reporting` utilise le mot de passe configuré par `setup-roles.mjs`.

```powershell
docker compose --profile lakehouse build reporting
docker compose --profile lakehouse run --rm reporting
docker compose exec postgres psql -U postgres -d telemetry
```

Le job publie une version complète de Gold en une transaction dans le schéma `analytics`. Une relance sur la même version passe directement à la fin. La table `analytics.stream_freezes` contient le détail par caméra et par priorité. La vue `analytics.broadcast_freezes` fournit le résumé par direct pour Superset.

```sql
SELECT broadcast_id, primary_freeze_events, primary_freeze_seconds
FROM analytics.broadcast_freezes
ORDER BY broadcast_id;
```

## Prédire un gel à 30 secondes

Avec `POSTGRES_PASSWORD` défini dans PowerShell et le jeu Parquet historique par défaut déjà généré, construis l'image, teste les fenêtres de calcul, puis entraîne et évalue le modèle.

```powershell
docker compose --profile lakehouse build freeze-model
docker compose --profile lakehouse run --rm --no-deps freeze-model /opt/model/test_train_freeze.py
docker compose --profile lakehouse run --rm --no-deps freeze-model
```

Le modèle Spark MLlib estime si la caméra cumulera au moins 1 000 ms de gel pendant les 30 secondes qui suivent le relevé. Ses variables utilisent le relevé courant et au plus neuf secondes précédentes. Les relevés sans 30 secondes de suivi sont écartés. Le découpage réserve des directs entiers au test. Le seuil de tampon est choisi sur les directs d'entraînement, puis les deux méthodes sont évaluées sur les mêmes directs de test.

Le script affiche la précision, le rappel, le score F1, le taux de faux positifs et la matrice de confusion. MLflow conserve les résultats, les identifiants des directs du découpage et le modèle Spark dans le volume Docker `mlflow_data`, sous `mlflow/`.

## Comparer les gels dans Superset

Avec PostgreSQL en cours d'exécution et le rôle `telemetry_superset` configuré par `setup-roles.mjs`, démarre Superset.

```powershell
docker compose --profile superset up -d --build --no-deps superset
```

Ouvre le [tableau de bord local](http://127.0.0.1:8088/superset/dashboard/impact-reduction-debit-gels-video/) et connecte-toi avec le compte `admin`. Cette commande copie le mot de passe local dans le presse-papiers.

```powershell
docker compose --profile superset exec -T superset cat /app/superset_home/admin-password | Set-Clipboard
```

Le graphique lit `primary_freeze_seconds` dans `analytics.broadcast_freezes` pour les deux directs de vérification `verify-58be67bdc6-baseline` et `verify-58be67bdc6-mitigated`. Le nom de chaque catégorie inclut la durée calculée par PostgreSQL. Le volume `superset_home` conserve le tableau de bord et ses paramètres locaux.

## Suivre un direct dans Grafana

Avec PostgreSQL déjà démarré, configure le compte de lecture et lance Grafana depuis la racine du projet.

```powershell
node grafana/setup.mjs
```

Grafana est accessible en lecture sur [le tableau de bord local](http://127.0.0.1:3000/d/telemetry-baseline). Le script conserve les secrets locaux dans `.env.grafana`, ignoré par Git.

Lance un direct de référence depuis PowerShell.

```powershell
node load-demo.mjs baseline live 120
```

Dès que les premiers relevés arrivent, actualise la page, sélectionne l'identifiant affiché par le simulateur dans le menu **Direct**, puis garde les cinq dernières minutes dans le sélecteur de temps. Les trois panneaux partagent une chronologie calculée à partir de l'heure du premier relevé et des secondes écoulées. Vers la seconde 40, la capacité passe de 12 000 à 6 000 kb/s. Le tampon se vide, puis des gels apparaissent. Survole un panneau pour repérer le même instant dans les deux autres.

## Noter le risque en direct et clôturer le bilan Gold

Après l'entraînement du modèle et la première publication PostgreSQL, démarre le traitement live. Attends le message `Live Gold stream ready` avant de lancer le replay. Le traitement utilise son propre checkpoint Kafka.

```powershell
docker compose --profile lakehouse up -d --build --no-deps live-gold
docker compose --profile lakehouse logs -f live-gold
```

Dans un autre terminal, lance `node load-demo.mjs baseline live 120` ou `node load-demo.mjs mitigated live 120` et sélectionne l'identifiant affiché dans le [tableau de bord de risque](http://127.0.0.1:3000/d/telemetry-live-risk). Le traitement score chaque cinquième relevé par caméra. Il utilise l'état du tampon, du débit et des pertes à cet instant et sur les neuf secondes précédentes. Il écrit les scores et les cumuls provisoires dans Gold puis les publie dans PostgreSQL. Les points utilisent le temps du replay. Pour mesurer le délai réel de l'alerte, compare `published_at` à l'heure d'ingestion du premier gel.

À la clôture, attends que le bilan provisoire compte 120 relevés par caméra, puis lance Bronze Kafka, Silver, Gold et la publication PostgreSQL comme dans la vérification de bout en bout. Le bilan Grafana lit `analytics.reconciled_stream_freezes`. Dès que le résultat batch d'un direct est publié, cette vue affiche le bilan final et écarte le provisoire de ce direct. L'historique des scores reste consultable. Le traitement batch de cette démo se lance après la clôture du replay.

### Mesure du délai d'alerte

Dans le premier replay baseline, le relevé de la seconde 44 a atteint Kafka environ 0,8 s après son insertion. Son offset est arrivé après la lecture des offsets du lot Spark en cours. Il a attendu environ 8,3 s avant le lot suivant, puis 6,8 s jusqu'à l'écriture Delta et 0,3 s supplémentaires jusqu'à la publication PostgreSQL. L'alerte était disponible pour Grafana 15,2 s après le début du gel.

Le traitement live écrit désormais les petits lots directement dans Delta avec l'identifiant de la requête Spark et le numéro du lot pour rendre les reprises idempotentes. Sur l'unique nouveau replay baseline, avec le même modèle et le même seuil de 50 %, l'écriture Delta du lot de l'alerte a pris 33 ms. PostgreSQL a reçu l'alerte 1,0 s après le début du gel. La première réponse reçue par le navigateur Grafana qui contenait cette alerte est arrivée environ 2 à 3 s après le début du gel, selon l'en-tête HTTP horodaté à la seconde. Le score est resté à 88,9 % à la seconde 44 et le gel a commencé à la seconde 45. Le bilan Gold final confirme 10 s de gel pour la caméra principale.

## Exécuter l'ingestion et le ML avec Airflow

Avec PostgreSQL et Kafka en cours d'exécution, le rôle `telemetry_airflow` configuré par `setup-roles.mjs` et le jeu Parquet dans `history/`, démarre Airflow.

```powershell
docker compose --profile airflow --profile lakehouse up -d --build airflow
```

Ouvre le [DAG telemetry_pipeline](http://127.0.0.1:8080/dags/telemetry_pipeline/grid) et connecte-toi avec le compte local `admin`. Pour copier son mot de passe sans l'afficher, utilise la première commande. La seconde déclenche le DAG.

```powershell
docker exec projet_bigdata-airflow-1 cat /opt/airflow/standalone_admin_password.txt | Set-Clipboard
docker exec projet_bigdata-airflow-1 airflow dags trigger telemetry_pipeline
```

Le DAG se lance à la demande. Il importe les fichiers Parquet dans Bronze puis consomme les messages Kafka disponibles avec `--available-now`. Il valide et déduplique les relevés dans Silver, calcule le bilan dans Gold et le publie dans PostgreSQL pour Superset. Les deux imports reprennent leurs checkpoints existants. Lance le DAG de publication après la clôture des directs.

Le [DAG telemetry_model_training](http://127.0.0.1:8080/dags/telemetry_model_training/grid) entraîne et évalue le modèle sur l'historique Parquet. Il enregistre le modèle et les résultats dans l'expérience MLflow existante. Ce DAG est déclenché séparément et conserve le modèle déjà déployé pour le direct.

```powershell
docker exec projet_bigdata-airflow-1 airflow dags trigger telemetry_model_training
```

Le service continu `live-gold` tourne indépendamment d'Airflow. Lance les commandes manuelles d'import et d'entraînement en dehors des exécutions Airflow correspondantes pour éviter deux traitements sur le même checkpoint ou volume de suivi.

## Gouvernance et vérification du cahier des charges

Le [guide de gouvernance](docs/gouvernance.md) décrit le catalogue PostgreSQL, les accès, le stockage des secrets et les écarts avant remise.

Les scripts de soutenance suivent la répartition du trinôme. [Ingestion, lakehouse et qualité](docs/soutenance/01-ingestion-lakehouse-qualite.md), [Analytics et ML](docs/soutenance/02-analytics-ml.md), [Orchestration, visualisation et gouvernance](docs/soutenance/03-orchestration-visualisation-gouvernance.md).
