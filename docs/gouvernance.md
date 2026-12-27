# Gouvernance et vérification avant remise

Vérification du 27 décembre 2026 à partir du cahier des charges du cours, sections 1 à 4, et de la fiche de proposition du projet.

## Catalogue PostgreSQL

La table `governance.dataset_catalog` contient 14 entrées dans la base `telemetry`. Elle documente les sources, les emplacements, les clés, les transformations, les rôles responsables et la conservation des données. Les rôles du catalogue désignent les trois fonctions du cahier des charges. La fiche de contribution doit encore identifier le membre responsable de chaque fonction.

Depuis PowerShell, avec PostgreSQL déjà démarré, applique le script de manière réexécutable et consulte les entrées.

```powershell
$OutputEncoding = [System.Text.UTF8Encoding]::new($false)
Get-Content -Encoding UTF8 -Raw infra/postgres/governance.sql |
  docker exec -i projet_bigdata-postgres-1 psql -X -U postgres -d telemetry -v ON_ERROR_STOP=1
docker exec projet_bigdata-postgres-1 psql -X -U postgres -d telemetry -c "SELECT dataset_id, responsible_role, retention_period, retention_status FROM governance.dataset_catalog ORDER BY dataset_id"
```

Pour afficher l'ensemble des champs, sélectionne toutes les colonnes de la table. Le script réapplique les métadonnées sans supprimer de relevés ni modifier les volumes. [Script du catalogue](../infra/postgres/governance.sql)

## Conservation effective et objectifs proposés

| Périmètre | Durée | État et mécanisme |
| --- | --- | --- |
| Kafka `video.public.telemetry` | 7 jours | En vigueur. La configuration effective du topic a été vérifiée avec `kafka-configs.sh --describe --all`. Elle indique `retention.ms=604800000`, `cleanup.policy=delete` et `retention.bytes=-1`. Kafka expire les segments éligibles après leur rotation. |
| Exemples et prédictions d’entraînement | Durée du job Spark | En vigueur. Ces DataFrames sont temporaires. Les métriques, la liste des directs et le modèle sont enregistrés séparément dans MLflow. |
| Télémétrie source dans PostgreSQL et journaux Docker/Airflow | 30 jours | Proposé. Aucune purge par âge des relevés ou des journaux n’est configurée dans le projet. |
| Historique Parquet, tables Delta et résultats analytiques PostgreSQL | 90 jours | Proposé. Les checkpoints permettent la reprise. Les vues PostgreSQL suivent la durée de leurs tables sources. |
| Expériences et modèles MLflow | 180 jours | Proposé. Aucune suppression par âge n’est planifiée. |

Les périodes proposées et leurs points de départ figurent dans le catalogue. Leur application nécessite une décision sur le sort des données déjà stockées. Aucune purge supplémentaire n’a été activée.

## Accès et secrets

| Surface | Configuration observée |
| --- | --- |
| PostgreSQL | PostgreSQL reste sur le réseau Docker, sans port publié. `postgres` est réservé à l’administration des schémas, du catalogue, des rôles et de la publication CDC. Les services disposent chacun d’un rôle sans privilège de superutilisateur. |
| Simulateur | `telemetry_simulator` peut créer la table temporaire de chargement, insérer les mesures dans `public.telemetry` et lire les colonnes utilisées par la clé et le résumé du replay. |
| Debezium | `telemetry_debezium` lit `public.telemetry` et possède l’attribut `REPLICATION`. Debezium reprend le slot existant et utilise la publication `telemetry_cdc` créée par l’administrateur. La création automatique de publications est désactivée. |
| Publication Gold et Airflow | `telemetry_reporting` et `telemetry_airflow` ont chacun un mot de passe. Ils peuvent remplacer les lignes de `analytics.stream_freezes` et lire ou mettre à jour les colonnes nécessaires de `analytics.gold_publication`. Les tâches Kafka, Parquet et ML manipulent leurs propres stockages. |
| Scoring live | `telemetry_live` lit les mesures dans `public.telemetry`, consulte le dernier score par caméra et écrit les nouveaux scores dans `analytics.live_freeze_scores`. |
| Grafana | Le rôle PostgreSQL `grafana_telemetry` a un droit `SELECT` sur les colonnes nécessaires de `public.telemetry` et sur les deux relations analytiques du tableau de bord de risque. Ses droits dans `analytics` se limitent à l'usage du schéma et à la lecture de `live_freeze_scores` et `reconciled_stream_freezes`. Sur la machine hôte, Grafana écoute sur `127.0.0.1:3000` et admet le rôle applicatif anonyme `Viewer`. |
| Superset et Airflow | Les interfaces écoutent sur `127.0.0.1` et utilisent des comptes administrateurs locaux. Le rôle PostgreSQL `telemetry_superset` lit uniquement `analytics.broadcast_freezes` parmi les relations du projet. Ses transactions sont en lecture seule par défaut. Le schéma du catalogue et sa table sont réservés au rôle qui les installe. |
| Kafka et Connect | Kafka écoute sur le réseau Docker en `PLAINTEXT`. L'API Connect est publiée sur `127.0.0.1:8083`. Le projet ne définit pas de SASL, de TLS, de règles ACL Kafka, ni d'authentification Connect. |
| Delta et MLflow | Les données Delta et les expériences MLflow résident dans des volumes Docker locaux. Leur accès dépend de l'accès à Docker et à la machine hôte. |

Le mot de passe administrateur PostgreSQL et les mots de passe générés par `node infra/postgres/setup-roles.mjs` sont dans le fichier local `.env`, ignoré par Git. Compose transmet à chaque conteneur le mot de passe correspondant à son rôle. La configuration Debezium contient une référence au fournisseur de variables d’environnement. Les valeurs de Grafana sont dans `.env.grafana`, également ignoré. Les mots de passe administrateurs des applications et la clé de chiffrement Superset restent dans leurs volumes Docker. Superset conserve le mot de passe de sa connexion PostgreSQL sous forme chiffrée dans ses métadonnées. Les opérateurs ayant accès à Docker ou à ces fichiers locaux peuvent lire la configuration.

La migration des droits se relance avec `node infra/postgres/setup-roles.mjs` après le démarrage de PostgreSQL. Elle crée les objets et rôles attendus et applique les droits. [SQL des rôles](../infra/postgres/service_roles.sql)

### Vérification après la migration

- Le connecteur Debezium et sa tâche `0` étaient `RUNNING`. PostgreSQL montrait `telemetry_debezium` sur le slot existant `telemetry_cdc`. Kafka a reçu les 15 insertions de `live-mitigated-827e9ea5-2cab-430b-8cfe-68e7b8143bf7`, soit trois caméras sur cinq secondes. Le scoring live a publié un score par caméra.
- Les cinq tâches du run Airflow `governance-dedicated-roles-20261227` ont réussi. La publication PostgreSQL est passée de Gold 5 à Gold 6. Les 79 lignes de l’instantané précédent étaient identiques et trois lignes ont été ajoutées pour le test. Les opérations d’écriture avec le rôle de publication autonome ont aussi réussi dans une transaction annulée après contrôle.
- La requête du graphique Superset a renvoyé 10 s et 0 s avec `telemetry_superset` en lecture seule. Les requêtes enregistrées des panneaux Grafana ont renvoyé les séries du direct baseline et les scores du nouveau replay. La requête PostgreSQL après la publication Gold 6 a confirmé les durées du graphique pour les deux directs de référence.

## Données simulées et confidentialité

Les générateurs créent de toutes pièces les identifiants des directs et des caméras, les temps relatifs et les mesures de capacité, débit, perte, tampon et gel. Un identifiant de direct désigne un replay du simulateur et `cam-1` désigne une caméra fictive. L'heure d'ingestion est un horodatage technique. Le pipeline ne capture ni image, ni audio, ni nom, ni adresse, ni identifiant de spectateur. La télémétrie et les données utilisées pour le modèle ne se rattachent donc à aucune personne. Les comptes d'administration et les traces d'exploitation sont gérés à part.

## Checklist du cahier des charges

| Exigence | État | Vérification ou travail restant |
| --- | --- | --- |
| Sujet, proposition et trinôme | Partiel | Le problème métier, les données réalistes, la cible ML et le choix Lambda figurent dans la fiche. La validation du sujet et l’absence de doublon restent à confirmer. Les scripts de soutenance reprennent les trois rôles du cours. Le groupe doit y renseigner ses prénoms et préparer les fiches de contribution individuelles. |
| Ingestion en flux | Vérifié | PostgreSQL, Debezium et Kafka Connect ont transmis les relevés live. Les vérifications par identifiant ont retrouvé les 360 couples caméra-seconde distincts de chaque replay complet. |
| Bronze, Silver et Great Expectations | Vérifié | Bronze préserve les données brutes, la source et l'heure d'ingestion. Airflow a importé l'historique. Silver a effectué 22 contrôles, typé les champs et fusionné les doublons selon la clé métier. |
| Architecture Lambda et réconciliation dans Gold | Vérifié sur deux replays | La branche live produit le bilan provisoire dans Gold. À la clôture, le résultat batch publié prend la place du provisoire dans la vue de service. La justification et les limites de Lambda restent à présenter dans les livrables. |
| Indicateurs et cube analytique | Vérifié pour la démo | Spark calcule les gels par direct, caméra et priorité. PostgreSQL expose le détail et la vue par direct. Superset lit la durée de gel de la caméra principale et affiche 10 s et 0 s. La priorité caméra est la dimension utilisée dans la démo. |
| Spark MLlib et préparation des variables | Vérifié, délai live à améliorer | La régression logistique et le seuil de tampon ont été évalués sur trois directs réservés au test. La cible exige 1 000 ms de gel cumulé dans les 30 secondes suivantes. La branche live score tous les cinq relevés par caméra. Le premier score d'alerte baseline précède le gel d'une seconde sur le replay, mais sa publication réelle intervient après le début du gel. |
| Airflow et suivi MLflow | Orchestré | `telemetry_pipeline` reprend les checkpoints Parquet et Kafka et publie les métriques validées via Silver et Gold. Le DAG indépendant `telemetry_model_training` entraîne et évalue le modèle puis enregistre les artefacts et métriques dans MLflow. Le service de scoring continu tourne hors des DAG. |
| Restitution métier et monitoring | Vérifié pour la démo | Superset présente la comparaison métier. Grafana visualise le débit, le tampon, le gel, le score de risque et le bilan réconcilié. Le délai de publication des alertes et la recommandation de réduction en direct restent à améliorer. |
| Catalogue, sécurité et confidentialité | Vérifié pour les accès PostgreSQL | Catalogue PostgreSQL renseigné, télémétrie fictive, secrets hors de Git, rôles dédiés par service et tableaux de bord en lecture seule. La conservation Kafka de sept jours est effective. Les autres durées de purge restent proposées. |
| Volumétrie et traitement distribué | Vérifié jusqu’à Gold en local | Le test de charge isolé a traité 7 200 000 relevés sur 100 directs jusqu’aux agrégats Gold avec Spark `local[2]`. L’outil de vérification s’est arrêté après avoir affiché les comptages Gold. La publication à cette échelle et la comparaison entre un et deux workers restent à mesurer. Voir le [test de charge historique](benchmark-historique.md). |
| Dépôt, README, Compose et données | Vérifié | Le dépôt contient la configuration, les commandes de lancement et les générateurs de données. |
| Rapport, support et démonstration finale | À préparer | Restent le rapport de 15 à 20 pages avec schéma d'architecture, les 10 à 15 diapositives, la fiche de contribution individuelle et la répétition de la chaîne complète de l'ingestion au dashboard. |
