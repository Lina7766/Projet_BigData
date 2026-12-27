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

- Le topic `video.public.telemetry` utilise une rétention de **7 jours** (`retention.ms=604800000`, `cleanup.policy=delete`). Kafka expire les segments éligibles au fil de la rotation.
- Les exemples d'entraînement et les prédictions restent dans les DataFrames pendant le traitement Spark. MLflow conserve les métriques, le découpage et le modèle.
- La politique proposée fixe **30 jours** pour les relevés source PostgreSQL et les journaux d'exploitation, **90 jours** pour l'historique et les couches de données, et **180 jours** pour les expériences et modèles MLflow. Les périodes proposées figurent dans le catalogue avec leur point de départ.
- Les six services observés utilisent le pilote Docker `json-file` sans limites `max-size` ou `max-file` renseignées. Le projet ne planifie aucune suppression par âge pour Docker, Airflow ou MLflow. Les checkpoints Delta suivent la progression des traitements. Ils ne mettent pas en œuvre la politique de conservation des lignes.

## Accès et secrets

| Surface | Configuration observée |
| --- | --- |
| PostgreSQL et traitements | PostgreSQL reste sur le réseau Docker, sans port publié. Le simulateur, Debezium, la publication Gold et la connexion Superset utilisent le rôle de développement `postgres`, qui est superutilisateur. La connexion Superset ouvre ses transactions en lecture seule par défaut. Cette option ne retire pas les privilèges du rôle. |
| Grafana | Le rôle PostgreSQL `grafana_telemetry` a un droit `SELECT` sur les colonnes nécessaires de `public.telemetry` et sur les deux relations analytiques du tableau de bord de risque. Ses droits dans `analytics` se limitent à l'usage du schéma et à la lecture de `live_freeze_scores` et `reconciled_stream_freezes`. Sur la machine hôte, Grafana écoute sur `127.0.0.1:3000` et admet le rôle applicatif anonyme `Viewer`. |
| Superset et Airflow | Les interfaces écoutent sur `127.0.0.1` et utilisent des comptes administrateurs locaux. Le catalogue est détenu par le rôle qui l'installe et la migration retire les droits de `PUBLIC` sur le schéma et sa table. |
| Kafka et Connect | Kafka écoute sur le réseau Docker en `PLAINTEXT`. L'API Connect est publiée sur `127.0.0.1:8083`. Le projet ne définit pas de SASL, de TLS, de règles ACL Kafka, ni d'authentification Connect. |
| Delta et MLflow | Les données Delta et les expériences MLflow résident dans des volumes Docker locaux. Leur accès dépend de l'accès à Docker et à la machine hôte. |

`POSTGRES_PASSWORD` est fourni à Docker Compose par l'environnement local. Le JSON de Debezium utilise le fournisseur de variables d'environnement et contient une référence au secret. Les valeurs de Grafana sont dans `.env.grafana`, exclu de Git. Les mots de passe administrateurs et la clé de chiffrement Superset restent dans les volumes Docker. Superset conserve le mot de passe de sa connexion à PostgreSQL sous forme chiffrée dans ses métadonnées. Les opérateurs ayant accès à Docker peuvent lire la configuration et les volumes locaux. Les journaux de démarrage et les exports doivent rester locaux.

Le durcissement restant consiste à attribuer un rôle PostgreSQL séparé à chaque service, à limiter Superset à la vue analytique et à appliquer les durées de rétention proposées. Le catalogue documente ces écarts sans modifier les droits des services en place.

## Données simulées et confidentialité

Les générateurs créent de toutes pièces les identifiants des directs et des caméras, les temps relatifs et les mesures de capacité, débit, perte, tampon et gel. Un identifiant de direct désigne un replay du simulateur et `cam-1` désigne une caméra fictive. L'heure d'ingestion est un horodatage technique. Le pipeline ne capture ni image, ni audio, ni nom, ni adresse, ni identifiant de spectateur. La télémétrie et les données utilisées pour le modèle ne se rattachent donc à aucune personne. Les comptes d'administration et les traces d'exploitation sont gérés à part.

## Checklist du cahier des charges

| Exigence | État | Vérification ou travail restant |
| --- | --- | --- |
| Sujet, proposition et trinôme | Partiel | Le problème métier, les données réalistes, la cible ML et le choix Lambda figurent dans la fiche. La validation du sujet et l'absence de doublon avec un autre groupe restent à confirmer. La fiche actuelle répartit les tâches sur deux rôles. Il reste à attribuer les trois rôles du cours et à préparer les fiches de contribution individuelles. |
| Ingestion en flux | Vérifié | PostgreSQL, Debezium et Kafka Connect ont transmis les relevés live. Les vérifications par identifiant ont retrouvé les 360 couples caméra-seconde distincts de chaque replay complet. |
| Bronze, Silver et Great Expectations | Vérifié | Bronze préserve les données brutes, la source et l'heure d'ingestion. Airflow a importé l'historique. Silver a effectué 22 contrôles, typé les champs et fusionné les doublons selon la clé métier. |
| Architecture Lambda et réconciliation dans Gold | Vérifié sur deux replays | La branche live produit le bilan provisoire dans Gold. À la clôture, le résultat batch publié prend la place du provisoire dans la vue de service. La justification et les limites de Lambda restent à présenter dans les livrables. |
| Indicateurs et cube analytique | Vérifié pour la démo | Spark calcule les gels par direct, caméra et priorité. PostgreSQL expose le détail et la vue par direct. Superset lit la durée de gel de la caméra principale et affiche 10 s et 0 s. La priorité caméra est la dimension utilisée dans la démo. |
| Spark MLlib et préparation des variables | Vérifié, délai live à améliorer | La régression logistique et le seuil de tampon ont été évalués sur trois directs réservés au test. La cible exige 1 000 ms de gel cumulé dans les 30 secondes suivantes. La branche live score tous les cinq relevés par caméra. Le premier score d'alerte baseline précède le gel d'une seconde sur le replay, mais sa publication réelle intervient après le début du gel. |
| Airflow et suivi MLflow | Orchestré | `telemetry_pipeline` reprend les checkpoints Parquet et Kafka et publie les métriques validées via Silver et Gold. Le DAG indépendant `telemetry_model_training` entraîne et évalue le modèle puis enregistre les artefacts et métriques dans MLflow. Le service de scoring continu tourne hors des DAG. |
| Restitution métier et monitoring | Vérifié pour la démo | Superset présente la comparaison métier. Grafana visualise le débit, le tampon, le gel, le score de risque et le bilan réconcilié. Le délai de publication des alertes et la recommandation de réduction en direct restent à améliorer. |
| Catalogue, sécurité et confidentialité | Partiel | Catalogue PostgreSQL renseigné, télémétrie fictive, secrets hors de Git et compte Grafana en lecture seule. Il reste à séparer les comptes PostgreSQL des autres services et à automatiser la conservation, notamment celle des journaux. |
| Volumétrie et traitement distribué | Vérifié jusqu’à Gold en local | Le test de charge isolé a traité 7 200 000 relevés sur 100 directs jusqu’aux agrégats Gold avec Spark `local[2]`. L’outil de vérification s’est arrêté après avoir affiché les comptages Gold. La publication à cette échelle et la comparaison entre un et deux workers restent à mesurer. Voir le [test de charge historique](benchmark-historique.md). |
| Dépôt, README, Compose et données | Vérifié | Le dépôt contient la configuration, les commandes de lancement et les générateurs de données. |
| Rapport, support et démonstration finale | À préparer | Restent le rapport de 15 à 20 pages avec schéma d'architecture, les 10 à 15 diapositives, la fiche de contribution individuelle et la répétition de la chaîne complète de l'ingestion au dashboard. |
