# Test de charge de l’historique

Le 27 décembre 2026, le générateur du projet a produit 7 200 000 relevés simulés pour 100 directs de 7 200 secondes à 10 caméras. Les paramètres étaient `--broadcasts 100 --seconds 7200 --streams 10 --seed 42`. Le jeu porte l’identifiant `history-s42-b100-t7200-c10`.

## Configuration mesurée

- Docker Desktop sous WSL 2 disposait de 12 processeurs logiques et de 5,6 Gio de mémoire. Les services de démonstration continuaient de tourner.
- Chaque job Spark utilisait `local[2]`, soit un pilote local avec deux threads de calcul, et `--driver-memory 1280m`. La configuration fixait `spark.sql.shuffle.partitions=24` et `spark.databricks.delta.snapshotPartitions=8` pour les jobs Delta.
- Bronze utilisait Spark 3.5.5. Le générateur, Silver et Gold utilisaient Spark 3.5.10. La version de Delta Lake était 3.3.2. Le cache des dépendances Delta était déjà disponible.
- Le projet Compose `projet_bigdata_scale_72m_20261227` disposait de son propre réseau, de volumes dédiés pour Parquet et Delta et d’une base PostgreSQL dédiée. Les jobs historiques existants et leurs points de reprise ont été utilisés dans ces volumes isolés.

L’essai mesure une seule exécution locale. La comparaison entre un et deux workers Spark reste à mesurer.

## Résultats

Chaque durée couvre le lancement de la commande Docker Compose jusqu’à la fin du job. Les vérifications de comptage effectuées ensuite, la préparation des volumes et le lancement initial de PostgreSQL sont hors chronométrage.

| Étape | Durée (s) | Résultat vérifié |
| --- | ---: | --- |
| Génération Parquet | 115,16 | 7 200 000 relevés dans 2 fichiers |
| Import Bronze | 126,77 | 7 200 000 relevés dans la version Delta 0 |
| Validation et déduplication Silver | 558,56 | 7 200 000 relevés dans la version Delta 1 après 22 contrôles qualité |
| Agrégation Gold | 114,07 | 1 000 lignes, soit 10 caméras pour chacun des 100 directs. Chaque ligne représente 7 200 relevés, pour un total de 7 200 000. |
| Publication PostgreSQL | — | Étape non lancée. |

Les comptages Parquet, Bronze et Silver utilisent les métadonnées des fichiers Parquet actifs. Le contrôle Gold lit les agrégats de la version Delta 0 et vérifie le nombre de couples direct–caméra et la somme de `readings`. Silver a dû mettre une partie de son cache sur disque et a terminé ses contrôles et son écriture.

Le job Spark Gold a terminé avec un code de sortie `0`. Le processus de vérification a affiché les comptages attendus, puis s’est arrêté pendant sa fermeture avec `terminate called without an active exception`. Le test s’est arrêté à ce point. Le plus grand volume vérifié est de 7 200 000 relevés jusqu’aux agrégats Gold. Une requête a confirmé l’absence de la table de publication dans le PostgreSQL du test.

## Vérification de la démonstration

Dans la base utilisée par Superset, `analytics.broadcast_freezes` contenait toujours 10 s pour `verify-58be67bdc6-baseline` et 0 s pour `verify-58be67bdc6-mitigated`. La vue ne contenait aucun direct du jeu `history-s42-b100-t7200-c10`. Les données du test restent dans les volumes du projet Compose dédié.
