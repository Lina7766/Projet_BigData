# Télémétrie vidéo

La démo simule trois caméras qui partagent la connexion d'un direct. Delta Bronze reçoit les relevés live depuis Kafka et les relevés historiques depuis des fichiers Parquet.

## Importer l'historique dans Bronze

Place les fichiers `.parquet` directement dans le dossier `history/` à la racine du projet. Chaque ligne représente un relevé, avec les mêmes champs que la sortie de `node simulate.mjs`.

Dans PowerShell, avec Docker Desktop prêt et `POSTGRES_PASSWORD` défini dans la session, exécute l'import puis affiche le nombre de lignes par source.

```powershell
docker compose --profile lakehouse run --rm --no-deps bronze /opt/project/bronze.py --parquet
docker compose --profile lakehouse run --rm --no-deps bronze /opt/project/bronze.py --inspect
```

L'import s'arrête après avoir traité les fichiers disponibles. Utilise de nouveaux noms pour les fichiers ajoutés lors de chaque import. Spark mémorise les chemins déjà traités dans le volume `bronze_data`. Les lignes de l'historique portent la source `parquet`, et leurs champs réservés aux métadonnées Kafka restent vides.
