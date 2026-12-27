# Personne 3 — Orchestration, visualisation et gouvernance

Durée proposée de 3 à 4 minutes. Remplacer `[Prénom]` avant la répétition. Préparer Airflow, Grafana et Superset dans trois onglets.

## Texte à dire

Je suis [Prénom]. Dans Airflow, le DAG `telemetry_pipeline` importe d’abord l’historique Parquet et les messages Kafka disponibles dans Bronze. Il vérifie ensuite les données dans Silver, calcule les indicateurs dans Gold et publie le résultat dans PostgreSQL. Les points de reprise mémorisent ce qui a déjà été consommé. Un second DAG lance l’entraînement et l’évaluation avec suivi MLflow. Le calcul des scores live tourne en continu à côté de ces DAG.

*À l’écran, ouvrir le graphe de `telemetry_pipeline` dans Airflow et parcourir les cinq tâches de gauche à droite sur une exécution réussie.*

Grafana sert au suivi du direct. Je sélectionne l’identifiant du replay lancé au début. Les trois panneaux partagent le même axe de temps. Vers la seconde 40, la capacité passe de 12 000 à 6 000 kilobits par seconde. Le tampon de la caméra principale baisse, puis on voit apparaître le gel. Le tableau du risque présente également le score produit par le modèle.

*À l’écran, sélectionner le `Broadcast` noté par la personne 1 dans Grafana. Afficher la chute de capacité, la baisse du tampon et le gel. Si le replay vient de démarrer, revenir à ce graphique après la comparaison Superset.*

Superset répond à la question métier. Sur les deux replays de référence, la caméra principale a gelé **10 secondes sans intervention**. Elle a gelé **0 seconde avec réduction du débit**. Les valeurs viennent de la vue `analytics.broadcast_freezes` alimentée par Gold et le zéro est écrit sur le graphique pour rester visible. La comparaison porte sur nos scénarios simulés.

*À l’écran, ouvrir le tableau « Impact de la réduction du débit sur les gels vidéo » et pointer les deux valeurs.*

Pour la gouvernance, le catalogue recense la source de chaque jeu de données, ses champs clés, les transformations, le rôle responsable et la durée de conservation. Le topic Kafka applique sept jours par segment. Les durées proposées pour les tables et les autres stockages restent documentées dans le catalogue. Les relevés sont fictifs et ne contiennent ni image, ni son, ni identifiant de personne. Les tableaux de bord lisent les données avec des comptes dédiés et les mots de passe sont conservés localement.

Notre démonstration montre qu’une réduction du débit peut protéger la caméra principale lors de la chute de capacité simulée. Le suivi live permet de voir cette chute et le bilan final permet d’en mesurer l’impact.
