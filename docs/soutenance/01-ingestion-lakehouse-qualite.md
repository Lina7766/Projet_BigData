# Personne 1 — Ingestion, lakehouse et qualité

Durée proposée de 3 à 4 minutes. Remplacer `[Prénom]` avant la répétition. Ce rôle reprend la section 2 du cahier des charges.

## Texte à dire

Bonjour, je suis [Prénom]. Notre projet répond à une question simple. Quand plusieurs caméras partagent la connexion d’un direct, est-ce que réduire le débit demandé permet d’éviter les gels sur la caméra principale ? Nous comparons deux replays d’une même chute de capacité, avec et sans intervention. Chaque caméra simulée envoie un relevé par seconde avec son débit, l’état de son tampon et le temps pendant lequel l’image a gelé.

Pour l’ingestion en direct, le simulateur écrit les relevés dans PostgreSQL. Debezium lit le journal des transactions et envoie chaque insertion dans le topic `video.public.telemetry`. Un message indique à quel direct, à quelle caméra et à quelle seconde il correspond. Je lance le replay baseline pour que vous puissiez suivre la même caméra dans Grafana à la fin de la présentation.

*À l’écran, lancer `node load-demo.mjs baseline live 120` dans un terminal. Noter le `Broadcast` pour la personne 3. Montrer un relevé déjà reçu par Kafka pour ce direct, avec `broadcast_id`, `stream_id` et `elapsed_s`.*

Nous avons aussi un historique Parquet. Nous avons choisi une architecture Lambda parce que nous voulons calculer un résultat de référence sur cet historique et suivre le direct pendant qu’il se déroule. Dans Delta Lake, Bronze conserve le message brut, sa source et son heure d’ingestion. En Silver, on convertit les mesures en types numériques et Great Expectations vérifie leur cohérence. Par exemple, la perte de paquets doit rester entre zéro et un et le débit reçu ne peut pas dépasser le débit demandé. Puis on garde un seul relevé par direct, caméra et seconde. Cette clé empêche de compter deux fois une mesure si le traitement reprend après un arrêt.

*À l’écran, montrer le succès du contrôle Silver et la clé de déduplication dans le schéma ou le code.*

Pour mesurer la charge, nous avons généré 7,2 millions de relevés, soit 100 directs de deux heures avec dix caméras. Le test a vérifié ce volume jusqu’aux agrégats Gold en Spark local avec deux threads. Il s’est arrêté avant la publication PostgreSQL après un incident de fermeture de l’outil de vérification.

Je passe la parole à [Prénom de la personne 2] pour expliquer comment ces mesures deviennent des indicateurs et une prévision de gel.
