# Personne 2 — Analytics et ML

Durée proposée de 3 à 4 minutes. Remplacer `[Prénom]` avant la répétition. Préparer un résultat MLflow avec les métriques du modèle et du seuil de tampon.

## Texte à dire

Je suis [Prénom]. À partir des relevés validés dans Silver, Spark calcule le nombre d’épisodes de gel et leur durée totale. Des secondes de gel consécutives forment un épisode. Gold conserve le résultat par direct, caméra et priorité. Le tableau métier peut ainsi regarder uniquement la caméra principale, qui représente le flux à l’antenne.

*À l’écran, montrer une ligne de Gold. Pointer le nombre de relevés, le nombre d’épisodes et la durée cumulée en millisecondes.*

Pour anticiper un problème pendant le direct, nous avons entraîné une régression logistique avec Spark MLlib. À chaque seconde, la question est la suivante. Est-ce que cette caméra va cumuler au moins 1 000 millisecondes de gel dans les 30 prochaines secondes ? Le futur sert à déterminer la bonne réponse dans l’historique. Les entrées du modèle sont les données disponibles à l’instant du score, comme le tampon, le débit et la perte de paquets, ainsi que leurs résumés sur les neuf secondes précédentes.

Nous avons séparé les directs entiers pour l’entraînement et le test. Cela évite de mesurer le modèle sur des secondes voisines d’un même direct qu’il a déjà vu. Nous avons aussi testé une règle simple qui déclenche une alerte dès que le tampon passe sous un seuil. Le seuil a été choisi sur l’entraînement, puis les deux méthodes ont été évaluées sur les mêmes directs de test.

*À l’écran, montrer les deux lignes de métriques du run MLflow `1ab15c8fd6d2453682b78c9c3edd80ee`, qui correspond au modèle déployé. Garder ce tableau sous les yeux.*

| Méthode | Précision | Rappel | F1 | Faux positifs |
| --- | ---: | ---: | ---: | ---: |
| Régression logistique Spark MLlib | 85,0 % | 32,7 % | 47,2 % | 18 |
| Seuil de tampon à 200 ms | 11,7 % | 55,8 % | 19,4 % | 1 308 |

Le rappel indique la part des situations de gel à venir détectées. Notre modèle en repère environ un tiers, et la règle du tampon en repère un peu plus de la moitié. La précision indique la part des alertes qui annonçaient effectivement un gel. Elle atteint 85 % pour le modèle, qui a produit 18 fausses alertes sur ce test, contre 1 308 pour la règle. Le F1 résume la précision et le rappel. Il passe de 19,4 % avec la règle à 47,2 % avec le modèle. MLflow conserve les chiffres, la liste des directs de test et le modèle utilisé.

En direct, le score est recalculé toutes les cinq secondes. Dans le replay de mesure, le premier score en alerte correspondait à la seconde 44, une seconde avant le gel simulé. Après optimisation, l’alerte est arrivée dans PostgreSQL environ une seconde après le début du gel. Elle était donc encore tardive en conditions réelles. À la clôture, le résultat batch prend la place du total provisoire dans la vue de restitution, ce qui évite de compter le même gel deux fois.

Je passe la parole à [Prénom de la personne 3] pour montrer comment Airflow lance ces traitements et comment les résultats arrivent dans les tableaux de bord.
