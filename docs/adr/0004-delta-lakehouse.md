# ADR 0004 : un second lecteur du flux, avec Spark et Delta Lake

## Contexte
ClickHouse sert les tableaux de bord et répond vite. Mais l'historique long y coûte cher à garder, et ses fichiers ne sont lisibles que par lui. Entraîner un modèle demande un historique ouvert à d'autres outils.

## Options
- **Tout garder dans ClickHouse** : un seul système, mais un format fermé.
- **Exporter ClickHouse chaque nuit** : simple, mais l'historique dépend alors de la base et de ses pannes.
- **Lire le même topic une seconde fois**, avec Spark Structured Streaming, vers des tables Delta.

## Décision
La troisième option. Kafka est fait pour plusieurs lecteurs indépendants. Bronze garde chaque message tel que reçu, silver une ligne par `(station_id, last_reported)`, gold l'occupation par quart d'heure.

Silver s'écrit par `MERGE` sur la clé logique : un lot rejoué après une panne ne change rien.

## Conséquences
- ClickHouse peut tomber sans que le lakehouse le remarque, et l'inverse.
- Les mêmes messages sont stockés deux fois. C'est le prix de l'indépendance.
- La CI publie 3 000 messages dans un vrai Redpanda, relance le job deux fois et compte les lignes.
- Le job n'est pas dans `docker-compose.yml` : Spark doublerait la mémoire demandée par la démonstration. Il se lance à la main.
