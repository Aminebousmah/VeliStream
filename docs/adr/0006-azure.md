# ADR 0006 : Azure, parce que le producteur n'a pas à changer

## Contexte
La chaîne tient sur une machine. Il fallait décrire son passage au cloud sans la réécrire.

## Options
- **Kafka géré** (Confluent, MSK) : le plus fidèle, mais facturé même à vide.
- **Event Hubs** : parle le protocole Kafka dès l'offre Standard.
- **Un service propre à un cloud**, comme Kinesis ou Pub/Sub : client à réécrire.

## Décision
Event Hubs, Data Lake Storage Gen2 et Databricks, décrits dans `infra/azure`. Le producteur tourne dans une Container App à exactement une instance : deux instances appelleraient la source deux fois par minute.

Le code ne change que par des variables d'environnement, qui activent TLS et l'authentification du broker.

## Conséquences
- Le producteur n'a qu'un droit d'envoi. Spark accède au stockage par une identité gérée, sans clé.
- ClickHouse et Grafana n'ont pas d'équivalent dans cette configuration.
- Rien n'a été déployé : la configuration est validée en CI, pas éprouvée.
