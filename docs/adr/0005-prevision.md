# ADR 0005 : prévoir les stations vides, sans brancher le modèle au flux

## Contexte
Savoir qu'une station est vide aide peu. Savoir qu'elle le sera dans une heure permet de partir ailleurs. Deux heures de collecte ne suffisent pas pour apprendre cela.

## Options
- **Attendre des mois de collecte** : fidèle au flux, mais rien à montrer avant longtemps.
- **Simuler un historique** : le modèle réapprendrait les règles du simulateur.
- **Partir d'un historique public** : 11 millions de relevés réels, environ un toutes les 17 minutes, de novembre 2020 à avril 2021.

## Décision
L'historique public, un LightGBM calibré, et trois références simples. Le découpage suit le temps : apprentissage jusqu'au 14 mars 2021, réglage jusqu'au 26, puis jugement sur les deux dernières semaines.

Prévoir qu'une station déjà vide le restera est facile. Le résultat mis en avant porte donc sur les stations **qui ont encore des vélos**.

Le modèle n'est pas branché au flux en direct. Celui-ci publie environ un statut par station et par heure, alors que le modèle a appris sur des relevés trois à quatre fois plus fréquents. L'appliquer tel quel donnerait des chiffres que rien ne garantit.

## Conséquences
- Un résultat mesuré sur de vraies données, mais d'une autre époque : hiver 2020-2021, couvre-feu compris.
- Le brancher demanderait de réapprendre sur l'historique Delta, une fois quelques mois collectés.
