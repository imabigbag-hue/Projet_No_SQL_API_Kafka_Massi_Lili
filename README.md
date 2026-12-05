# Projet_No_SQL_API_Kafka_Massi_Lili

Projet réalisé dans le cadre du Master Jumeaux Numériques 2026-2027.

L'objectif est de récupérer, historiser et exploiter les données d'une API publique à travers un pipeline de données combinant traitement par lots et traitement en quasi temps réel.

## API utilisée : OpenAQ

https://openaq.org/

https://api.openaq.org/docs

OpenAQ fournit des données sur la qualité de l'air dans le monde.

Pour notre projet, nous utilisons les mesures de particules PM10 et PM2.5 provenant des stations de Roubaix et Wattignies.

L'API v3 nécessite une clé gratuite. La fréquence réelle de mise à jour dépend des capteurs et des fournisseurs de données.

## Technologies utilisées

- Python : extraction et traitement des données.
- PostgreSQL : stockage des données nettoyées.
- JSON Lines : conservation des données brutes.
- Docker : conteneurisation du projet.
- Kafka : traitement des flux de données.
- Redis : stockage des indicateurs en quasi temps réel.
- Streamlit : visualisation des données.

Streamlit restent à intégrer.

## Traitement par lots (Batch)

Le traitement par lots permet de récupérer un historique de mesures depuis OpenAQ, de nettoyer les données et de les enregistrer dans PostgreSQL.

Les fonctionnalités réalisées sont :

- Récupération d'au moins 30 jours d'historique.
- Conservation des données brutes au format JSON Lines.
- Nettoyage des valeurs, des types et des unités.
- Conversion des dates en UTC.
- Chargement idempotent avec ON CONFLICT DO NOTHING.
- Chargement incrémental avec reprise au dernier horodatage.
- Gestion des données invalides dans une table de rejets.
- Automatisation du traitement avec Docker.

## Traitement des flux en quasi temps réel (Kafka & Redis)

Le pipeline streaming ingère les mesures en continu, en simulation depuis ./data/simulation (ou via l'API live si elle est configurée). Chaque mesure est validée puis rendue disponible immédiatement.

- Publication des événements capteurs sur le topic Kafka openaq.mesures (producer.py).
- Consommation par lots. Les offsets ne sont validés qu'une fois les données persistées (consummer.py).
- Filtrage des capteurs et des polluants autorisés (PM10, PM2.5), normalisation des dates en UTC, conversion des unités (mg/m³ vers µg/m³).
- Insertion idempotente dans PostgreSQL (ON CONFLICT DO NOTHING) et mise à jour de suivi_batch.
- Les données invalides partent vers la table PostgreSQL rejets et le topic Kafka openaq.rejets.
- Les indicateurs par capteur sont mis à jour quasi temps réel dans Redis

## Capteurs utilisés

| Station | Polluant | Identifiant | Nombre de mesures |
|---|---|---:|---:|
| Roubaix | PM10 | 7941 | 697 |
| Roubaix | PM2.5 | 7944 | 697 |
| Wattignies | PM10 | 13931342 | 700 |
| Wattignies | PM2.5 | 13931336 | 700 |
| **Total** | | | **2794** |

L'historique couvre une période de 30 jours et 23 heures, du 23 octobre au 23 novembre 2026.

## Modélisation PostgreSQL

Trois tables sont utilisées :

- mesures : stockage des mesures nettoyées.
- rejets : stockage des données invalides et de la raison du rejet.
- suivi_batch : stockage du dernier horodatage chargé pour chaque capteur.

La clé naturelle d'une mesure est composée de sensor_id et horodatage. Elle permet d'éviter les doublons lors des différents chargements.

Le chargement incrémental utilise un chevauchement de 24 heures pour récupérer certaines mesures arrivées tardivement.

## Organisation des fichiers

- extraction.py : recherche des stations et des capteurs.
- verification.py : vérification des dates de disponibilité des capteurs.
- historique.py : récupération de l'historique OpenAQ.
- chargement.py : nettoyage et insertion dans PostgreSQL.
- batch.py : automatisation de l'extraction et du chargement.
- init.sql : création des tables PostgreSQL.
- data/raw : stockage des données brutes.
- data/simulation : historique utilisé pour la simulation.
- Dockerfile : configuration du conteneur Python.
- docker-compose.yml : démarrage des services.
- requirements.txt : dépendances Python.
- producer.py : producteur Kafka pour OpenAQ.
- consummer.py : consomme Kafka et écrit vers PostgreSQL et Redis, avec gestion des rejets.

## Installation et lancement

Prérequis : Git et Docker Desktop.

Copier le fichier .env.example en .env, puis renseigner les variables nécessaires, notamment le mot de passe PostgreSQL et la clé OpenAQ pour le mode live.
Si problème autorisation:
`$env:Path = [System.Environment]::GetEnvironmentVariable("Path","Machine") + ";" + [System.Environment]::GetEnvironmentVariable("Path","User") `


Lancer le projet :

`docker compose up --build -d`

Afficher les logs du traitement par lots :

`docker compose logs -f batch`

Relancer le traitement :

`docker compose run --rm batch`

Accéder à PostgreSQL :

`docker compose exec postgres psql -U postgres -d openaq`

## Lancer le flux temps réel

- `python .\consummer.py`
  
- - `python .\producer.py --simulation`

## Vérifier les indicateurs temps réel dans redis 

- `docker exec openaq_redis redis-cli KEYS "openaq:dernier:capteur:*"`

- `docker exec openaq_redis redis-cli GET "openaq:dernier:capteur:7941"`

## Tests réalisés

- Insertion de 2794 mesures dans PostgreSQL.
- Vérification de l'absence de doublons après plusieurs chargements.
- Vérification du chargement incrémental.
- Vérification de la durée de l'historique.
- Rejet volontaire d'une mesure négative.
- Exécution automatique du traitement par lots avec Docker.

## Tests réalisés temps réel 

- Ingestion et publication Kafka, en live comme en simulation (producer.py).
- Conversion d'unité validée automatiquement : 0.025 mg/m³ devient 25.0 µg/m³ sur le capteur 7941.
- Rejeu de messages Kafka : aucun doublon constaté.
- Les anomalies partent dans rejets et sur le topic openaq.rejets (capteur inconnu 999999, valeur négative -5.0).
- Les clés Redis openaq:dernier:capteur:<id> sont mises à jour en temps réel.

## Répartition du travail

- Lilian : traitement par lots, extraction OpenAQ, nettoyage, PostgreSQL, gestion des rejets et conteneurisation du batch.
- Massinissa : traitement des flux en quasi temps réel avec Kafka et Redis (producteur, consommateur, validation/conversion des données, gestion des rejets et mise à jour du cache).

## Utilisation de l'intelligence artificielle

ChatGPT a été utilisé pour accompagner le développement des scripts Python, la configuration Docker, la résolution des erreurs et la rédaction de la documentation.
