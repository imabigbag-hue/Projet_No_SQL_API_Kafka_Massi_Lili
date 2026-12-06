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

## Traitement Streaming

Le streaming sert à transmettre les mesures à Kafka, puis à les traiter avec un Consumer.

Producer Kafka

Le fichier producer.py propose deux modes :

Mode simulation : lecture des fichiers JSONL présents dans data/simulation.
Mode API : interrogation de l'API OpenAQ pour récupérer les nouvelles mesures.

Le Producer :

le fichier producer.py : 

- Identifie le capteur.
- Vérifie et prépare les messages.
- Publie les mesures dans le topic Kafka openaq.mesures.
- Envoie les messages invalides dans openaq.rejets.
- Gère les erreurs API et les nouvelles tentatives.

Consumer Kafka

Le fichier consummer.py :

- Récupère les messages depuis Kafka.
- Valide les données.
- Insère les mesures dans PostgreSQL sans doublons.
- Met à jour Redis avec la dernière mesure connue de chaque capteur.
- Envoie les messages invalides dans la table rejets et le topic openaq.rejets.

Les offsets Kafka sont validés après le traitement des messages.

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

## Stockage Redis

Redis conserve une représentation de la dernière mesure connue pour chaque capteur.

Les clés utilisées suivent la structure :

openaq:dernier:capteur:<sensor_id>

Exemple :

openaq:dernier:capteur:7941

Les valeurs sont stockées au format JSON et comprennent notamment l'identifiant du capteur, la station, le polluant, l'horodatage, la valeur et l'unité.

## Visualisation avec Streamlit

L'application Streamlit propose deux vues complémentaires :

Historique PostgreSQL : consultation des mesures historiques, filtres et graphiques.

Temps réel Redis : consultation des dernières mesures enregistrées pour chaque capteur.

L'application est accessible à l'adresse :

http://localhost:8501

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
- producer.py : récupération des données en mode API ou simulation et publication dans Kafka.
- consummer.py : consommation des messages Kafka, validation et stockage.
- app.py : application de visualisation Streamlit.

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

## Lancement du Streaming

Avant de commencer, Docker Desktop doit être démarré et le fichier .env configuré.

## 1. Démarrer les services nécessaires

`docker compose up -d postgres redis kafka`

## 2. Démarrer le Consumer Kafka

`docker compose up -d consumer`

Le Consumer écoute le topic openaq.mesures et traite les messages reçus.

## 3. Lancer le Producer en mode simulation

Pour envoyer les fichiers JSONL de simulation vers Kafka :

`docker compose up producer`

Le Producer lit les fichiers du dossier data/simulation et publie les mesures dans Kafka.

## 4. Lancer le Producer en mode API

Collecte ponctuelle depuis OpenAQ :

`docker compose run --rm producer python producer.py --mode api --once --lookback-hours 336`

Collecte continue, avec un intervalle de 5 minutes :

`docker compose run --rm producer python producer.py --mode api --interval 300`

Le mode API exige une clé OpenAQ valide dans le fichier .env.

## 5. Vérifier les logs du Consumer

`docker compose logs -f consumer`

## 6. Démarrer le tableau de bord Streamlit

`docker compose up -d streamlit`

L'application est accessible à l'adresse http://localhost:8501.

## 7. Vérifier les données dans PostgreSQL

`docker compose exec postgres psql -U postgres -d openaq -c "SELECT sensor_id, COUNT(*) FROM mesures GROUP BY sensor_id ORDER BY sensor_id;"`

## 8. Vérifier les clés Redis

`docker compose exec redis redis-cli KEYS "openaq:dernier:capteur:*"`

## 9. Arrêter les services

`docker compose down`

Les données stockées dans les volumes Docker restent en place après l'arrêt des conteneurs.

## Tests réalisés

- Insertion de 2794 mesures dans PostgreSQL.
- Vérification de l'absence de doublons après plusieurs chargements.
- Vérification du chargement incrémental.
- Vérification de la durée de l'historique.
- Rejet volontaire d'une mesure négative.
- Exécution automatique du traitement par lots avec Docker.

### Tests Streaming

Les tests ont porté sur 2 794 messages envoyés depuis les fichiers JSONL de simulation.

- Le Producer n'a produit aucun rejet.
- Les messages ont été consommés avec Kafka.
- Les 2 794 mesures se retrouvent bien dans PostgreSQL.
- Les rejeux n'ont créé aucun doublon.
- Les quatre clés capteurs sont présentes dans Redis.
- Les données s'affichent dans Streamlit.
- Un message invalide a été testé : le rejet est enregistré dans PostgreSQL et envoyé dans openaq.rejets.
- Un test ponctuel du Producer en mode API a envoyé 52 messages à Kafka, sans nouveau doublon ni rejet.

Le lancement complet via Docker Compose a aussi été vérifié.

## Répartition du travail

- Lilian : traitement par lots, extraction OpenAQ, nettoyage, PostgreSQL, gestion des rejets et conteneurisation du batch.
- Massinissa : développement du Producer et du Consumer Kafka, intégration de Redis, configuration du Streaming avec Docker Compose et développement du tableau de bord Streamlit.

## Utilisation de l'intelligence artificielle

ChatGPT a été utilisé pour accompagner le développement des scripts Python, la configuration Docker, la résolution des erreurs et la rédaction de la documentation.
