# Projet_No_SQL_API_Kafka_Massi_Lili

Projet de Master Jumeaux Numériques 2026-2027 (M1 IASI). L'objectif est de récupérer, historiser et visualiser des données de qualité de l'air avec un traitement par lots et un flux quasi temps réel.

## Cadrage

- **API :** [OpenAQ v3](https://openaq.org/) — [documentation](https://docs.openaq.org/) — `https://api.openaq.org/v3`. L'historique est récupéré via `/sensors/{id}/measurements` avec pagination (1 000 mesures maximum par page).
- **Accès :** données publiques de pollution atmosphérique, sans données personnelles ; clé API gratuite requise en mode réel. Quotas : 60 requêtes par minute et 2 000 par heure par clé ([limites officielles](https://docs.openaq.org/using-the-api/rate-limits)).
- **Fréquence :** les mesures de notre historique ont une période d'une heure. La fréquence de mise à disposition dépend du fournisseur et n'est pas garantie. Lors de l'extraction du 4 décembre 2026, les dernières mesures disponibles dataient du 23 novembre à 06:00 UTC (environ 11 jours de retard). Le producteur interroge l'API toutes les 5 minutes par défaut en mode API ; cela ne signifie pas que de nouvelles mesures sont publiées toutes les 5 minutes.
- **Source des données :** OpenAQ, stations de Roubaix et Wattignies. Données de PM10 et PM2.5, concentrations en µg/m³. Les fichiers JSONL contiennent les mesures sources non transformées.
- **Clé naturelle :** `(sensor_id, horodatage)` ; un capteur correspond à un polluant et une mesure par période.
- **Clé Kafka :** `sensor_id` afin que toutes les mesures d'un même capteur soient envoyées dans la même partition, ce qui conserve leur ordre de publication. Les arrivées tardives peuvent être antérieures à la dernière date connue.

### Capteurs retenus

| Station | Polluant | Identifiant | Mesures historiques |
|---|---|---:|---:|
| Roubaix | PM10 | 7941 | 697 |
| Roubaix | PM2.5 | 7944 | 697 |
| Wattignies | PM10 | 13931342 | 700 |
| Wattignies | PM2.5 | 13931336 | 700 |
| **Total** | | | **2 794** |

Période observée : du 23/10/2026 à 07:00 UTC au 23/11/2026 à 06:00 UTC, soit 30 jours et 23 heures. Certaines mesures horaires sont absentes ; elles ne sont pas inventées.

### Modélisation PostgreSQL

Le schéma SQL complet (`CREATE TABLE`, clés primaires et contraintes) est dans [init.sql](init.sql), exécuté automatiquement à la première initialisation du volume PostgreSQL et lors du batch.

| Table | Rôle | Clé |
|---|---|---|
| `mesures` | Mesures propres (station, capteur, date UTC, polluant, valeur, unité) | `(sensor_id, horodatage)` |
| `rejets` | Contenu invalide, raison, date de réception | `id`, empreinte unique |
| `suivi_batch` | Dernier horodatage valide traité par capteur | `sensor_id` |
| `fichiers_batch` | Suivi des fichiers déjà importés (SHA-256 du contenu) | `(sensor_id, empreinte)` |

Les champs nécessaires sont obligatoires, les dates sont stockées en `TIMESTAMPTZ` et la concentration doit être positive ou nulle. Python vérifie aussi que la valeur est finie.

### Modélisation Redis

- `openaq:dernier:capteur:<sensor_id>` : chaîne JSON contenant la dernière mesure de chaque capteur. Une mesure plus ancienne ne remplace jamais une plus récente.
- `openaq:recent:capteur:<sensor_id>` : liste des 50 mesures les plus récentes au maximum, triées par date décroissante et dédupliquées par horodatage.

Une mise à jour Lua atomique garantit que la relecture d'une mesure n'ajoute pas une deuxième occurrence, même si sa provenance API/simulation change. Redis utilise les valeurs effectivement conservées dans PostgreSQL.

## Architecture

```text
OpenAQ -> historique.py -> JSONL -> chargement.py -> PostgreSQL
OpenAQ / JSONL simulation -> producer.py -> Kafka -> consummer.py
                                                  |-> PostgreSQL
                                                  |-> Redis
                                                  |-> topic de rejets
PostgreSQL / Redis -> Streamlit
```

## Traitement par lots

`historique.py` récupère 31 jours avant la dernière mesure disponible lors du premier chargement, puis repart du dernier horodatage de `suivi_batch` avec un jour de chevauchement. Les fichiers bruts JSONL sont conservés sans modification dans `data/raw/`. Les appels API utilisent un timeout et des nouvelles tentatives sur les erreurs temporaires (429, 5xx, timeout ou coupure de connexion).

`chargement.py` vérifie les valeurs, les types, les polluants et les unités, convertit les concentrations en µg/m³ et les dates en UTC. Les mesures invalides sont enregistrées dans `rejets` avec la raison. Une clé primaire et `ON CONFLICT DO NOTHING` évitent les doublons en conservant la première valeur valide.

Une transaction par fichier valide ensemble les mesures, les rejets et les marqueurs de suivi. En cas d'échec, la transaction est annulée et le fichier pourra être rejoué. Les fichiers déjà importés sont identifiés par une empreinte de leur contenu. Le chevauchement de 24 heures permet de rattraper certaines publications tardives, mais pas les corrections plus anciennes.

## Traitement en flux

Le producteur `producer.py` publie sur `openaq.mesures` en utilisant la clé `sensor_id`. Il propose deux modes : simulation avec les fichiers JSONL fournis, et API avec interrogation périodique. En mode API, une fenêtre glissante de 336 heures (14 jours) est configurable ; les mesures déjà envoyées sont mémorisées pendant l'exécution. Les erreurs temporaires de l'API sont réessayées avec attente croissante. Les données invalides sont publiées sur `openaq.rejets`.

Le consommateur `consummer.py` utilise les mêmes règles de validation que le batch. Il écrit dans PostgreSQL, met à jour Redis, puis valide les offsets Kafka manuellement. Une panne entre l'écriture et la validation provoque une relecture du lot : la clé SQL et les mises à jour Redis idempotentes évitent les doublons. Les messages invalides sont stockés dans `rejets` et publiés sur le topic de rejets avant validation. Un rejet Kafka peut être republié après une panne avant commit ; la table SQL est dédupliquée par empreinte. Le consommateur redémarre automatiquement après une erreur technique.

## Installation et lancement

Prérequis : Git et Docker (Docker Desktop sous Windows). Depuis la racine du dépôt, copier `.env.example` vers `.env` (`Copy-Item .env.example .env` dans PowerShell ou `cp .env.example .env` sous Linux). Choisir un mot de passe PostgreSQL local dans `POSTGRES_PASSWORD`. Le fichier `.env` ne doit pas être publié.

Par défaut, `BATCH_MODE=simulation` et `PRODUCER_MODE=simulation` chargent et rejouent les 2 794 mesures réelles fournies, sans clé API ni appel OpenAQ. Le délai artificiel du rejeu est nul par défaut. La première construction Docker peut nécessiter Internet pour télécharger les images et dépendances ; ensuite la simulation fonctionne sans accès à OpenAQ.

```bash
docker compose up --build -d
docker compose ps -a
docker compose logs -f batch producer consumer
```

Ouvrir **http://localhost:8501**. Le tableau de bord propose l'historique PostgreSQL (dates, station, polluant, une courbe par capteur) et les dernières mesures Redis. Les dates initiales sont choisies en fonction de l'historique disponible. Le bouton d'actualisation permet de relire Redis. Les dates affichées sont celles des mesures, même en simulation.

Les conteneurs `batch` et `producer` peuvent se terminer avec le code `0` en simulation : c'est normal. PostgreSQL, Redis, Kafka, le consommateur et Streamlit restent actifs. Pour arrêter : `docker compose down` (les volumes sont conservés).

### Commandes utiles

```bash
# Relancer le batch
docker compose run --rm batch
# Rejouer les fichiers historiques dans Kafka
docker compose run --rm producer python producer.py --mode simulation --delay 0
# Vérifier PostgreSQL
docker compose exec postgres psql -U postgres -d openaq -c "SELECT sensor_id, COUNT(*), MIN(horodatage), MAX(horodatage) FROM mesures GROUP BY sensor_id ORDER BY sensor_id;"
# Vérifier Redis
docker compose exec redis redis-cli KEYS "openaq:dernier:capteur:*"
# Consulter les rejets
docker compose exec postgres psql -U postgres -d openaq -c "SELECT sensor_id, raison FROM rejets;"
```

Pour le mode réel, renseigner `OPENAQ_API_KEY`, choisir `BATCH_MODE=live` et `PRODUCER_MODE=api` dans `.env`, puis relancer `docker compose up -d`. `API_INTERVAL` et `API_LOOKBACK_HOURS` sont configurables. Si le mot de passe est modifié après la création du volume, il faut aussi modifier celui du rôle PostgreSQL (`\password postgres` dans psql). En cas de port 5432 déjà occupé sur Windows, choisir `POSTGRES_PORT=5433` dans `.env` ; les conteneurs continuent à utiliser 5432 en interne.

## Organisation des fichiers

| Fichier | Fonction |
|---|---|
| `extraction.py`, `verification.py` | Recherche et vérification des capteurs |
| `historique.py`, `chargement.py`, `batch.py` | Extraction, nettoyage et orchestration par lots |
| `validation.py`, `api_client.py` | Validation commune et appels API robustes |
| `producer.py`, `consummer.py` | Flux Kafka et stockage |
| `init.sql` | Schéma PostgreSQL |
| `app.py` | Tableau de bord Streamlit |
| `data/simulation/` | Historique réel fourni pour le rejeu hors réseau |
| `data/raw/` | Extractions brutes locales (ignorées par Git) |
| `Dockerfile`, `docker-compose.yml`, `requirements.txt` | Configuration et dépendances |
| `tests/` | Tests automatisés du nettoyage, des fichiers et des erreurs API |

## Tests

Tests déjà réalisés par le binôme dans la version initiale : insertion de 2 794 mesures, absence de doublons après relance, reprise incrémentale, rejet d'une mesure négative, publication/consommation Kafka, quatre clés Redis, affichage Streamlit et démarrage Docker Compose. Le README initial mentionne également un test API ponctuel de 52 messages.

Tests unitaires (depuis la racine du projet, après installation des dépendances Python) :

```bash
python -m unittest discover -s tests -v
```

Pour valider la version intégrée sur une base neuve : démarrer les services en simulation, vérifier les quatre comptes du tableau et les quatre clés Redis, puis rejouer le producteur et le batch. Le total SQL doit rester 2 794 et les listes Redis ne doivent pas contenir deux fois le même horodatage. Tester également une donnée invalide dans Kafka et vérifier `openaq.rejets`. Ne pas supprimer un volume contenant des données à conserver.

## Répartition du travail

- Lilian : traitement par lots, extraction OpenAQ, nettoyage, PostgreSQL, gestion des rejets et conteneurisation du batch.
- Massinissa : producteur et consommateur Kafka, Redis, intégration du streaming et tableau de bord Streamlit.

## Utilisation de l'intelligence artificielle

ChatGPT a été utilisé pour accompagner le développement Python, la configuration Docker, la résolution des erreurs, la documentation, la revue du code et les tests automatisés.
