# PayFlow — plateforme de données de paiement temps réel

Plateforme Data Engineering de bout en bout sur des paiements par carte simulés
(contexte bancaire marocain, montants en MAD).

## Le problème métier

Une banque ou un acquéreur doit, chaque jour :

1. **Détecter la fraude** sur les paiements par carte en quasi temps réel ;
2. **Rapprocher** les transactions reçues avec le fichier de règlement de l'acquéreur
   (transactions manquantes, montants différents, doublons) ;
3. **Garantir la qualité des données** et **protéger les numéros de carte**
   (loi 09-08, CNDP).

PayFlow répond à ces trois problèmes. Le modèle de données et les règles métier sont décrits
dans [docs/modele_donnees.md](docs/modele_donnees.md).

## Architecture

```mermaid
flowchart LR
    G[Générateur Python<br/>fraudes + anomalies] -->|Avro| K[Kafka<br/>+ Schema Registry]
    K --> S[Spark Structured Streaming<br/>masquage PAN]
    S --> B[(Bronze)] --> SI[(Silver)] --> GO[(Gold)]
    B -. Great Expectations .-> Q[(Quarantaine)]
    K -->|transactions| F[Moteur de fraude<br/>état par carte] -->|fraud-alerts| K
    GO --> PG[(PostgreSQL + dbt)]
    F --> PG
    R[Fichier de règlement] --> A[Airflow<br/>rapprochement quotidien] --> PG
    PG --> D[Dashboard Streamlit]
    subgraph Lakehouse Delta Lake sur MinIO
        B
        SI
        GO
        Q
    end
```

## Avancement

| Étape | Contenu | État |
|---|---|---|
| 0 | Cadrage métier, modèle de données, structure du dépôt | ✅ |
| 1 | Docker Compose : Kafka (KRaft), Schema Registry, MinIO, PostgreSQL | ✅ |
| 2 | Générateur de transactions + ingestion Kafka/Avro | ✅ |
| 3 | Spark Structured Streaming → Delta Bronze/Silver/Gold, masquage PAN | ✅ |
| 4 | Great Expectations, quarantaine, pytest | ✅ |
| 5 | Moteur de fraude en streaming | ⏳ rejeu évalué, démo live à venir |
| 6 | PostgreSQL + dbt + dashboard | ⏳ |
| 7 | Airflow + rapprochement quotidien | ⏳ |
| 8 | CI GitHub Actions, Prometheus/Grafana, résultats mesurés | ⏳ |

## Structure du dépôt

| Dossier | Rôle |
|---|---|
| `config/` | Seuils des règles de fraude (YAML) |
| `schemas/` | Schémas Avro versionnés des messages Kafka (`examples/` : contre-exemple incompatible) |
| `generator/` | Générateur de transactions et du fichier de règlement |
| `streaming/` | Jobs Spark : Bronze, Silver, Gold |
| `src/payflow/` | Code des jobs : `common/` (réglages, PAN, classification), `jobs/` (Spark), `quality/` (Great Expectations, delta-rs) |
| `docker/` | Images construites localement : `spark/` (étape 3), `quality/` (étape 4) |
| `fraud/` | Moteur de règles de fraude |
| `dags/` | DAG Airflow |
| `dbt/` | Projet dbt (staging, marts, tests) |
| `dashboard/` | Application Streamlit |
| `monitoring/` | Configuration Prometheus et Grafana |
| `tests/` | Tests pytest |
| `scripts/` | Scripts utilitaires (test de fumée, création des topics Kafka, benchmark) |
| `docs/` | Documentation, environnement, apprentissage |

## Démarrage rapide

### Prérequis

- **Docker Desktop** (moteur WSL 2 sous Windows) avec **Docker Compose v2** ou plus récent.
- Environ **1 Go de RAM** disponible pour Docker (la plateforme consomme environ 0,7 Go au repos)
  et environ 3 Go de disque pour les images.
- **Ports libres** : 9092, 8081, 9000, 9001, 5433.
- Windows : PowerShell 5.1 (inclus). Linux/macOS : `make` (et `pwsh` pour `make check`).
- **Python 3.11** pour le générateur (étape 2).

### Lancer la plateforme

```powershell
Copy-Item .env.example .env   # (bash : cp .env.example .env) puis change les mots de passe
.\pf.ps1 up                   # démarre tout et attend l'état healthy (environ 1 min)
.\pf.ps1 check                # test de fumée : un OK/KO par contrôle
```

> Si PowerShell refuse d'exécuter le script (« l'exécution de scripts est désactivée sur ce système »),
> autorise les scripts locaux pour ton compte uniquement :
> `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`

### Services et ports

Tous les ports sont publiés sur `127.0.0.1` uniquement : ils ne sont pas exposés au réseau local.

| Service | Depuis Windows | Depuis un conteneur | Rôle |
|---|---|---|---|
| Kafka (KRaft) | `localhost:9092` | `kafka:29092` | Ingestion des transactions en streaming |
| Schema Registry | http://localhost:8081 | `http://schema-registry:8081` | Schémas Avro des messages |
| MinIO — API S3 | http://localhost:9000 | `http://minio:9000` | Data lake : buckets `bronze`, `silver`, `gold`, `quarantine` |
| MinIO — console web | **http://localhost:9001** | — | Identifiants : `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` du `.env` |
| PostgreSQL 16 | `localhost:5433` | `postgres:5432` | Base analytique (couche Gold, dbt, dashboard) |

> MinIO Inc. ne publie plus d'images Docker depuis octobre 2025. Le service `minio` utilise
> **Silo** (`pgsty/silo`), un fork communautaire maintenu, compatible avec l'API, le client `mc`
> et les variables `MINIO_*` de MinIO.

### Commandes

| Windows | Linux / macOS | Effet |
|---|---|---|
| `.\pf.ps1 help` | `make help` | Liste des commandes |
| `.\pf.ps1 up` | `make up` | Démarre et attend que tout soit healthy, puis crée les buckets et les topics |
| `.\pf.ps1 topics` | `make topics` | Crée les topics Kafka manquants (idempotent) |
| `.\pf.ps1 register` | `make register` | Fixe la compatibilité `BACKWARD` et enregistre le schéma Avro v1 |
| `.\pf.ps1 down` | `make down` | Arrête les conteneurs (données conservées) |
| `.\pf.ps1 ps` | `make ps` | État des conteneurs |
| `.\pf.ps1 logs [service]` | `make logs [SERVICE=kafka]` | Suit les journaux |
| `.\pf.ps1 check` | `make check` | Test de fumée |
| `.\pf.ps1 restart` | `make restart` | `down` puis `up` |
| `.\pf.ps1 clean` | `make clean` | Supprime conteneurs **et volumes** (demande de taper `oui`) |

## Étape 2 — Ingestion

Un générateur Python simule des autorisations de paiement, avec des fraudes et des anomalies
injectées et **étiquetées**, et les publie en Avro dans le topic `transactions`. Schema Registry
contrôle chaque version du schéma. Le contrat (champs, clé, topics, fraudes, anomalies) est
décrit dans [docs/modele_donnees.md](docs/modele_donnees.md), § 2 à 5.

### Installation (une fois)

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements-dev.txt
```

> On appelle `.\.venv\Scripts\python` directement : inutile d'activer l'environnement
> (`Activate.ps1` dépend de la politique d'exécution). Linux/macOS : `.venv/bin/python`.
> `requirements.txt` contient l'exécution (`confluent-kafka[avro]`, `Faker`, `python-dotenv`),
> `requirements-dev.txt` ajoute les tests (`pytest`, `fastavro`).

### Préparer Kafka

```powershell
.\pf.ps1 up         # crée aussi les topics (service ponctuel kafka-init)
.\pf.ps1 topics     # recrée les topics manquants ; sans effet s'ils existent déjà
.\pf.ps1 register   # compatibilité BACKWARD sur le subject transactions-value + schéma v1
```

### Produire et lire

```powershell
# 10 transactions/s pendant 30 s, puis un bilan : envoyés, livrés, latence p50/p95, étiquettes
.\.venv\Scripts\python -m generator.producer --rate 10 --duration 30

# Lire les 20 premiers messages du topic
.\.venv\Scripts\python -m generator.console_consumer --from-beginning --max 20

# Sans Kafka : 5 événements en JSON sur la sortie standard
.\.venv\Scripts\python -m generator.producer --dry-run --count 5 --seed 42
```

| Option du producteur | Effet | Défaut |
|---|---|---|
| `--rate` | Messages par seconde | 10 |
| `--duration` / `--count` | Arrêt après N secondes / N messages (le premier atteint) | 60 s / — |
| `--fraud-rate` / `--anomaly-rate` | Part des événements étiquetés fraude / anomalie | 0,02 / 0,03 |
| `--poison-rate` | Part de messages illisibles (non Avro), pour tester la DLQ | 0 |
| `--schema` | `v1` ou `v2` (v2 remplit `device_id`) | `v1` |
| `--seed` | Graine de la séquence, affichée au démarrage pour rejouer | aléatoire |
| `--pool-size` | Nombre de clients | max(5000, débit × 300) |
| `--bootstrap-servers`, `--schema-registry-url`, `--topic` | Connexion | `.env`, sinon `localhost:9092`, `http://localhost:8081`, `transactions` |

Le consommateur accepte `--from-beginning` (nouveau groupe, lecture depuis le début), `--max N`,
`--idle-timeout S` (arrêt après S secondes sans message), `--reader-schema v1|v2` (lecture avec ce
schéma, par résolution Avro) et `--group`. Un message illisible est affiché `[POISON]` et compté :
il n'arrête pas la lecture.

### Faire évoluer le schéma

```powershell
# Refusé par le registre : device_id obligatoire sans défaut (rien n'est enregistré, code 1)
.\.venv\Scripts\python -m generator.register_schema --schema schemas/examples/transaction_v2_incompatible.avsc --check-only
# Accepté : device_id optionnel, défaut null -> version 2
.\.venv\Scripts\python -m generator.register_schema --schema schemas/transaction_v2.avsc
.\.venv\Scripts\python -m generator.producer --schema v2 --rate 10 --duration 15
# Relit les messages v1 et v2 avec le schéma v2 (device_id = None pour les messages v1)
.\.venv\Scripts\python -m generator.console_consumer --from-beginning --reader-schema v2 --idle-timeout 10
```

### Tests

```powershell
.\.venv\Scripts\python -m pytest -q   # sans Kafka : générateur, PAN, étiquettes, schémas
.\pf.ps1 check                         # plateforme, topics et subject : 26 contrôles
```

### Résultats mesurés (poste de développement, 1 broker, 30 s par débit)

| Débit visé | Messages envoyés | Débit effectif | Latence de livraison p50 / p95 | Fraudes | Anomalies |
|---|---|---|---|---|---|
| 10 tx/s | 300 | 10,0 msg/s | 36,7 / 72,9 ms | 2,67 % | 2,67 % |
| 100 tx/s | 3 006 | 100,2 msg/s | 29,2 / 43,5 ms | 2,59 % | 2,96 % |
| 1 000 tx/s | 30 137 | 1 003,5 msg/s | 16,5 / 27,7 ms | 2,27 % | 3,09 % |

Aucun échec de livraison (`acks=all`, producteur idempotent). La latence va de l'envoi à
l'acquittement du broker. Détails et difficultés rencontrées :
[docs/APPRENTISSAGE.md](docs/APPRENTISSAGE.md).

## Étape 4 — Qualité et quarantaine

Chaque ligne Bronze finit dans **exactement une** table : `silver/transactions` (valide),
`quarantine/transactions_rejected` (règle en échec ou message illisible, avec ses raisons) ou
`quarantine/transactions_duplicates` (2ᵉ réception d'une transaction, avec `duplicate_of`). Des
suites **Great Expectations** (GX Core 1.x) contrôlent ensuite Silver et la quarantaine, dans
un conteneur Python léger qui lit le lac avec **delta-rs** (sans JVM, 768 Mo au plus). Une
expectation critique en échec bloque le pipeline avant Gold. Les paramètres viennent de
`config/silver_rules.yaml`, la même source que les règles Silver.

```powershell
.\pf.ps1 quality-build                   # image qualité (GX 1.25.0, deltalake 1.7.0), versions vérifiées
.\pf.ps1 silver                          # Silver + quarantaine (MERGE insert-only, rejouable)
.\pf.ps1 reconcile                       # Bronze = valides + rejets + doublons, clés disjointes
.\pf.ps1 quality                         # suites GX : code 1 si une expectation critique échoue
.\pf.ps1 quality-rates -PoisonEmitted 19 # matrice de confusion, rappel, faux positifs, taux
.\pf.ps1 quality-fault                   # panne provoquée sur une copie locale : code 1 attendu
.\pf.ps1 quality-test                    # tests pytest de la qualité (conteneur)
.\pf.ps1 pipeline                        # bronze -> silver -> quality (porte) -> gold
```

Avant chaque commande lourde, `pf.ps1` vide le cache de la VM Docker et mesure la mémoire. Il
faut au moins 2 Go de mémoire virtuelle Windows libre et 800 Mo disponibles dans la VM, sinon
rien n'est lancé. pf.ps1 démarre aussi les seuls services utiles : MinIO suffit pour la qualité.

Preuves : `docs/preuves/etape4_conservation.json`, `etape4_gx_summary.json`,
`etape4_rejection_rates.md` et `etape4_verify_no_pan.txt`. Les résultats GX complets vont dans
`reports/quality/`, non versionné. Détails, schémas, expectations et sévérités :
[docs/etape-4-qualite.md](docs/etape-4-qualite.md).

## Étape 5 — Moteur de fraude

Une requête Spark Structured Streaming lit le topic `transactions` et ne garde que les
transactions valides au sens de Silver. Elle applique trois règles **par carte**, puis publie
les alertes en Avro dans `fraud-alerts` (sujet `fraud-alerts-value`) :
- `VELOCITY` : au moins 5 transactions en 10 min ;
- `AMOUNT_OUTLIER` : z > 3 sur le montant en MAD, avec au moins 10 transactions d'historique ;
- `GEO_IMPOSSIBLE` : plus de 500 km/h entre deux paiements physiques.

Les règles sont des fonctions Python pures (`src/payflow/fraud/rules.py`). Spark les appelle
dans `applyInPandasWithState`, et l'évaluation les rejoue hors ligne : il n'y a qu'une seule
logique. Les seuils sont dans `config/fraud_rules.yaml`. Aucune alerte ne contient de PAN : la
carte est identifiée par son jeton salé.

Rejeu complet du topic (`replay-20261220T221417Z`) :

| Mesure | Résultat |
|---|---|
| Messages | 67 094 en 7 micro-lots : 19 poison, 1 453 rejetés, 65 330 traités, 292 doublons ignorés |
| Alertes | 589 : `VELOCITY` 156, `AMOUNT_OUTLIER` 0, `GEO_IMPOSSIBLE` 433 |
| Parité streaming / rejeu hors ligne | 589/589 alertes identiques |
| Rappel sur les fraudes détectables | `VELOCITY` 155/155, `GEO_IMPOSSIBLE` 414/414. `AMOUNT_OUTLIER` est non évaluable sur le lac : aucune carte n'a 10 transactions |
| Précision globale | 96,6 %. Les 20 alertes hors type viennent des relances du producteur |
| Mémoire | Conteneur Spark : 1 020 Mio au pic (limite 1,5 Gio). État : 60 297 cartes, 24,6 Mo |
| `AMOUNT_OUTLIER` en simulation | Rappel 115/115, précision 22,1 % |

```powershell
.\pf.ps1 fraud-schema                                  # sujet fraud-alerts-value (BACKWARD)
.\pf.ps1 fraud-sim                                     # simulation en mémoire (AMOUNT_OUTLIER)
.\pf.ps1 fraud-stream                                  # rejeu de tout le topic -> fraud-alerts
.\pf.ps1 fraud-live -Duration <s>                      # moteur en continu (nouveaux messages)
.\pf.ps1 fraud-dump -RunId <run>                       # alertes du run -> data/fraud/ (hôte)
.\pf.ps1 fraud-eval -RunId <run> -ExpectedAlerts <n>   # parité et contrôles : code 1 si échec
.\pf.ps1 fraud-fault -RunId <run> -ExpectedAlerts <n>  # panne provoquée : code 1 attendu
```

`<run>` et `<n>` sont donnés par le résumé de `fraud-stream` (lignes `run` et `alerts`).
Comme à l'étape 4, chaque commande lourde passe d'abord par le contrôle mémoire et ne démarre
que les services utiles : Kafka et Schema Registry pour le moteur, MinIO seul pour
l'évaluation.

Preuves : `docs/preuves/etape5_fraud_metrics.md` et `.json`, `etape5_parity.json`,
`etape5_outlier_simulation.json`, `etape5_memory.txt`. Architecture, choix, règles, chiffres,
limites et points ouverts : [docs/etape-5-fraude.md](docs/etape-5-fraude.md).
