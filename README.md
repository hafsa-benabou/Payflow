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
    SI --> F[Moteur de fraude] -->|fraud-alerts| K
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
| 2 | Générateur de transactions + ingestion Kafka/Avro | ⏳ |
| 3 | Spark Structured Streaming → Delta Bronze/Silver/Gold, masquage PAN | ⏳ |
| 4 | Great Expectations, quarantaine, pytest | ⏳ |
| 5 | Moteur de fraude en streaming | ⏳ |
| 6 | PostgreSQL + dbt + dashboard | ⏳ |
| 7 | Airflow + rapprochement quotidien | ⏳ |
| 8 | CI GitHub Actions, Prometheus/Grafana, résultats mesurés | ⏳ |

## Structure du dépôt

| Dossier | Rôle |
|---|---|
| `config/` | Paramètres du générateur et seuils des règles de fraude (YAML) |
| `schemas/` | Schémas Avro versionnés des messages Kafka |
| `generator/` | Générateur de transactions et du fichier de règlement |
| `streaming/` | Jobs Spark : Bronze, Silver, Gold |
| `quality/` | Suites Great Expectations |
| `fraud/` | Moteur de règles de fraude |
| `dags/` | DAG Airflow |
| `dbt/` | Projet dbt (staging, marts, tests) |
| `dashboard/` | Application Streamlit |
| `monitoring/` | Configuration Prometheus et Grafana |
| `tests/` | Tests pytest |
| `scripts/` | Scripts utilitaires (benchmark, démo) |
| `docs/` | Documentation, environnement, apprentissage |

## Démarrage rapide

### Prérequis

- **Docker Desktop** (moteur WSL 2 sous Windows) avec **Docker Compose v2** ou plus récent.
- Environ **1 Go de RAM** disponible pour Docker (la plateforme consomme environ 0,7 Go au repos)
  et environ 3 Go de disque pour les images.
- **Ports libres** : 9092, 8081, 9000, 9001, 5433.
- Windows : PowerShell 5.1 (inclus). Linux/macOS : `make` (et `pwsh` pour `make check`).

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
| `.\pf.ps1 up` | `make up` | Démarre et attend que tout soit healthy, puis crée les buckets |
| `.\pf.ps1 down` | `make down` | Arrête les conteneurs (données conservées) |
| `.\pf.ps1 ps` | `make ps` | État des conteneurs |
| `.\pf.ps1 logs [service]` | `make logs [SERVICE=kafka]` | Suit les journaux |
| `.\pf.ps1 check` | `make check` | Test de fumée |
| `.\pf.ps1 restart` | `make restart` | `down` puis `up` |
| `.\pf.ps1 clean` | `make clean` | Supprime conteneurs **et volumes** (demande de taper `oui`) |
