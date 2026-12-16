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
| 1 | Docker Compose : Kafka (KRaft), Schema Registry, MinIO, PostgreSQL | ⏳ |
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

## Lancer le projet

Instructions complétées à partir de l'étape 1.
