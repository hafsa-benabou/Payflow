# PayFlow — Étape 3 : Spark → Delta Bronze / Silver / Gold + masquage du PAN

Cette étape transforme le topic Kafka `transactions` en un lac **Delta Lake** sur MinIO, en trois
couches : Bronze (tout ce qui a été reçu, sans PAN), Silver (transactions typées, validées,
dédoublonnées, plus une table des rejets) et Gold (agrégats quotidiens). Le **numéro de carte
(PAN) n'est jamais écrit** : il est masqué et remplacé par un jeton dès la lecture.

Règles métier de référence : [modele_donnees.md](modele_donnees.md) (§ 3 protection, § 5
anomalies, § 7 couches).

> **Depuis l'étape 4**, `silver_transform` utilise la classification commune
> (`src/payflow/common/classification.py`). Les rejets vont dans
> `s3a://quarantine/transactions_rejected` et les doublons, qui sont désormais **écrits**, dans
> `s3a://quarantine/transactions_duplicates`. Le dédoublonnage passe après les règles.
> `silver/transactions_rejected` n'est plus écrite : elle est conservée telle quelle. Ce
> document décrit l'état de l'étape 3. Voir [etape-4-qualite.md](etape-4-qualite.md) § 3 et
> § 14 c.

---

## 1. Architecture

```
 Windows (hôte)                         Réseau Docker payflow-net
 ──────────────                         ─────────────────────────────────────────────────────────
 python -m generator.producer ──9092──▶ kafka (topic transactions, 3 partitions, PAN en clair 7 j)
                                          │  messages Avro : 0x00 | id schéma (4 o) | corps Avro
                                          ▼
 .\pf.ps1 bronze  ────────────▶ ┌──────────────────────── spark (profil "spark", 1,5 Go) ──────┐
 (docker compose run --rm)      │ bronze_ingest   readStream kafka, availableNow                │
                                │   en-tête Confluent ─▶ schéma d'écriture (Schema Registry)    │
                                │   from_avro(PERMISSIVE, schéma de lecture = dernière version) │
                                │   PAN ─▶ pan_masked (6+4) + pan_token (SHA-256 sel+PAN)       │
                                │   PAN, value, payload écartés AVANT écriture                  │
                                │        │ append Delta (txnAppId/txnVersion = batch_id)        │
                                │        ▼                                                      │
                                │   s3a://bronze/transactions        (partition ingestion_date) │
 .\pf.ps1 silver ─────────────▶ │ silver_transform  typage, règles, dédoublonnage, MERGE        │
                                │        ├─▶ s3a://silver/transactions          (event_date)    │
                                │        └─▶ s3a://silver/transactions_rejected (ingestion_date)│
 .\pf.ps1 gold ───────────────▶ │ gold_aggregate   agrégats, réécriture complète                │
                                │        └─▶ s3a://gold/{daily_kpis, merchant_daily,            │
                                │                         country_daily}         (event_date)   │
 .\pf.ps1 verify-pan ─────────▶ │ verify_no_pan    6 tables + _delta_log + checkpoint           │
                                └──────────────────────────────────────┬────────────────────────┘
                                                                       │ S3A (path style, HTTP)
                                                                       ▼
                                                        minio (Silo) : buckets bronze, silver, gold
```

Un conteneur par job, supprimé à la fin (`run --rm`) : rien ne tourne entre deux commandes.
Le conteneur a un nom fixe (`payflow-spark`, donné par `--name` : `docker compose run` ignore
`container_name`) : deux jobs ne peuvent pas tourner en même temps, ce qui respecte la
contrainte « un seul écrivain » de Delta sur S3 (§ 9, d).

---

## 2. Image Spark et versions épinglées

Image construite par `.\pf.ps1 spark-build` depuis `docker/spark/Dockerfile`. **Tout est
téléchargé à la construction** : `docker compose run` ne télécharge jamais rien.

| Composant | Version | Remarque |
|---|---|---|
| Image de base | `apache/spark:3.5.10-scala2.12-java17-python3-ubuntu` | dernier correctif 3.5 ; digest `sha256:f1110dcf…3c` ; Java 17, Python 3.10, Ubuntu 22.04 |
| Spark / PySpark | 3.5.10 | PySpark de l'image (`/opt/spark/python`), pas de second pyspark installé |
| spark-sql-kafka-0-10_2.12 | 3.5.10 | + spark-token-provider-kafka-0-10 3.5.10, kafka-clients 3.4.1, commons-pool2 2.11.1 (versions du pom de Spark 3.5.10) |
| spark-avro_2.12 | 3.5.10 | `xz` 1.9 déjà présent dans l'image |
| delta-spark_2.12 / delta-storage | 3.3.3 | dernière 3.3.x ; `antlr4-runtime` 4.9.3 déjà présent |
| hadoop-aws | 3.3.4 | même version que le client Hadoop de l'image |
| aws-java-sdk-bundle | 1.12.262 | version attendue par hadoop-aws 3.3.4 (≈ 268 Mo) |
| delta-spark (Python) | 3.3.3 | `pip install --no-deps` : API `DeltaTable` seulement |
| pytest / PyYAML | 9.2.0 / 6.0.5 | tests en conteneur, lecture de `config/silver_rules.yaml` |

Chaque JAR est vérifié à la construction par son **SHA-256** (`sha256sum -c`), lui-même contrôlé
contre le `.sha1` publié par Maven Central. Taille de l'image : **2,44 Go** sur disque
(`docker image ls`), 0,93 Go de contenu compressé (`docker image inspect`, 929 673 777 octets).

Après chaque `docker pull` de l'image de base, contrôle d'intégrité **obligatoire** (§ 8,
incident 5) : `python3 -m pip --version`, `python3 -c "import ssl"` et `dpkg --verify libssl3`
(seuls des écarts sous `/usr/share/doc` sont tolérés). En cas d'échec : `docker image rm`, puis
nouveau téléchargement seul.

Configuration (`docker/spark/spark-defaults.conf`) : `local[2]`, `spark.driver.memory 768m`,
`spark.sql.shuffle.partitions 4`, AQE activé, fuseau `UTC`, **interface Spark et journal
d'événements désactivés**, extension et catalogue Delta, S3A vers `http://minio:9000` en *path
style* sans TLS. Les identifiants S3A ne sont dans aucune configuration : le point d'entrée
`docker/spark/entrypoint.sh` copie `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` (venus de `.env`)
dans `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`, lus par
`EnvironmentVariableCredentialsProvider`.

---

## 3. Tables Delta

| Table | Chemin | Partition | Écriture | Clé |
|---|---|---|---|---|
| Bronze | `s3a://bronze/transactions` | `ingestion_date` | append, idempotent par `txnAppId` / `txnVersion` | un message Kafka (topic, partition, offset) |
| Checkpoint Bronze | `s3a://bronze/_checkpoints/transactions` | — | offsets Kafka déjà lus | — |
| Silver | `s3a://silver/transactions` | `event_date` | MERGE insert-only | `transaction_id` |
| Rejets | `s3a://silver/transactions_rejected` | `ingestion_date` | MERGE insert-only | `bronze_record_id` = `topic-partition-offset` |
| Gold KPI | `s3a://gold/daily_kpis` | `event_date` | réécriture complète | `event_date, channel, currency` |
| Gold marchands | `s3a://gold/merchant_daily` | `event_date` | réécriture complète | `event_date, merchant_id, currency` |
| Gold pays | `s3a://gold/country_daily` | `event_date` | réécriture complète | `event_date, country, currency` |

### Bronze — `bronze_ingest.py`

Lecture `readStream` Kafka (`kafka:29092`, `startingOffsets=earliest`, `failOnDataLoss=false`,
`maxOffsetsPerTrigger=10000`), `trigger(availableNow=True)` : lit tout ce qui n'a pas encore été
ingéré, par lots de 10 000 offsets au plus, puis s'arrête.

Pour chaque lot : lecture de l'en-tête Confluent, puis pour chaque `schema_id` distinct,
`from_avro(payload, schéma d'écriture, {"mode": "PERMISSIVE", "avroSchema": dernière version})`.
La résolution Avro met `device_id = null` dans les messages v1.

**Piège du mode PERMISSIVE** : pour un corps Avro illisible (tronqué, par exemple), `from_avro`
ne renvoie pas une structure `null` mais une structure dont **tous les champs sont nuls**. Le
décodeur (`common/avro_decode.py`) teste donc aussi « tous les champs nuls » et classe le message
`AVRO_DECODE_FAILED` ; `decode_status` découle de `decode_error` (même verdict par construction).
Test : `tests/spark/test_avro_decode_spark.py`. Historique : § 8, incident 3.

Colonnes : tous les champs métier **sauf `card_pan`** ; `pan_masked`, `pan_token`, `schema_id`,
`decode_status` (`OK` / `DECODE_ERROR`), `decode_error` (`MESSAGE_TOO_SHORT`,
`BAD_MAGIC_BYTE`, `UNKNOWN_SCHEMA_ID`, `AVRO_DECODE_FAILED`), `raw_value_sha256` (empreinte
du message brut, pas le message), `kafka_topic`, `kafka_partition`, `kafka_offset`,
`kafka_timestamp`, `kafka_key`, `ingestion_timestamp`, `ingestion_date`. Un garde-fou refuse
l'écriture si une colonne interdite (`pan`, `card_pan`, `card_number`, `value`, `payload`) ou
imbriquée apparaît.

**Idempotence** : le checkpoint garde les offsets lus ; si un lot est rejoué après une panne,
Delta l'ignore (même `txnAppId` = `payflow-bronze`, même `txnVersion` = numéro de lot).

### Silver — `silver_transform.py`

Lot rejouable : relit tout Bronze, puis n'insère que ce qui manque (MERGE `whenNotMatchedInsertAll`).

- `amount` → `decimal(12,2)` selon son vrai type Avro (chaîne dans v1/v2 : `try_cast`), jamais
  `float` ; `event_time` → timestamp UTC ; `event_date`.
- Dédoublonnage par `transaction_id` : `row_number()` ordonné par
  `(kafka_timestamp, kafka_partition, kafka_offset)`, on garde la **première** réception.
- Règles **sur les données uniquement**, jamais sur les étiquettes `*_injected` ; elles
  produisent `rejection_reasons` (`array<string>`). Seuils dans `config/silver_rules.yaml`.

| Règle (`rejection_reasons`) | Condition | Anomalie injectée visée |
|---|---|---|
| `AMOUNT_NOT_POSITIVE` | montant nul, illisible ou ≤ 0 | `NON_POSITIVE_AMOUNT` |
| `CURRENCY_NOT_ALLOWED` | devise hors liste (MAD, EUR, GBP, USD, AED) | `INVALID_CURRENCY` |
| `COUNTRY_NOT_ALLOWED` | pays hors liste (MA, FR, ES, BE, GB, US, AE) | `INVALID_COUNTRY` |
| `CHANNEL_NOT_ALLOWED` | canal hors POS, ECOM, ATM | — (contrôle de contrat) |
| `STATUS_NOT_ALLOWED` | statut hors APPROVED, DECLINED | — (contrôle de contrat) |
| `MERCHANT_MISSING` | `merchant_id` nul ou vide | `MISSING_MERCHANT` |
| `EVENT_TIME_IN_FUTURE` | `event_time > kafka_timestamp + 5 min` | `FUTURE_TIMESTAMP` |
| `DECODE_ERROR` | message Bronze non décodé, ou ligne Bronze `OK` sans `transaction_id` (champ Avro obligatoire) | *(poison)* |

- **Retard ≠ rejet** : `is_late_event = event_time < kafka_timestamp − 60 min`. La ligne reste en
  Silver (`LATE_EVENT` doit être accepté).
- **Heure de référence `kafka_timestamp`** et non `ingestion_timestamp` : Spark peut relire le
  topic bien plus tard (rattrapage, rejeu), et tout paraîtrait alors en retard. Voir
  modele_donnees.md § 7.
- Les doublons (2ᵉ réception et suivantes) ne sont **écrits nulle part** : ils sont comptés dans
  le rapport.
- Les rejets gardent `amount` sous sa forme **brute** (chaîne), pour voir la valeur fautive.
- Rapport final : comptes, puis une matrice « règle × `anomaly_type_injected` » avec vrais
  positifs, faux négatifs et faux positifs par type (les étiquettes servent **seulement** à
  évaluer les règles).

### Gold — `gold_aggregate.py`

Réécriture complète (`overwrite` + `overwriteSchema`) depuis Silver. Montants en
`decimal(18,2)`. **On ne somme jamais deux devises** : la devise fait partie de la clé.

| Table | Clé | Mesures |
|---|---|---|
| `daily_kpis` | `event_date, channel, currency` | `tx_count`, `approved_count`, `declined_count`, `approved_amount`, `avg_approved_amount`, `fraud_injected_count` |
| `merchant_daily` | `event_date, merchant_id, currency` | `tx_count`, `approved_amount`, `distinct_customers` |
| `country_daily` | `event_date, country, currency` | `tx_count`, `approved_amount`, `fraud_injected_count` |

---

## 4. Protection du PAN

| Élément | Règle | Code |
|---|---|---|
| `pan_masked` | 6 premiers + `*` + 4 derniers chiffres si 13 à 19 chiffres, longueur conservée ; sinon tout masqué | `pii.mask_pan` / `pii.mask_pan_col` |
| `pan_token` | `sha2(concat(sel, chiffres du PAN), 256)`, hexadécimal | `pii.pan_token` / `pii.pan_token_col` |
| Sel | `PAN_HASH_SALT` dans `.env` ; absent ou < 32 caractères → arrêt avec un message qui n'affiche jamais la valeur | `spark_session.require_salt` |

Chaque règle existe en Python pur (référence, `tests/test_pii.py` sur l'hôte) et en expression
Spark (utilisée par les jobs, comparée à la référence sur 20 cas par
`tests/spark/test_pii_spark.py`). Aucune UDF Python : le PAN ne quitte pas la JVM pendant
l'ingestion.

**`.\pf.ps1 verify-pan`** (`verify_no_pan.py`) — code retour 0 = aucun PAN, 1 = PAN trouvé,
2 = détecteur cassé ou tables absentes :

1. **Contrôles positifs** : un PAN de test planté (`4111111111111111`) doit être trouvé, une
   empreinte hexadécimale ne doit rien déclencher ; sinon le détecteur est déclaré cassé (code 2).
   Pour la vérité terrain, ce numéro public est ajouté à une **copie** de l'ensemble des PAN
   relus dans Kafka, puis cherché, écrit `4111 1111-1111 1111`, avec le vrai mécanisme : aucun PAN
   réel ne devient un littéral d'un plan Spark.
2. Aucune colonne nommée `pan`, `card_pan`, `card_number`, `value` ou `payload` dans les 6 tables
   (champs imbriqués compris).
3. **Recherche Luhn** : toutes les colonnes converties en texte, suites de 13 à 19 chiffres
   **isolées** (ni lettre ni chiffre autour, sinon les empreintes hexadécimales donneraient de
   faux positifs) dont la clé de Luhn est valide.
4. **Vérité terrain** : les PAN réels sont relus depuis Kafka et décodés **en mémoire
   seulement** (jamais écrits, jamais affichés), puis cherchés dans les valeurs des tables, dans
   les fichiers `_delta_log` (JSON et checkpoints) et dans le checkpoint de streaming, séparateurs
   retirés.
5. **Cohérence des jetons** : sur un échantillon de 1 000 messages, le jeton de Bronze est égal au
   jeton recalculé ; une même carte a toujours le même jeton, deux cartes jamais le même.
6. Rapport **sans donnée sensible** (comptes et 3 exemples de `pan_masked`), affiché et écrit dans
   `docs/preuves/etape3_verify_no_pan.txt`.

---

## 5. Budget mémoire

Contrainte : Windows a peu de mémoire libre (environ 1,2 Go de RAM libre avant libération, fichier
d'échange non agrandi). La VM WSL 2 est plafonnée à **4 Go** depuis le 18/12/2026 (6 Go
auparavant : § 8, incident 4) : `.wslconfig` → `[wsl2] memory=4GB` et `[experimental]
autoMemoryReclaim=dropCache` (WSL 2.6.3). Docker voit 3,82 Gio, plus 1 Go de *swap*.

| Paramètre | Valeur |
|---|---|
| Limite du conteneur `spark` | 1,5 Go (`deploy.resources.limits.memory: 1536m`) |
| Tas du driver (mode local : driver = exécuteur) | 768 Mo (`--driver-memory 768m` + `spark-defaults.conf`) |
| Parallélisme | `local[2]` |
| Offsets Kafka par lot | 10 000 (`maxOffsetsPerTrigger`) |
| Partitions de *shuffle* | 4 |
| PostgreSQL | arrêté pendant l'étape 3 (`docker compose stop postgres`), inutile ici |

Règles d'exploitation suivies : une seule opération lourde à la fois (pull, build, conteneur
Spark, générateur), au premier plan, jamais en arrière-plan ni en parallèle. Avant chacune :

1. libérer la mémoire de la VM : `docker compose stop` si la pile est inutile (pull, build ;
   arrêt simple, volumes conservés), puis
   `wsl -d docker-desktop -u root sh -c "sync; echo 3 > /proc/sys/vm/drop_caches"` ;
2. attendre 60 s et mesurer côté Windows (`Get-CimInstance Win32_OperatingSystem`) ;
3. lancer seulement si la **mémoire virtuelle libre ≥ 2 Go et la RAM libre ≥ 800 Mo** ; sinon
   nouvelle mesure toutes les 2 min, 3 fois au plus, puis arrêt.

En cas d'arrêt pour manque de mémoire (code 137) : `maxOffsetsPerTrigger` à 5 000
(`PAYFLOW_MAX_OFFSETS_PER_TRIGGER`) et 2 partitions de *shuffle*, nouvelle mesure, **une seule**
relance. Aucun code 137 n'est survenu à l'étape 3.

### Mesures

Échantillons toutes les 4 à 8 s pendant chaque job : `docker stats --no-stream` (mémoire hors
cache) et `memory.peak` du cgroup du conteneur (cache disque compris).

| Job (18/12/2026) | Plafond VM | Durée | Spark, `docker stats` max | Spark, `memory.peak` | Tous conteneurs, max |
|---|---|---:|---:|---:|---:|
| Bronze, 1er passage (67 094 messages, 7 lots) | 6 Go | 1:00 | 985 Mio | 1 131 Mio | 1 921 Mio |
| Silver, 1er passage | 6 Go | 0:48 | 986 Mio | 1 152 Mio | 1 937 Mio |
| Gold, 1er passage | 6 Go | 0:42 | 904 Mio | 1 042 Mio | 1 851 Mio |
| Bronze, 2ᵉ passage (0 message) | 6 Go | 0:26 | 734 Mio | 826 Mio | 1 696 Mio |
| Silver, 2ᵉ passage | 6 Go | 0:41 | 1 001 Mio | 1 153 Mio | 1 964 Mio |
| Gold, 2ᵉ passage, **interrompu** (VM arrêtée, incident 4) | 6 Go | — | 825 Mio | 958 Mio | 1 762 Mio |
| Réparation Bronze (UPDATE de 9 lignes) | 4 Go | 1:17 | 841 Mio | 984 Mio | 1 755 Mio |
| Silver, 3ᵉ passage | 4 Go | 0:54 | 1 009 Mio | 1 163 Mio | 1 929 Mio |
| Gold, 2ᵉ passage (repris) | 4 Go | 1:32 | 1 008 Mio | 1 151 Mio | 1 922 Mio |
| `lake` | 4 Go | 1:09 | 890 Mio | 1 023 Mio | 1 884 Mio |
| `verify-pan` | 4 Go | 2:05 | **1 160 Mio** | **1 305 Mio** | **2 126 Mio** |
| `spark-test` (72 tests) | 4 Go | 0:22 | 555 Mio | 591 Mio | 1 507 Mio |

Durées des 2ᵉ passages Bronze et Silver : intervalle entre le premier et le dernier échantillon.

- **Pic Spark : 1 160 Mio** (`verify-pan`, qui garde en mémoire du driver les 61 527 PAN relus
  dans Kafka), 1 305 Mio avec le cache disque : sous la limite de 1 536 Mio (marge de 15 %
  cache compris, 24 % sans). Le pic des jobs du pipeline est Silver : 1 009 Mio.
- Autres conteneurs au repos (`.\pf.ps1 check`, 18:37) : Kafka 511 Mio, Schema Registry 265 Mio,
  MinIO 90 Mio, PostgreSQL 31 Mio (897 Mio au total).
- Côté Windows, la mémoire virtuelle libre est passée de 2,1–2,3 Go avant chaque job à
  0,8–1,7 Go juste après (783 Mo après `verify-pan`). C'est la ressource critique, plus que la
  RAM.

---

## 6. Commandes

| Windows | Linux / macOS | Effet |
|---|---|---|
| `.\pf.ps1 spark-build` | `make spark-build` | construit l'image et affiche sa taille |
| `.\pf.ps1 bronze` | `make bronze` | Kafka → Bronze |
| `.\pf.ps1 silver` | `make silver` | Bronze → Silver + rejets |
| `.\pf.ps1 gold` | `make gold` | Silver → Gold |
| `.\pf.ps1 pipeline` | `make pipeline` | les trois, arrêt à la première erreur |
| `.\pf.ps1 verify-pan` | `make verify-pan` | contrôle d'absence de PAN (codes 0 / 1 / 2) |
| `.\pf.ps1 lake` | `make lake` | lignes, version Delta, 3 dernières opérations par table |
| `.\pf.ps1 spark-test` | `make spark-test` | tests `tests/spark` dans le conteneur |

Chaque commande lance `docker compose --profile spark run --rm -T --name payflow-spark spark
spark-submit --driver-memory 768m /opt/payflow/src/payflow/jobs/<job>.py`. Le profil `spark` n'est jamais
démarré par `.\pf.ps1 up`. Les tests hôte (dont `tests/test_pii.py` et
`tests/test_silver_config.py`) restent lancés par `python -m pytest` dans le `.venv`.

Réparation ponctuelle de Bronze (§ 8, incident 3), sans commande `pf.ps1` dédiée :

```powershell
docker compose --profile spark run --rm -T --name payflow-spark spark spark-submit --driver-memory 768m /opt/payflow/src/payflow/jobs/bronze_repair_decode_status.py --expect 9
```

Le job est relançable : une fois la table réparée, aucune ligne ne correspond et rien n'est écrit.
`--expect N` refuse d'écrire si le nombre de lignes concernées n'est pas N.

---

## 7. Preuves

Exécution du 18/12/2026 (heures UTC). Premier passage à 17:05–17:15, réparation de Bronze et
reprise à partir de 18:43 (§ 8, incidents 3 et 4).

### 7.1 Compte attendu

Offsets de fin du topic `transactions` (offsets de début : 0 sur les 3 partitions) :
22 118 + 22 387 + 22 589 = **67 094 messages**.

### 7.2 Comptes obtenus

| Table | Lignes | Détail |
|---|---:|---|
| `bronze.transactions` | **67 094** | 7 lots. À l'ingestion : `OK` 67 084, `DECODE_ERROR` 10 (`BAD_MAGIC_BYTE` 3, `UNKNOWN_SCHEMA_ID` 7). Après la réparation (v7) : `OK` 67 075, `DECODE_ERROR` 19 (dont `AVRO_DECODE_FAILED` 9) |
| `silver.transactions` | **65 330** | dont 276 événements en retard, conservés (`is_late_event`) |
| `silver.transactions_rejected` | **1 472** | règles 1 453, `DECODE_ERROR` 19 |
| doublons écartés | 292 | écrits nulle part, comptés dans le rapport |
| `gold.daily_kpis` | 28 | empreinte `28:7797911483277506609` |
| `gold.merchant_daily` | 711 | empreinte `711:10545534247388861169` |
| `gold.country_daily` | 14 | empreinte `14:8822091661934718757` |

Contrôle Silver : 65 330 + 1 472 + 292 = **67 094** = Bronze. Rejets par motif :
`AMOUNT_NOT_POSITIVE` 290, `COUNTRY_NOT_ALLOWED` 291, `CURRENCY_NOT_ALLOWED` 290,
`DECODE_ERROR` 19, `EVENT_TIME_IN_FUTURE` 301, `MERCHANT_MISSING` 281.

Évaluation des règles sur les étiquettes injectées : pour chaque type, **toutes** les lignes
étiquetées sont détectées par la règle attendue, sans faux négatif ni faux positif.

| Étiquette | Règle attendue | Étiquetées | VP | FN | FP |
|---|---|---:|---:|---:|---:|
| `NON_POSITIVE_AMOUNT` | `AMOUNT_NOT_POSITIVE` | 290 | 290 | 0 | 0 |
| `INVALID_CURRENCY` | `CURRENCY_NOT_ALLOWED` | 290 | 290 | 0 | 0 |
| `INVALID_COUNTRY` | `COUNTRY_NOT_ALLOWED` | 291 | 291 | 0 | 0 |
| `MISSING_MERCHANT` | `MERCHANT_MISSING` | 281 | 281 | 0 | 0 |
| `FUTURE_TIMESTAMP` | `EVENT_TIME_IN_FUTURE` | 301 | 301 | 0 | 0 |
| `DUPLICATE` | dédoublonnage | 292 | 292 | 0 | 0 |
| `LATE_EVENT` | `is_late_event` | 276 | 276 | 0 | 0 |
| *(poison)* | `DECODE_ERROR` | 19 | 19 | 0 | 0 |

`CHANNEL_NOT_ALLOWED` et `STATUS_NOT_ALLOWED` ne se déclenchent jamais (0). Diagnostic : avec
`ingestion_timestamp` comme référence, 67 074 lignes décodées sur 67 075 seraient « en retard »,
ce qui justifie `kafka_timestamp`.

### 7.3 Idempotence

| Second passage | Résultat |
|---|---|
| Bronze | 0 message en 0 lot ; table à 67 094 lignes, version 6 inchangée |
| Silver (avant et après la réparation de Bronze) | MERGE **+0 / +0** les deux fois ; tables à 65 330 / 1 472 lignes, versions 1 / 1 inchangées ; rapport identique, toujours 19 `DECODE_ERROR` |
| Gold (repris après l'incident 4) | les 3 empreintes **identiques** au premier passage ; nouvelle version 1 (une réécriture complète crée une version, au contenu identique) |

### 7.4 État du lac (`.\pf.ps1 lake`, 18:51)

```
table                             rows version  fingerprint (rows:hash)
bronze.transactions              67094       7  67094:450651316021272803559
silver.transactions              65330       1  65330:-2496352187169643700954
silver.transactions_rejected      1472       1  1472:221502960832478512414
gold.daily_kpis                     28       1  28:7797911483277506609
gold.merchant_daily                711       1  711:10545534247388861169
gold.country_daily                  14       1  14:8822091661934718757
```

Historique Bronze : `v7 UPDATE numUpdatedRows=9, numAddedFiles=1, numRemovedFiles=1`, puis
`v6` et `v5` : `WRITE` (lots d'ingestion). Historique Gold : `v0` à 17:15, `v1` à 18:48, aucun
commit entre les deux (le passage interrompu à 17:24 n'a rien validé).

### 7.5 `verify-pan` (18:53) — code retour **0**

Rapport complet : [preuves/etape3_verify_no_pan.txt](preuves/etape3_verify_no_pan.txt).

- Contrôles positifs : PAN de test trouvé 1 fois, empreinte hexadécimale 0 fois, vérité terrain
  avec le numéro de contrôle écrit `4111 1111-1111 1111` trouvée 1 fois.
- Aucune colonne interdite dans les 6 tables (30, 25, 33, 9, 6 et 6 colonnes).
- Recherche Luhn : 0 candidat sur les 6 tables.
- Vérité terrain : 67 075 messages décodés en mémoire, 61 527 PAN distincts (16 chiffres) ;
  0 correspondance dans les tables, les `_delta_log` et le checkpoint de streaming.
- Jetons : 1 000 / 1 000 égaux au recalcul ; 0 PAN avec plusieurs jetons, 0 jeton partagé.

### 7.6 Tests

- Hôte (`.venv`, `python -m pytest`) : **73 réussis**.
- Conteneur (`.\pf.ps1 spark-test`) : **72 réussis** en 18 s : `test_pii_spark.py` 64 (dont
  3 × 20 cas paramétrés) et `test_avro_decode_spark.py` 8 (dont 4 messages illisibles
  paramétrés et le piège PERMISSIVE).

### 7.7 Buckets (`mc ls`, premier niveau)

```
== bronze
     0B _checkpoints/
     0B transactions/
== silver
     0B transactions/
     0B transactions_rejected/
== gold
     0B country_daily/
     0B daily_kpis/
     0B merchant_daily/
```

---

## 8. Incidents

1. **`spark-submit: not found` (code 127)** au premier lancement de Bronze. L'image
   `apache/spark` ne met pas `/opt/spark/bin` dans le `PATH`, et son point d'entrée exécute la
   commande telle quelle. Correction : `ENV PATH=/opt/spark/bin:$PATH` dans
   `docker/spark/Dockerfile`, puis nouvelle construction (couches existantes réutilisées depuis
   le cache).

2. **`container_name` ignoré par `docker compose run`.** Le conteneur s'appelait
   `payflow-spark-run-f8e1db27ef75` : `docker inspect payflow-spark` et la surveillance ne le
   trouvaient pas, et surtout deux jobs pouvaient tourner en même temps, donc deux écrivains Delta
   (§ 9, d). Correction : `--name payflow-spark` dans `pf.ps1` et le `Makefile`. Le nom a été
   vérifié pendant chaque job suivant (`docker ps --format "{{.Names}}"`).

3. **Messages Avro illisibles enregistrés `OK` (mode PERMISSIVE).** Bronze ne comptait que
   10 `DECODE_ERROR` pour 19 messages poison (`kafka_key = poison`). Les 9 manquants, au corps
   tronqué (schéma id 2), étaient écrits `decode_status = OK`, `decode_error` nul et tous leurs
   champs nuls : `from_avro` en mode PERMISSIVE renvoie une structure de champs nuls, pas une
   structure nulle (§ 3, Bronze). Sans correction, Silver les aurait regroupés sur un
   `transaction_id` nul et en aurait compté 8 comme doublons. Corrections :
   - code : le décodeur classe « tous les champs nuls » en `AVRO_DECODE_FAILED`, et
     `decode_status` découle de `decode_error` ; par prudence, Silver traite une ligne `OK` sans
     `transaction_id` comme `DECODE_ERROR` ; 8 tests dans `tests/spark/test_avro_decode_spark.py` ;
   - données : **correction versionnée** par un UPDATE Delta (job
     `bronze_repair_decode_status.py`, 18:43), `SET decode_status = 'DECODE_ERROR', decode_error
     = 'AVRO_DECODE_FAILED' WHERE decode_status = 'OK' AND transaction_id IS NULL`. Résultat :
     **9 lignes modifiées** (`numUpdatedRows`), version **6 → 7**, un seul fichier réécrit, nombre
     de lignes inchangé (67 094). **L'ancienne version reste lisible par *time travel*** :
     `spark.read.format("delta").option("versionAsOf", 6).load("s3a://bronze/transactions")`
     contient toujours les 9 lignes d'origine (vérifié par le job) ; `RESTORE ... TO VERSION AS
     OF 6` annulerait la correction ;
   - Silver relancé après la correction : MERGE +0 / +0, 19 `DECODE_ERROR` ; plus aucune ligne
     « OK sans `transaction_id` » (19 `DECODE_ERROR` en Bronze = 19 lignes non décodées en
     Silver). Cette ligne du rapport s'affiche désormais toujours, même à 0.

   Reste : dans `silver.transactions_rejected`, ces 9 lignes gardent les colonnes Bronze copiées
   au premier passage (`decode_status = OK`, `decode_error` nul), car un MERGE insert-only ne
   réécrit jamais une ligne existante. Leur `rejection_reasons = [DECODE_ERROR]` est juste.

4. **VM WSL arrêtée pendant le second passage de Gold** (17:24). Windows a signalé un manque de
   mémoire virtuelle (événement 2004, *Resource-Exhaustion-Detector*, 17:24:06 ; plus gros
   consommateurs : `vmmemWSL` 3,31 Go, Chrome 835 Mo, `dwm` 588 Mo). La VM s'est arrêtée à
   17:24:28 ; le dernier échantillon (17:24:26) donnait Spark à 825 Mio, loin de sa limite :
   ce n'était pas un code 137, toute la VM a été coupée. `docker compose run` a rendu le code
   125 (*unexpected EOF*) ; Docker Desktop a redémarré la VM (17:24:42) avec Kafka, MinIO et
   Schema Registry. Delta : aucun commit Gold entre 17:15 et 18:48, le passage interrompu n'a
   rien validé. Il a pu laisser des fichiers Parquet non référencés : ils ne sont jamais lus, et
   un `VACUUM` les supprimerait (non lancé). Correction :
   - `.wslconfig` (sauvegarde `.wslconfig.bak`) : `memory=6GB` → `memory=4GB`, et
     `autoMemoryReclaim=dropCache` dans la section `[experimental]` (WSL 2.6.3 ne lit cette clé
     que dans cette section) ;
   - `docker compose stop`, `docker desktop stop`, `wsl --shutdown`, `docker desktop start`,
     `.\pf.ps1 restart`, `.\pf.ps1 check` : 26/26, ports Windows compris ;
   - ensuite, Docker voit 3,82 Gio (et 1 Go de *swap*), et les 6 jobs suivants sont passés sans
     incident.

5. **Image de base corrompue.** Un premier téléchargement, interrompu par un arrêt brutal
   (code 137) pendant des téléchargements en parallèle, avait laissé
   `/usr/lib/x86_64-linux-gnu/libcrypto.so.3` tronqué à exactement 4 194 304 octets (4 Mio).
   Symptôme : `python3 -m pip --version` → *Bus error (core dumped)* (code 135) au chargement de
   `_ssl` ; `dpkg --verify` signalait une somme de contrôle fausse. Une image présente
   localement n'est donc pas forcément intègre. Correction : `docker image rm`, nouveau
   téléchargement seul (digest `sha256:f1110dcf…3c`), puis contrôle obligatoire : pip 22.0.2,
   OpenSSL 3.0.2, `dpkg --verify libssl3` sans aucune ligne. Le contrôle est maintenant une règle
   (§ 2).

Autres incidents, mineurs : après un redémarrage de Docker, le relais des ports Windows était
cassé (Kafka 9092 : *POLLHUP*, MinIO 9000 : réponse vide) alors que les conteneurs étaient
*healthy* ; `.\pf.ps1 restart` l'a réparé. Il est fait systématiquement après un redémarrage, et
`check` teste les ports. Le sel `PAN_HASH_SALT` de `.env` était un texte d'exemple de
21 caractères, refusé par `require_salt` ; il a été remplacé par 64 caractères hexadécimaux
(valeur jamais affichée).

---

## 9. Limites connues

a. **Kafka garde les PAN en clair pendant 7 jours** (rétention du topic `transactions`). Le lac
   est propre, la source ne l'est pas. En production : tokenisation à la source (le terminal ou
   la passerelle envoie un jeton, jamais le PAN), ou chiffrement du champ de bout en bout.

b. **SHA-256 salé plutôt que HMAC ou coffre à jetons.** `SHA-256(sel + PAN)` est déterministe et
   simple, mais un HMAC-SHA-256 est la construction standard d'un hachage à clé, et un coffre à
   jetons (*token vault*) permet la rotation de clé et la dé-tokenisation contrôlée. Changer le sel
   change tous les jetons : pas de rotation possible sans recalcul.

c. **Le sel est un littéral du plan Spark** (`concat(sel, …)`). Il serait visible dans l'onglet SQL
   de l'interface Spark, dans le journal d'événements et dans `explain()`. C'est pourquoi
   l'interface et le journal sont désactivés et qu'aucun job n'appelle `explain()`. Une erreur
   d'analyse Spark peut toutefois citer le plan dans son message : la sortie d'un job **en échec**
   ne doit pas être partagée telle quelle. Le sel et les identifiants MinIO sont aussi des
   **variables d'environnement du conteneur** : `docker inspect payflow-spark` les affiche pendant
   un job, et tout processus du conteneur peut les lire. Seules ces trois variables
   (`MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `PAN_HASH_SALT`) sont transmises, interpolées
   depuis `.env` dans le bloc `environment` du service : pas d'`env_file`, donc ni le mot de
   passe PostgreSQL ni les autres variables de `.env` n'entrent dans le conteneur. En production :
   secret monté en fichier (Docker secrets, coffre), calcul du jeton hors du plan.

d. **Delta sur S3 accepte un seul écrivain à la fois** (`S3SingleDriverLogStore` : S3 n'a pas de
   « put-if-absent » atomique). Deux drivers écrivant la même table en même temps peuvent
   corrompre le journal. Ici : un seul conteneur Spark possible (nom fixe), jobs lancés en
   séquence. En production : un LogStore à verrou (DynamoDB) ou un stockage qui le garantit.

e. **Le checkpoint Bronze et la table vont ensemble.** Supprimer le checkpoint sans la table ferait
   repartir les numéros de lot à 0 : Delta prendrait ces lots pour des rejeux déjà écrits
   (`txnVersion` déjà vu) et les ignorerait sans erreur.

f. **Silver relit tout Bronze à chaque passage** (MERGE insert-only) : simple et rejouable, mais le
   coût grandit avec Bronze. À l'étape suivante : traitement incrémental (Change Data Feed ou
   filtre sur `ingestion_date`).

g. **La DLQ `transactions-dlq` n'est pas encore alimentée.** À l'étape 3, un message illisible
   reste tracé en Bronze (`decode_status = DECODE_ERROR`, sans son contenu) et part en rejets
   Silver avec `DECODE_ERROR`. L'envoi vers la DLQ relève de l'étape 4.
