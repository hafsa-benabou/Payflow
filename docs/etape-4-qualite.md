# PayFlow — Étape 4 : qualité Great Expectations, quarantaine complète, pytest

Cette étape ajoute trois garanties au lac de l'étape 3 :

1. **Rien ne se perd** : chaque ligne Bronze se retrouve dans **exactement une** table parmi
   `silver/transactions`, `quarantine/transactions_rejected` et
   `quarantine/transactions_duplicates`. C'est la loi de conservation, vérifiée par
   `.\pf.ps1 reconcile`.
2. **Les données publiées respectent leur contrat** : des suites Great Expectations (GX Core
   1.x) contrôlent Silver et la quarantaine. Une expectation **critique** en échec bloque le
   pipeline avant Gold (`.\pf.ps1 quality`).
3. **Les règles détectent ce que le générateur a injecté** : une matrice de confusion « type
   injecté × résultat réel » donne le rappel, la précision et les faux positifs un par un
   (`.\pf.ps1 quality-rates`).

Point de départ (étape 3, commit 07ac8a7) : Bronze 67 094 lignes dont 19 `DECODE_ERROR` ;
Silver 65 330 lignes valides ; `silver/transactions_rejected` 1 472 lignes ; 292 doublons
comptés mais **écrits nulle part**. 65 330 + 1 472 + 292 = 67 094.

> **État de ce document** : les choix, les schémas et les expectations sont définitifs. Les
> mesures viennent de la séquence d'exécution du **2026-12-19** (§ 12), lancée après la reprise
> qui a suivi l'incident du § 13. Toutes les étapes de la séquence ont réussi. Le code 139
> intermittent de `quality-probe` à la fin de l'interpréteur est **contourné** depuis par
> `lake_io.exit_process` : 6 passages sur le lac, aucun code 139 (§ 13, § 14 l).

---

## 1. Reconnaissance (phase A)

| Question | Réponse (lue dans le code et les preuves de l'étape 3) |
|---|---|
| a. Clé et colonnes Bronze | Clé = `(kafka_topic, kafka_partition, kafka_offset)`, matérialisée par `bronze_record_id = concat_ws('-', topic, partition, offset)`, par exemple `transactions-1-20417`. Bronze a 30 colonnes : les champs métier sauf `card_pan`, `pan_masked`, `pan_token`, `schema_id`, `decode_status`, `decode_error`, `raw_value_sha256`, les 5 colonnes `kafka_*` (dont `kafka_key`), `ingestion_timestamp`, `ingestion_date` (partition). |
| b. Les 292 doublons | À l'étape 3 ils étaient **comptés, jamais écrits**. Copie gardée : la première par `(kafka_timestamp, kafka_partition, kafka_offset)`. Les 292 copies suivantes portent `anomaly_type_injected = 'DUPLICATE'` (matrice de l'étape 3 : 292 vrais positifs, 0 faux positif). |
| c. Contenu Bronze d'un `DECODE_ERROR` | **Aucun octet brut** : seulement `raw_value_sha256`. Les colonnes métier sont nulles, donc aucun PAN n'est possible (confirmé par `verify-pan`). Les messages poison du producteur ne contiennent pas de PAN non plus. Un rejeu n'est possible que depuis Kafka (rétention 7 jours). |
| d. `LATE_EVENT` et codes | `LATE_EVENT` est **accepté** (`is_late_event = true`). Codes de rejet : `AMOUNT_NOT_POSITIVE`, `CURRENCY_NOT_ALLOWED`, `COUNTRY_NOT_ALLOWED`, `CHANNEL_NOT_ALLOWED`, `STATUS_NOT_ALLOWED`, `MERCHANT_MISSING`, `EVENT_TIME_IN_FUTURE`, `DECODE_ERROR`. Raison de la table des doublons : `DUPLICATE`. |
| e. Messages poison | Clé Kafka `poison`. Trois variantes : du JSON au lieu d'Avro, un corps tronqué, un identifiant de schéma inconnu (2³¹−1). Le nombre émis n'est **affiché que dans le résumé console** du producteur (non persisté) : **19**, tous dans l'exécution de 501 messages (graine 645390915, schéma v2). |
| f. Protocole Delta | Mesuré le 2026-12-19. **Côté Spark** (`.\pf.ps1 lake`, DESCRIBE DETAIL, avant la création de la quarantaine) : les 6 tables existantes sont en `minReaderVersion` **1**, `minWriterVersion` **2**, `tableFeatures` = `appendOnly`, `invariants` (les fonctions implicites du protocole d'écriture 2, pas des *table features* explicites), `delta.enableDeletionVectors` absent (donc faux). **Côté delta-rs** (`.\pf.ps1 quality-probe`) : les **8 tables**, dont les deux tables de quarantaine créées ensuite par `silver`, sont en reader 1 / writer 2, sans *reader features* ni *writer features*, sans *deletion vectors*. delta-rs 1.7.0 lit donc tout : **option A**. |
| g. Versions | Dernières versions stables sur PyPI pour Python 3.11, vérifiées le 2026-12-18 et résolues ensemble : great_expectations **1.25.0**, deltalake **1.7.0**, pyarrow **26.0.1**, pandas **3.1.2**, PyYAML **6.0.5**, pytest **9.2.0**. |

**Décision sur les octets bruts** : la quarantaine ne copie **aucun octet brut**. Bronze ne les a
pas (seulement leur empreinte SHA-256), et les relire depuis Kafka ferait entrer dans le lac
la seule source où le PAN est encore en clair. La quarantaine garde la clé Bronze, l'empreinte
et `decode_error` : c'est assez pour retrouver le message dans Kafka tant que la rétention le
permet.

---

## 2. Architecture et choix de l'option

```
                        ┌──────────── spark (profil "spark", 1,5 Go) ──────────────┐
 .\pf.ps1 silver ─────▶ │ silver_transform ── classification commune ──┐          │
 .\pf.ps1 quarantine-   │ quarantine_backfill (common/classification.py)│          │
          backfill ───▶ │                                              ▼          │
                        │   VALIDE   ─MERGE─▶ s3a://silver/transactions           │
                        │   REJETÉ   ─MERGE─▶ s3a://quarantine/transactions_rejected
                        │   DOUBLON  ─MERGE─▶ s3a://quarantine/transactions_duplicates
                        └──────────────────────────────────────────────────────────┘
                                                   │ lecture seule (s3://, delta-rs)
                                                   ▼
                        ┌──────────── quality (profil "quality", 768 Mo, sans JVM) ┐
 .\pf.ps1 quality ────▶ │ payflow.quality.run        suites GX (contexte éphémère) │
 .\pf.ps1 reconcile ──▶ │ payflow.quality.conservation   loi de conservation       │
 .\pf.ps1 quality-rates▶│ payflow.quality.rates      matrice de confusion, taux    │
 .\pf.ps1 quality-fault▶│ payflow.quality.fault_drill   panne provoquée (/tmp)     │
                        └──────────┬───────────────────────────────────────────────┘
                                   ▼
            docs/preuves/etape4_*.json|md (versionnés)   reports/quality/ (non versionné)
```

**Option A (retenue sous réserve de la sonde) : delta-rs + GX dans un conteneur Python léger.**
Les contrôles qualité **lisent** quelques colonnes de tables de 65 000 lignes. Un DataFrame
pandas construit par delta-rs coûte quelques centaines de Mo, alors qu'un driver Spark en
consomme plus de 1 Go (mesures de l'étape 3). C'est décisif avec 4 Go pour toute la VM Docker.
delta-rs lit les tables écrites par Delta Spark 3.3.3 si elles utilisent le protocole de base :
lecteur version 1, pas de *deletion vectors*, pas de *column mapping*. `.\pf.ps1 quality-probe`
le vérifie par une **vraie lecture** avant tout le reste.

**Option B (repli)** : GX dans le conteneur Spark, avec `toPandas()` sur les seules colonnes
utiles. Elle servira si la sonde échoue, par exemple sur un protocole que delta-rs ne lit pas.
Le code des suites est le même : il ne reçoit que des DataFrames pandas (`frames.py`).

**Écritures** : seul Spark écrit dans le lac (un seul écrivain Delta sur S3, voir étape 3 § 9 d).
Le conteneur qualité ne fait que lire MinIO. Il écrit seulement dans `docs/preuves` et
`reports/quality`, plus `/tmp` du conteneur pour la panne provoquée.

---

## 3. Classification commune et loi de conservation

`src/payflow/common/classification.py` est utilisé par `silver_transform` (Silver +
quarantaine) **et** par `quarantine_backfill` (quarantaine seule). Un seul code, donc les deux
jobs ne peuvent pas classer une ligne différemment. Pour une ligne Bronze :

1. Elle est **non décodée** si `decode_status != 'OK'`, ou si elle est `OK` sans son
   `transaction_id` obligatoire (le « struct de nulls » de `from_avro` en mode PERMISSIVE).
   Elle est alors **REJETÉE** avec `[DECODE_ERROR]`.
2. Elle est **décodée mais au moins une règle échoue** : **REJETÉE** avec la liste des règles
   en échec (`rejection_reasons`, jamais vide).
3. Elle est **décodée et propre** : parmi les lignes propres d'un même `transaction_id`, la
   première par `(kafka_timestamp, kafka_partition, kafka_offset)` est **VALIDE**. Les
   suivantes sont des **DOUBLONS**, avec `duplicate_of` = clé Bronze de la ligne valide.

**Changement par rapport à l'étape 3 : le dédoublonnage passe APRÈS les règles.** Deux
conséquences :
- un doublon pointe **toujours** vers une ligne de `silver/transactions` (contrôlé par
  `reconcile` : `duplicate_of_valid`) ;
- un renvoi **corrigé** d'un événement rejeté est accepté, au lieu d'être écarté comme
  « doublon » d'une ligne rejetée (cas testé dans `tests/spark`).

Sur les données actuelles, les deux ordres donnent les mêmes lignes : les 292 copies sont des
copies d'événements propres. Résultat attendu : Silver inchangé, 1 472 rejets et 292 doublons.

**Loi de conservation** : `count(Bronze) = valides + rejetés + doublons`. Les trois ensembles
de clés sont disjoints deux à deux et leur union est égale à l'ensemble des clés Bronze.
Aucune table n'a de clé nulle ni de clé en double.

**Écriture** : MERGE **insert-only** (`whenNotMatchedInsertAll`) sur `transaction_id` pour
Silver et sur `bronze_record_id` pour la quarantaine. Une ligne existante n'est jamais
réécrite, donc un deuxième passage ajoute 0 ligne (testé : `test_merge_into_quarantine_is_idempotent`).
`silver_transform` n'écrit **plus** dans `silver/transactions_rejected`. Cette table de
l'étape 3 est **conservée telle quelle** (voir § 14 c).

**`quarantine-backfill`** recalcule la quarantaine depuis **tout** Bronze avec le même code.
Il ne touche pas Silver et le vérifie : nombre de lignes, version Delta et empreinte de Silver
avant et après, ensemble des clés valides recalculées égal à celui de Silver, somme égale à
Bronze. Sinon il sort en code 1. Il corrige aussi les 9 lignes de l'étape 3 : `decode_status`
est **relu** dans Bronze v7, celle de l'UPDATE, et jamais recalculé.

---

## 4. Schéma des trois tables

Les tables de quarantaine ne sont **pas partitionnées** : elles sont petites (moins de
2 000 lignes) et le MERGE porte sur la clé, sans élagage par partition.

**`s3a://silver/transactions`** (inchangée, partition `event_date`, 25 colonnes) :
`transaction_id`, `event_time`, `event_date`, `customer_id`, `pan_masked`, `pan_token`,
`merchant_id`, `mcc`, `channel`, `city`, `country`, `latitude`, `longitude`,
`amount decimal(12,2)`, `currency`, `status`, `device_id`, `is_late_event`,
`is_fraud_injected`, `fraud_type_injected`, `anomaly_type_injected`, `schema_id`,
`bronze_record_id`, `kafka_timestamp`, `ingestion_timestamp`.

**`s3a://quarantine/transactions_rejected`** (38 colonnes) et
**`s3a://quarantine/transactions_duplicates`** (39 colonnes) ont le même socle :

| Groupe | Colonnes | Remarque |
|---|---|---|
| Clé et lignage Bronze | `bronze_record_id` (clé du MERGE), `kafka_topic`, `kafka_partition`, `kafka_offset`, `kafka_timestamp`, `kafka_key`, `schema_id`, `decode_status`, `decode_error`, `raw_value_sha256`, `ingestion_timestamp` | `decode_status` et `decode_error` sont **relus** dans Bronze |
| Métier, forme Silver | `transaction_id`, `event_time`, `event_date`, `customer_id`, `pan_masked`, `pan_token`, `merchant_id`, `mcc`, `channel`, `city`, `country`, `latitude`, `longitude`, `amount decimal(12,2)`, `amount_raw`, `currency`, `status`, `device_id`, `is_late_event`, `is_fraud_injected`, `fraud_type_injected`, `anomaly_type_injected` | PAN **masqué et jeton seulement** ; `amount_raw` = montant tel que reçu (valeur fautive visible) |
| Décision (rejets) | `rejection_reasons array<string>` (non vide), `rejection_stage = 'SILVER_RULES'` | |
| Décision (doublons) | `duplicate_of` (clé Bronze de la ligne valide), `reason = 'DUPLICATE'`, `rejection_stage = 'SILVER_DEDUP'` | |
| Exécution | `bronze_version` (version Bronze lue), `run_id` (`silver-…` ou `backfill-…`, horodatage UTC et 8 caractères hexadécimaux), `quarantined_at` | gardés par les MERGE suivants : on voit quel passage a mis la ligne en quarantaine |

---

## 5. Suites Great Expectations

Elles sont définies **en Python** dans `src/payflow/quality/suites.py`, avec un contexte
**éphémère** (`gx.get_context(mode="ephemeral")`) et uniquement l'API 1.x : `data_sources.add_pandas`,
`add_dataframe_asset`, `add_batch_definition_whole_dataframe`, `ExpectationSuite` et
`ValidationDefinition`. Il n'y a pas de dossier `gx/` versionné : les paramètres viennent de
`config/silver_rules.yaml` à chaque exécution, et des suites JSON en seraient une deuxième
copie qui finirait par diverger.

Chaque expectation porte `meta = {name, severity, sensitive}` :
- `name` : identifiant stable (rapports, tests) ;
- `severity` : `critical` bloque le pipeline (code 1), `warning` est seulement signalée ;
- `sensitive` : la valeur fautive pourrait être un PAN ; on ne garde que leur **nombre**.

Les contrôles qui portent sur plusieurs colonnes passent par une **colonne calculée** pandas
(`frames.py`), vérifiée ensuite par une expectation sur une seule colonne.

### silver_transactions

| Expectation (`name`) | Contrôle | Sévérité |
|---|---|---|
| `silver.not_null[<col>]` ×15 | `transaction_id`, `bronze_record_id`, `event_time`, `event_date`, `kafka_timestamp`, `ingestion_timestamp`, `customer_id`, `merchant_id`, `pan_masked`, `pan_token`, `amount`, `currency`, `country`, `channel`, `status` non nuls | critique |
| `silver.unique[transaction_id]` | `transaction_id` unique | critique |
| `silver.unique[bronze_key]` | clé composite `(topic, partition, offset)` unique, découpée depuis `bronze_record_id` | critique |
| `silver.amount_range` | `amount > amount.min_exclusive` (strict) et `≤ quality.amount_max` | critique |
| `silver.in_set[currency\|country\|channel\|status]` | dans les listes du YAML | critique |
| `silver.merchant_not_blank` | `merchant_id` contient un caractère non blanc | critique |
| `silver.pan_masked_format` | `^[0-9]{6}\*+[0-9]{4}$` | critique, sensible |
| `silver.future_delta_s` | `event_time − kafka_timestamp ≤ 300 s` (tolérance du YAML) | critique |
| `silver.decode_status_ok` | `decode_status` **relu dans Bronze** pour la même clé = `OK` (`MISSING_IN_BRONZE` si la clé n'y est pas) | critique |
| `silver.row_count` | au moins 1 ligne | **avertissement** |
| `silver.no_clear_pan[<col>]` | aucune colonne texte ne contient de PAN (voir ci-dessous) | critique, sensible |

### quarantine_rejected

Le contrôle des raisons se fait sur une deuxième trame, avec une ligne par raison.

| Expectation | Contrôle | Sévérité |
|---|---|---|
| `quarantine_rejected.not_null[bronze_record_id\|kafka_topic\|kafka_partition\|kafka_offset]` | clé non nulle | critique |
| `quarantine_rejected.unique[bronze_record_id]` | clé unique | critique |
| `quarantine_rejected.reasons_len` | au moins une raison | critique |
| `quarantine_rejected.reason_in_codes` | chaque raison est dans `rejection_codes` du YAML | critique |
| `quarantine_rejected.decode_consistent` | `DECODE_ERROR` est dans les raisons **si et seulement si** `decode_status = 'DECODE_ERROR'` | critique |
| `quarantine_rejected.rejection_stage` | `= 'SILVER_RULES'` | critique |
| `quarantine_rejected.pan_masked_format` | format masqué (si non nul) | critique, sensible |
| `quarantine_rejected.no_clear_pan[<col>]` | colonnes texte et raisons jointes | critique, sensible |

### quarantine_duplicates

| Expectation | Contrôle | Sévérité |
|---|---|---|
| `quarantine_duplicates.not_null[bronze_record_id\|transaction_id\|duplicate_of]` | non nuls | critique |
| `quarantine_duplicates.unique[bronze_record_id]` | clé unique | critique |
| `quarantine_duplicates.reason` | `= 'DUPLICATE'` | critique |
| `quarantine_duplicates.pan_masked_format`, `…no_clear_pan[<col>]` | pas de PAN en clair | critique, sensible |

L'existence de chaque `duplicate_of` dans Silver est vérifiée par `reconcile`, car elle porte
sur deux tables.

### Paramètres (`config/silver_rules.yaml`, source unique)

`allowed_values` (listes), `future_tolerance_minutes`, `amount.min_exclusive`,
`rejection_codes` et `quality.amount_max`. Une clé absente ou invalide arrête tout avec une
`ValueError` qui nomme la clé (testé). `rejection_codes` doit être identique à la liste du
code (`classification.REJECTION_CODES`), sinon le job Silver s'arrête dès son démarrage.

`quality.amount_max = 1 000 000` est un **plafond de vraisemblance propre à GX**, pas une
règle Silver. Il est très au-dessus des montants injectés, y compris les fraudes
`AMOUNT_OUTLIER` (moyenne + 6 à 10 σ d'un profil). Mesuré par la sonde sur les 65 330 lignes
de Silver : minimum **0,60**, maximum **8 159,79**, aucune ligne au-dessus de 10 000. Le plafond
garde donc une marge de plus de 100 fois le maximum réel.

### Détection d'un PAN en clair, et pourquoi pas `\d{13,19}`

Le motif est une suite de 13 à 19 chiffres qui ne touche **ni un chiffre ni une lettre** :
`(?:^|[^0-9A-Za-z])[0-9]{13,19}(?:[^0-9A-Za-z]|$)`. Un simple `\d{13,19}` signalerait les
jetons hexadécimaux (`pan_token`, empreintes SHA-256), qui contiennent souvent de longues
suites de chiffres collées à des lettres. C'est la même règle que `verify-pan`, mais écrite
**sans look-around** : avec pandas 3, les colonnes texte sont des chaînes Arrow dont le moteur
d'expressions régulières (RE2) ne connaît pas `(?<!…)`. Les groupes sont **non capturants**
(`(?:…)`), ce qui ne change pas la correspondance : avec des groupes capturants, pandas
afficherait un avertissement à chaque contrôle (§ 14 k).

### Ce qui sort du processus

- Console : une ligne par expectation (suite, nom, succès, nombre d'exceptions, sévérité).
- `reports/quality/gx_lake_<horodatage>.json` : résultat GX complet, **non versionné**
  (`.gitignore : reports/`).
- `docs/preuves/etape4_gx_summary.json` : résumé versionné, avec les versions Delta validées.

Tout texte sortant passe par `redact()`, qui remplace chaque suite de 13 à 19 chiffres
(séparateurs compris) par `[REDACTED]`. Les listes de valeurs fautives des contrôles sensibles
sont **supprimées** : seul leur nombre reste. La panne provoquée (§ 10) vérifie qu'aucun PAN
n'atteint les rapports.

---

## 6. Réconciliation et taux de rejet

`reconcile` lit **seulement les clés** : une colonne par table, environ 70 000 chaînes. Les
contrôles, chacun avec ses 20 premières clés fautives :

- `count` : le total des trois tables est égal au nombre de lignes de Bronze ;
- `no_null_key[t]`, `unique_key[t]` : pour Bronze et pour chaque table ;
- `disjoint[a,b]` : aucune clé n'est dans deux tables ;
- `missing_in_tables` : rien n'est perdu (anti-jointure Bronze → union des tables) ;
- `unknown_in_bronze` : rien n'est inventé (anti-jointure union → Bronze) ;
- `duplicate_of_valid` : chaque `duplicate_of` est une clé de Silver.

La preuve est écrite dans `docs/preuves/etape4_conservation.json` : comptes, versions Delta
lues, résultat et horodatage.

`quality-rates` compare la **vérité terrain** de chaque ligne Bronze à son **résultat réel** :
- la vérité terrain est `POISON` si la clé Kafka vaut `poison`, sinon `anomaly_type_injected`,
  ou `NONE` (une fraude injectée est une transaction **valide**, que l'étape 5 détectera) ;
- le résultat réel est `VALID`, `DUPLICATE`, les raisons de rejet jointes par `+`, ou `MISSING`
  si la ligne n'est dans aucune table.

| Type injecté | Détecteur attendu |
|---|---|
| `NONE`, `LATE_EVENT` | `VALID` |
| `NON_POSITIVE_AMOUNT` | `AMOUNT_NOT_POSITIVE` |
| `INVALID_CURRENCY` | `CURRENCY_NOT_ALLOWED` |
| `INVALID_COUNTRY` | `COUNTRY_NOT_ALLOWED` |
| `MISSING_MERCHANT` | `MERCHANT_MISSING` |
| `FUTURE_TIMESTAMP` | `EVENT_TIME_IN_FUTURE` |
| `DUPLICATE` | `DUPLICATE` |
| `POISON` | `DECODE_ERROR` |

Un **faux positif** est un détecteur qui se déclenche alors que le type ne l'attend pas. C'est
aussi le cas d'un détecteur en plus sur une ligne bien détectée, et d'une ligne `MISSING`.
Chaque faux positif est listé avec sa clé.

Taux attendu de rejet = (anomalies injectées destinées au rejet + poison) / Bronze. Taux mesuré
= lignes de la quarantaine des rejets / Bronze. Même calcul pour les doublons.

Critères (code 1 si l'un échoue) :
- rappel de 100 % pour chaque type à rejeter et pour `DUPLICATE` ;
- 0 faux positif ;
- écart d'au plus 0,1 point entre taux mesuré et taux attendu ;
- poison détectés = poison présents dans Bronze, et = poison émis (option `-PoisonEmitted`,
  sinon le critère est « non vérifiable »).

Les preuves sont écrites dans `docs/preuves/etape4_rejection_rates.md` et `.json`.

---

## 7. Image et service `quality`

- Base : `python:3.11.18-slim-trixie@sha256:7032841967d0…`, épinglée par son empreinte
  (c'était celle de `python:3.11-slim` le 2026-12-18).
- `requirements-quality.txt` épingle les 6 dépendances directes, et
  `constraints-quality.txt` les 45 versions transitives. Ces dernières ont été résolues
  ensemble (`pip install --dry-run --report`, linux, cp311, roues binaires seulement).
  `--only-binary=:all:` : pas de compilateur dans une image slim.
- Pendant la construction : `pip check`, puis un import de chaque paquet. Une roue abîmée doit
  faire échouer le build, pas l'exécution (leçon de l'étape 3).
- `quality-build` compare ensuite `pip freeze` de l'image aux épingles : tout écart est une
  erreur.
- Mesuré le 2026-12-19 : image de **1,17 Go** (l'image Spark fait 2,44 Go). Construction en
  3 min 33 s, dont 80,6 s pour `pip install` et 47 s pour l'export de l'image. Les 45 paquets
  sont identiques aux épingles et `pip check` est OK. Contrôle d'intégrité des paquets Debian
  (`dpkg --verify`) : code 0, aucune empreinte différente. Les 3 649 lignes « missing » sont
  toutes des fichiers de documentation, de manuel ou de traduction, retirés volontairement par
  l'image slim. Python 3.11.18, OpenSSL 3.5.9, utilisateur uid 10001.
- Utilisateur non-root `payflow` (uid/gid 10001, sans shell), `PIP_NO_CACHE_DIR=1`,
  `PYTHONDONTWRITEBYTECODE=1` (le code est monté en lecture seule),
  `GX_ANALYTICS_ENABLED=false` (aucune statistique envoyée), `HOME=/tmp`.
- Service compose `quality`, profil `quality` :
  - seulement `MINIO_ROOT_USER` et `MINIO_ROOT_PASSWORD`, interpolés depuis `.env` : ni le sel,
    ni le mot de passe PostgreSQL ;
  - `src/`, `config/` et `tests/` montés en lecture seule, `docs/preuves` et `reports/quality`
    en écriture ;
  - `mem_limit: 768m` et `memswap_limit: 768m` : sans swap, un dépassement tue le job (code 137)
    au lieu de ralentir toute la VM.
- delta-rs parle à MinIO en `s3://` (`s3a://` est le nom du connecteur Hadoop), avec des
  `storage_options` construites par `settings.s3_storage_options()` :
  - `AWS_ENDPOINT_URL=http://minio:9000` et `AWS_REGION=us-east-1` (MinIO ignore la région, mais
    la signature SigV4 en exige une) ;
  - les clés lues dans l'environnement au moment de l'appel, jamais affichées ;
  - `AWS_ALLOW_HTTP=true` (MinIO en HTTP dans le réseau) et
    `AWS_VIRTUAL_HOSTED_STYLE_REQUEST=false` (adresses de type chemin).
- Lecture des **seules colonnes utiles** : `to_pandas(columns=[…])`.

---

## 8. Contrôle mémoire et services nécessaires

`pf.ps1` (`Assert-MemoryHeadroom`) et le `Makefile` (`mem-check`) l'exécutent **avant chaque
commande lourde** : job Spark, job qualité, construction d'image.

1. `wsl -d docker-desktop -u root sh -c "sync; echo 3 > /proc/sys/vm/drop_caches"`.
2. Pause de 60 s : `autoMemoryReclaim=dropCache` rend les pages à Windows progressivement.
   La pause est réglable par `PAYFLOW_MEMORY_SETTLE_SECONDS`.
3. Il faut au moins **2048 Mo de mémoire virtuelle Windows libre** et au moins **800 Mo de
   `MemAvailable`** dans la VM WSL. La RAM libre de Windows est seulement affichée.
4. Sinon : arrêt avec la mesure, **rien n'est lancé**, aucun nouvel essai automatique.

Avant le contrôle, pf.ps1 **démarre les seuls services nécessaires**. Les jobs utilisent
`run --no-deps`, car sans cette option `run` démarrerait Kafka et Schema Registry pour un job
qui ne lit que MinIO. pf.ps1 **arrête postgres** (aucun job ne s'en sert) et affiche les
services démarrés mais inutiles.

| Commande | Services nécessaires |
|---|---|
| `bronze` | kafka, schema-registry, minio |
| `verify-pan` | kafka, schema-registry, minio (contrôle positif sur le topic) |
| `silver`, `gold`, `lake`, `quarantine-backfill` | minio |
| `quality`, `reconcile`, `quality-rates`, `quality-fault`, `quality-probe` | minio |
| `spark-test`, `quality-test`, `spark-build`, `quality-build` | aucun |

### Mesures

Mesuré le 2026-12-19, conteneur qualité limité à 768 Mio, objectif < 600 Mo. Les colonnes :
- **Durée totale** : toute la commande pf.ps1, avec le contrôle mémoire (60 s de pause) et le
  démarrage du conteneur ;
- **Durée script** : le temps affiché par le module Python lui-même ;
- **Pic processus** : `getrusage` `ru_maxrss` du processus Python ;
- **`docker stats`** : le maximum observé, sans le cache de fichiers inactif ;
- **`memory.peak`** : le maximum du cgroup, cache de fichiers compris (les bibliothèques lues
  depuis l'image). Il est lu toutes les quelques secondes, donc c'est une borne basse si le
  conteneur s'arrête juste après son pic.

| Commande | Code | Durée totale | Durée script | Pic processus | `docker stats` | `memory.peak` |
|---|---|---|---|---|---|---|
| `quality-probe` | 0 | 1 min 12 s | 1,3 s | 429 Mio | — | 409 Mio |
| `reconcile` | 0 | 1 min 11 s | 1,5 s | 297 Mio | — | 237 Mio |
| `quality` | 0 | 1 min 22 s | 11,6 s | **527 Mio** | 435 Mio | **677 Mio** |
| `quality-rates` | 0 | 1 min 10 s | 1,8 s | 276 Mio | — | — |
| `quality-fault` | 1 (attendu) | 1 min 21 s | — | 473 Mio | 338 Mio | 592 Mio |
| `quality-test` | 0 | 1 min 36 s | 28,3 s (pytest) | — | 198 Mio | 373 Mio |
| `quality-probe` (2ᵉ passage, hors séquence) | **139** | 1 min 58 s | 1,3 s | 422 Mio | 320 Mio | 500 Mio |
| `quality-test` (après le correctif k) | 0 | 1 min 39 s | 28,9 s (pytest) | — | 198 Mio | 373 Mio |
| `quality-probe` (après le 1ᵉʳ correctif l) | **139** | 1 min 51 s | 1,5 s | 365 Mio | 282 Mio | 443 Mio |
| `quality-test` (avec `exit_process`, 60 tests) | 0 | 1 min 44 s | 35,7 s (pytest) | — | 253 Mio | 515 Mio |
| `quality-probe` × 3 (avec `exit_process`) | 0, 0, 0 | 1 min 10 s chacun | 1,3 à 1,5 s | 352 à 362 Mio | 14 à 267 Mio (échantillons) | 187 Mio (lu une seule fois sur 3) |
| `quality-fault` (avec `exit_process`) | 1 (attendu) | 1 min 19 s | — | 475 Mio | 350 Mio | 566 Mio |
| `quality` (avec `exit_process`) | 0 | 1 min 21 s | 12,2 s | 519 Mio | 433 Mio | 673 Mio |
| `reconcile` (avec `exit_process`) | 0 | 1 min 13 s | 2,3 s | 292 Mio | 42 Mio | 134 Mio |

Avec `exit_process`, le conteneur s'arrête dès la fin du script. L'échantillonneur, qui lit
toutes les quelques secondes, a donc souvent manqué la fin : les valeurs `docker stats` et
`memory.peak` des commandes courtes sont des bornes basses. Le pic du processus
(`getrusage`), lui, est exact.

« — » : valeur non relevée (aucun échantillon pendant un script trop court, ou mesure non
affichée par ce module).

Lecture : l'objectif est tenu par le **processus** (527 Mio au pire, pour `quality`, qui lit
les trois tables). Le **cgroup** atteint 677 Mio pour `quality`, au-delà de 600 mais sous la
limite de 768 Mio. La différence est du cache de fichiers, que le noyau peut récupérer. Le code
137 (OOM) n'est jamais apparu. Pour comparaison, les jobs Spark de la séquence montent de
1 015 à 1 403 Mio en `memory.peak` (limite 1,5 Go ; détail au § 12). Le code 139 du
2ᵉ et du 3ᵉ passage de la sonde est analysé au § 13. Il a disparu avec `exit_process`
(§ 14 l).

---

## 9. Commandes

| Windows | Linux / macOS | Effet |
|---|---|---|
| `.\pf.ps1 quality-build` | `make quality-build` | Construit l'image qualité, compare `pip freeze` aux épingles |
| `.\pf.ps1 quality-probe` | `make quality-probe` | Sonde delta-rs : protocole, lecture réelle, types pandas, montant max |
| `.\pf.ps1 quarantine-backfill` | `make quarantine-backfill` | Recalcule la quarantaine depuis tout Bronze (Silver contrôlé inchangé) |
| `.\pf.ps1 reconcile` | `make reconcile` | Loi de conservation (code 1 sinon) |
| `.\pf.ps1 quality [-Suite <nom>]` | `make quality [SUITE=nom]` | Suites GX (code 1 si une expectation critique échoue) |
| `.\pf.ps1 quality-rates [-PoisonEmitted 19]` | `make quality-rates [POISON_EMITTED=19]` | Matrice de confusion et taux |
| `.\pf.ps1 quality-fault` | `make quality-fault` | Panne provoquée (code **1** attendu) |
| `.\pf.ps1 quality-test` | `make quality-test` | `tests/quality` dans le conteneur qualité |
| `.\pf.ps1 pipeline` | `make pipeline` | bronze → silver → **quality** (porte bloquante) → gold |

Si une expectation critique échoue, le `pipeline` **ne lance pas gold** et sort en code 1 :
les tables Gold gardent leur dernier contenu validé.

---

## 10. Panne provoquée

`.\pf.ps1 quality-fault` :
1. lit les 500 premières lignes de Silver (toutes les colonnes), après une lecture complète de
   la table (`lake_io.read_first_rows`, § 14 l). Le résultat ci-dessous a été obtenu avec
   l'ancienne lecture, `head(500)`. Il est identique avec la nouvelle (2026-12-19 à 01:42 :
   code 1, exactement les deux mêmes expectations, 475 Mio) ;
2. remplace le montant de la ligne 0 par −12,50 et la ville de la ligne 1 par le numéro de
   test public 4111 1111 1111 1111 ;
3. écrit cette copie en Delta **local** dans `/tmp/payflow-fault-drill/` du conteneur. MinIO
   n'est pas touché, et la copie disparaît avec le conteneur (`--rm`) ;
4. lance la suite `silver_transactions` dessus, avec le même code que `quality --path`.

Attendu : **code 1**, et exactement `silver.amount_range` et `silver.no_clear_pan[city]` en
échec. Le code est 2 si une panne n'est pas détectée ou si une autre expectation échoue.

Résultat du 2026-12-19 : **code 1, comme attendu**.

```
expectations: 42 | failed: 2 | blocking (critical): 2
  silver.amount_range          FAILED  1 exception   sample of failing values: [-12.5]
  silver.no_clear_pan[city]    FAILED  1 exception   (contrôle sensible : valeurs supprimées)
expected critical failures: ['silver.amount_range', 'silver.no_clear_pan[city]']
observed critical failures: ['silver.amount_range', 'silver.no_clear_pan[city]']
RESULT: DRILL OK - both faults caught, nothing else failed: exit code 1 as expected
```

Les 40 autres expectations de `silver_transactions` sont restées OK. Le rapport complet
(`reports/quality/gx_fault_drill_<horodatage>.json`, non versionné) ne contient aucun numéro de
carte. Seuls les décimales de nombres flottants (`success_percent`) y forment des suites de 13 à
19 chiffres, et ces suites suivent toujours un point décimal. Les tables MinIO n'ont pas été
modifiées : la copie altérée était un Delta local dans `/tmp` du conteneur.

---

## 11. Tests

| Dossier | Où | Contenu |
|---|---|---|
| `tests/quality/` | conteneur qualité (`quality-test`) | Chaque suite passe sur des lignes valides. **Une** ligne fautive fait échouer **exactement** l'expectation attendue : montant ≤ 0 ou au-dessus du plafond, devise, pays, marchand nul ou blanc, horodatage futur, PAN en clair, `transaction_id` en double, décodage incohérent, raisons vides, raison inconnue. Paramètres YAML : chargement, puis échec propre sur une clé manquante. Conservation : clé manquante, comptée deux fois, inconnue, nulle, `duplicate_of` orphelin. Taux : résultat connu sur un jeu synthétique, faux positif listé, rappel cassé. Aucun PAN dans les rapports. |
| `tests/spark/test_classification_spark.py` | conteneur Spark (`spark-test`) | Classification commune, une ligne par cas (17 cas, dont le struct de nulls, un doublon et le renvoi corrigé d'un rejet), colonnes produites, idempotence du MERGE vers la quarantaine (Delta local dans `tmp_path`). |
| `tests/` (hôte) | `.\.venv\Scripts\python -m pytest -q` | Les codes du YAML sont identiques à ceux du code, bornes du montant, clés manquantes. `tests/spark` et `tests/quality` sont ignorés par le même mécanisme (`tests/conftest.py`) quand PySpark ou GX sont absents. GX n'est pas installé sur l'hôte. |

Comptes du 2026-12-19 :

| Suite | Commande | Résultat | Avant l'étape 4 |
|---|---|---|---|
| Qualité | `.\pf.ps1 quality-test` | **60 passed** en 35,7 s, 0 avertissement (avant les correctifs k et l : 56 passed, 253 avertissements) | — (nouvelle) |
| Spark | `.\pf.ps1 spark-test` | **97 passed** en 72,2 s | 72 |
| Hôte | `.\.venv\Scripts\python -m pytest -q` | **78 passed** en 17,1 s | 73 |

Les tests de l'hôte se lancent avec l'interpréteur du venv (Python 3.11.9), comme dans le README.
Le lanceur `py -3.11` choisit le Python 3.11 global, où les dépendances de développement ne
sont pas installées : pytest y est absent (« No module named pytest »).

Avant le correctif k (§ 14), `quality-test` affichait 253 avertissements pandas (« This
pattern … has match groups »), dus aux groupes capturants du motif anti-PAN. Deux tests ont été
ajoutés avec le correctif. Le premier fixe le **sens** du motif sur des cas limites : 12, 13, 19
et 20 chiffres, suite collée à une lettre, groupes séparés par des espaces. Il vérifie que
l'ancien motif et le nouveau donnent le même résultat. Le second fait passer le motif par des
chaînes Arrow (RE2) et échoue au moindre avertissement. Le correctif l a ajouté deux autres
tests (`test_quality_exit.py`), tous deux exécutés dans un sous-processus. L'un vérifie le
code de sortie et le vidage de la console par `exit_process`. L'autre vérifie que les fonctions
`atexit` sautées sont toutes connues et sans risque.

---

## 12. Preuves

Séquence du **2026-12-19**, dans l'ordre strict, un job à la fois. Chaque job passe par le
contrôle mémoire de pf.ps1 (§ 8), qui l'a toujours accepté. Minimum mesuré par le contrôle sur
toute la séquence : 5 884 Mo de mémoire virtuelle Windows libre et 2 412 Mo de `MemAvailable`
dans la VM, tous deux avant `verify-pan`, le seul job lancé avec Kafka. postgres est arrêté
pendant toute la séquence. Kafka et Schema Registry sont arrêtés aussi, sauf pour
`verify-pan`, qui en a besoin pour son contrôle positif sur le topic (relancés pour ce job
seulement). Les durées comprennent la pause de 60 s du contrôle mémoire, sauf pour `check` et
le pytest de l'hôte : ce sont des opérations légères, lancées sans ce contrôle. Pic :
`memory.peak` du conteneur du job.

| # | Commande | Code | Durée | Pic | Résultat |
|---|---|---|---|---|---|
| 0a | `check` | 1 (attendu) | 40 s | 904 Mio (tous conteneurs) | 22/26 OK. Les 4 KO sont postgres, arrêté exprès. Kafka, topics (rétention 7 jours), Schema Registry (versions [1, 2], BACKWARD) et MinIO (4 buckets) OK |
| 0b | `lake` | 0 | 2 min 10 s | 1 015 Mio | Bronze 67 094 (v7), Silver 65 330 (v1), ancienne table des rejets 1 472 (v1), Gold 28 / 711 / 14 avec les empreintes de l'étape 3. Quarantaine absente (pas encore créée). Protocole : § 1 f |
| 1 | `quality-build` | 0 | 3 min 33 s | 134 Mio (tous conteneurs) | Image de 1,17 Go, 45 paquets conformes aux épingles (§ 7) |
| 2 | `quality-probe` | 0 | 1 min 12 s | 409 Mio | delta-rs lit tout : **option A**. Bronze : 67 075 `OK` et 19 `DECODE_ERROR`, 19 clés `poison` |
| 3 | `silver` | 0 | 2 min 18 s | 1 231 Mio | Silver **+0**. Quarantaine des rejets **+1 472** (1 453 par les règles, 19 `DECODE_ERROR`), doublons **+292**. Retards gardés 276, lignes `OK` sans `transaction_id` 0. Par raison : montant 290, pays 291, devise 290, décodage 19, horodatage futur 301, marchand 281 |
| 4 | `quarantine-backfill` | 0 | 2 min 08 s | 1 200 Mio | **+0 / +0**. Silver inchangé (v1, même empreinte). Clés valides recalculées = clés de Silver (0 en trop, 0 manquante) |
| 5 | `reconcile` | 0 | 1 min 11 s | 237 Mio | 15/15 contrôles OK |
| 6 | `quality` | 0 | 1 min 22 s | 677 Mio | 107 expectations sur 3 suites, 0 échec |
| 7 | `quality-rates -PoisonEmitted 19` | 0 | 1 min 10 s | 276 Mio (processus) | 12/12 critères OK |
| 8 | `verify-pan` | 0 | 3 min 28 s | 1 403 Mio | Contrôles positifs OK (y compris la colonne binaire). 0 candidat dans les 8 tables. Vérité terrain : 61 527 PAN du topic, 0 retrouvé dans le lac. Jetons cohérents 1 000 / 1 000 |
| 9 | `quarantine-backfill` (2ᵉ) | 0 | 2 min 14 s | 1 190 Mio | **+0 / +0**, Silver inchangé |
| 10 | `gold` | 0 | 2 min 17 s | 1 128 Mio | Empreintes **identiques** à l'étape 3, Delta v2 |
| 11 | `quality-test`, `spark-test`, pytest hôte | 0, 0, 0 | 1 min 36 s, 2 min 19 s, 24 s | 373 Mio, 1 130 Mio, — | 56, 97 et 78 passed (§ 11) |
| 12 | `quality-fault` | 1 (attendu) | 1 min 21 s | 592 Mio | Exactement `silver.amount_range` et `silver.no_clear_pan[city]` (§ 10) |

Empreintes (`count:somme des hachages`). Bronze reste en v7 pendant toute la séquence :
aucun job n'y écrit. L'empreinte de Silver est vérifiée avant et après chaque
`quarantine-backfill`. Les empreintes Gold sont comparées à celles de l'étape 3.

| Table | Empreinte |
|---|---|
| `bronze.transactions` | `67094:450651316021272803559` |
| `silver.transactions` | `65330:-2496352187169643700954` |
| `gold.daily_kpis` | `28:7797911483277506609` |
| `gold.merchant_daily` | `711:10545534247388861169` |
| `gold.country_daily` | `14:8822091661934718757` |

Le 2ᵉ passage de `silver` a **créé** les deux tables de quarantaine avec le code commun, sans
rien ajouter à Silver. Le `quarantine-backfill` qui a suivi a ajouté **+0** : les deux jobs
classent donc de la même façon.

### Conservation (`docs/preuves/etape4_conservation.json`)

| Table | Version Delta | Lignes |
|---|---:|---:|
| `bronze.transactions` | 7 | **67 094** |
| `silver.transactions` | 1 | 65 330 |
| `quarantine.transactions_rejected` | 1 | 1 472 |
| `quarantine.transactions_duplicates` | 1 | 292 |
| Valides + rejetées + doublons | | **67 094** |

Clés nulles 0, clés en double 0, clés dans deux tables 0, clés Bronze perdues 0, clés
inventées 0, `duplicate_of` hors de Silver 0.

### Taux et matrice de confusion (`docs/preuves/etape4_rejection_rates.md`)

| Type injecté | VALID | DUPLICATE | AMOUNT_NOT_POSITIVE | COUNTRY_NOT_ALLOWED | CURRENCY_NOT_ALLOWED | DECODE_ERROR | EVENT_TIME_IN_FUTURE | MERCHANT_MISSING |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| NONE | 65 054 | | | | | | | |
| LATE_EVENT | 276 | | | | | | | |
| NON_POSITIVE_AMOUNT | | | 290 | | | | | |
| INVALID_CURRENCY | | | | | 290 | | | |
| INVALID_COUNTRY | | | | 291 | | | | |
| MISSING_MERCHANT | | | | | | | | 281 |
| FUTURE_TIMESTAMP | | | | | | | 301 | |
| DUPLICATE | | 292 | | | | | | |
| POISON | | | | | | 19 | | |

Cases vides = 0. Rappel et précision : **100 %** pour chaque type et chaque détecteur.
**0 faux positif, 0 faux négatif.**

| Taux | Attendu | Mesuré | Écart |
|---|---:|---:|---:|
| Rejet (quarantaine des rejets) | 2,1939 % (1 472) | 2,1939 % (1 472) | 0,0000 point |
| Doublons (quarantaine des doublons) | 0,4352 % (292) | 0,4352 % (292) | 0,0000 point |

Poison : 19 émis (résumé console du producteur), 19 présents dans Bronze, 19 détectés
(`DECODE_ERROR`).

### Fichiers de preuve versionnés

- `docs/preuves/etape4_conservation.json` (`reconcile`) ;
- `docs/preuves/etape4_gx_summary.json` (`quality` : 107 résultats, versions Delta validées) ;
- `docs/preuves/etape4_rejection_rates.md` et `.json` (`quality-rates`) ;
- `docs/preuves/etape4_verify_no_pan.txt` (`verify-pan`).

Les rapports GX complets restent dans `reports/quality/`, qui n'est pas versionné.

`etape4_gx_summary.json` et `etape4_conservation.json` ont été régénérés le 2026-12-19 à
01:44 et 01:46, par `quality` et `reconcile` avec les correctifs k et l. Leurs résultats sont
identiques : mêmes versions Delta (7, 1, 1, 1), mêmes comptes, 107 expectations sans échec,
15 contrôles OK. Seuls l'horodatage, la durée et le pic mémoire changent.

---

## 13. Incidents

**Redémarrage brutal de Windows, 2026-12-18 à 20:15.** Les événements 2004 (manque de
mémoire virtuelle) se sont succédé à 19:38, 19:56 et 20:14. Les plus gros consommateurs :
`vmmemWSL` 2,4 à 2,8 Go, `dwm` environ 0,7 Go, Chrome environ 0,55 Go. Puis Kernel-Power 41 à
20:15:40 : redémarrage sans arrêt propre. **Aucune opération lourde ne tournait** : la
plateforme était au repos (kafka, minio, schema-registry ; postgres arrêté) et seuls des
fichiers étaient écrits.

Après le redémarrage, il restait 940 Mo de mémoire virtuelle libre, Docker arrêté. La limite
de validation était de 20 112 Mo (16 Go de RAM + fichier d'échange fixe de 4 Go).

Conséquences :
- le contrôle mémoire est maintenant **dans pf.ps1** et le Makefile, et plus seulement dans un
  script de travail ;
- après un tel arrêt, il faut lancer `.\pf.ps1 check` et `.\pf.ps1 lake` avant tout job, pour
  vérifier Kafka et les tables Delta.

**Reprise du 2026-12-19.** Des applications ont été fermées, ce qui a laissé 10 072 Mo de mémoire
virtuelle libre avant le démarrage de Docker. Docker Desktop a ensuite été redémarré. `check` et
`lake` n'ont trouvé aucun dégât : Kafka, Schema Registry et MinIO étaient OK, toutes les tables
Delta étaient lisibles, et les comptes et empreintes étaient ceux de l'étape 3. La séquence du
§ 12 s'est ensuite déroulée sans échec.

**`quality-probe` en code 139, 2026-12-19 à 00:47 (hors séquence).** Après la séquence, la sonde
a été relancée pour lire le protocole des deux tables de quarantaine, qui n'existaient pas lors
du premier passage. Elle a tout affiché, jusqu'à `RESULT: OK`. Le processus s'est ensuite
arrêté avec `terminate called without an active exception` et le code 139 (SIGSEGV), **pendant
l'arrêt de l'interpréteur Python**, après le retour de `main()`.
- Le premier passage de 00:17, avec le même code et la même image, s'était terminé en code 0 :
  le plantage est donc **intermittent**.
- La sonde ne fait que lire : aucune table n'a été touchée, et le conteneur a été supprimé
  (`--rm`).
- La mémoire n'est pas en cause : 422 Mio pour le processus, 500 Mio de `memory.peak`, limite
  768 Mio, et pas de code 137.
- **Première hypothèse, réfutée** : la lecture interrompue `to_pyarrow_dataset().head(5)`.
  Elle a été remplacée par une lecture complète (§ 14 l). Pourtant, la sonde suivante
  (2026-12-19 à 01:05) a de nouveau rendu le code 139, après `RESULT: OK` : 365 Mio pour le
  processus, 443 Mio de `memory.peak`. Bilan : 2 plantages sur 3 passages de la sonde, aucun
  sur les autres commandes qui lisent le lac (`quality`, `reconcile`, `quality-rates`,
  `quality-fault`, un passage chacune).
- **Hypothèse actuelle, non prouvée** : un thread natif prend le verrou global de Python (GIL)
  pendant que l'interpréteur se termine.
  - `to_pyarrow_dataset()` enveloppe l'accès à MinIO dans un `pyarrow.fs.PyFileSystem`, un
    système de fichiers écrit en Python que les threads C++ d'Arrow appellent en prenant le
    GIL (vérifié dans le code de deltalake 1.7.0). `to_pandas()` passe par le même chemin.
  - Avec Python 3.11 (3.11.18 dans l'image), un thread qui demande le GIL pendant l'arrêt de
    l'interpréteur est terminé par `pthread_exit`, qui déroule sa pile.
  - Si ce déroulement traverse une fonction C++ `noexcept` (un destructeur, par exemple la
    fermeture d'un fichier ouvert par Arrow), le runtime C++ appelle `std::terminate` : c'est
    exactement le message `terminate called without an active exception`.
  - La sonde ouvre 11 tables Delta (les 8 du § 1 f et 3 lectures), plus que les autres
    commandes : elle a donc plus de ressources natives à libérer à la fin.
- **Contournement appliqué le 2026-12-19** (§ 14 l). Chaque commande qualité se termine par
  `lake_io.exit_process(code)` : la console est vidée, puis `os._exit(code)` termine le
  processus **sans la phase d'arrêt de l'interpréteur**, où se produisait le plantage.
- **Résultat : 6 passages sur le lac, aucun code 139**, entre 01:37 et 01:46.
  - `quality-probe` 3 fois de suite : code 0 à chaque fois, 352 à 362 Mio pour le processus.
  - `quality-fault` : code 1, attendu.
  - `quality` : code 0, 107 expectations, 0 échec.
  - `reconcile` : code 0, 15 contrôles OK.
  - Avant le contournement, la sonde plantait 2 fois sur 3. Trois réussites d'affilée par
    hasard auraient donc une probabilité d'environ 4 % (1/3 × 1/3 × 1/3). C'est un indice
    fort, pas une preuve.
- **La cause racine n'est pas supprimée** : elle n'est qu'évitée, en ne passant plus par l'arrêt
  de l'interpréteur. La correction de fond est le moteur `datafusion` (§ 14 m).

---

## 14. Points ouverts

a. **Kafka garde les PAN en clair pendant 7 jours** (rétention du topic `transactions`). Ce
   point n'a pas été touché à cette étape. En production : tokenisation à la source.

b. **Pas de VACUUM.** Les anciennes versions Delta restent lisibles (voyage dans le temps). Par
   exemple, Bronze v6 contient encore les 9 lignes `OK` sans `transaction_id` d'avant l'UPDATE.
   Un VACUUM (rétention ≥ 7 jours) supprimerait ces fichiers. Il est à décider : c'est une
   action destructive.

c. **Ancienne table `silver/transactions_rejected` conservée.** Elle n'est plus écrite (toujours
   en v1, 1 472 lignes). La supprimer est possible **quand** `reconcile`, `quality` et
   `verify-pan` sont OK sur la quarantaine : c'est le cas depuis le 2026-12-19 (§ 12). La
   décision reste à prendre. Il faut aussi retirer dans le **même** commit `SILVER_REJECTED`
   et l'entrée `silver.transactions_rejected` de `settings.TABLES` (sinon `lake` et
   `verify-pan` la signaleraient absente). Commande proposée, **non exécutée** :

   ```powershell
   docker compose run --rm --no-deps --entrypoint /bin/sh minio-init -c 'mc alias set payflow http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc rm --recursive --force payflow/silver/transactions_rejected'
   ```

   Les guillemets simples empêchent PowerShell d'interpréter `$MINIO_ROOT_*` : les variables
   sont lues par le shell du conteneur, et le mot de passe n'apparaît pas sur la ligne de
   commande Windows.

d. **La DLQ `transactions-dlq` n'est toujours pas alimentée.** Les messages illisibles sont en
   quarantaine (`DECODE_ERROR`, clé et empreinte), pas dans la DLQ.

e. **Le nombre de poison émis n'est pas persisté** : il n'est qu'au résumé console du
   producteur, d'où `-PoisonEmitted`. À faire : le producteur écrit un manifeste (comptes par
   type) à côté de son exécution.

f. **`quality.amount_max` est critique** : une vraie transaction de plus de 1 000 000 bloquerait
   le pipeline. Le plafond et sa sévérité sont à valider avec le métier.

g. **`quarantined_at`** vaut l'heure de la requête : une même valeur pour toutes les lignes d'un
   passage.

h. **Couplage de protocole Spark ↔ delta-rs** : si Delta Spark active un jour les *deletion
   vectors* ou le *column mapping*, delta-rs devra les lire. La sonde le signalera.

i. **Tout est relu à chaque passage** (Silver relit Bronze, la qualité relit les tables). C'est
   simple à 65 000 lignes, mais pas à grande échelle : il faudra du traitement incrémental
   (Change Data Feed).

j. **Pas de Data Docs GX** : le contexte est éphémère. Les rapports sont les JSON de
   `reports/quality/` et le résumé de `docs/preuves/`.

k. **Avertissements pandas dans `quality-test` : corrigé le 2026-12-19.** Le motif anti-PAN
   utilisait des groupes **capturants** `(^|…)…(…|$)`. pandas `str.contains` avertissait donc
   (« has match groups ») à chaque contrôle `no_clear_pan` : 253 avertissements, sans effet
   sur le résultat.
   - **Appliqué** : `suites.NO_CLEAR_PAN_REGEX` utilise des groupes non capturants,
     `(?:^|[^0-9A-Za-z])[0-9]{13,19}(?:[^0-9A-Za-z]|$)`. Le § 5 est à jour.
   - Deux tests ont été ajoutés : le sens du motif sur 14 cas limites, identique à l'ancien
     motif ; et les chaînes Arrow (RE2) sans aucun avertissement.
   - Résultat : `quality-test` **code 0, 0 avertissement** (58 passed avec ce correctif, 60 avec
     ceux du point l), au lieu de 56 passed et 253 avertissements.
   - Sur le lac, `quality` donne le même résultat avec le nouveau motif : 107 expectations,
     0 échec, 0 exception sur chaque contrôle `no_clear_pan` (2026-12-19 à 01:44).

l. **Code 139 à la fin de l'interpréteur (incident du § 13) : contourné le 2026-12-19.**
   - **1ᵉʳ correctif, sans effet sur le plantage, mais gardé** : les lectures interrompues
     `to_pyarrow_dataset().head(n)` sont remplacées par `lake_io.read_first_rows`. Cette
     fonction fait une lecture complète (`to_pyarrow_dataset().to_table(columns=…)`), puis
     garde les `n` premières lignes avec `slice(0, n)`.
     - `probe.py` ne lit plus que 3 colonnes. `fault_drill.py` lit toutes les colonnes, car
       sa copie doit être une table Silver complète.
     - Le chemin direct évite aussi l'avertissement de dépréciation de `to_pyarrow_table`.
     - La sonde consomme moins : 352 à 365 Mio pour le processus, au lieu de 422.
       `quality-fault` reste à 475 Mio, contre 473.
     - Malgré cela, la sonde a de nouveau planté (code 139).
   - **2ᵉ correctif, appliqué** : `lake_io.exit_process(code)`, une seule fonction appelée dans
     le bloc `if __name__ == "__main__":` de `probe`, `run`, `conservation`, `rates` et
     `fault_drill`. Elle appelle `logging.shutdown()`, vide stdout et stderr, puis
     `os._exit(code)`. L'interpréteur ne passe plus par sa phase d'arrêt, où se produisait le
     plantage.
   - **Fonctions `atexit` sautées, vérifiées** : recherche dans le code des bibliothèques de
     l'image et de Python, puis `tests/quality/test_quality_exit.py`. Ce test exécute dans un
     sous-processus ce que font les commandes, sans MinIO : import des 5 modules, une suite
     GX, l'écriture et la lecture d'une table Delta locale.
     - Il relève chaque fonction enregistrée et échoue sur toute fonction absente d'une liste
       justifiée. La seule qui écrit encore, `logging.shutdown`, est appelée par
       `exit_process`.
     - Les autres ne libèrent que ce que la fin du processus libère de toute façon :
       finaliseurs `weakref`, attente des threads `concurrent.futures`, client S3 propre à
       pyarrow (`pyarrow._s3fs.ensure_s3_finalized`, inutilisé : delta-rs a le sien), fichier
       temporaire de certifi, thread de tqdm.
     - Un second test vérifie le code de sortie et le vidage de la console, toujours dans un
       sous-processus.
   - **pytest n'est pas concerné** : aucun test ne lance un module comme `__main__`, et les deux
     tests n'appellent `exit_process` que dans un sous-processus. `quality-test` : **60 passed**.
   - **Résultat : 6 passages sur le lac après le correctif, aucun code 139** : `quality-probe`
     3 sur 3 (code 0), `quality-fault` (code 1, attendu), `quality` (code 0) et `reconcile`
     (code 0). Avant, la sonde plantait 2 fois sur 3.
   - **Limite** : une exception qui sort de `main()` passe encore par l'arrêt normal
     (traceback, code 1, ou 139 si le plantage survient à ce moment). Le code reste non nul
     dans tous les cas, donc le pipeline s'arrête quand même avant Gold.
   - La cause racine est **évitée, pas supprimée** : le moteur `datafusion` (point m) reste
     l'amélioration à prévoir.

m. **Amélioration future : moteur de lecture `datafusion`.** Le moteur « pyarrow » de deltalake
   est déprécié : `to_pandas()` et `to_pyarrow_table()` émettent un `DeprecationWarning` dans
   deltalake 1.7.0. L'avertissement est masqué par défaut, car il ne vient pas de `__main__`.
   - La migration conseillée est `engine="datafusion"` : Rust lit directement MinIO, sans
     système de fichiers Python appelé par les threads C++ d'Arrow. Elle supprimerait la cause
     supposée du code 139 : on pourrait alors revenir à une fin normale de l'interpréteur, au
     lieu de `os._exit` (point l).
   - Limites annoncées par deltalake : l'ordre des lignes n'est pas garanti, et quelques cas
     limites diffèrent (NULL, projections en double).
   - Il faudra relancer toutes les commandes qualité et leurs tests, puis remesurer la mémoire.
