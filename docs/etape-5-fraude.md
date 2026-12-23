# PayFlow — Étape 5 : moteur de fraude en streaming

Cette étape ajoute un moteur de détection de fraude **par carte**, en Spark Structured Streaming :

1. **Une seule requête Kafka → Kafka.** Elle lit le topic `transactions` et ne garde que les
   transactions valides au sens de Silver. Elle applique ensuite trois règles par carte
   (`VELOCITY`, `AMOUNT_OUTLIER`, `GEO_IMPOSSIBLE`) et publie une alerte Avro par règle
   déclenchée dans le topic `fraud-alerts` (sujet `fraud-alerts-value`, schéma id 3). Le lac
   n'est pas utilisé pendant le streaming.
2. **Une seule logique.** Les règles sont des fonctions Python pures
   (`src/payflow/fraud/rules.py`). Spark les appelle dans `applyInPandasWithState`, et
   l'évaluation les rejoue hors ligne sur Silver. Le rejeu du topic et le rejeu hors ligne
   donnent **les mêmes 589 alertes**, champ par champ.
3. **Des mesures contre les étiquettes du générateur** : précision, rappel brut, rappel sur les
   fraudes **détectables par construction**, et chaque faux positif avec sa cause.

Point de départ (étape 4, commit cea296d) :
- topic `transactions` : 67 094 messages, offsets de début 0 sur les 3 partitions, de fin
  22 118 / 22 387 / 22 589 ;
- Bronze : 67 094 lignes, dont 19 poison ;
- Silver : 65 330 lignes ;
- quarantaine : 1 472 rejets et 292 doublons ;
- topic `fraud-alerts` : vide.

> **État de ce document.** Les phases 0 à 6 sont terminées et validées. Les mesures viennent de
> quatre sources :
> - le rejeu `replay-20261220T221417Z` (2026-12-20, 22:13 à 22:16 UTC) ;
> - son extraction (22:43 UTC) et son évaluation (22:46 UTC) ;
> - la simulation en mémoire ;
> - l'analyse de la phase 0.
>
> La démo live (phase 7) n'a pas encore eu lieu. La latence de détection, la mémoire en continu
> et la mesure d'`AMOUNT_OUTLIER` de bout en bout sont **à mesurer en phase 7**.

---

## Résultat en bref

| Mesure | Valeur | Source |
|---|---|---|
| Rejeu | 67 094 messages en 7 micro-lots, code 0, 190 s, dont 60 s de pause du contrôle mémoire | sortie de `fraud-stream` (§ 10) |
| Alertes | **589** : `VELOCITY` 156, `AMOUNT_OUTLIER` 0, `GEO_IMPOSSIBLE` 433 | idem |
| Parité streaming / rejeu hors ligne | **589 / 589 identiques** : 0 en plus, 0 en moins, 0 différente | `etape5_parity.json` |
| Rappel sur détectables | `VELOCITY` 155/155, `GEO_IMPOSSIBLE` 414/414. `AMOUNT_OUTLIER` **non évaluable** (0 détectable) | `etape5_fraud_metrics.md` |
| Précision | 96,6 % au global (569/589). Les 20 alertes hors type sont toutes liées aux relances du producteur (§ 11) | idem |
| Mémoire | conteneur `spark` : 1 020 Mio au pic (66 % de 1,5 Gio). État : 60 297 cartes, 24 613 496 octets | `etape5_memory.txt`, sortie du job |
| `AMOUNT_OUTLIER` en simulation | rappel sur détectables 115/115, précision 22,1 %. Variante log(montant) : précision 80,4 % | `etape5_outlier_simulation.json` |
| Tests | hôte 163, Spark 108, qualité 72 (avant l'étape : 78, 97, 60) | § 13 |

---

## 1. Reconnaissance (phase 0)

Analyse en lecture seule du code, du lac et de Kafka (2026-12-20). Les scripts d'analyse sont
hors du dépôt : leurs chiffres viennent de leur sortie console.

### Fraudes injectées (Silver : 65 330 transactions valides)

| Type | Ce qui est étiqueté | Construction (`generator/scenarios.py`) | Canal | Dans Silver |
|---|---|---|---|---|
| `VELOCITY` | toute la rafale | 5 à 8 petits paiements en ligne chez des marchands différents, à 2 à 7 s d'écart (49 s au plus). Montant : 5 à 25 % de la moyenne du client. Aucun paiement normal pendant la rafale ni dans la fenêtre suivante | ECOM | 418 transactions, 74 rafales |
| `AMOUNT_OUTLIER` | la transaction | moyenne + 6 à 10 σ du profil du client (en MAD), de préférence chez un client qui a déjà au moins 10 paiements | POS 311, ATM 57, ECOM 45 | 413 |
| `GEO_IMPOSSIBLE` | le 2ᵉ paiement seulement | paiement POS/ATM dans un autre pays, à au moins 1 500 km du paiement précédent, moins d'une heure après. C'est le fraudeur qui est à l'étranger, pas le client | POS 348, ATM 66 | 414 |

Aucune fraude n'est en quarantaine. Les seules anomalies restées dans Silver sont les 276
`LATE_EVENT` (événements acceptés en retard).

### Rappel maximal atteignable par construction

| Règle | Plafond | Raison |
|---|---|---|
| `VELOCITY` | **155/418** par transaction (37,1 %) ; **58/74** par épisode | Le seuil est « ≥ 5 dans la fenêtre » : les premières transactions d'une rafale ne peuvent pas l'atteindre. Les 16 rafales tronquées (1 à 4 transactions) ne l'atteignent jamais (§ 11) |
| `AMOUNT_OUTLIER` | **0/413** | 60 297 cartes pour 65 330 transactions (médiane 1, maximum 9 par carte). Aucune carte n'atteint 10 transactions d'historique |
| `GEO_IMPOSSIBLE` | **414/414** | Chaque fraude suit un paiement physique de la carte |
| Global | 569/1 245 (45,7 %) | |

### Identité, ordre, doublons, montants

| Question | Réponse |
|---|---|
| Identité de la carte | `card_token` = `pan_token` de Bronze et Silver : SHA-256(sel + chiffres du PAN) en hexadécimal, calculé par `pii.pan_token_col`. Le même sel donne le même jeton, donc l'évaluation joint directement sur Silver. On compte 61 527 jetons dans Bronze et 60 297 dans Silver. Un jeton correspond à un seul `customer_id` et inversement, sans exception. Aucun jeton n'apparaît sur deux partitions, et la clé Kafka est le `customer_id` pour 100 % des messages décodés |
| Ordre | Sur chaque partition, `kafka_timestamp` ne décroît jamais quand l'offset augmente. Seules 19 transactions ont un `event_time` hors ordre, toutes marquées `is_late_event` |
| Doublons de Silver | Silver garde la première copie par `(kafka_timestamp, kafka_partition, kafka_offset)`. Les 292 copies sont toutes sur la même partition que l'original, avec un offset plus grand. La copie est toujours la transaction suivante de la carte, au plus 10,5 s après l'original. « Premier par offset » fait donc le même choix que Silver |
| Montants | Chaîne à 2 décimales, en `decimal(12,2)` dans Silver. Répartition par devise : MAD 55 174, EUR 6 698, USD 1 442, GBP 1 318, AED 698. Le modèle de données (§ 2.6) impose de comparer en MAD avec la table de change fixe |
| Villes | 14 villes dans `generator/reference_data.py`. Chaque message porte aussi les coordonnées du marchand, à ± 0,03° du centre de sa ville. Le paquet `generator/` n'est pas monté dans le conteneur Spark, d'où les copies dans `config/fraud_rules.yaml` (§ 6) |
| Code réutilisable en streaming | `rule_reasons` et `typed_amount` (`common/classification.py`) oui. `classify()` non, à cause de `persist()` et d'une fenêtre `row_number`. `decode_kafka_values` lançait une action : il a reçu un paramètre optionnel `schema_ids` (ids préchargés), sans changer son comportement par défaut |
| Image Spark (avant) | Python 3.10.12, pip 22.0.2, ni pandas, ni pyarrow, ni numpy : `applyInPandasWithState` était impossible. PySpark 3.5.10 demande pandas ≥ 1.0.5 et pyarrow ≥ 4.0.0 |
| Kafka | Kafka : `-Xms256m -Xmx512m`, limite 1 Gio. Schema Registry : `-Xms128m -Xmx256m`, limite 512 Mio. `fraud-alerts` : 3 partitions, rétention 7 jours, vide. Le sujet `fraud-alerts-value` n'existait pas encore ; la compatibilité globale est `BACKWARD` |
| Réglages Spark | `spark-defaults.conf` met `shuffle.partitions` à 4 et ne règle pas `arrow.maxRecordsPerBatch`. Le job fixe 3 et 2000 **pour lui seul** (§ 2) |
| Mémoire de référence | Kafka et Schema Registry seuls, 60 s après le démarrage : Kafka 514,7 Mio / 1 Gio, Schema Registry 251,9 Mio / 512 Mio, `MemAvailable` de la VM WSL 2 541 Mo |

---

## 2. Architecture

```
 topic transactions   3 partitions, clé customer_id, Avro Confluent (schémas v1 id 1, v2 id 2)
   │  readStream kafka : earliest (replay) ou latest (live), maxOffsetsPerTrigger 10 000,
   │  failOnDataLoss true
   ▼
 conteneur spark (profil "spark", local[2], driver 768m, limite 1,5 Gio), UNE requête :
   1. décodage           decode_kafka_values(schema_ids=[1, 2]) : ids lus au démarrage
   2. colonnes Bronze    champs métier + card_token = pan_token(PAN, sel) ; aucune colonne PAN
   3. classification     POISON (non décodé) | REJECTED (règles Silver) | VALID
                         observe("input") : messages, poison, rejected, valid
   4. moteur             groupBy(card_token).applyInPandasWithState("append", NoTimeout)
                         -> rules.process_card(état de la carte, ses transactions du lot
                            triées par (kafka_partition, kafka_offset))
                         observe("alerts") : alertes par règle
   5. encodage           0x00 + id 3 sur 4 octets big-endian + to_avro(struct du contrat)
   │                                       │
   │ checkpoint : offsets + état           │ writeStream kafka, acks=all, clé = card_token
   ▼                                       ▼
 volume Docker fraud_checkpoints        topic fraud-alerts (3 partitions, 7 jours)
 monté sur /checkpoints                    │
                                           │ .\pf.ps1 fraud-dump   (hôte, .venv)
                                           ▼
                                 data/fraud/alerts_<run_id>.jsonl   (non versionné)
                                           │ .\pf.ps1 fraud-eval   (conteneur quality,
                                           │  delta-rs, MinIO seul, lit Silver, Bronze
                                           ▼  et la quarantaine)
                  docs/preuves/etape5_fraud_metrics.md|json, etape5_parity.json
```

**Deux modes** (`--mode`, commandes `fraud-stream` et `fraud-live`) :

| | `replay` | `live` |
|---|---|---|
| Lecture | depuis `earliest` : tout le topic | `latest` au tout premier démarrage, puis reprise au dernier offset traité |
| Déclenchement | `availableNow` : s'arrête à la fin des données disponibles | toutes les 5 s |
| Checkpoint | `/checkpoints/fraud-<run_id>`, un par rejeu. Un nouveau rejeu repart de zéro ; `-RunId` reprend un rejeu inachevé | `/checkpoints/fraud-live`, repris à chaque démarrage |
| `run_id` | `replay-AAAAMMJJTHHMMSSZ` | `live-AAAAMMJJTHHMMSSZ` |
| Arrêt | fin des données | `-Duration <s>`, Ctrl+C ou `docker stop` (SIGTERM, puis `query.stop()`) |

**Réglages propres à ce job** (`JOB_CONF` de `fraud_stream.py`, par-dessus `spark-defaults.conf`) :

| Réglage | Valeur | Raison |
|---|---|---|
| `spark.sql.shuffle.partitions` | 3 | Égal au nombre de partitions Kafka et de partitions du state store. Figé dans le checkpoint au premier run. Les autres jobs gardent 4 |
| `spark.ui.enabled` | `false` | Le sel est un littéral du plan (§ 3) |
| `spark.sql.execution.arrow.maxRecordsPerBatch` | 2000 | Borne la taille d'un lot Arrow envoyé au worker Python, donc sa mémoire |
| `spark.sql.streaming.stateStore.providerClass` | `HDFSBackedStateStoreProvider` | Le fournisseur par défaut, nommé explicitement (§ 3) |
| `maxOffsetsPerTrigger` (source) | 10 000 | Borne la taille d'un micro-lot : 7 lots pour 67 094 messages |
| `failOnDataLoss` (source) | `true` | Si des offsets ont disparu (rétention dépassée), la requête s'arrête au lieu de sauter des messages en silence |
| `kafka.acks` (sink) | `all` | |
| Driver | 768m, `local[2]`, conteneur limité à 1,5 Gio | Inchangé depuis l'étape 3. Pic mesuré : 1 020 Mio (66 %). Aucune hausse n'est proposée |

---

## 3. Comparaison des options et raisons du choix

### Moteur

| Option | Ce qu'elle apporte | Ce qui bloque ou coûte ici | Choix |
|---|---|---|---|
| **`applyInPandasWithState`** | Un état arbitraire par clé : file des temps, accumulateurs de Welford, dernière position, ids récents. La fonction appelée est du Python pur, rejouable hors ligne sans Spark. Le moteur tourne dans l'image Spark de l'étape 3, avec le même décodage, le même jeton et la même classification que Bronze et Silver | Sérialisation Arrow vers un worker Python. pandas, pyarrow et numpy à ajouter à l'image (§ 7). Latence au rythme des micro-lots (5 s en live) | **Retenu** |
| Fenêtres SQL (`window`, `groupBy`, watermark) | Tout reste dans Catalyst, sans Python | `VELOCITY` : une fenêtre glissante compte par fenêtre et non « à cette transaction, ≥ 5 dans les 10 dernières minutes », et une rafale tombe dans plusieurs fenêtres. `AMOUNT_OUTLIER` demande un profil calculé sur **tout** l'historique de la carte. `GEO_IMPOSSIBLE` demande la transaction **précédente**, or les fonctions de fenêtre non temporelles (`lag`, `row_number`) ne sont pas supportées sur un DataFrame streaming. Enfin, le rejeu hors ligne demanderait une seconde implémentation | Écarté |
| `foreachBatch` + état dans une table Delta | Du code batch ordinaire à chaque lot, et un état lisible dans le lac | MinIO devrait tourner pendant tout le streaming, avec un MERGE de l'état à chaque micro-lot. L'écriture dans Kafka et la mise à jour de l'état ne seraient pas atomiques : après un crash, il faudrait gérer à la main le lot rejoué. Ce serait aussi un second écrivain Delta. Le brief impose une seule requête, sans sink Delta | Écarté |
| Flink ou Kafka Streams | Traitement événement par événement, état RocksDB, latence plus basse : c'est l'outil naturel en production | Un moteur de plus à déployer et à faire tenir dans la VM de 4 Go, déjà occupée par Kafka (1 Gio), Schema Registry (512 Mio) et Spark (1,5 Gio). Kafka Streams s'écrit en Java ou Scala. Le décodage, le jeton salé et les règles Silver seraient à réécrire, ce qui ferait deux implémentations du même contrat | Écarté (piste pour la production) |

### État : state store par défaut ou RocksDB

| | `HDFSBackedStateStoreProvider` (retenu) | RocksDB |
|---|---|---|
| Où vit l'état | Dans une table de hachage par partition, en mémoire JVM de l'exécuteur, plus des fichiers delta et snapshot dans le checkpoint | Dans une base RocksDB native (hors du tas JVM), sur le disque local, sauvegardée dans le checkpoint |
| Mesuré ici | 60 297 lignes, une par carte : **24 613 496 octets (24,6 Mo)** à la fin du rejeu. Maximum : 32 532 408 octets, au lot 4 | non activé |
| Quand l'utiliser | État de quelques dizaines de Mo | Millions de clés, état de plusieurs Go, pauses du ramasse-miettes |

Avec 24,6 Mo pour 60 297 cartes, l'état tient largement dans un driver de 768 Mo. RocksDB
ajouterait une bibliothèque native et des réglages, sans rien apporter. Il reste **l'option
documentée pour la grande échelle**.

Changer de fournisseur demande un nouveau checkpoint, donc un nouveau rejeu : le fournisseur,
comme le nombre de partitions de l'état, est figé par le premier run.

`memoryUsedBytes` n'est pas monotone d'un lot à l'autre : 16 206 752 octets au lot 3,
32 532 408 au lot 4, 22 402 232 au lot 5. Le nombre de lignes, lui, croît régulièrement. Cet
écart n'est pas analysé ici.

### Checkpoint : volume local plutôt que s3a

- **Sur s3a**, le renommage n'est pas atomique. Or le checkpoint (journal des offsets, journal
  des commits, fichiers d'état) repose sur des créations de fichiers atomiques par renommage. Un
  crash pourrait laisser un fichier partiel. C'est aussi lent : chaque micro-lot écrit plusieurs
  petits fichiers. Enfin, MinIO devrait tourner pendant tout le streaming, et la VM de 4 Go n'a
  pas de marge pour un service de plus.
- **Sur le volume nommé local** `fraud_checkpoints` (`payflow_fraud_checkpoints` côté Docker),
  monté sur `/checkpoints` :
  - le renommage est atomique (système de fichiers local) ;
  - c'est rapide ;
  - le checkpoint survit au conteneur, qui est supprimé à chaque fin de job (`--rm`) ;
  - `/checkpoints` appartient à l'utilisateur `spark` (185:185) dans l'image, vérifié par
    `test -w` avant le rejeu.
- **Contrepartie** : les offsets et l'état sont liés à cet hôte Docker. Supprimer le volume
  les perd. Un rejeu complet ne reste alors possible que tant que Kafka garde les messages
  (§ 17).

### Interface Spark désactivée

`pii.pan_token_col` place le sel comme **littéral** dans l'expression de `card_token`. Tout
plan d'exécution qui contient cette expression contient donc le sel. Or l'onglet SQL de
l'interface Spark (port 4040) affiche ces plans à quiconque peut l'atteindre. Le job fixe donc
`spark.ui.enabled=false`.

Le suivi passe par le journal du driver, qui ne contient que des comptes, et par les métriques
`observe()`. Le journal du rejeu ne contient aucun plan.

---

## 4. Les trois règles (`config/fraud_rules.yaml`)

Le fichier est la source unique. `src/payflow/fraud/config.py` le valide au chargement : sur
une clé manquante ou une valeur impossible, le moteur refuse de démarrer. Les règles ne
regardent **que les données**, jamais les étiquettes `*_injected`, qui ne servent qu'à mesurer.

### `VELOCITY` (test de carte)

- **Condition** : la carte compte au moins 5 transactions valides (`min_count: 5`) dont
  l'`event_time` tombe dans [t − 600 s, t] (`window_seconds: 600`). Les deux bornes sont
  incluses, et la transaction courante est comprise.
- **Ordre** : le compte suit l'ordre canonique. Une transaction ne voit que celles qui la
  précèdent.
- **État** : la liste triée des `event_time` encore dans la fenêtre. À chaque transaction, tout
  ce qui est strictement avant t − 600 s est purgé.
- **Alerte** : `metric_value` = nombre de transactions dans la fenêtre, `threshold` = 5. Une
  rafale de 8 alerte sur ses 5ᵉ, 6ᵉ, 7ᵉ et 8ᵉ transactions.
- **Flux normal** : le générateur laisse au moins 3 min entre deux paiements normaux, donc 5
  paiements normaux couvrent au moins 12 min. Pas de faux positif structurel.

### `AMOUNT_OUTLIER` (montant anormal)

- **Calcul** : x = montant converti en MAD, puis z = (x − moyenne) / écart-type. La moyenne et
  l'écart-type portent sur les transactions valides **passées** de la carte, la courante
  exclue. L'écart-type est celui de l'échantillon (n − 1). Ils viennent d'accumulateurs de
  Welford (n, moyenne, M2), en O(1) par transaction.
- **Alerte** si :
  - la carte a au moins 10 transactions passées (`min_history: 10`) ;
  - l'écart-type est strictement positif ;
  - z > 3 (`z_threshold: 3.0`). Le test est unilatéral (montants élevés) et strict : z = 3
    n'alerte pas.
- **Profil** : une transaction alertée **ne met pas à jour** le profil (§ 6.5).
- `metric_value` = z, `threshold` = 3.

### `GEO_IMPOSSIBLE` (déplacement impossible)

- **Canaux** : paiements POS et ATM seulement (`channels: [POS, ATM]`). Un paiement ECOM est
  ignoré et ne déplace jamais la carte.
- **Vitesse** = distance haversine entre les centres-villes du paiement courant et de la
  dernière position (rayon terrestre 6 371 km), divisée par max(|t − t_position|, 1 s)
  (`min_delta_seconds: 1`). Alerte si la vitesse dépasse 500 km/h (`max_speed_kmh: 500.0`).
- **Position** : elle n'est mise à jour que si t ≥ t_position (position monotone, § 6.3). Un
  paiement alerté devient aussi la position (`update_position_on_alert: true`, § 6.1).
- **Ville inconnue** : une ville absente de la table ne donne ni position ni alerte. Elle est
  comptée dans `geo_unknown_city`, qui vaut 0 sur le rejeu.
- `metric_value` = vitesse en km/h, `threshold` = 500.

**Plusieurs règles sur une transaction.** Une transaction peut en déclencher plusieurs : elle
reçoit une alerte par règle, dans l'ordre `VELOCITY`, `AMOUNT_OUTLIER`, `GEO_IMPOSSIBLE`.

**`engine_version: "1.0.0"`** est écrit dans chaque alerte. Il change quand une règle change,
pour que deux versions des règles ne soient jamais mélangées dans une évaluation.

### Entrée du moteur

Le moteur ne reçoit que les transactions **valides au sens de Silver**, c'est-à-dire décodées
et sans raison de rejet :
- **décodée** : `decode_status = OK` et `transaction_id` non nul. Le « struct de nulls »
  produit par `from_avro` en mode PERMISSIVE est classé POISON ;
- **sans raison de rejet** : `rule_reasons` est vide, avec les mêmes paramètres
  `config/silver_rules.yaml` que Silver.

Les messages POISON et REJECTED sont comptés (`observe`) puis écartés. La DLQ reste hors
périmètre (§ 17). Un doublon est VALID à ce stade : c'est le moteur qui l'écarte.

Les colonnes d'entrée sont exactement `rules.TX_FIELDS` :
- `transaction_id`, `card_token`, `customer_id` ;
- `event_time_us`, `kafka_timestamp_us` (en microsecondes) ;
- `kafka_partition`, `kafka_offset` ;
- `channel`, `city` ;
- `amount` (le texte du `decimal(12,2)` de Silver), `currency`.

Le PAN n'est lu **qu'à l'intérieur** de l'expression de `card_token`, et il ne devient jamais
une colonne. La même garde que Bronze (`settings.FORBIDDEN_COLUMNS`) arrête le job si une
colonne interdite ou une colonne imbriquée subsiste.

### Ordre canonique

L'état dépend de l'ordre des transactions. L'ordre canonique est `(kafka_partition,
kafka_offset)`. C'est un ordre **total** pour une carte, parce qu'une carte reste toujours sur
la même partition :
- la clé Kafka est le `customer_id` ;
- un client a une seule carte ;
- la phase 0 n'a trouvé aucune exception.

À chaque micro-lot :
- `process_card` reçoit tous les morceaux pandas de la carte (2 000 lignes au plus chacun),
  les concatène et les trie ;
- l'état complet passe d'un lot au suivant.

Les alertes ne dépendent donc pas du découpage en micro-lots. C'est testé de deux façons :
- sur l'hôte : un appel ou N appels successifs avec l'état intermédiaire ;
- dans Spark : un fichier par micro-lot ou tout en un lot.

Sur le vrai topic, les 7 micro-lots du rejeu donnent exactement les alertes du rejeu hors
ligne, où chaque carte est traitée en un seul appel (§ 11).

Cet ordre ne tient que si la clé, le partitionneur et le nombre de partitions (3) ne changent
pas (§ 16).

### Doublons

Un doublon est une même `transaction_id` envoyée deux fois : une relance du producteur, ou
l'anomalie `DUPLICATE` du générateur.

- **Règle** : l'état de la carte garde ses 16 dernières `transaction_id`, en file
  (`dedup.recent_transaction_ids: 16`). Une transaction déjà vue est ignorée et comptée. C'est
  donc la **première** occurrence dans l'ordre des offsets qui est traitée, comme dans Silver.
- **Dimensionnement** : le générateur copie l'un de ses 1 000 derniers événements normaux. À
  0,35 transaction/s ou plus, cela représente au plus 16 transactions d'une même carte, avec au
  moins 3 min entre deux paiements. Un test hôte le vérifie.
- **Sur le lac** : la copie est toujours la transaction suivante de la carte, au plus 10,5 s
  après l'original (phase 0).
- **Sur le rejeu** : 292 doublons ignorés, autant que dans Silver, et 65 330 transactions
  traitées, autant que de lignes Silver.

### Garanties : au moins une fois, et `alert_id` déterministe

- **Le sink Kafka livre au moins une fois.** Si le job tombe entre l'écriture dans Kafka et le
  commit du checkpoint, le micro-lot est rejoué et ses alertes repartent une seconde fois.
- **`alert_id` = sha256(`"<transaction_id>|<rule>"`)** en hexadécimal. La même transaction
  alertée par la même règle reçoit le même id, quels que soient le run, le découpage en lots ou
  le rejeu. L'aval peut donc dédoublonner sur `alert_id`.
- **L'évaluation compte les copies** (contrôle e1) : 0 sur le rejeu, avec 589 alertes uniques
  sur 589.
- **Un nouveau rejeu** republie les mêmes `alert_id` avec un autre `run_id`. Un consommateur
  filtre sur `run_id` (c'est ce que fait `fraud-dump`) ou dédoublonne sur `alert_id`.
- **Les compteurs du moteur** (`processed`, `duplicates_ignored`, `geo_unknown_city`) sont des
  accumulateurs Spark : une tâche relancée compterait deux fois. Seuls ces comptes sont
  concernés, pas les alertes.

---

## 5. Contrat de l'alerte (`schemas/fraud_alert_v1.avsc`)

Le sujet est `fraud-alerts-value`, en compatibilité `BACKWARD` : version 1, **schéma id 3**. La
clé Kafka est `card_token`. Les messages utilisent le cadrage Confluent : en-tête `00 00000003`,
puis le corps Avro.

| Champ | Type Avro | Contenu |
|---|---|---|
| `alert_id` | string | sha256(`transaction_id\|rule`) en hexadécimal (64 caractères) |
| `run_id` | string | `replay-…` ou `live-…` (heure UTC de démarrage) |
| `transaction_id` | string | UUID de la transaction alertée, comme dans Silver |
| `card_token` | string | Jeton salé de la carte (64 caractères hexadécimaux), jamais le PAN |
| `customer_id` | string | Client de la carte, clé Kafka de la transaction |
| `rule` | enum `FraudRule` | `VELOCITY`, `AMOUNT_OUTLIER`, `GEO_IMPOSSIBLE` : les mêmes noms que `fraud_type_injected` |
| `metric_value` | double | Nombre de transactions, z ou km/h selon la règle |
| `threshold` | double | Seuil de la règle au moment de l'alerte |
| `event_time` | long `timestamp-micros` | `event_time` de la transaction |
| `source_kafka_timestamp` | long `timestamp-micros` | Horodatage Kafka du message : début de la latence de détection |
| `source_partition`, `source_offset` | int, long | Position du message : l'ordre canonique |
| `detected_at` | long `timestamp-micros` | Heure de production de l'alerte (horloge du conteneur Spark) |
| `engine_version` | string | `engine_version` de la configuration |

**Tous les champs sont obligatoires** : aucune union, aucune valeur par défaut. Côté Spark,
les colonnes de sortie du moteur sont `NOT NULL`, exactement comme dans le contrat Avro :
`to_avro` n'a rien à signaler, et une alerte dont un champ serait nul est refusée
(`alert_row`).

**Vérification au démarrage.** Le job relit le schéma enregistré et vérifie qu'il correspond
à ce qu'il écrit (`check_alert_schema`) :
- les noms des champs et leur ordre ;
- les symboles de l'énumération ;
- l'absence de champ optionnel.

Sinon, il refuse de démarrer. Aucun champ ne porte un PAN ni n'en a la forme, et un test le
vérifie.

---

## 6. Décisions et leur preuve

### 6.1 `update_position_on_alert: true`

La question : un paiement **alerté** devient-il la position de la carte ?

- **Phase 0** : la proposition était `false`, pour supprimer les 19 faux positifs « retour au
  domicile » vus sur le lac.
- **Simulation** (phase 1, `etape5_outlier_simulation.json`, 21 600 événements, 300 cartes) :

  | `update_position_on_alert` | Alertes GEO | Fraudes GEO détectées | Faux positifs (sans fraude) |
  |---|---:|---:|---:|
  | `true` | 128 | 128/128 | **0** |
  | `false` | 1 305 | 123/128 | **1 171** (+ 11 alertes sur une fraude d'un autre type) |

- **Pourquoi `false` crée une cascade** :
  - pour le générateur, le paiement frauduleux devient le « paiement précédent » de la carte.
    Un voyage légitime vers la ville de la fraude lui paraît donc plausible ;
  - avec `false`, le moteur compare chaque paiement fait là-bas à l'ancienne position ;
  - chaque alerte laisse l'ancienne position en place, donc les alertes s'enchaînent jusqu'à
    ce que le trajet devienne plausible.
- **Décision du 2026-12-20** : `true`, la règle d'origine. Le paiement physique le plus récent
  est toujours la position, alerté ou non.
- **Sur le lac** : 19 faux positifs GEO.
  - 17 viennent d'une position posée dans le run précédent du producteur (§ 11).
  - Les **2 autres** sont classés « position posée par une fraude (même run) ». La ville de la
    fraude est devenue la position, et le paiement physique suivant au domicile, 131,1 s et
    68,5 s plus tard, est jugé impossible. **C'est la contrepartie de `true`.**
  - Les heures montrent que ces 2 cas viennent eux aussi d'une relance du producteur. La
    fraude et le faux positif sont dans deux lancements différents, à moins de 2 min d'écart,
    donc regroupés dans le même « run » par la règle des 120 s (§ 11).
  - Au sein d'un même lancement, le générateur fait attendre le client jusqu'à ce que le
    retour soit plausible : c'est pourquoi la simulation donne 0 faux positif.
- **Contrepartie en production** : quand une carte est utilisée à l'étranger par un fraudeur
  pendant que son titulaire reste chez lui, le paiement suivant du titulaire au domicile
  déclenchera **une** alerte de plus. Il n'y a pas de cascade : ce paiement redevient la
  position.

### 6.2 Centres-villes, pas les coordonnées du message

Les distances sont calculées entre les **centres-villes** de `config/fraud_rules.yaml`, copiés
de `generator/reference_data.py` (un test vérifie qu'ils sont égaux). Elles ne sont pas
calculées entre les coordonnées du marchand portées par le message, qui sont à ± 0,03° du centre.

- **Mesure de la phase 0** : avec les coordonnées du message, il y a **13 faux positifs de
  plus**. Ce sont deux paiements dans **la même ville**, à 20 à 47 s d'écart : quelques
  kilomètres en quelques secondes dépassent 500 km/h.
- **Cause** : des lancements du producteur à moins de 2 min d'écart, qui repartent chacun
  d'un état vierge.
- **Avec les centres-villes**, deux paiements dans la même ville sont à 0 km : ces 13 faux
  positifs disparaissent.
- **Contrepartie** : les déplacements à l'intérieur d'une ville ne sont jamais mesurés.

### 6.3 |Δt| et position monotone

- **La règle du brief** était Δt = max(t − t_précédent, 1 s). Pour un événement en retard
  (`event_time` 2 à 6 h dans le passé, accepté par Silver : 276 dans Silver), t − t_précédent
  est négatif. Δt vaut alors 1 s, et n'importe quelle distance devient une vitesse impossible.
- **Règle retenue** : on prend |t − t_position|, et la position ne bouge que si
  t ≥ t_position. Un événement en retard est comparé à sa vraie distance dans le temps, et il
  ne devient jamais la position. Le générateur suit la même logique : son état n'avance que
  si `event_time ≥ last_ts`.
- **Test** : `test_geo_late_event_uses_absolute_delta_and_does_not_move_the_card`.

Variantes de la règle GEO mesurées sur le lac en phase 0 :

| Variante | Fraudes détectées | Faux positifs |
|---|---|---:|
| Règle du brief telle quelle (coordonnées du message) | 414/414 | 45 |
| + \|Δt\| et position monotone | 414/414 | 32 |
| + pas de mise à jour de la position après une alerte | 414/414 | 13 |
| **\|Δt\| + position monotone + centres-villes** (configuration retenue, avec `true`) | 414/414 | **19** |

La dernière ligne est la configuration du rejeu. L'évaluation de la phase 6 retrouve
exactement 19 faux positifs GEO.

### 6.4 Montants convertis en MAD

- **Pourquoi** : le profil d'un client se compare dans une seule devise. Le moteur utilise la
  table de change fixe du modèle de données, copiée dans `config/fraud_rules.yaml` (un test
  vérifie qu'elle est égale à celle de `reference_data`) :

  | MAD | EUR | GBP | USD | AED |
  |---|---|---|---|---|
  | 1,0 | 10,8 | 12,6 | 9,3 | 2,5 |

- **Précision** : le produit montant × taux est exact (`Decimal`). Le `float` ne sert qu'à la
  statistique (moyenne, écart-type, z).
- **Test** : `test_outlier_compares_amounts_in_mad`.

### 6.5 Profil non mis à jour après une alerte `AMOUNT_OUTLIER`

- **Pourquoi** : une fraude ne doit pas élargir le profil qui sert à la juger. Sinon, une
  seconde grosse fraude paraîtrait moins anormale (empoisonnement de la référence).
- **Test** : `test_alerted_outlier_does_not_update_the_profile`.
- **Contrepartie** : un gros paiement légitime alerté (un faux positif) n'est pas appris non
  plus. Un client dont les dépenses augmentent vraiment continuera d'être alerté, tant que ses
  nouveaux montants restent au-delà de z = 3 par rapport à l'ancien profil (§ 16).
- **Cas symétrique** : une fraude injectée **avant** que la carte ait 10 transactions ne peut
  pas être alertée. Elle entre dans le profil et l'élargit. Les fraudes suivantes de la même
  carte sont alors comptées « non détectables (profil pollué) » : 6 cas sur 135 dans la
  simulation.

### 6.6 « Détectable par construction »

Une fraude est détectable si elle est visible par construction. Ce critère se calcule sur les
données et les étiquettes **seulement**, jamais sur les alertes
(`metrics.detectable_by_construction`, partagé par la simulation et l'évaluation) :
- **`VELOCITY`** : au moins 5 transactions uniques de la carte dans [t − 600 s, t], dans l'ordre
  canonique ;
- **`AMOUNT_OUTLIER`** : au moins 10 transactions uniques antérieures, et aucune fraude
  `AMOUNT_OUTLIER` injectée plus tôt, alors que la carte n'avait pas encore cet historique ;
- **`GEO_IMPOSSIBLE`** : un paiement POS/ATM qui suit un autre paiement POS/ATM de la carte.

Le contrôle bloquant c) exige un rappel de 100 % sur ces fraudes.

---

## 7. Image Spark (`payflow/spark:3.5.10-delta3.3.3-py1`)

- **Nouveau tag**, l'ancienne image est conservée. L'image a été construite le 2026-12-20 par
  `.\pf.ps1 spark-build`, lancé à la main hors de la session de travail (créée à 21:47:45 UTC).
- **Ajouts** (`docker/spark/requirements-spark.txt`) : pandas 2.2.3, pyarrow 17.0.0, numpy
  1.26.4 (la dernière version 1.x, par prudence avec Spark 3.5) et python-dateutil 2.9.0.post0
  (§ 15).
- **Versions transitives figées** dans `docker/spark/constraints-spark.txt`.
  - Ce fichier est généré **dans l'image cible** (Linux, CPython 3.10.12, wheels seulement) par
    `.\pf.ps1 spark-constraints` : un conteneur jetable de l'image précédente fait
    `pip install`, puis `pip freeze`.
  - Il ne vient pas du `.venv` Windows, qui tourne en Python 3.11.
- **Installation** : `-c constraints-spark.txt --only-binary=:all:`.
- **`pip check`** n'accepte que deux résultats : `delta-spark` réclame `pyspark` et
  `importlib-metadata`, laissés de côté exprès par `--no-deps` (PySpark vient de
  `/opt/spark/python`).
- **Contrôle** : `spark-build` compare `pip freeze` de l'image au fichier de contraintes.
- **`/checkpoints`** est créé dans l'image et appartient à `spark`.
- **Vérification après la construction** : `spark-test` donne **97 passed** (132,4 s),
  inchangé, avant l'ajout des tests du job.

---

## 8. Contrôle mémoire et services nécessaires

Le contrôle est le même qu'à l'étape 4 (§ 8 de `etape-4-qualite.md`) :
1. `drop_caches` dans la VM Docker, puis une pause de 60 s ;
2. il faut au moins 2 048 Mo de mémoire virtuelle Windows libre et 800 Mo de `MemAvailable`
   dans la VM WSL ;
3. sinon, **rien n'est lancé** et il n'y a aucun nouvel essai automatique.

Une seule opération lourde tourne à la fois, et postgres reste arrêté pendant les jobs.

| Commande | Contrôle mémoire | Services nécessaires |
|---|---|---|
| `fraud-schema` | non (léger) | kafka, schema-registry |
| `fraud-sim` | non (hôte, `.venv`) | aucun |
| `fraud-stream`, `fraud-live` | **oui** | kafka, schema-registry. MinIO est inutile : le flux va de Kafka à Kafka |
| `fraud-dump` | non (hôte, `.venv`, n'ajoute aucune mémoire dans WSL) | kafka, schema-registry |
| `fraud-eval`, `fraud-fault` | **oui** | minio seul |
| `spark-constraints`, `spark-build`, `spark-test`, `quality-test` | **oui** | aucun |

---

## 9. Commandes

Le `Makefile` n'a pas encore de cible `fraud-*` (§ 17).

| Windows | Effet |
|---|---|
| `.\pf.ps1 fraud-schema` | Compatibilité `BACKWARD` et enregistrement de `schemas/fraud_alert_v1.avsc` (sujet `fraud-alerts-value`, idempotent) |
| `.\pf.ps1 fraud-sim` | Simulation en mémoire (générateur, horloge simulée, sans Kafka ni lac). Écrit `docs/preuves/etape5_outlier_simulation.json` |
| `.\pf.ps1 fraud-stream [-RunId replay-…]` | Rejeu de tout le topic `transactions` vers `fraud-alerts`. `-RunId` reprend un rejeu inachevé |
| `.\pf.ps1 fraud-live [-Duration <s>]` | Moteur en continu sur les nouveaux messages. Arrêt propre au bout de `-Duration`, ou par Ctrl+C |
| `.\pf.ps1 fraud-dump -RunId <run>` | Alertes d'un run : `fraud-alerts` → `data/fraud/alerts_<run>.jsonl` et `.meta.json` (hôte) |
| `.\pf.ps1 fraud-eval -RunId <run> -ExpectedAlerts <n>` | Parité, contrôles bloquants (code 1 si l'un échoue), mesures et preuves |
| `.\pf.ps1 fraud-fault -RunId <run> -ExpectedAlerts <n>` | Panne provoquée sur une copie du fichier d'alertes (code **1** attendu) |
| `.\pf.ps1 spark-constraints` | Régénère `docker/spark/constraints-spark.txt` dans l'image cible |
| `.\pf.ps1 spark-build`, `spark-test`, `quality-test` | Image Spark, tests Spark, tests qualité |

`-ExpectedAlerts` est obligatoire : c'est le total de la ligne `alerts` du résumé de
`fraud-stream`. Ce total n'est écrit que sur la console du job, comme le nombre de poison
émis à l'étape 4 (`-PoisonEmitted`).

---

## 10. Rejeu (phase 5)

**Contrôles avant le rejeu (2026-12-20) :**
- `/checkpoints` appartient à `spark:spark` (185:185) et le test d'écriture passe ;
- offsets de `transactions` : début 0 / 0 / 0, fin 22 118 / 22 387 / 22 589 (67 094 messages) ;
- `fraud-alerts` est vide ;
- postgres et minio sont arrêtés ;
- `fraud-schema` a enregistré `fraud-alerts-value` : version 1, schéma id 3.

**Tentative 1** : refusée par le contrôle mémoire, rien n'a été lancé (§ 15).

**Tentative 2** : de 22:13:10 à 22:16:20 UTC, **code 0, 190 s**, dont 60 s de pause du
contrôle mémoire. Mesures du contrôle : 7 938 Mo de mémoire virtuelle libre, 2 437 Mo de
`MemAvailable` dans WSL.

Le résumé du job, recopié tel quel (sortie console, non versionnée ailleurs) :

```
-------------------- fraud summary --------------------
run               : replay-20261220T221417Z (end of the available data), checkpoint /checkpoints/fraud-replay-20261220T221417Z
input             : numInputRows 67094 in 7 batch(es)
classification    : poison ignored 19, rejected by the Silver rules 1453, valid 65622
engine            : valid transactions processed 65330, duplicates ignored 292, card-present payment in an unknown city 0
alerts            : 589 -> fraud-alerts (schema id 3) | VELOCITY 156 | AMOUNT_OUTLIER 0 | GEO_IMPOSSIBLE 433
state store       : 60297 rows (max 60297), memoryUsedBytes 24613496 (max 32532408)
consistency       : messages = numInputRows OK, poison + rejected + valid = messages OK, processed + duplicates = valid OK
```

Par micro-lot (même sortie) :

| Lot | Messages | Poison | Rejetés | Valides | Alertes (VEL / AMT / GEO) | Lignes d'état | `memoryUsedBytes` |
|---:|---:|---:|---:|---:|---|---:|---:|
| 0 | 9 998 | 0 | 220 | 9 778 | 61 (2 / 0 / 59) | 9 568 | 3 391 296 |
| 1 | 9 998 | 0 | 219 | 9 779 | 54 (0 / 0 / 54) | 19 134 | 9 799 616 |
| 2 | 9 998 | 0 | 199 | 9 799 | 72 (8 / 0 / 64) | 28 693 | 18 445 856 |
| 3 | 9 998 | 0 | 227 | 9 771 | 85 (18 / 0 / 67) | 37 378 | 16 206 752 |
| 4 | 9 998 | 0 | 229 | 9 769 | 76 (0 / 0 / 76) | 45 903 | 32 532 408 |
| 5 | 9 999 | 0 | 209 | 9 790 | 71 (11 / 0 / 60) | 54 474 | 22 402 232 |
| 6 | 7 105 | 19 | 150 | 6 936 | 170 (117 / 0 / 53) | 60 297 | 24 613 496 |
| **Total** | **67 094** | **19** | **1 453** | **65 622** | **589 (156 / 0 / 433)** | | |

**Conservation**, avec les termes du résumé :
- 67 094 = 19 + 1 453 + 65 622 : messages = poison + rejetés par les règles Silver + valides ;
- 65 622 = 65 330 + 292 : valides = transactions uniques traitées + doublons ignorés.

Les 1 453 rejets et les 19 poison font les 1 472 lignes de la quarantaine des rejets de
l'étape 4.

**Comparaison aux valeurs attendues** :

| Attendu | Mesuré |
|---|---|
| `numInputRows` 67 094 | 67 094 |
| environ 7 lots | 7 |
| 19 poison ignorés | 19 |
| 65 330 transactions valides traitées | 65 330 |
| pic du conteneur `spark` < 1,5 Gio | 1 020 Mio |
| code 0 | 0 |

**Mémoire** (`docs/preuves/etape5_memory.txt`, `docker stats` toutes les 10 s environ, donc
des bornes basses) :

| Conteneur | Pic | Limite | Moment (UTC) | Échantillons |
|---|---:|---:|---|---:|
| `payflow-spark` | **1 020 Mio (66,43 %)** | 1,5 Gio | 22:16:09, fin du dernier lot | 10 |
| `payflow-kafka` | 540,9 Mio | 1 Gio | 22:12:58, au démarrage du moniteur, avant le job | 17 |
| `payflow-schema-registry` | 263,8 Mio | 512 Mio | 22:16:09 | 17 |

Offsets de fin de `fraud-alerts` après le rejeu : 181 / 191 / 217, soit **589 messages**.

---

## 11. Extraction et évaluation (phase 6)

### Extraction (`fraud-dump`, hôte, 2026-12-20 à 22:43 UTC, code 0, 1,2 s)

`src/payflow/fraud/dump_alerts.py` fonctionne ainsi :
- il fige les offsets de fin, puis lit `fraud-alerts` depuis le début jusqu'à ces offsets, avec
  un groupe jetable et sans commit ;
- il décode chaque message avec son schéma d'écrivain (Schema Registry), sans les types
  logiques de temps : les microsecondes restent des entiers exacts ;
- il filtre sur le `run_id` ;
- il écrit le fichier `.jsonl` en ASCII, une alerte par ligne, et ne l'écrase jamais sans
  `--force`.

```
snapshot          : topic fraud-alerts, offsets p0=0..181 p1=0..191 p2=0..217 (589 messages)
messages read     : 589
alerts of the run : 589 (replay-20261220T221417Z)
another run       : 0 (-)
duplicate alert_id: 0
decode errors     : 0 (framing 0, unknown_schema_id 0, avro 0)
schema ids        : 3=589
key != card_token : 0
file              : ...\data\fraud\alerts_replay-20261220T221417Z.jsonl (589 lines, sha256 05cb23c8...c16da)
RESULT: OK - every message of the snapshot read and decoded
```

`data/` n'est pas versionné : la règle `data/` de `.gitignore` couvre `data/fraud/`. L'empreinte
complète du fichier est dans les preuves :
`05cb23c8218fa9c7d30fec8de7f406a96803172e8d7469136afac7c2de5c16da`.

### Évaluation (`fraud-eval`, conteneur qualité, 22:46 UTC, code 0, 2,0 s, pic du processus 429 Mio)

**Entrées et calcul.** `src/payflow/fraud/evaluate.py` :
- lit Silver, Bronze et la quarantaine avec delta-rs : Bronze v7, `quarantine.transactions_duplicates`
  v1, `quarantine.transactions_rejected` v1, Silver v1 ;
- reconstruit l'entrée du moteur à partir de chaque ligne Silver. La partition et l'offset sont
  extraits de `bronze_record_id` ;
- rejoue `rules.process_card` hors ligne : un appel par carte, dans l'ordre canonique, avec la
  configuration actuelle. Cela donne 65 330 transactions sur 60 297 cartes, et 589 alertes
  (`VELOCITY` 156, `AMOUNT_OUTLIER` 0, `GEO_IMPOSSIBLE` 433) ;
- compare le résultat au fichier extrait.

Contrôle mémoire avant le lancement : 7 786 Mo de mémoire virtuelle libre, 3 104 Mo dans WSL.

**Contrôles bloquants** (code 1 si un seul échoue) :

| Contrôle | Résultat | Détail |
|---|---|---|
| a) parité par `alert_id`, sur tous les champs sauf `run_id`, `detected_at` et `engine_version` | OK | 589 en streaming contre 589 hors ligne : 0 en plus, 0 manquante, 0 différente (`etape5_parity.json` : 589 identiques sur 11 champs) |
| b) transactions alertées présentes dans Silver | OK | 589/589 sur une ligne Silver. Sinon, l'alerte est attribuée à un poison, un rejet, un doublon ou une ligne inconnue |
| c) rappel sur détectables = 100 % | OK | `VELOCITY` 155/155, `GEO_IMPOSSIBLE` 414/414. `AMOUNT_OUTLIER` **non évaluable** (0 détectable) : aucun chiffre publié |
| d) aucun PAN | OK | `alert_id` et `card_token` sont en hexadécimal sur 64 caractères. Les autres valeurs texte ne contiennent aucune suite de 13 à 19 chiffres : 0 problème sur 4 123 valeurs |
| e1) aucun `alert_id` en double | OK | 0 copie |
| e2) total = résumé du job | OK | 589 dans le fichier, 589 dans le résumé (`-ExpectedAlerts 589`) |

### Mesures par règle (non bloquantes, `etape5_fraud_metrics.md`)

| Règle | Alertes | VP | FP | FN | Précision | Précision « bon type » | Rappel brut | Rappel sur détectables |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `VELOCITY` | 156 | 155 | 1 | 263 | 99,4 % | 99,4 % | 37,1 % (155/418) | 100,0 % (155/155) |
| `AMOUNT_OUTLIER` | 0 | 0 | 0 | 413 | — | — | — | non évaluable (0 détectable) |
| `GEO_IMPOSSIBLE` | 433 | 414 | 19 | 0 | 95,6 % | 95,6 % | 100,0 % (414/414) | 100,0 % (414/414) |
| Global | 589 | 569 | 20 | 676 | 96,6 % | 96,6 % | 45,7 % | 100,0 % (569/569) |

**Définitions par règle R :**
- **alertes** : transactions alertées par R ;
- **VP** : alertées et étiquetées fraude, de n'importe quel type ;
- **FP** : alertées sans fraude ;
- **FN** : étiquetées R et non alertées par R ;
- **précision** : VP / alertes ;
- **précision « bon type »** : alertées et étiquetées R, divisé par les alertes ;
- **rappel brut** : transactions étiquetées R et alertées, divisé par les transactions
  étiquetées R ;
- **rappel sur détectables** : détectables alertées / détectables.

**Au global :**
- les alertes sont des couples (transaction, règle) ;
- VP, FP et précision portent sur les transactions alertées ;
- FN = fraudes sans aucune alerte ;
- une fraude ne compte comme trouvée que par la règle de son type.

### `VELOCITY` : par transaction et par épisode

**Par transaction.** 155 transactions sont alertées sur 155 détectables et 418 étiquetées.
- 149 de ces 155 sont la 5ᵉ transaction ou une suivante de leur rafale. Ce sont les épisodes de
  5 à 8 transactions : 10 × 1 + 21 × 2 + 11 × 3 + 16 × 4 = 149.
- Les 6 autres arrivent plus tôt dans leur rafale. Leur fenêtre de 10 minutes contenait déjà
  d'autres transactions de la carte.

**Par épisode.** Un épisode regroupe les transactions `VELOCITY` d'une carte dans l'ordre
canonique ; un nouvel épisode commence après plus de 60 s d'`event_time`.
- 74 épisodes, de tailles {1 : 5, 2 : 3, 3 : 6, 4 : 2, 5 : 10, 6 : 21, 7 : 11, 8 : 16} ;
- les 58 épisodes de 5 à 8 transactions sont détectables, et **les 58 sont détectés**.

**Les 16 épisodes non détectables** (1 à 4 transactions) viennent tous du run 0. Leur dernière
transaction arrive 0,2 à 4,5 s avant la fin de ce run. Ce sont des rafales tronquées : le run 0
se termine par le lancement à 1 000 tx/s du 2026-12-17, antérieur au correctif `drain()` de
l'étape 2 (`APPRENTISSAGE.md`, étape 2, difficulté 4). Le générateur s'est donc arrêté au milieu
de rafales qui gardent leur étiquette.

### Lancements du producteur et alertes hors type

L'évaluation découpe Bronze en **runs** : un nouveau run commence après plus de 120 s sans
message (`kafka_timestamp`). Les sorties console du producteur, enregistrées à l'étape 2,
donnent la composition de chaque run :

| Run | Début / fin (UTC) | Messages | Lancements du producteur |
|---:|---|---:|---|
| 0 | 2026-12-17 15:36:33.017 / 15:41:03.216 | 33 450 | 300 (v1, 10 tx/s, graine 42) + 150 (v2, 10 tx/s) + 3 000 (v1, 100 tx/s) + 30 000 (v1, 1 000 tx/s) |
| 1 | 2026-12-17 15:45:03.473 / 15:46:21.910 | 33 143 | 3 006 (v1, 100 tx/s) + 30 137 (v1, 1 000 tx/s) |
| 2 | 2026-12-18 01:33:03.182 / 01:33:13.133 | 501 | 1 lancement de l'étape 4 (v2, dont 19 poison) |

Chaque lancement repart d'un état vide du générateur. Le « monde », lui, est fixe : clients,
cartes et PAN viennent d'une graine fixe. Une même carte peut donc payer dans deux lancements,
et le second ne sait pas où elle se trouvait à la fin du premier. Le moteur, lui, garde l'état
de la carte d'un lancement à l'autre.

**Les 20 alertes hors type** (détail dans `etape5_fraud_metrics.md`, jetons tronqués à
12 caractères) se répartissent ainsi :

| Règle | Nombre | Cause (classement de l'évaluation) | Contexte |
|---|---:|---|---|
| `GEO_IMPOSSIBLE` | 17 | artefact inter-runs | Position posée au run 0, paiement au run 1, 251,2 à 478,5 s plus tard. Vitesses implicites de 18 819 à 83 117 km/h |
| `GEO_IMPOSSIBLE` | 2 | position posée par une fraude (même run) | Voir ci-dessous |
| `VELOCITY` | 1 | artefact inter-runs | Une transaction du run 1 dont la fenêtre contient 6 transactions des runs 0 et 1 |

**Les 2 faux positifs « après une fraude »**, tous deux dans le run 0 :

| Carte | Position (fraude GEO étiquetée) | Paiement alerté (sans fraude) | Écart | Vitesse |
|---|---|---|---:|---:|
| `d18e50b78ed4…` | Dubaï, 15:38:25.427 | Oujda (ATM), 15:40:36.554 | 131,1 s | 151 995 km/h |
| `d98f723b1073…` | Londres, 15:39:37.680 | New York (POS), 15:40:46.186 | 68,5 s | 292 712 km/h |

Les heures permettent de rattacher chaque transaction à un lancement :
- les deux fraudes tombent dans les lancements de 150 messages (fin vers 15:38:33) et de
  3 000 messages (fin vers 15:39:54) ;
- les deux faux positifs tombent dans le lancement à 1 000 tx/s, qui a envoyé de 15:40:33
  environ à 15:41:03 ;
- les écarts entre lancements sont d'environ 51 s et 39 s : moins de 120 s, d'où un seul « run ».

Ces 2 cas sont donc, eux aussi, des relances du producteur : le nouveau lancement ignorait que
la carte venait d'être « utilisée » à l'étranger. `update_position_on_alert: true` fixe
l'endroit où le faux positif apparaît (§ 6.1).

**Bilan.** Les 20 alertes hors type du lac sont toutes liées aux relances du producteur. Dans
un seul lancement du générateur (la simulation), `VELOCITY` et `GEO_IMPOSSIBLE` ne donnent
**aucun** faux positif.

### `AMOUNT_OUTLIER` : non évaluable sur le lac, mesuré en simulation

**Sur le lac**, aucun chiffre n'est publié pour cette règle :
- 413 fraudes sont étiquetées, mais **0 détectable** : la raison est `history_lt_min` pour les
  413 ;
- la carte la plus active du lac compte 9 transactions en tout, et aucune n'atteint 10 ;
- le moteur ne lève aucune alerte `AMOUNT_OUTLIER`, ce qui est cohérent.

**Simulation en mémoire** (`.\pf.ps1 fraud-sim`, `docs/preuves/etape5_outlier_simulation.json`).
- **Paramètres** : le générateur de l'étape 2 tourne en mémoire, avec une horloge simulée (un
  événement par seconde à partir du 2026-12-17 à 00:00 UTC, sans attente).
  - 300 cartes, 21 600 s, graine 20261220, taux de fraude 0,02, taux d'anomalies 0,03 ;
  - rien n'est envoyé à Kafka, rien n'est écrit dans le lac ;
  - les cartes sont groupées par un `pan_token` calculé avec un sel de simulation fixe, en
    mémoire seulement : aucun PAN n'est écrit.
- **Événements** : 21 600 générés et 446 rejetés comme dans Silver. Il reste 21 154 valides,
  dont 89 doublons ignorés, soit **21 065 uniques**. Chaque carte compte de 4 à 92
  transactions uniques (médiane 79).
- **Durée** : moins de 30 s, contrôlé par `test_simulation_is_fast`. La simulation a mesuré
  7,3 s dans pytest (`--durations`) le 2026-12-20.

| Règle | Étiquetées | Détectables | Alertes | Détectables alertées | FP | Précision | Rappel brut |
|---|---:|---:|---:|---:|---:|---:|---:|
| `VELOCITY` | 143 | 90 | 90 | **90/90** | 0 | 100 % | 62,9 % |
| `AMOUNT_OUTLIER` | 135 | 115 | 556 | **115/115** | 433 | **22,1 %** (« bon type » 21,8 %) | 89,6 % |
| `GEO_IMPOSSIBLE` | 128 | 128 | 128 | **128/128** | 0 | 100 % | 100 % |

**`AMOUNT_OUTLIER` non détectables : 20.** 14 n'ont pas 10 transactions d'historique, et 6 sont
sur un profil pollué (§ 6.5).

**Les 433 faux positifs `AMOUNT_OUTLIER`** ont un z compris entre 3,003 et 7,956. C'est la
limite de la règle (§ 16) :
- le générateur tire les montants normaux d'une loi **log-normale**, bornée à moyenne + 3 σ du
  profil du client ;
- le moteur, lui, estime la moyenne et l'écart-type sur 10 paiements passés ou plus, et compare
  le montant **brut** ;
- un z > 3 sur un montant asymétrique à droite n'a donc pas le sens qu'il aurait sur une loi
  normale.

**Variante de comparaison sur log(montant en MAD)**, même logique (10 transactions d'historique,
z > 3, profil non mis à jour après une alerte). Elle n'est **pas** appliquée par le moteur ni par
la configuration :

| | Alertes | FP | Précision | Rappel sur détectables | Rappel brut |
|---|---:|---:|---:|---:|---:|
| z sur le montant en MAD (moteur) | 556 | 433 | 22,1 % | 100 % (115/115) | 89,6 % |
| z sur log(montant), comparaison seulement | 138 | 27 | **80,4 %** | 93,9 % (108/115) | 82,2 % |

---

## 12. Panne provoquée

`.\pf.ps1 fraud-fault -RunId replay-20261220T221417Z -ExpectedAlerts 589` :
1. copie le fichier d'alertes dans `/tmp/payflow-fraud-drill/` du conteneur. L'original est monté
   en **lecture seule**, et la copie disparaît avec le conteneur (`--rm`) ;
2. supprime une alerte : la première alerte GEO, par `alert_id`, sur une transaction sans fraude.
   Comme c'est un faux positif, le rappel (c) ne peut pas la voir : seule la parité peut la
   détecter ;
3. ajoute 1,0 au `metric_value` de la première alerte `VELOCITY` ;
4. évalue la copie avec le même code que `fraud-eval`, sans écrire de preuve ;
5. compare l'empreinte SHA-256 de l'original avant et après.

Attendu : **code 1**, avec exactement `a_parity` et `e2_job_total` en échec, et les deux pannes
nommées par la parité. Le code est 2 si une panne n'est pas détectée ou si un autre contrôle
échoue.

Résultat du 2026-12-20 : **code 1, comme attendu** (contrôle mémoire : 7 696 Mo et 3 100 Mo).

```
  fault 1, removed : alert 03ffd72e7df32e2c64fa49e9d7360f982b5171cafa62f5994319d41d007ace5a (GEO_IMPOSSIBLE, transaction labelled no fraud)
  fault 2, changed : alert 004132b567dc343d24e92bed3959be9b720273b7182942b9724f962ff77579e6 metric_value 5.0 -> 6.0
  FAILED a_parity       588 streaming vs 589 offline: 0 extra, 1 missing, 1 different
  OK     b_in_silver    588/588 alerts on a Silver row
  OK     c_recall       recall on detectable: VELOCITY 155/155, AMOUNT_OUTLIER non evaluable (0 detectable), GEO_IMPOSSIBLE 414/414
  OK     d_no_pan       0 problem(s) in 4116 text values
  OK     e1_unique_ids  0 duplicate copy(ies) of an alert_id
  FAILED e2_job_total   588 alerts in the file, 589 in the job summary
original after    : sha256 05cb23c8218fa9c7d30fec8de7f406a96803172e8d7469136afac7c2de5c16da (unchanged)
RESULT: DRILL OK - both faults named by the parity, the job total check also caught the removed line, nothing else failed: exit code 1 as expected
```

- **La parité nomme exactement les deux pannes** :
  - `missing` : l'alerte supprimée (GEO, transaction `d40a871c-…`, le faux positif inter-runs
    Bruxelles → Fès) ;
  - `different` : l'alerte modifiée (`VELOCITY`, transaction `b8a29d3a-…`), sur le seul champ
    `metric_value` (5,0 hors ligne, 6,0 dans la copie).
- **e2 échoue mécaniquement**, parce que la copie a une ligne de moins.
- L'empreinte de l'original, vérifiée aussi sur l'hôte, est inchangée : le fichier a toujours
  589 lignes.

---

## 13. Tests

| Dossier | Où | Contenu |
|---|---|---|
| `tests/fraud/` (7 fichiers) | hôte | **Règles** : 4 → rien, 5 → alerte sur la 5ᵉ seulement ; borne de 10 min incluse ; purge de l'état ; z avec 9 ou 10 transactions passées ; z = 3 n'alerte pas ; écart-type nul ; profil non mis à jour ; montants en MAD ; 499 / 501 km/h ; ECOM ignoré ; Δt = 0 ; événement en retard ; position après une alerte ; ville inconnue ; doublon ignoré ; les 16 derniers ids ; aller-retour de l'état ; état d'entrée jamais modifié ; indépendance au découpage. **Configuration** : change, villes et haversine égaux à `reference_data` ; seuils cohérents avec le générateur ; décision `update_position_on_alert` ; fichier invalide. **Alertes et métriques** : `alert_id`, contrat sans PAN, définitions des métriques, doublons comptés. **Simulation** : durée, rappel 100 %, déterminisme et preuve à jour, aucun PAN. **Aides du job** : réglages, en-tête Confluent, `run_id` et checkpoints, contrat. **Extraction** : décodage exact, erreurs de cadrage, comptes, fichier ASCII jamais écrasé |
| `tests/test_schemas.py`, `tests/test_schema_registry.py` | hôte | Schéma d'alerte documenté, sans champ optionnel ni champ de type PAN, aller-retour fastavro, règle inconnue refusée. `subject_versions` et `latest` |
| `tests/spark/test_fraud_stream_spark.py` | conteneur Spark | Source de fichiers JSON, `availableNow`, sink mémoire. Mêmes alertes que `process_card` ; mêmes alertes avec un fichier par micro-lot ; doublon, rejet et poison n'atteignent jamais les règles ; sortie non nullable comme le contrat ; une ligne d'état par carte ; messages Confluent décodables ; aucun PAN |
| `tests/spark/test_avro_decode_spark.py` | conteneur Spark | Ids préchargés : même résultat que la détection, id inconnu, entrée streaming |
| `tests/quality/test_fraud_evaluate.py` | conteneur qualité | Scénario de 4 cartes : entrée du moteur, run propre, règle non évaluable, parité (champs ignorés, alerte manquante, en plus ou différente), alerte hors Silver, PAN détecté et jamais affiché, doublon et total, causes hors type, runs et épisode tronqué, contrôle du fichier, rapport en français |

Comptes :

| Suite | Commande | Résultat | Avant l'étape 5 |
|---|---|---|---|
| Hôte | `.\.venv\Scripts\python -m pytest -q` | **163 passed** en 5,2 s | 78 |
| Spark | `.\pf.ps1 spark-test` | **108 passed** en 58,3 s (1 avertissement `distutils` émis par PySpark) | 97 |
| Qualité | `.\pf.ps1 quality-test` | **72 passed** en 24,9 s | 60 |

---

## 14. Preuves

Fichiers versionnés dans `docs/preuves/` :

| Fichier | Produit par | Contenu |
|---|---|---|
| `etape5_memory.txt` | moniteur `docker stats` du rejeu | Les deux tentatives, dont le refus de la première |
| `etape5_outlier_simulation.json` | `fraud-sim` | Simulation : règles, comparaison `update_position_on_alert`, variante log |
| `etape5_fraud_metrics.md` et `.json` | `fraud-eval` | Contrôles, mesures, épisodes, alertes hors type, runs, conservation, versions Delta |
| `etape5_parity.json` | `fraud-eval` | Parité : champs comparés et exclus, 0 en plus, 0 en moins, 0 différente, 589 identiques |

Non versionnés : `data/fraud/alerts_replay-20261220T221417Z.jsonl` et son `.meta.json`, extraits
par `fraud-dump`. Leur empreinte est dans les preuves.

---

## 15. Incidents

**Refus du contrôle mémoire, tentative 1 du rejeu (2026-12-20 à 21:52:40 UTC).**
- **Mesure** : 1 669 Mo de mémoire virtuelle Windows libre, sous le seuil de 2 048 Mo.
- **Effet** : le rejeu n'a **pas** été lancé et le moniteur a été arrêté. Il n'y a pas eu de
  nouvel essai automatique.
- **Reprise** : la fermeture de Chrome et de Brave a ramené la mémoire virtuelle libre à
  environ 8 Go. La tentative 2 a ensuite réussi, avec 7 938 Mo mesurés par le contrôle.
- **Preuve** : la tentative 1 est gardée dans `etape5_memory.txt`. Elle montre que la
  protection fonctionne.

**python-dateutil 3.0.0.** Lors de la génération des contraintes de l'image Spark, pip a choisi
python-dateutil 3.0.0 :
- c'est une version majeure, publiée après pandas 2.2.3 ;
- pandas ne demande que ≥ 2.8.2, rien n'empêchait donc ce choix ;
- **correction** : `python-dateutil==2.9.0.post0` est épinglé dans `requirements-spark.txt`
  (avec un commentaire), puis `spark-constraints` a régénéré le fichier de contraintes avant la
  construction. Seule cette ligne a changé.

**Contrôle de syntaxe de pf.ps1 qui ne prouvait rien.** Le contrôle appelait
`[System.Management.Automation.Language.Parser]::ParseFile` avec `[ref]` sur des variables qui
n'existaient pas encore.
- L'appel échouait lui-même, et l'affichage « parse errors: 0 » qui suivait ne prouvait donc
  rien.
- **Correction** : `$tokens = $null; $errs = $null` avant l'appel.
- **Résultat** : 0 erreur, sur 3 221 tokens après la phase 3 et 3 561 après la phase 6.

**Guillemets de PowerShell 5.1.** La vérification de `/checkpoints` passait
`docker compose --profile spark run --rm --no-deps -T --entrypoint sh spark -c "…"`, avec des
guillemets doubles imbriqués dans la commande du conteneur.
- PowerShell 5.1 transmet mal les guillemets doubles imbriqués aux programmes natifs : la
  commande était tronquée, et seul « user: » s'affichait.
- **Correction** : la commande a été lancée depuis Git Bash, avec `MSYS_NO_PATHCONV=1`. Sans
  cette variable, Git Bash convertirait le chemin `/checkpoints` en chemin Windows.
- **Leçon** : pour un `sh -c` avec des guillemets, passer par Git Bash ou par un script, pas
  par PowerShell 5.1.

---

## 16. Limites

- **Pas d'éviction d'état** (`NoTimeout`). L'état garde une ligne par carte vue, pour toujours :
  60 297 lignes et 24,6 Mo ici. À grande échelle, il faudrait un délai d'expiration
  (`EventTimeTimeout` avec un watermark) ou RocksDB (§ 3).
- **Au moins une fois.** Après un crash, des alertes peuvent être envoyées deux fois. `alert_id`
  permet de les dédoublonner, mais c'est à l'aval de le faire. Les accumulateurs de comptes
  peuvent aussi compter deux fois une tâche relancée.
- **Règles fixes.** Les seuils sont les mêmes pour tous les clients : pas d'apprentissage, pas de
  seuil par client, pas de score combiné. `engine_version` sépare les versions des règles.
- **z-score sur des montants log-normaux.** En simulation : précision de 22,1 %, et 433 faux
  positifs avec z entre 3,003 et 7,956. La variante sur log(montant) donne 80,4 % de précision
  pour 93,9 % de rappel sur les détectables. Elle reste une comparaison, à décider avec le
  métier.
- **`AMOUNT_OUTLIER` non évaluable sur le lac** : aucune carte n'a 10 transactions
  d'historique. La règle n'est prouvée que par les tests et la simulation. La mesure de bout en
  bout est prévue en phase 7.
- **Profil figé par les alertes.** Un client dont les dépenses augmentent vraiment reste alerté
  : ses montants alertés ne sont jamais appris (§ 6.5).
- **Plafond de `VELOCITY` par transaction.** Les premières transactions d'une rafale ne peuvent
  pas atteindre le seuil de 5 : le rappel brut est plafonné à 155/418 (37,1 %) sur ce jeu. Le
  rappel par épisode (58/74) mesure mieux la détection d'une attaque.
- **Événements en retard.** Pour `VELOCITY`, la purge suit la transaction courante : un
  événement en retard voit moins de transactions qu'il n'en avait à son heure (19 `event_time`
  hors ordre dans Silver). Pour `GEO_IMPOSSIBLE`, il est comparé avec |Δt| et ne déplace jamais
  la carte.
- **Ordre garanti seulement si la clé, le partitionneur et le nombre de partitions ne changent
  pas.** Si `customer_id` n'est plus la clé, si le partitionneur du producteur change ou si le
  topic passe à plus de 3 partitions, une carte peut s'étaler sur plusieurs partitions. L'ordre
  `(partition, offset)` n'est alors plus l'ordre d'arrivée. Le checkpoint fige aussi 3
  partitions d'état.
- **Contrepartie de `update_position_on_alert: true`** : après une vraie fraude géographique,
  le paiement suivant du titulaire au domicile déclenche une alerte de plus (§ 6.1).
- **Centres-villes** : les déplacements à l'intérieur d'une ville ne sont jamais mesurés.
- **Pas d'interface Spark** pour ce job : le suivi passe par le journal (comptes seulement).
- **Latence de détection** (`detected_at − source_kafka_timestamp`) : **à mesurer en phase 7**,
  avec la réserve du décalage d'horloge entre l'hôte et WSL.

---

## 17. Points ouverts

a. **Phase 7, démo live.** Configuration validée : `--rate 4 --pool-size 800 --duration 3600
   --seed 20261221`, avec l'horloge réelle.
   - **À mesurer en phase 7** : latence p50/p95, nombre d'alertes, pic mémoire en continu, et
     `AMOUNT_OUTLIER` de bout en bout.
   - Ces messages s'ajouteront au topic `transactions` : les comptes des étapes 3 et 4 changeront
     si on les rejoue.

b. **Rétention.**
   - Les messages de `transactions` datent du 2026-12-17 et expirent vers le 2026-12-24 (7
     jours). Après cette date, le rejeu `replay-20261220T221417Z` ne pourra plus être refait
     depuis Kafka.
   - Les alertes du rejeu, dans `fraud-alerts`, expirent vers le 2026-12-27.
   - L'évaluation reste reproductible tant que le fichier non versionné de `data/fraud/` existe.
     Son empreinte est dans les preuves.

c. **Le total d'alertes n'est pas persisté.** Il n'apparaît qu'au résumé console de
   `fraud-stream`, d'où `-ExpectedAlerts`. À faire : le job écrit un manifeste de run (comptes
   par règle, offsets).

d. **Lancements du producteur non identifiés dans les données.** L'évaluation reconstitue les
   runs par les trous de plus de 120 s. Elle ne voit pas deux lancements à moins de 2 min
   d'écart, d'où le classement « même run » des 2 faux positifs du § 11. Un identifiant de
   lancement dans le manifeste du producteur réglerait la question (même point que le e de
   l'étape 4).

e. **`config/fraud_rules.yaml` : commentaire à préciser.** Il annonce environ 19 faux positifs,
   tous attribués aux relances. Le détail mesuré est de 17 inter-runs et de 2 entre deux
   lancements du même run (§ 11).

f. **Libellé du rapport généré.** `etape5_fraud_metrics.md` écrit que seules les transactions à
   partir de la 5ᵉ d'une rafale sont détectables. 6 des 155 détectables arrivent plus tôt (§ 11) :
   la phrase est à corriger dans `evaluate.py`.

g. **`.\pf.ps1 check`** ne contrôle pas encore le sujet `fraud-alerts-value`. Le `Makefile` n'a
   pas de cibles `fraud-*`.

h. **Avertissements `FutureWarning` de PySpark** (`serializers.py:922`, concaténation pandas)
   à chaque micro-lot du rejeu. Ils n'ont aucun effet sur le résultat, mais ils noient le
   journal : ils sont à filtrer.

i. **postgres** est arrêté depuis le début des jobs de l'étape. Il est à redémarrer en fin
   d'étape.

j. **`MINIO_ROOT_USER`** : sa valeur est un mot courant du dépôt, facile à deviner. Elle est à
   changer, en dehors de cette étape.

k. **La DLQ `transactions-dlq` n'est toujours pas alimentée.** Le moteur ignore et compte les
   19 messages poison. Le lac les garde en quarantaine (`DECODE_ERROR`, clé et empreinte).

l. **Kafka garde les PAN en clair pendant 7 jours** (topic `transactions`). Le moteur ne lit le
   PAN que dans l'expression du jeton. En production, il faudrait tokeniser à la source.

m. **Passage à l'échelle** : RocksDB, expiration de l'état, et peut-être Flink ou Kafka Streams
   (§ 3). Changer de fournisseur d'état demande un nouveau checkpoint.

n. **`memoryUsedBytes` non monotone** (§ 3) : écart non analysé.

---

## 18. Reproduire

```powershell
.\pf.ps1 fraud-schema                                        # sujet fraud-alerts-value (id 3)
.\pf.ps1 fraud-sim                                           # simulation -> etape5_outlier_simulation.json
docker compose stop postgres minio                           # inutiles pendant le streaming
.\pf.ps1 fraud-stream                                        # rejeu : noter le run et la ligne "alerts"
.\pf.ps1 fraud-dump -RunId replay-20261220T221417Z           # hôte : Kafka -> data/fraud/
docker compose stop kafka schema-registry                    # libère la mémoire avant l'évaluation
.\pf.ps1 fraud-eval  -RunId replay-20261220T221417Z -ExpectedAlerts 589   # démarre minio seul
.\pf.ps1 fraud-fault -RunId replay-20261220T221417Z -ExpectedAlerts 589   # code 1 attendu
.\pf.ps1 quality-test ; .\pf.ps1 spark-test ; .\.venv\Scripts\python -m pytest -q
```

Un nouveau rejeu produit un nouveau `run_id`. Les mêmes `alert_id` s'ajoutent alors au topic
avec ce nouveau `run_id`, et c'est lui qu'il faut passer à `fraud-dump` et `fraud-eval`.
