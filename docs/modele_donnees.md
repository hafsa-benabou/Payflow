# PayFlow — modèle de données et règles métier

Ce document fixe **avant tout code** ce que PayFlow manipule : une transaction, une fraude,
une anomalie de qualité et un écart de rapprochement. Toutes les étapes suivantes s'y réfèrent.
C'est la référence pour les noms, les listes fermées et les types de fraude et d'anomalie :
le code s'y aligne (`generator/reference_data.py`, `schemas/*.avsc`), et toute évolution
modifie les deux ensemble.

## 1. Vocabulaire bancaire

| Terme | Définition simple |
|---|---|
| **PAN** | *Primary Account Number* : le numéro de la carte (16 chiffres). Donnée sensible. |
| **Émetteur** | La banque du porteur, qui a émis la carte. |
| **Acquéreur** | La banque du commerçant, qui reçoit le paiement (au Maroc, par exemple via le CMI). |
| **Autorisation** | Le « oui / non » donné au moment du paiement. C'est l'événement que PayFlow reçoit en temps réel. |
| **Règlement** | Le mouvement d'argent réel, fait plus tard (souvent J+1), listé dans un fichier de règlement. |
| **MCC** | *Merchant Category Code* : code à 4 chiffres qui indique le type de commerce. |
| **Canal** | Où le paiement a lieu : TPE (terminal en magasin), e-commerce, retrait GAB. |
| **Grain** | Ce que représente une ligne d'une table. Ici : **une ligne = une transaction**. |

## 2. Une transaction (message Kafka, topic `transactions`)

Un message = une demande d'autorisation. Le contrat technique est le schéma Avro
`schemas/transaction_v1.avsc` (record `ma.payflow.payments.Transaction`), enregistré dans
Schema Registry sous le subject `transactions-value`. Le tableau ci-dessous en est la lecture
métier ; chaque champ du schéma porte aussi sa propre documentation (`doc`).

### Schéma v1

| Champ | Type Avro | Nul ? | Exemple | Règle métier |
|---|---|---|---|---|
| `transaction_id` | `string` (type logique `uuid`) | non | `7f3c2a9e-…` | Unique. Le même identifiant reçu deux fois est un doublon. |
| `event_time` | `long` (type logique `timestamp-millis`, UTC) | non | `2026-12-17T10:15:02Z` | Heure du paiement au terminal, pas l'heure de réception. |
| `card_pan` | `string` | non | `4000687364164067` | 16 chiffres, sans espaces. **Synthétique uniquement** : préfixes de test 4000 et 5100, clé de Luhn valide. Masqué et haché dès l'entrée (§ 3). |
| `customer_id` | `string` | non | `C000042` | `C` + 6 chiffres. Dans le simulateur, 1 client = 1 carte. **Clé du message Kafka.** |
| `merchant_id` | `["null","string"]`, défaut `null` | oui | `M0107` | `M` + 4 chiffres. Jamais nul en règle métier : `null` n'apparaît que dans l'anomalie `MISSING_MERCHANT`. |
| `mcc` | `string` | non | `5411` | Liste fermée (§ 2.6). |
| `channel` | `string` | non | `POS` | Liste fermée : `POS` (TPE), `ECOM` (e-commerce), `ATM` (retrait GAB). |
| `city` | `string` | non | `Casablanca` | Ville du terminal (POS, ATM) ou du commerçant (ECOM). Liste fermée de 14 villes (§ 2.6). |
| `country` | `string` | non | `MA` | ISO 3166-1 alpha-2, majuscules. Liste fermée : `MA`, `FR`, `ES`, `BE`, `GB`, `US`, `AE`. |
| `latitude`, `longitude` | `double` | non | `33.5731`, `-7.5898` | Position du terminal ou du commerçant (ville ± 0,03°). Sert à la géo-impossibilité. |
| `amount` | `string` (décimal) | non | `"450.00"` | Texte décimal à exactement 2 décimales, dans la devise du paiement. Strictement positif. Typé `decimal(12,2)` en Silver. |
| `currency` | `string` | non | `MAD` | ISO 4217, majuscules, cohérente avec le pays : `MAD` (MA), `EUR` (FR, ES, BE), `GBP` (GB), `USD` (US), `AED` (AE). |
| `status` | `string` | non | `APPROVED` | Liste fermée : `APPROVED`, `DECLINED`. |
| `is_fraud_injected` | `boolean` | non | `false` | **Étiquette** (§ 2.3). |
| `fraud_type_injected` | `["null","string"]`, défaut `null` | oui | `VELOCITY` | **Étiquette.** Non nul si et seulement si `is_fraud_injected` est vrai (§ 4). |
| `anomaly_type_injected` | `["null","string"]`, défaut `null` | oui | `INVALID_CURRENCY` | **Étiquette.** Type d'anomalie injectée, sinon `null` (§ 5). |

*Pourquoi le montant est une chaîne.* Un `double` ne représente pas exactement la plupart des
montants décimaux (`0.1 + 0.2 ≠ 0.3`) : inacceptable pour de l'argent. Le type logique Avro
`decimal` est stocké en octets, illisible dans les outils console et mal pris en charge par
plusieurs bibliothèques. Le texte décimal est exact et lisible. Il est converti en
`decimal(12,2)` en Silver ; une valeur non convertible ou non positive part en quarantaine.
Le schéma refuse d'ailleurs un `float` à la sérialisation (vérifié par `tests/test_schemas.py`).

### 2.1 Schéma v2 et règle d'évolution

`schemas/transaction_v2.avsc` = v1 + un champ, ajouté en dernier :

| Champ | Type Avro | Nul ? | Exemple | Règle métier |
|---|---|---|---|---|
| `device_id` | `["null","string"]`, défaut `null` | oui | `dev-6fec3ccb03b9` | Appareil utilisé par le client (stable par client). Rempli par `producer --schema v2`. |

- **Compatibilité `BACKWARD`**, fixée sur le subject `transactions-value` : une nouvelle version
  doit pouvoir **lire** les données écrites avec la version précédente. On peut donc mettre à jour
  les consommateurs avant les producteurs.
- v2 est compatible parce que `device_id` a une **valeur par défaut** : un lecteur v2 qui lit un
  message v1 remplit `device_id = null`.
- **Contre-exemple** : `schemas/examples/transaction_v2_incompatible.avsc` déclare `device_id`
  en `string` obligatoire, sans défaut. Un lecteur ne saurait pas quoi mettre pour les anciens
  messages : le registre refuse la version (`READER_FIELD_MISSING_DEFAULT_VALUE`).
- Chaque message porte l'identifiant de son schéma (octet magique `0` + 4 octets) : sur le topic,
  les messages v1 ont l'id 1 et les messages v2 l'id 2. Un consommateur lancé avec
  `--reader-schema v2` lit les deux.
- Règle pour la suite : on n'ajoute un champ qu'**optionnel avec défaut**, on ne renomme pas
  un champ et on ne change pas son type (créer un nouveau champ à la place).

### 2.2 Pourquoi pas d'enum Avro

`channel`, `status`, `mcc`, `country`, `currency` et les étiquettes sont des listes fermées, mais
typées `string`, avec la liste écrite dans la documentation du champ et dans ce document :

1. **Un enum rend l'ajout de valeur difficile.** Ajouter un symbole (par exemple un canal `MOTO`)
   crée une nouvelle version du schéma. Le registre l'accepte en `BACKWARD`, mais un consommateur
   resté sur l'ancienne version échoue dès qu'il reçoit le nouveau symbole (sauf si l'enum déclare
   un symbole par défaut, prévu dès le départ). Retirer un symbole est refusé. Chaque nouvelle
   valeur métier deviendrait une migration de schéma coordonnée.
2. **Un enum rejette la valeur invalide trop tôt.** Avec `"currency": {"type": "enum", …}`,
   un message avec `currency = "XYZ"` ne pourrait même pas être sérialisé. Or PayFlow doit
   **recevoir** ces données sales pour les détecter et les mettre en **quarantaine** (étape 4),
   avec la raison du rejet : c'est ce qui se passe avec une vraie source.

Le contrôle des listes fermées est donc fait par la qualité de données (étape 4), pas par le
format du message. Avro garantit la **structure** (champs présents, types), Great Expectations
garantit les **valeurs**.

### 2.3 Étiquettes (vérité terrain)

Le générateur sait ce qu'il injecte et l'écrit dans trois champs :

| Événement | `is_fraud_injected` | `fraud_type_injected` | `anomaly_type_injected` |
|---|---|---|---|
| Paiement normal | `false` | `null` | `null` |
| Fraude injectée | `true` | `VELOCITY`, `AMOUNT_OUTLIER` ou `GEO_IMPOSSIBLE` | `null` |
| Anomalie injectée | `false` | `null` | un code du § 5 |

- Une fraude et une anomalie ne sont **jamais** combinées sur le même événement.
- Ces champs ne sont **jamais lus** par les règles de fraude ni par les contrôles qualité : ils
  servent uniquement à mesurer (précision et rappel du moteur, taux de rejet attendu).
- Un message illisible (§ 5, « poison ») n'a pas d'étiquette : ce n'est pas de l'Avro.

### 2.4 Clé du message Kafka : `customer_id`

**Ce qu'il faut garantir.** La vélocité compte les paiements d'une carte sur 10 minutes ; la
géo-impossibilité compare deux paiements **consécutifs** d'une carte. Il faut donc que tous les
messages d'une même carte arrivent **dans l'ordre**. Kafka ne garantit l'ordre qu'à l'intérieur
d'une partition, et une même clé va toujours dans la même partition : la clé doit identifier
la carte, ou quelque chose qui la contient.

**Le choix.** La clé est `customer_id` (chaîne UTF-8, sans schéma Avro de clé). Dans le
simulateur, un client a exactement une carte : regrouper par client ou par carte donne les mêmes
partitions et le même ordre.

**Écart par rapport au cadrage initial (clé = jeton du PAN haché).**

- Le jeton est `SHA-256(sel + PAN)` (§ 3). Le calculer dans le producteur obligerait à donner
  le **sel**, un secret, au générateur, qui joue le rôle de la source externe (l'acquéreur). Le
  sel resterait sinon confiné à la plateforme : on ne le distribue pas à un composant de plus.
- Mettre le PAN **en clair** dans la clé est exclu : le broker écrit la clé sur disque, tous les
  outils Kafka l'affichent, et la clé est recopiée en Bronze. Le masquage de la valeur ne
  servirait à rien.
- Le jeton est donc calculé **en Bronze** (étape 3), là où le sel est disponible. Le
  partitionnement, lui, n'a besoin que d'un identifiant stable par carte : `customer_id` le fournit.
- **Limite connue.** Dans une vraie banque, un client peut avoir plusieurs cartes. La clé serait
  alors un jeton de carte fourni par la source (service de tokenisation), pas le client.

**Risque de partition chaude.** Un client très actif (ou attaqué par une rafale) concentre ses
messages sur une seule partition. Avec 5 000 à 300 000 clients, la charge reste équilibrée :
sur les 66 593 messages des tests de l'étape 2, la répartition mesurée est
**33,0 % / 33,3 % / 33,7 %** sur les 3 partitions.

**Attention au partitionneur.** Le producteur Python (librdkafka) utilise par défaut
`consistent_random` (hachage CRC32 de la clé) ; un producteur Java utilise murmur2. Pour la même
clé, ils ne choisissent pas la même partition. Tous les producteurs d'un même topic doivent
utiliser le même partitionneur (librdkafka accepte `partitioner=murmur2_random` pour s'aligner
sur Java), sinon l'ordre par carte n'est plus garanti.

### 2.5 Topics

Créés par `scripts/kafka/create-topics.sh` (service ponctuel `kafka-init`, lancé par
`pf.ps1 up` et `pf.ps1 topics`). La création automatique des topics est désactivée : une faute
de frappe produit une erreur au lieu d'un topic fantôme.

| Topic | Partitions | Rétention | Clé | Valeur |
|---|---|---|---|---|
| `transactions` | 3 | 7 jours, `cleanup.policy=delete` | `customer_id` | Avro `Transaction` (§ 2) |
| `fraud-alerts` | 3 | 7 jours | à définir (étape 5) | Alertes du moteur de fraude |
| `transactions-dlq` | 1 | 14 jours | — | Messages illisibles, mis de côté pour analyse |

- **3 partitions** : jusqu'à 3 consommateurs en parallèle dans un même groupe (tâches Spark).
  Ajouter des partitions plus tard changerait la partition de chaque clé, donc on fixe le nombre
  dès le départ.
- **Facteur de réplication 1** en local, car il n'y a qu'un broker. En production : 3 réplicas
  et `min.insync.replicas=2`, pour survivre à la perte d'un broker sans perdre de message
  acquitté (`acks=all`).
- **DLQ** : faible volume, l'ordre n'y compte pas (1 partition) ; rétention plus longue pour
  laisser le temps d'analyser.

### 2.6 Référentiels du générateur

**Villes (avec coordonnées, pour la géo-impossibilité)**

| Ville | Pays | Devise | Latitude | Longitude |
|---|---|---|---|---|
| Casablanca | MA | MAD | 33.5731 | -7.5898 |
| Rabat | MA | MAD | 34.0209 | -6.8416 |
| Marrakech | MA | MAD | 31.6295 | -7.9811 |
| Fès | MA | MAD | 34.0181 | -5.0078 |
| Tanger | MA | MAD | 35.7595 | -5.8340 |
| Agadir | MA | MAD | 30.4278 | -9.5981 |
| Oujda | MA | MAD | 34.6814 | -1.9086 |
| Laâyoune | MA | MAD | 27.1253 | -13.1625 |
| Paris | FR | EUR | 48.8566 | 2.3522 |
| Madrid | ES | EUR | 40.4168 | -3.7038 |
| Bruxelles | BE | EUR | 50.8503 | 4.3517 |
| Londres | GB | GBP | 51.5074 | -0.1278 |
| New York | US | USD | 40.7128 | -74.0060 |
| Dubaï | AE | AED | 25.2048 | 55.2708 |

Les 6 villes étrangères servent aux clients résidant à l'étranger (15 % des clients) et aux
destinations des fraudes `GEO_IMPOSSIBLE`. La devise suit toujours le pays du paiement.

**MCC utilisés**

| MCC | Type de commerce | Canal habituel |
|---|---|---|
| 5411 | Supermarchés | POS |
| 5812 | Restaurants | POS |
| 5541 | Stations-service | POS |
| 5732 | Électronique | POS, ECOM |
| 4722 | Agences de voyage | ECOM |
| 6011 | Retrait d'espèces | ATM |

**Taux de change fixes du simulateur (vers le MAD)**

| Devise | MAD | EUR | GBP | USD | AED |
|---|---|---|---|---|---|
| 1 unité = … MAD | 1 | 10,8 | 12,6 | 9,3 | 2,5 |

Ce sont des **constantes de simulation**, pas des cours de marché. Le profil de dépense d'un
client est exprimé en MAD, puis converti dans la devise locale quand il paie à l'étranger.
L'étape 5 doit réutiliser **la même table** pour comparer les montants d'un client entre devises.

**Population.** `customer_id` = `C` + 6 chiffres (au plus 999 999 clients) ; le nombre de clients
vaut par défaut `max(5000, débit × 300)` (option `--pool-size`). Les clients, leurs cartes, leurs profils et les commerçants
(`M` + 4 chiffres, noms générés par Faker) sont tirés d'une graine **fixe** : le même client a
toujours la même carte et le même profil, d'un lancement à l'autre.

## 3. Protection des données (loi 09-08, PCI DSS)

- Le PAN complet **n'est jamais écrit** dans le lac de données : ni en colonne, ni dans le
  message brut, ni dans le corps Avro, ni dans les journaux Delta. Bronze (étape 3) lit le PAN
  **en mémoire**, calcule les deux colonnes ci-dessous et l'écarte avant toute écriture ;
  `.\pf.ps1 verify-pan` le contrôle sur les 6 tables.
- **`pan_masked`** : les **6 premiers et les 4 derniers chiffres**, les autres remplacés par `*`,
  longueur conservée : `400012******6467` pour une carte de 16 chiffres. Les séparateurs
  (espaces, tirets) sont retirés avant. Hors de 13 à 19 chiffres, la valeur n'est pas un PAN
  valide : **tous** les chiffres sont masqués.
- **`pan_token`** = `SHA-256(sel + chiffres du PAN)`, en hexadécimal : relie les transactions
  d'une même carte (vélocité, profil client) sans connaître le numéro.
- Le **sel** est un secret aléatoire d'au moins 32 caractères, stocké dans `.env`, jamais dans le
  code ni dans les journaux. Les jobs Spark refusent de démarrer s'il manque ou s'il est trop
  court (sans jamais l'afficher). Seule la plateforme le lit : le générateur ne le connaît
  pas (§ 2.4).
- Le générateur n'émet que des **PAN de test** (préfixes 4000 et 5100, clé de Luhn valide),
  jamais un vrai numéro de carte.

*Pourquoi un sel ?* Un PAN a peu de combinaisons possibles : sans sel, on retrouverait le numéro
en hachant tous les PAN possibles. Le sel rend cette attaque impossible sans le secret.

**Pourquoi masquer en « 6 + 4 » et pas seulement les 4 derniers chiffres ?**

- **PCI DSS** l'autorise : un PAN affiché peut montrer au plus le BIN et les 4 derniers chiffres
  (exigence 3.4.1 de PCI DSS v4.0 ; « 6 premiers et 4 derniers » dans les versions
  antérieures). On s'en tient aux **6** premiers, même si les BIN passent à 8 chiffres : c'est
  la lecture la plus prudente.
- **Le BIN est utile à la lutte contre la fraude** : il identifie la banque émettrice, le
  réseau, le pays d'émission et le type de carte (débit, crédit, prépayée). Exemples : une
  carte émise à l'étranger utilisée en rafale au Maroc, une attaque par énumération sur un même
  BIN, des taux de refus par émetteur. Tout cela sans le numéro complet.
- **Le vrai secret, c'est le sel, pas le masque.** Pour une carte de 16 chiffres, le masque
  laisse 6 chiffres inconnus, dont le dernier est la clé de Luhn : environ 100 000 candidats.
  Avec `pan_masked` **et** le sel, on retrouverait donc le PAN en hachant ces candidats en
  quelques millisecondes. Sans le sel, le jeton ne permet rien. D'où les règles du sel :
  aléatoire, au moins 32 caractères, uniquement dans `.env`, jamais affiché, jamais dans un
  plan Spark visible (interface Spark et journal d'événements désactivés, étape 3).
- Le jeton est une **pseudonymisation**, pas une anonymisation : au sens de la loi 09-08, les
  données restent personnelles (la carte reste ré-identifiable par qui détient le sel).

## 4. Les fraudes injectées (problème 1)

Le générateur injecte des fraudes et les étiquette (`is_fraud_injected = true` et
`fraud_type_injected`). Le moteur de fraude ne voit pas l'étiquette : on compare ensuite ses
alertes aux fraudes injectées (précision, rappel).

| Code | Scénario injecté | Règle de détection (seuils par défaut, dans `config/fraud_rules.yaml`) |
|---|---|---|
| `VELOCITY` | Test de carte : rafale de 5 à 8 paiements **ECOM** chez des commerçants en ligne distincts de la même ville, à 2 à 7 s d'intervalle (moins de 60 s au total). Chaque paiement de la rafale est étiqueté. | ≥ 5 transactions sur la même carte en 10 minutes |
| `AMOUNT_OUTLIER` | Un paiement à **moyenne + 6 à 10 σ** du profil du client, de préférence pour un client ayant déjà au moins 10 transactions. | z-score = (montant − moyenne client) / écart-type client > 3, si le client a au moins 10 transactions d'historique |
| `GEO_IMPOSSIBLE` | Un paiement physique (POS ou ATM) dans **un autre pays, à au moins 1 500 km**, moins d'une heure après le paiement physique précédent de la carte : vitesse implicite **> 900 km/h**. Seul ce second paiement est étiqueté. Le client, lui, n'a pas bougé. | Vitesse implicite entre deux transactions POS/ATM consécutives > 500 km/h (distance de Haversine / temps écoulé) |

**Marges entre le flux normal et les fraudes.** Le flux normal est construit pour ne
déclencher **aucune** règle par construction (pas de faux positif structurel) :

| Règle | Flux normal | Fraude injectée | Seuil |
|---|---|---|---|
| Vélocité | ≥ 3 min entre deux paiements d'un client, donc au plus 4 en 10 min ; blocage de 10 min + 3 min après une rafale | 5 à 8 en moins de 60 s | ≥ 5 en 10 min |
| Géo-impossibilité | voyages planifiés à 450 km/h, vitesse toujours < 500 km/h | > 900 km/h | > 500 km/h |
| Montant atypique | plafonné à moyenne + 3 σ du profil | moyenne + 6 à 10 σ | z > 3 |

- Le z-score de l'étape 5 sera calculé sur l'**historique observé** du client, pas sur son
  profil théorique : avec 10 transactions, l'estimation de la moyenne et de l'écart-type est
  bruitée. L'écart entre 3 σ (normal) et 6 σ (fraude) laisse de la marge. Les montants en devise
  étrangère sont convertis en MAD avec la table du § 2.6.
- Les rafales `VELOCITY` sont en e-commerce : elles ne perturbent pas la règle géographique.
- **Taux** : `--fraud-rate` (2 % par défaut) est la part d'**événements** étiquetés fraude.
  Chaque type pèse un tiers des événements frauduleux. Une rafale produisant 6,5 événements en
  moyenne, elle est tirée plus rarement qu'une fraude d'un seul événement. Sur un lancement
  court (quelques centaines d'événements), il peut n'y avoir aucune rafale.
- À l'arrêt, le producteur **termine les scénarios en cours** (fin de rafale, second paiement
  géographique) : une fraude n'est jamais coupée en deux. Ces quelques messages peuvent faire
  dépasser `--count`.

*Pourquoi exclure l'e-commerce de la géo-impossibilité ?* En ligne, la « ville » est celle du commerçant,
pas celle du porteur : un client à Rabat peut acheter chez un site basé à Agadir.

## 5. Les anomalies de qualité injectées (problème 3)

Étiquetées dans `anomaly_type_injected`. Le traitement prévu est celui de l'étape 4.

| Code | Défaut injecté | Exemples | Traitement prévu |
|---|---|---|---|
| `NON_POSITIVE_AMOUNT` | Montant nul ou négatif | `"0.00"`, `"-312.40"` | Quarantaine |
| `INVALID_CURRENCY` | Devise hors ISO 4217 ou mal formée | `XYZ`, `mad`, `eur`, `MA` | Quarantaine |
| `INVALID_COUNTRY` | Pays hors ISO 3166-1 alpha-2 ou mal formé | `ZZ`, `MAR`, `ma`, `Maroc` | Quarantaine |
| `MISSING_MERCHANT` | Champ nul : `merchant_id = null` | — | Quarantaine |
| `FUTURE_TIMESTAMP` | `event_time` 1 à 24 h dans le futur | — | Quarantaine |
| `DUPLICATE` | Même `transaction_id` envoyé deux fois (copie d'un paiement normal récent, comme un renvoi après un délai dépassé) | — | Dédoublonnage en Silver (on garde le premier) |
| `LATE_EVENT` | Paiement **valide** qui arrive 2 à 6 h en retard | — | **Accepté** : ne doit pas être rejeté |
| *(poison)* | Message illisible : JSON sans en-tête Avro, corps Avro tronqué, ou identifiant de schéma inconnu | — | Topic `transactions-dlq` |

- **« Champ nul »** : `amount` et `event_time` sont obligatoires dans le schéma Avro. Un message
  sans eux ne peut pas être produit ; s'il arrivait quand même, il serait illisible, donc envoyé
  dans la DLQ. Le champ nul testable en quarantaine est donc `merchant_id`, seul champ métier
  déclaré nullable.
- **`XYZ` plutôt que `XXX`** : `XXX` est un vrai code ISO 4217 (« pas de devise »), il ne
  convient pas comme exemple de devise invalide.
- **`DUPLICATE` doit être dédoublonné avant la détection de fraude** : sinon un même paiement
  compte deux fois dans la vélocité.
- **`LATE_EVENT`** teste que le pipeline n'écarte pas une donnée valide arrivée en retard
  (gestion des événements tardifs, *watermark*, aux étapes 3 et 5).
- **Taux** : options du producteur `--anomaly-rate` (3 % par défaut) et `--poison-rate`
  (0 par défaut ; tirage séparé, qui ne change pas la suite des événements). Elles remplacent
  le fichier `config/generator.yaml` prévu au départ. Les 7 types d'anomalie sont équiprobables.
- **Graine** : `--seed` rend la séquence reproductible. Par défaut elle est **aléatoire** et
  affichée, car la même graine redonne les mêmes `transaction_id` : rejouer une graine sur le
  même topic créerait de faux doublons.

Le taux de rejet mesuré en Silver doit retrouver le taux injecté : les anomalies de type
quarantaine, sans `DUPLICATE` (dédoublonné) ni `LATE_EVENT` (accepté).

## 6. Le rapprochement quotidien (problème 2)

Chaque jour, l'acquéreur envoie un **fichier de règlement** (CSV) des transactions de la veille.
On le compare aux transactions approuvées reçues par la plateforme, par `transaction_id`.

| Résultat | Signification | Cause réelle possible |
|---|---|---|
| `MATCHED` | Présente des deux côtés, même montant | Cas normal |
| `MISSING_IN_SETTLEMENT` | Vue par la plateforme, absente du règlement | Transaction annulée, retard de remise du commerçant |
| `MISSING_IN_PLATFORM` | Dans le règlement, jamais reçue par la plateforme | Message perdu, panne d'ingestion |
| `AMOUNT_MISMATCH` | Présente des deux côtés, montants différents | Pourboire ajouté, conversion de devise, erreur |
| `DUPLICATE_IN_SETTLEMENT` | Réglée deux fois | Double remise : le client est débité deux fois |

Le générateur du fichier de règlement injecte ces écarts en quantité connue : le DAG Airflow
doit tous les retrouver, et un second lancement sur la même date ne doit rien dupliquer.

## 7. Couches du lakehouse

| Couche | Contenu | Grain |
|---|---|---|
| Bronze | Champs du message décodés **sans le PAN** (`pan_masked`, `pan_token` à la place) + empreinte SHA-256 du message brut (pas le message lui-même, qui contient le PAN) + métadonnées Kafka (topic, partition, offset, horodatage Kafka, clé, id de schéma) + statut de décodage + `ingestion_timestamp` | Un message reçu |
| Silver | Typé, validé, dédoublonné | Une transaction |
| Quarantaine | Lignes rejetées + raisons (`silver/transactions_rejected` à l'étape 3) | Une ligne rejetée |
| Gold | Agrégats par marchand, jour, ville, canal ; profil de dépense par client | Selon l'agrégat |
| Alertes | Une alerte de fraude | Une alerte |

**`ingestion_timestamp`** n'est pas dans le message Avro : c'est l'heure à laquelle Spark lit
le message, ajoutée en Bronze (étape 3). L'écart `ingestion_timestamp − event_time` mesure la
latence de bout en bout.

**Heure de référence des règles Silver : `kafka_timestamp`**, l'heure d'écriture du message
dans Kafka, et non `ingestion_timestamp`. Spark peut relire le topic des heures ou des jours plus
tard (rattrapage d'un retard, rejeu) : avec `ingestion_timestamp`, tous les paiements
paraîtraient en retard. `kafka_timestamp`, lui, ne dépend pas du moment où l'on traite.
Seuils (fichier `config/silver_rules.yaml`) : `FUTURE_TIMESTAMP` si `event_time` dépasse
`kafka_timestamp` de plus de 5 min ; `is_late_event` (accepté, non rejeté) si `event_time` est
antérieur à `kafka_timestamp` de plus de 1 h.
