# PayFlow — modèle de données et règles métier

Ce document fixe **avant tout code** ce que PayFlow manipule : une transaction, une fraude,
une anomalie de qualité et un écart de rapprochement. Toutes les étapes suivantes s'y réfèrent.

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

| Champ | Type | Exemple | Règle |
|---|---|---|---|
| `transaction_id` | string (UUID) | `7f3c…` | Unique, non nul |
| `event_time` | timestamp (UTC) | `2026-12-17T10:15:02Z` | Heure du paiement, non nulle |
| `card_pan` | string | `4539 1488 0343 6467` | Masqué dès l'entrée de la plateforme |
| `customer_id` | string | `C00042` | Non nul |
| `merchant_id` | string | `M0107` | Non nul |
| `mcc` | string (4 chiffres) | `5411` | Dans la liste des MCC connus |
| `channel` | enum | `POS`, `ECOM`, `ATM` | TPE, e-commerce, retrait GAB |
| `city` | string | `Casablanca` | Ville marocaine connue |
| `amount` | decimal(12,2) | `450.00` | Strictement positif |
| `currency` | string (ISO 4217) | `MAD` | Code ISO valide |
| `status` | enum | `APPROVED`, `DECLINED` | — |
| `is_fraud_injected` | boolean | `false` | **Étiquette de test** : sert seulement à mesurer le moteur, jamais utilisée par les règles |

**Clé du message Kafka :** le jeton de la carte (PAN haché). Toutes les transactions d'une même carte
vont dans la même partition, donc restent dans l'ordre : indispensable pour la règle de vélocité.

### Référentiels du générateur

**Villes (avec coordonnées, pour la géo-impossibilité)**

| Ville | Latitude | Longitude |
|---|---|---|
| Casablanca | 33.5731 | -7.5898 |
| Rabat | 34.0209 | -6.8416 |
| Marrakech | 31.6295 | -7.9811 |
| Fès | 34.0181 | -5.0078 |
| Tanger | 35.7595 | -5.8340 |
| Agadir | 30.4278 | -9.5981 |
| Oujda | 34.6814 | -1.9086 |
| Laâyoune | 27.1253 | -13.1625 |

**MCC utilisés**

| MCC | Type de commerce | Canal habituel |
|---|---|---|
| 5411 | Supermarchés | POS |
| 5812 | Restaurants | POS |
| 5541 | Stations-service | POS |
| 5732 | Électronique | POS, ECOM |
| 4722 | Agences de voyage | ECOM |
| 6011 | Retrait d'espèces | ATM |

## 3. Protection des données (loi 09-08)

- Le PAN complet **n'est jamais écrit** dans le lac de données.
- On garde deux choses : le PAN masqué `**** **** **** 6467` (pour l'affichage) et un **jeton**
  `SHA-256(sel + PAN)` (pour relier les transactions d'une même carte sans connaître le numéro).
- Le sel est un secret, stocké dans `.env`, jamais dans le code.

*Pourquoi un sel ?* Un PAN a peu de combinaisons possibles : sans sel, on retrouverait le numéro
en hachant tous les PAN possibles. Le sel rend cette attaque impossible sans le secret.

## 4. Les fraudes injectées (problème 1)

Le générateur injecte des fraudes et les étiquette (`is_fraud_injected = true`). Le moteur de fraude
ne voit pas l'étiquette : on compare ensuite ses alertes aux fraudes injectées (précision, rappel).

| Règle | Scénario injecté | Règle de détection (seuils par défaut, dans `config/fraud_rules.yaml`) |
|---|---|---|
| **Vélocité** | Rafale de transactions sur une même carte | ≥ 5 transactions sur la même carte en 10 minutes |
| **Montant atypique** | Montant très supérieur aux habitudes du client | z-score = (montant − moyenne client) / écart-type client > 3, si le client a au moins 10 transactions d'historique |
| **Géo-impossibilité** | Deux paiements physiques dans deux villes éloignées en quelques minutes | Vitesse implicite entre deux transactions POS/ATM consécutives > 500 km/h (distance de Haversine / temps écoulé) |

*Pourquoi exclure l'e-commerce de la géo-impossibilité ?* En ligne, la « ville » est celle du commerçant,
pas celle du porteur : un client à Rabat peut acheter chez un site basé à Agadir.

## 5. Les anomalies de qualité injectées (problème 3)

| Anomalie | Exemple | Traitement prévu |
|---|---|---|
| Doublon | Même `transaction_id` envoyé deux fois | Dédoublonnage en Silver |
| Champ nul | `amount` ou `event_time` absent | Quarantaine |
| Devise invalide | `currency = "XYZ"` | Quarantaine |
| Montant négatif ou nul | `amount = -120.00` | Quarantaine |
| Message illisible | Ne respecte pas le schéma Avro | Topic `transactions-dlq` |

Les taux d'injection sont dans `config/generator.yaml` (seed fixe pour la reproductibilité).
Le taux de rejet mesuré en Silver doit retrouver le taux injecté.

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
| Bronze | Message brut + métadonnées Kafka, PAN déjà masqué | Un message reçu |
| Silver | Typé, validé, dédoublonné | Une transaction |
| Quarantaine | Lignes rejetées + raison | Une ligne rejetée |
| Gold | Agrégats par marchand, jour, ville, canal ; profil de dépense par client | Selon l'agrégat |
| Alertes | Une alerte de fraude | Une alerte |
