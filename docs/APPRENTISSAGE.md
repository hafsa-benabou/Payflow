# PayFlow — carnet d'apprentissage

Une section par étape : les concepts clés, puis 5 questions d'entretien.
Essaie d'y répondre **sans lire** les éléments de réponse.

---

## Étape 0 — Cadrage métier et conception

### Concepts clés

- **Autorisation vs règlement.** L'autorisation est la réponse immédiate au paiement ;
  le règlement est le transfert d'argent réel, fait plus tard. Les deux peuvent diverger,
  d'où le rapprochement.
- **Grain.** Avant de créer une table, on décide ce que représente une ligne.
  Ici, une ligne de fait = une transaction.
- **Données étiquetées.** Le générateur marque les fraudes qu'il injecte : on peut ainsi
  mesurer le moteur de fraude au lieu d'affirmer qu'il marche.
- **Minimisation des données.** On ne stocke que ce qui est nécessaire : le PAN complet
  ne sert à aucune analyse, donc il n'est jamais écrit.

### Questions d'entretien

1. **Pourquoi des données synthétiques plutôt que de vraies transactions ?**
   Les vraies données de carte sont protégées (loi 09-08, PCI DSS) et inaccessibles à un étudiant.
   Le synthétique permet aussi d'injecter des fraudes et des anomalies en quantité connue,
   donc de mesurer la détection.
2. **Quelle différence entre une autorisation et un règlement ?**
   L'autorisation dit si le paiement est accepté, au moment du paiement. Le règlement est le
   mouvement d'argent, souvent à J+1. Une transaction autorisée peut être annulée,
   modifiée (pourboire) ou réglée deux fois.
3. **Pourquoi masquer le PAN, et pourquoi un hachage avec sel ?**
   Pour respecter la loi 09-08 et réduire l'impact d'une fuite. Le hachage permet de relier
   les transactions d'une carte sans connaître son numéro ; le sel empêche de retrouver le PAN
   en hachant toutes les combinaisons possibles.
4. **Pourquoi des règles de fraude plutôt qu'un modèle de machine learning ?**
   Les règles sont explicables : en banque, un blocage de carte doit être justifié au client
   et à l'audit. Sans historique étiqueté réel, un modèle n'aurait rien de fiable pour apprendre.
   Les alertes produites pourront plus tard servir à entraîner un modèle.
5. **Pourquoi exclure l'e-commerce de la règle de géo-impossibilité ?**
   En ligne, la ville est celle du commerçant, pas celle du client : la règle produirait
   des faux positifs.

---

## Étape 1 — Fondations Docker

### Ce qui a été fait

- Un `docker-compose.yml` unique (projet `payflow`, réseau dédié `payflow-net`, volumes nommés)
  avec 4 services longs : **Kafka** (KRaft), **Schema Registry**, **MinIO** et **PostgreSQL**.
  S'y ajoute un conteneur ponctuel, `minio-init`, qui crée les buckets `bronze`, `silver`, `gold`
  et `quarantine`, puis s'arrête.
- Des images **épinglées** (jamais `latest`), un **healthcheck** et une **limite mémoire** par
  service, et des journaux plafonnés (3 × 10 Mo par conteneur).
- `pf.ps1` (Windows) et `Makefile` (Linux/macOS/CI) exposent les mêmes cibles : `up`, `down`,
  `ps`, `logs`, `check`, `restart`, `clean`. `clean` supprime les volumes et exige de taper `oui`.
- `scripts/check.ps1` est un test de fumée qui va au-delà de l'état « healthy ». Il fait un
  aller-retour réel d'un message Kafka, interroge Schema Registry, vérifie la santé de MinIO et
  ses buckets, lance une requête SQL, teste les ports publiés et mesure la mémoire.
- Mémoire mesurée au repos : **environ 720 Mo** au total (Kafka 372 Mo, Schema Registry 248 Mo,
  MinIO 79 Mo, PostgreSQL 21 Mo), pour 5,8 Go disponibles dans la VM WSL.

### Pourquoi KRaft plutôt que ZooKeeper

- **Un seul système à exploiter.** Avec ZooKeeper, Kafka dépendait d'un second cluster distribué
  (autre configuration, autre supervision, autre JVM). En KRaft, les métadonnées du cluster
  (topics, partitions, leaders) sont gérées par Kafka lui-même, via un quorum de contrôleurs
  qui utilise le protocole de consensus Raft.
- **C'est l'avenir imposé.** ZooKeeper est déprécié depuis Kafka 3.5 et supprimé dans Kafka 4.0
  (Confluent Platform 8). Démarrer un projet neuf sur ZooKeeper reviendrait à prévoir une migration.
- **Moins de ressources.** Un seul conteneur au lieu de deux, ce qui compte avec 6 Go de RAM.
- **Démarrage et basculement plus rapides.** Les métadonnées sont un journal répliqué, lu
  localement par chaque contrôleur, au lieu d'être rechargées depuis ZooKeeper.

En nœud unique, le même processus est à la fois `broker` et `controller`. Le `CLUSTER_ID` sert à
formater le stockage au premier démarrage. Il est ensuite inscrit dans `meta.properties` : le
changer plus tard empêche Kafka de démarrer sur ce volume.

### Rôle de chaque service dans PayFlow

| Service | Rôle dans PayFlow |
|---|---|
| **Kafka** | Colonne vertébrale du temps réel. Le générateur y publie les transactions, Spark les consomme, le moteur de fraude y publie ses alertes (`fraud-alerts`). Kafka découple producteurs et consommateurs et conserve les messages, ce qui permet de rejouer un flux. |
| **Schema Registry** | Stocke et versionne les schémas Avro. Chaque message Kafka porte l'identifiant de son schéma (4 octets) au lieu du schéma complet, et le registre refuse une nouvelle version incompatible : un producteur ne peut pas casser silencieusement les consommateurs. |
| **MinIO** | Stockage objet compatible S3, socle du lakehouse Delta : `bronze` (brut), `silver` (nettoyé et masqué), `gold` (agrégé), `quarantine` (lignes rejetées par Great Expectations). Le même code fonctionnera sur AWS S3. |
| **PostgreSQL** | Base analytique : tables Gold exposées à dbt, alertes de fraude, résultats du rapprochement, source du dashboard. Port 5433 côté Windows, car le 5432 est réservé au PostgreSQL local. |
| **minio-init** | Rend la plateforme prête à l'emploi : crée les buckets de façon idempotente (`--ignore-existing`), puis s'arrête avec le code 0. |

### Pourquoi deux listeners Kafka

Un client Kafka se connecte d'abord à une adresse d'amorçage (`bootstrap`). Le broker lui
renvoie alors **l'adresse à utiliser ensuite** : c'est l'`advertised listener`. Cette adresse doit
être joignable **depuis l'endroit où tourne le client** :

- un conteneur (Schema Registry, Spark) résout `kafka` grâce au DNS Docker, mais pas `localhost`,
  qui désigne le conteneur lui-même ;
- un programme Windows (générateur Python) joint `localhost:9092` grâce au port publié, mais ne
  sait pas résoudre `kafka`.

On déclare donc deux listeners : `PLAINTEXT://kafka:29092` pour le réseau Docker et
`PLAINTEXT_HOST://localhost:9092` pour l'hôte. Avec un seul listener, l'un des deux mondes
recevrait une adresse injoignable : la connexion initiale réussirait, puis l'envoi échouerait.
Un troisième listener, `CONTROLLER` (9093), sert au trafic interne du quorum KRaft et n'est
jamais donné aux clients.

### Pourquoi des limites mémoire

- **Le budget est fixe** : la VM WSL est plafonnée à 6 Go, partagés par tous les conteneurs.
  Sans limite, un service qui s'emballe (fuite, pic de charge) peut affamer les autres, ou
  faire ralentir Windows, qui n'a que 1 à 2,6 Go libres.
- **Un échec localisé et lisible** : un conteneur qui dépasse sa limite est tué (OOM) et redémarre
  seul, au lieu de dégrader toute la machine.
- **Pour une JVM, limiter le tas ne suffit pas.** `-Xmx512m` borne le tas, mais la JVM utilise aussi
  de la mémoire hors tas (métaspace, threads, buffers). D'où une limite de conteneur supérieure au
  tas (1 Go pour 512 Mo de tas). Piège évité : les outils en ligne de commande de Kafka
  (`kafka-topics`, et `kafka-broker-api-versions` dans le healthcheck) héritent de
  `KAFKA_HEAP_OPTS`. On réduit donc leur tas, sinon un simple healthcheck pourrait réserver
  512 Mo de plus dans le même conteneur.
- **Préparer la suite** : Spark et Airflow arriveront plus tard. Les limites rendent le budget
  explicite et mesurable (`docker stats`).

### Difficultés rencontrées (et ce qu'elles apprennent)

1. **Les images `minio/minio` et `minio/mc` n'existent plus.** MinIO Inc. a arrêté de publier ses
   images en octobre 2025, puis a archivé le projet open source. Solution : le fork communautaire
   **Silo** (`pgsty/silo`, `pgsty/mc`), maintenu et compatible (API S3, variables `MINIO_*`,
   format disque). Leçon : une dépendance open source peut disparaître. Épingler les versions et
   vérifier chaque image avec `docker pull` avant de l'écrire évite de le découvrir en production.
2. **Kafka redémarrait en boucle** : `advertised.listeners cannot use the nonroutable
   meta-address 0.0.0.0`. Depuis Kafka 3.9 (KIP-853), l'adresse du listener `CONTROLLER` est
   déduite de `KAFKA_LISTENERS`. Avec `0.0.0.0`, elle n'est pas routable. Correction :
   `CONTROLLER://kafka:9093`. Leçon : lire le journal du conteneur avant de toucher au healthcheck.
3. **`docker compose up --wait` échouait alors que tout allait bien** : il considère tout conteneur
   arrêté comme un échec, y compris `minio-init` sorti avec le code 0. Correction : `--wait` sur
   les services longs seulement, puis lancement de `minio-init` et vérification de son code de sortie.

### Questions d'entretien

1. **Quelle est la différence entre `listeners` et `advertised.listeners` dans Kafka ?**
   `listeners` indique où le broker écoute (interface et port). `advertised.listeners` est
   l'adresse qu'il communique aux clients pour qu'ils se reconnectent. Dans Docker, les deux
   diffèrent : on écoute sur `0.0.0.0` dans le conteneur, mais on annonce `kafka:29092` aux
   conteneurs et `localhost:9092` à l'hôte.
2. **Pourquoi désactiver la création automatique des topics ?**
   Pour qu'une faute de frappe dans un nom de topic produise une erreur au lieu de créer un topic
   fantôme, avec des paramètres par défaut (partitions, rétention) non choisis. Les topics sont des
   contrats : on les crée explicitement, avec une configuration versionnée.
3. **À quoi sert un healthcheck, et pourquoi `depends_on: condition: service_healthy` ?**
   Un conteneur « démarré » n'est pas forcément « prêt » : la JVM de Kafka met plusieurs secondes à
   accepter des clients. Le healthcheck teste la capacité réelle à servir, et `service_healthy` fait
   attendre Schema Registry jusqu'à ce que Kafka réponde, au lieu de le laisser échouer au démarrage.
4. **Pourquoi des volumes nommés, et que fait `docker compose down -v` ?**
   Les volumes nommés gardent les données hors du cycle de vie du conteneur : un `down` puis un `up`
   retrouve les topics, les buckets et les tables. `down -v` supprime aussi les volumes, donc toutes
   les données. C'est pourquoi `clean` exige une confirmation explicite.
5. **Pourquoi épingler les versions d'images plutôt que `latest` ?**
   Pour la reproductibilité : `latest` peut changer à tout moment et casser la plateforme sans
   aucune modification du dépôt. Une version épinglée donne le même résultat aujourd'hui, dans six
   mois et en CI, et rend les mises à jour volontaires et traçables (un changement visible dans Git).
   L'étape 1 l'a illustré : `minio/minio` a disparu. Pour une immuabilité totale, on peut aller
   jusqu'au digest (`image@sha256:…`).

---

## Étape 2 — Générateur et ingestion Kafka/Avro

### Ce qui a été fait

| Fichier | Rôle |
|---|---|
| `scripts/kafka/create-topics.sh` + service `kafka-init` | Crée les 3 topics de façon idempotente (`--if-not-exists`), puis affiche leur description |
| `schemas/transaction_v1.avsc`, `transaction_v2.avsc` | Contrat Avro des transactions ; v2 ajoute `device_id` optionnel |
| `schemas/examples/transaction_v2_incompatible.avsc` | Contre-exemple : `device_id` obligatoire sans défaut, refusé par le registre |
| `generator/config.py` | Connexion : option CLI, puis variable d'environnement, puis `.env`, puis défaut ; force IPv4 |
| `generator/reference_data.py` | Listes fermées, 14 villes, devises, taux de change fixes, seuils métier (miroir de `modele_donnees.md`) |
| `generator/pan.py` | PAN de test (préfixes 4000 et 5100) avec clé de Luhn |
| `generator/profiles.py` | Clients (carte, ville, profil de dépense) et commerçants, tirés d'une graine fixe |
| `generator/scenarios.py` | Flux normal, 3 types de fraude, 7 types d'anomalie, étiquettes ; termine les scénarios en cours à l'arrêt |
| `generator/producer.py` | Cadence, sérialisation Avro, livraison `acks=all`, statistiques, messages poison, mode `--dry-run` |
| `generator/console_consumer.py` | Lecture, désérialisation avec schéma lecteur au choix, `[POISON]`, bilan par id de schéma |
| `generator/register_schema.py` | Compatibilité du subject, test puis enregistrement d'un schéma |
| `tests/test_generator.py`, `tests/test_schemas.py` | 26 tests sans Kafka |
| `requirements.txt`, `requirements-dev.txt`, `pytest.ini` | Dépendances épinglées sur les versions réellement installées |

Fichiers modifiés : `docker-compose.yml` (service `kafka-init`), `pf.ps1` et `Makefile` (cibles
`topics` et `register`), `scripts/check.ps1` (état de chaque service, topics, subject : 26
contrôles), `.env.example` (clés facultatives du générateur), `docs/modele_donnees.md`, `README.md`.

Versions : Python 3.11.9, confluent-kafka 2.16.2, Faker 40.69.0, python-dotenv 1.2.4,
pytest 9.2.0, fastavro 1.14.0. Images Docker inchangées (Confluent Platform 7.9.11).

Producteur : `acks=all`, `enable.idempotence=true`, `linger.ms=20`, compression `lz4`,
`broker.address.family=v4`. Clé = `customer_id`, valeur Avro avec `auto.register.schemas=false` :
seul `register_schema.py` enregistre un schéma, le producteur ne fait que le retrouver.

Décisions de modèle (détail dans [modele_donnees.md](modele_donnees.md)) : clé `customer_id` au
lieu du jeton du PAN, pas d'enum Avro, montant en chaîne décimale, compatibilité `BACKWARD`,
trois champs d'étiquette, graine aléatoire par défaut mais « monde » (clients, commerçants) fixe.

### Commandes

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements-dev.txt
.\pf.ps1 up ; .\pf.ps1 topics ; .\pf.ps1 check        # topics créés, puis idempotence
.\pf.ps1 register                                      # BACKWARD + schéma v1
.\.venv\Scripts\python -m generator.producer --rate 10 --duration 30 --seed 42
.\.venv\Scripts\python -m generator.console_consumer --from-beginning --max 20
.\.venv\Scripts\python -m generator.register_schema --schema schemas/examples/transaction_v2_incompatible.avsc --check-only
.\.venv\Scripts\python -m generator.register_schema --schema schemas/transaction_v2.avsc
.\.venv\Scripts\python -m generator.producer --schema v2 --rate 10 --duration 15
.\.venv\Scripts\python -m generator.console_consumer --from-beginning --reader-schema v2 --idle-timeout 10
.\.venv\Scripts\python -m generator.producer --rate 100 --duration 30
.\.venv\Scripts\python -m generator.producer --rate 1000 --duration 30
.\.venv\Scripts\python -m pytest -q
.\pf.ps1 check
```

### Résultats mesurés

**Topics.** `transactions` : 3 partitions, RF 1, rétention 7 jours, `cleanup.policy=delete`.
`fraud-alerts` : 3 partitions, 7 jours. `transactions-dlq` : 1 partition, 14 jours. Un second
`.\pf.ps1 topics` ne crée rien : mêmes `TopicId`, code de sortie 0.

**Schema Registry.** v1 : id 1, version 1. v2 : id 2, version 2. Le schéma incompatible est
refusé (`READER_FIELD_MISSING_DEFAULT_VALUE` sur `device_id`) et rien n'est enregistré. Relancer
`.\pf.ps1 register` ne crée pas de version (même id 1).

**Producteur** (0 échec de livraison dans tous les lancements) :

| Lancement | Messages | Débit effectif | Latence p50 / p95 / max | Fraudes | Anomalies |
|---|---|---|---|---|---|
| v1, 10 tx/s, 30 s, graine 42 | 300 | 10,0 msg/s | 36,7 / 72,9 / 158,5 ms | 8 (2,67 %) | 8 (2,67 %) |
| v2, 10 tx/s, 15 s | 150 | 10,0 msg/s | 34,6 / 73,2 / 210,8 ms | 4 (2,67 %) | 7 (4,67 %) |
| v1, 100 tx/s, 30 s | 3 006 (dont 6 à l'arrêt) | 100,2 msg/s | 29,2 / 43,5 / 395,6 ms | 78 (2,59 %) | 89 (2,96 %) |
| v1, 1 000 tx/s, 30 s, 300 000 clients | 30 137 (dont 137 à l'arrêt) | 1 003,5 msg/s | 16,5 / 27,7 / 213,9 ms | 685 (2,27 %) | 932 (3,09 %) |

Répartition des fraudes : 26 / 25 / 27 (`VELOCITY` / `AMOUNT_OUTLIER` / `GEO_IMPOSSIBLE`) à
100 tx/s, 302 / 189 / 194 à 1 000 tx/s. Les messages « à l'arrêt » terminent les scénarios en
cours. Avant cette correction, la part de fraude était de 1,40 % aux deux débits (difficulté 4).

**Consommateur avec le schéma lecteur v2.** 450 messages lus : 300 écrits en v1 (schema id 1,
`device_id = None`) et 150 en v2 (schema id 2, `device_id` rempli), 0 poison.

**Partitions.** 66 593 messages sur le topic `transactions` : 33,0 % / 33,3 % / 33,7 %.

**Tests.** `pytest -q` : 26 tests passés (12 à 17 s). `.\pf.ps1 check` : 26/26 en 41 s.

**Mémoire** (`docker stats`, après les tests de charge) : Kafka 454,7 Mio / 1 Gio, Schema
Registry 267,9 Mio, MinIO 88,0 Mio, PostgreSQL 18,2 Mio, soit environ 829 Mio pour 5,8 Go.

### Difficultés rencontrées (et ce qu'elles apprennent)

1. **Windows à court de mémoire virtuelle.** PowerShell, puis `pip`, refusaient de démarrer
   (« fichier de pagination insuffisant »). Ce n'est pas la RAM seule qui compte, mais la
   *limite de validation* (RAM + fichier d'échange) : WSL, Docker et l'éditeur l'avaient presque
   épuisée. Leçon : surveiller la mémoire virtuelle disponible, et pas seulement la RAM libre.
2. **Relais de ports Docker cassé après un redémarrage de Docker Desktop.** Les conteneurs
   étaient sains et les contrôles internes passaient, et les ports 9092 et 8081 acceptaient
   les connexions TCP. Pourtant aucune réponse ne revenait (`curl` : « Empty reply », Kafka :
   « Broker transport failure »). Correction : `.\pf.ps1 restart` (sans supprimer les volumes).
   Leçon : une connexion TCP acceptée ne prouve pas que le service répond ; un contrôle doit
   aller jusqu'au protocole applicatif.
3. **`localhost` résolu en IPv6.** librdkafka essayait d'abord `::1:9092`, alors que les ports ne
   sont publiés que sur `127.0.0.1` : lignes `FAIL` au démarrage, puis connexion en IPv4.
   Correction : `broker.address.family=v4` dans le producteur et le consommateur.
4. **Fraudes sous-représentées sur les lancements courts** (1,40 % au lieu de 2 %). Une rafale
   `VELOCITY` dure environ 25 s, et une fraude `GEO_IMPOSSIBLE` suit son paiement précurseur de
   30 s à 5 min. À l'arrêt, ces scénarios étaient coupés. Correction : à l'arrêt, le générateur
   termine les scénarios en cours (`drain`). Après correction : 2,59 % et 2,27 %. Le léger excès
   sur 30 s est un effet de bord qui s'efface sur la durée : en simulation, 30 s à 1 000 tx/s
   donnent 2,28 %, 300 s donnent 1,98 %.
5. **Pièges de l'API du registre.** `test_compatibility(verbose=True)` du client Python ne renvoie
   qu'un booléen : les messages d'incompatibilité viennent de l'API REST (`?verbose=true`).
   `set_compatibility` renvoie un dictionnaire, pas une chaîne. `GET /config/{subject}` répond
   404 tant que le niveau n'est pas fixé sur le subject lui-même : on le fixe donc explicitement,
   pour que `check.ps1` puisse le vérifier.
6. **Un test statistique qui plantait sur une anomalie.** Le test des montants convertissait en
   MAD des événements `INVALID_CURRENCY` (devise inconnue). Leçon : les statistiques se calculent
   sur des données valides. C'est aussi l'ordre du pipeline : quarantaine d'abord, détection ensuite.

### Ce que j'ai compris

