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
