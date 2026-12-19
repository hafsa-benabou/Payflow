# PayFlow — Environnement de développement

> **Module 1.1 — Audit et préparation de l'environnement de développement**
> Date de validation technique : **8 décembre 2026**
> Statut : ✅ Environnement validé pour le démarrage du projet

---

## Sommaire

1. [Objectif du document](#1-objectif-du-document)
2. [Configuration matérielle](#2-configuration-matérielle)
3. [Inventaire logiciel](#3-inventaire-logiciel)
4. [Architecture de l'environnement](#4-architecture-de-lenvironnement)
5. [Décisions techniques](#5-décisions-techniques)
6. [Gestion des ressources](#6-gestion-des-ressources)
7. [Commandes de vérification](#7-commandes-de-vérification)
8. [Technologies à installer ultérieurement](#8-technologies-à-installer-ultérieurement)
9. [Risques et points de vigilance](#9-risques-et-points-de-vigilance)
10. [Bilan du module](#10-bilan-du-module)

---

## 1. Objectif du document

Ce document est la **référence technique de l'environnement local** sur lequel PayFlow est développé. Il décrit :

- la machine de développement et ses limites ;
- les outils installés, avec leurs versions exactes et leur niveau de validation ;
- les décisions techniques prises et leurs justifications ;
- les commandes permettant de vérifier à nouveau l'environnement.

Il sert à la **reproductibilité** du projet. Un pipeline Data Engineering repose sur de nombreux composants (Python, JVM, Docker, bases de données, brokers, orchestrateurs) dont les versions interagissent. Si l'environnement n'est pas documenté, un comportement observé sur une machine peut être impossible à reproduire ailleurs, et un problème de compatibilité peut être confondu avec un bug applicatif.

Ce document sera mis à jour à chaque module qui introduit un nouvel outil ou modifie une décision.

---

## 2. Configuration matérielle

| Composant | Configuration | Remarque |
|---|---|---|
| Système d'exploitation | Windows 11 Pro, 64 bits (build 26300) | Le registre peut afficher « Windows 10 Pro » : valeur héritée, sans conséquence |
| Processeur | Intel Core i5-1245U (12e génération) | Gamme U basse consommation (15 W) : performances réduites sous charge prolongée |
| Cœurs physiques | 10 (2 Performance + 8 Efficient) | Architecture hybride |
| Processeurs logiques | 12 | — |
| RAM visible | 15,64 Go | Ressource la plus contrainte (voir [section 6](#6-gestion-des-ressources)) |
| Stockage | SSD NVMe 256 Go | — |
| Espace disponible | 93,75 Go lors du dernier audit | — |
| Virtualisation | Fonctionnelle | Hyperviseur actif, VM WSL 2 opérationnelle |

> **Note sur la virtualisation :** WMI renvoie `VirtualizationFirmwareEnabled = False` et `SecondLevelAddressTranslationExtensions = False`. Windows renvoie ces valeurs lorsque l'hyperviseur (Hyper-V / WSL 2) est **déjà actif**. Le bon fonctionnement de la virtualisation est confirmé par `HypervisorPresent = True` et par l'exécution réelle de la VM WSL 2 de Docker.

---

## 3. Inventaire logiciel

### Légende

| Statut | Signification |
|---|---|
| ✅ **Testé** | Le fonctionnement a été vérifié par une exécution réelle |
| 🔎 **Présence confirmée** | L'outil est installé et répond à une commande de version, mais son usage n'a pas été testé |
| ⏸️ **Installé, non utilisé** | Présent sur la machine, mais volontairement hors du périmètre PayFlow |
| ⏳ **Écrit, non exécuté** | Fichiers prêts, construction ou exécution en attente |

### Inventaire

| Outil | Version | Statut | Usage pour PayFlow |
|---|---|---|---|
| WSL | 2.6.3.0 (noyau 6.6.87.2-1) | ✅ Testé | Backend de Docker Desktop |
| Docker Desktop | 4.67.0 | ✅ Testé | Exécution des services conteneurisés |
| Docker Engine | 29.3.1 | ✅ Testé (`hello-world` réussi) | Moteur de conteneurs Linux |
| Docker Compose | 5.1.1 | 🔎 Présence confirmée | Orchestration locale des services |
| Python | 3.11.9 | ✅ Testé (`py -3.11`, `venv`) | **Version de référence de PayFlow** |
| Python | 3.13.1 | 🔎 Présence confirmée | Réservé aux autres projets |
| pip (Python 3.11) | 24.0 | ✅ Testé | Gestion des dépendances dans le `.venv` |
| Git | 2.47.1 | ✅ Testé (identité configurée) | Gestion de versions |
| Java (OpenJDK Temurin) | 21.0.9 LTS (JDK) | 🔎 Présence confirmée | Disponible pour un usage local éventuel de la JVM |
| PostgreSQL (local) | 18.6 | ⏸️ Installé, non utilisé | Service arrêté, **hors PayFlow** |
| pgAdmin | 4 (fourni avec PostgreSQL 18) | 🔎 Présence confirmée | Client graphique d'administration |
| VS Code | 1.145.2 | ✅ Testé | Éditeur principal |
| Claude Code | 2.1.339 | ✅ Testé | Assistant de développement |
| Node.js | 22.23.3 | 🔎 Présence confirmée | Non requis à ce stade |
| npm | 10.9.9 | 🔎 Présence confirmée | Non requis à ce stade |
| Power BI Desktop | 2.160.1233.0 | 🔎 Présence confirmée | Restitution (couche de visualisation) |
| Image Spark PayFlow | `payflow/spark:3.5.10-delta3.3.3` (base `apache/spark:3.5.10-scala2.12-java17-python3-ubuntu`, Delta 3.3.3 ; 2,44 Go) | ✅ Testé (étape 3 : pipeline, `verify-pan`, 72 tests) | Jobs Bronze / Silver / Gold (étape 3), profil Compose `spark` ; voir [etape-3-spark-delta.md](etape-3-spark-delta.md) |

### Outils absents (volontairement non installés)

| Outil | Statut | Échéance |
|---|---|---|
| GitHub CLI (`gh`) | Non installé | Si nécessaire pour la CI/CD |
| Terraform | Non installé | Module Infrastructure as Code |
| AWS CLI | Non installé | Module cloud, le cas échéant |
| Distribution Ubuntu (WSL) | Non installée | Si un besoin Linux natif apparaît |
| conda / uv / poetry | Non installés | Non retenus pour l'instant : `venv` + `pip` suffisent |
| `make` | Non installé | Non nécessaire : remplacé sous Windows par `pf.ps1` (mêmes cibles : `up`, `down`, `ps`, `logs`, `check`, `restart`, `clean`). Le `Makefile` est conservé pour Linux, macOS et la CI (étape 1). |

---

## 4. Architecture de l'environnement

```mermaid
flowchart TB
    subgraph WIN["Windows 11 Pro — hôte"]
        direction TB

        subgraph IDE["Outils de développement"]
            VSC["VS Code 1.145.2"]
            CC["Claude Code 2.1.339"]
            GIT["Git 2.47.1"]
        end

        subgraph PY["Python local"]
            PY311["Python 3.11.9<br/>(py -3.11)"]
            VENV[".venv PayFlow<br/>(module ultérieur)"]
            PY313["Python 3.13.1<br/>(autres projets)"]
        end

        PGLOCAL["PostgreSQL 18.6 local<br/>port 5432 — arrêté, hors PayFlow"]
        PBI["Power BI Desktop"]

        subgraph WSL["WSL 2 — plafond 4 Go (6 Go jusqu'à l'étape 3)"]
            subgraph DD["Docker Desktop 4.67.0 / Engine 29.3.1"]
                direction TB
                HW["hello-world<br/>(test validé)"]

                subgraph FUT["Services PayFlow — modules ultérieurs (Compose Profiles)"]
                    PG["PostgreSQL PayFlow<br/>hôte 5433 → conteneur 5432"]
                    KAFKA["Kafka"]
                    SPARK["Spark"]
                    AIRFLOW["Airflow"]
                    MINIO["MinIO"]
                    API["FastAPI"]
                    MON["Prometheus + Grafana"]
                end
            end
        end
    end

    VSC --- CC
    VSC --> PY311
    PY311 -. "création ultérieure" .-> VENV
    VENV -. "connexion" .-> PG
    VENV -. "production" .-> KAFKA
    PBI -. "lecture couche Gold" .-> PG

    classDef ok fill:#d4edda,stroke:#28a745,color:#155724
    classDef future fill:#fff3cd,stroke:#e0a800,color:#856404,stroke-dasharray: 5 5
    classDef off fill:#e2e3e5,stroke:#6c757d,color:#383d41

    class VSC,CC,GIT,PY311,HW ok
    class VENV,PG,KAFKA,SPARK,AIRFLOW,MINIO,API,MON future
    class PY313,PGLOCAL,PBI off
```

| Style | Signification |
|---|---|
| 🟩 Vert, trait plein | Composant opérationnel et testé |
| 🟨 Jaune, pointillés | Composant prévu, introduit dans un module ultérieur |
| ⬜ Gris | Composant présent mais hors du périmètre actif de PayFlow |
| Flèches en pointillés | Flux prévus, non encore implémentés |

---

## 5. Décisions techniques

| # | Décision | Justification |
|---|---|---|
| D1 | **Conserver Windows et WSL 2** | WSL 2 est déjà installé, à jour et défini par défaut. Il fournit un vrai noyau Linux à Docker sans changer de système. |
| D2 | **Conserver Docker Desktop et Docker Compose** | Le moteur est validé (`hello-world`). Compose permet de décrire toute la stack de manière déclarative et reproductible. |
| D3 | **Python 3.11.9 pour le développement local** | Version déjà installée et propre (peu de paquets globaux). Elle offre une marge de compatibilité plus prudente que 3.13 pour l'écosystème Data, compatibilité à confirmer module par module. |
| D4 | **Sélection explicite avec `py -3.11`** | Deux versions coexistent : `python` lance 3.11, mais le lanceur `py` choisit 3.13 par défaut. Toujours écrire `py -3.11` supprime cette ambiguïté. |
| D5 | **Un `.venv` propre à PayFlow** | Il isole les dépendances du projet, évite les conflits avec les autres projets et rend l'environnement reproductible via un fichier de dépendances. |
| D6 | **Ne pas modifier les installations Python globales** | Python 3.13 sert à d'autres projets (175 paquets globaux). Le modifier risquerait de casser ces projets. |
| D7 | **Conserver Java 21** | Version LTS déjà installée avec `JAVA_HOME` configuré. Les services JVM (Kafka, Spark) tourneront dans des conteneurs qui embarquent leur propre JVM, donc le Java de l'hôte n'est pas déterminant. |
| D8 | **Isoler PostgreSQL PayFlow dans Docker** | Version fixée et versionnée avec le projet, données isolées, environnement reproductible et jetable. |
| D9 | **Port hôte 5433 → port conteneur 5432** | Le port 5432 de l'hôte reste réservé au PostgreSQL local. Le port 5433 était libre lors du dernier audit. |
| D10 | **Préserver les bases PostgreSQL locales** | Elles peuvent contenir les données d'autres projets. Le service local reste arrêté et n'est pas modifié. |
| D11 | **Conserver le plafond WSL de 6 Go**, puis le **ramener à 4 Go** (étape 3, 18/12/2026) | Il protège Windows d'une saturation mémoire (environ 1 à 2,6 Go libres observés côté hôte). Révision sur mesures réelles : à 6 Go, la VM gardait jusqu'à 3,3–3,5 Go et Windows a manqué de mémoire virtuelle, ce qui a arrêté la VM pendant un job (§ 6.6). 4 Go et `autoMemoryReclaim=dropCache` couvrent le pic mesuré de tous les conteneurs (2 126 Mio). |
| D12 | **Docker Compose Profiles** | La stack complète ne tient probablement pas en même temps dans le plafond WSL. Les profils permettent de lancer seulement le groupe de services utile au module en cours. |
| D13 | **Limites CPU et RAM par service** | Elles empêchent un service gourmand (Spark, Kafka) d'accaparer la VM ou de ralentir tout le poste. Les valeurs seront fixées à partir de mesures. |
| D14 | **Reporter Ubuntu, GitHub CLI, Terraform et AWS CLI** | Ces outils ne sont pas nécessaires à ce stade. Les installer trop tôt ajoute de la maintenance sans bénéfice. |
| D15 | **Dépendances installées progressivement** | Chaque module ajoute uniquement ce dont il a besoin, ce qui garde l'environnement maîtrisé et facilite l'identification des conflits. |

---

## 6. Gestion des ressources

### 6.1 RAM disponible mesurée

| Moment | RAM disponible |
|---|---:|
| Premier audit | 1,45 Go |
| Avant Docker | 2,41 Go |
| Après démarrage de Docker | 1,03 Go |
| Docker au repos | 2,60 Go |

> ⚠️ Ces valeurs sont des **instantanés**. La mémoire libre varie en permanence selon les applications ouvertes et l'activité de Windows.

### 6.2 Ressources du moteur Docker

| Paramètre | Valeur | Source |
|---|---|---|
| Plafond mémoire WSL 2 | 4 Go depuis le 18/12/2026 (6 Go auparavant) | `.wslconfig` → `[wsl2] memory=4GB` ; ancienne version dans `.wslconfig.bak` |
| Libération automatique du cache de la VM | `dropCache` | `.wslconfig` → `[experimental] autoMemoryReclaim=dropCache` (WSL 2.6.3 : clé lue seulement dans `[experimental]`) |
| Mémoire accessible au moteur Docker | 3,82 GiB (5,786 GiB à 6 Go) ; *swap* 1 Go | `docker info`, `free -m` dans la VM |
| CPU accessibles au moteur Docker | 12 processeurs logiques | `docker info` (aucune limite configurée) |
| Mémoire `vmmemWSL` juste après le démarrage | 2 842 Mo | Gestionnaire de processus |
| Mémoire `vmmemWSL` au repos | 285 Mo | Gestionnaire de processus |

La VM WSL 2 **rend de la mémoire à Windows quand elle est inactive** (2 842 → 285 Mo). Dès que des conteneurs tournent, elle peut remonter jusqu'à son plafond (4 Go, 6 Go jusqu'à l'étape 3).

### 6.3 Contraintes d'exécution simultanée

- Au repos, Docker Desktop consomme déjà de la mémoire (VM, interface, backend). Environ 3,7 Go ont été observés juste après le démarrage.
- Les services envisagés (Kafka, Spark, Airflow, MinIO, PostgreSQL, Prometheus, Grafana, FastAPI) sont, pour plusieurs d'entre eux, consommateurs de mémoire.
- Il est **probable**, mais **non mesuré**, que la stack complète lancée en même temps dépasse le plafond de 6 Go. Aucune estimation de consommation n'est garantie à ce stade.

### 6.4 Stratégie de démarrage progressif

1. **Grouper les services par profil Compose**, selon le module en cours (stockage, ingestion, traitement, orchestration, monitoring, par exemple).
2. **Ne lancer que les profils nécessaires** à la tâche en cours.
3. **Fixer des limites** `mem_limit` et `cpus` par service.
4. **Arrêter Docker Desktop** quand il n'est pas utilisé.
5. **Réduire les applications ouvertes** sur l'hôte pendant les sessions de développement intensives.

### 6.5 Mesures sous charge réelle

Les mesures actuelles ont été faites **sans charge applicative**. Les consommations réelles de chaque service devront être mesurées au cours des modules concernés, avec par exemple :

```powershell
docker stats --no-stream
docker system df
```

Les limites de ressources et une éventuelle révision du plafond WSL seront décidées **sur la base de ces mesures**.

### 6.6 Spark (étape 3)

Spark est le premier service qui ne tourne pas en permanence : il appartient au **profil Compose
`spark`**, ignoré par `docker compose up` et par `.\pf.ps1 up`. Chaque job démarre son propre
conteneur, supprimé à la fin (`docker compose --profile spark run --rm -T --name payflow-spark
spark …` ; `--name` car `run` ignore `container_name`).

| Paramètre | Valeur |
|---|---|
| Image | `payflow/spark:3.5.10-delta3.3.3`, construite par `.\pf.ps1 spark-build` (2,44 Go sur disque, 0,93 Go compressés) |
| Limite mémoire du conteneur | 1,5 Go |
| Tas du driver | 768 Mo (`--driver-memory 768m`) |
| Lot Kafka maximal | 10 000 offsets ; 4 partitions de *shuffle* |
| Services arrêtés pendant Spark | PostgreSQL (`docker compose stop postgres`, à relancer avec `docker compose start postgres`) |
| Pic mémoire mesuré du conteneur | Silver : 1 009 Mio (`docker stats`), 1 163 Mio cache compris (`memory.peak`) ; job le plus gourmand, `verify-pan` : 1 160 / 1 305 Mio ; tous conteneurs : 2 126 Mio au plus (détail : [etape-3-spark-delta.md](etape-3-spark-delta.md) § 5) |

**Seuils appliqués avant chaque opération** (mesurés côté Windows avec
`Get-CimInstance Win32_OperatingSystem`) :

| Opération | Mémoire virtuelle libre | RAM libre |
|---|---|---|
| Légère (lot de 500 messages, écriture de fichiers, pytest sur l'hôte) | ≥ 1 Go | — |
| Lourde (`docker pull`, `docker build`, conteneur Spark) | ≥ 2 Go | ≥ 800 Mo |

Avant une opération lourde, on libère la mémoire de la VM : `docker compose stop` si la pile est
inutile (pull, build ; arrêt simple, volumes conservés), puis
`wsl -d docker-desktop -u root sh -c "sync; echo 3 > /proc/sys/vm/drop_caches"`, 60 s d'attente
et mesure. Seuil non atteint : nouvelle mesure toutes les 2 min, 3 fois au plus, puis arrêt.

Une seule opération lourde à la fois, jamais en arrière-plan. Le facteur limitant observé est la
**mémoire virtuelle** de Windows (limite de validation) plus que la RAM : `vmmemWSL` garde en
cache plusieurs Go (3,5 Go mesurés avant l'étape 3, 1,3 Go après `stop` + `drop_caches`).

**Incident du 18/12/2026, plafond à 6 Go** : pendant un job Gold, Windows a manqué de mémoire
virtuelle (événement 2004, *Resource-Exhaustion-Detector* ; `vmmemWSL` 3,31 Go) et la VM WSL
s'est arrêtée, avec tous les conteneurs. Le conteneur Spark n'utilisait que 825 Mio. Correction :
plafond ramené à **4 Go** et `autoMemoryReclaim=dropCache` (§ 6.2), puis `wsl --shutdown` et
redémarrage de Docker Desktop. Ensuite, 6 jobs Spark sont passés sans incident. La mémoire
virtuelle libre restait de 0,8 à 1,7 Go juste après chaque job : la marge reste faible.

### 6.7 Qualité (étape 4)

Le contrôle qualité tourne dans un deuxième service à la demande, le **profil `quality`** :
Python 3.11, Great Expectations 1.25.0 et delta-rs (`deltalake` 1.7.0), **sans JVM**. Il ne lit
que MinIO.

| Paramètre | Valeur |
|---|---|
| Image | `payflow/quality:gx1.25.0-deltalake1.7.0`, construite par `.\pf.ps1 quality-build` : **1,17 Go**, construction en 3 min 33 s (l'image Spark fait 2,44 Go) |
| Limite mémoire du conteneur | 768 Mo, **sans swap** (`memswap_limit` = `mem_limit`) ; objectif < 600 Mo |
| Services nécessaires | MinIO seul (`run --no-deps`) ; Kafka et Schema Registry peuvent rester arrêtés |
| Pic mémoire mesuré (2026-12-19) | Au pire `quality` (3 tables) : processus **527 Mio**, `docker stats` 435 Mio, `memory.peak` 677 Mio (cache de fichiers compris). Les autres commandes restent sous 600 Mio. Détail : [etape-4-qualite.md](etape-4-qualite.md) § 8 |

**Le contrôle mémoire est maintenant dans `pf.ps1`** (`Assert-MemoryHeadroom`), et dans le
`Makefile` (`mem-check`). Avant chaque commande lourde (job Spark ou qualité, construction
d'image), il fait `drop_caches` dans la VM, attend 60 s, puis exige au moins 2 Go de mémoire
virtuelle Windows libre et au moins 800 Mo de `MemAvailable` dans la VM. Sinon il s'arrête sans
rien lancer. Il démarre aussi les seuls services nécessaires et arrête PostgreSQL.

**Incident du 18/12/2026 à 20:15, plafond à 4 Go : redémarrage brutal de Windows.** Les
événements 2004 se sont répétés à 19:38, 19:56 et 20:14 (`vmmemWSL` 2,4 à 2,8 Go, `dwm`
environ 0,7 Go, Chrome environ 0,55 Go), puis Kernel-Power 41 à 20:15:40. Aucun job ne tournait
(plateforme au repos, écriture de fichiers seulement).

| Mesure | 20:37 | 21:03 |
|---|---:|---:|
| Fichier d'échange (`pagefile.sys`) | 4 096 Mo | 6 154 Mo |
| Limite de validation | 20 112 Mo | 22 170 Mo |
| Mémoire virtuelle libre (Docker arrêté) | 940 Mo | 1 178 Mo |

La plateforme **au repos** suffit à épuiser la mémoire virtuelle quand Chrome et VS Code sont
ouverts. C'est la limite de validation qui manque selon les événements 2004, pas la RAM. Elle
a grandi avec le fichier d'échange entre les deux mesures. Docker Desktop ne doit être relancé
qu'au-dessus du seuil des opérations lourdes. Après un arrêt brutal, lancer `.\pf.ps1 check`
puis `.\pf.ps1 lake` avant tout job.

---

## 7. Commandes de vérification

Ces commandes permettent de vérifier à nouveau l'environnement. Elles sont en lecture seule, sauf `docker run --rm hello-world`, qui télécharge une image de test minimale si elle est absente.

### WSL

| Commande | Rôle |
|---|---|
| `wsl --version` | Affiche les versions de WSL, du noyau Linux et de WSLg |
| `wsl --list --verbose` | Liste les distributions, leur état (Running/Stopped) et leur version WSL (1 ou 2) |

### Docker

| Commande | Rôle |
|---|---|
| `docker --version` | Version du client Docker |
| `docker compose version` | Version du plugin Docker Compose |
| `docker version` | Versions du client **et** du moteur. Échoue côté serveur si le moteur est arrêté. |
| `docker info` | État du moteur : CPU, mémoire allouée, backend, stockage, nombre de conteneurs et d'images |
| `docker ps -a` | Liste tous les conteneurs, y compris arrêtés |
| `docker images` | Liste les images présentes localement |
| `docker system df` | Espace disque utilisé par les images, conteneurs, volumes et le cache de build |
| `docker run --rm hello-world` | Test de bout en bout : téléchargement, création, exécution puis suppression d'un conteneur |

### Python

| Commande | Rôle |
|---|---|
| `py -0p` | Liste toutes les versions de Python connues du lanceur, avec leurs emplacements (`*` = défaut) |
| `py -3.11 --version` | Confirme que Python 3.11 est sélectionnable explicitement |
| `py -3.11 -m pip --version` | Vérifie que `pip` est bien associé à Python 3.11 |

### Autres outils

| Commande | Rôle |
|---|---|
| `git --version` | Version de Git |
| `java -version` | Version du runtime Java. Elle s'affiche sur `stderr`, ce qui peut donner une sortie vide si seul `stdout` est capturé. |
| `code --version` | Version de VS Code, commit et architecture |
| `claude --version` | Version de Claude Code |

---

## 8. Technologies à installer ultérieurement

> Aucune version n'est fixée à ce stade. Chaque version sera choisie et validée dans le module correspondant, en vérifiant sa compatibilité avec Python 3.11 et les autres composants.

| Technologie | Rôle dans PayFlow | Environnement d'exécution envisagé |
|---|---|---|
| Apache Kafka | Ingestion en streaming des transactions | Conteneur Docker |
| Apache Spark / PySpark | Traitement des données (Bronze → Silver → Gold) | Conteneurs Docker. Client PySpark éventuel dans le `.venv`. |
| Apache Airflow | Orchestration des pipelines | Conteneurs Docker |
| MinIO / AWS S3 | Stockage objet du data lake (architecture Medallion) | MinIO en conteneur Docker en local. AWS S3 éventuellement plus tard. |
| PostgreSQL (Docker) | Base analytique / entrepôt de PayFlow | Conteneur Docker, port hôte 5433 |
| dbt | Transformations SQL et modélisation | `.venv` (ou environnement dédié selon les dépendances) |
| Great Expectations | Contrôle de qualité des données | `.venv` (ou environnement dédié selon les dépendances) |
| Faker | Génération de transactions synthétiques | `.venv` |
| FastAPI | Exposition d'une API sur les données | `.venv` en développement, conteneur Docker ensuite |
| Prometheus | Collecte de métriques | Conteneur Docker |
| Grafana | Tableaux de bord de supervision | Conteneur Docker |
| Terraform | Infrastructure as Code | Installation locale, au moment du module concerné |
| AWS CLI | Interaction avec AWS | Installation locale, au moment du module concerné |

---

## 9. Risques et points de vigilance

| Risque | Description | Mesure prévue |
|---|---|---|
| **Pression mémoire sur Windows** | Seulement 1 à 2,6 Go de RAM libre observés sur l'hôte. Une compression mémoire importante est active. La mémoire virtuelle (limite de validation) s'épuise avant la RAM : arrêt de la VM WSL à l'étape 3, redémarrage brutal de Windows à l'étape 4 (§ 6.7). | Plafond WSL (6 Go, puis 4 Go depuis l'étape 3, avec `autoMemoryReclaim`), Compose Profiles, contrôle mémoire automatique de `pf.ps1` avant chaque job, fermeture des applications non nécessaires |
| **Performances sous charge** | Le processeur basse consommation risque de ralentir sous charge prolongée. Docker voit les 12 processeurs logiques, dont 8 cœurs Efficient moins puissants. | Limites `cpus` par service, mesures avec `docker stats` |
| **Conflits de ports** | Le port 5432 est réservé au PostgreSQL local s'il est démarré. Plusieurs outils (Airflow, Spark UI, etc.) utilisent 8080 par défaut. | Port 5433 pour PostgreSQL PayFlow, un port hôte distinct pour chaque service, vérification de disponibilité avant chaque ajout |
| **Deux versions de Python** | `python` lance 3.11 tandis que `py` lance 3.13. Risque d'installer des paquets dans le mauvais interpréteur. | Toujours utiliser `py -3.11`, puis travailler exclusivement dans le `.venv` activé |
| **Croissance du disque Docker** | Les images Data (Spark, Airflow, Kafka) peuvent occuper plusieurs Go chacune. Le disque virtuel Docker grandit sans se réduire automatiquement. | Surveillance avec `docker system df`, nettoyage uniquement après validation |
| **Compatibilité des dépendances** | Les versions de Spark, Airflow, dbt et Great Expectations ont des contraintes croisées (Python, Java, autres bibliothèques). | Vérification de compatibilité à chaque module, avant l'installation |
| **Baisse de stockage inexpliquée** | Lors de l'audit 2, l'espace libre a baissé de **8,17 Go**, alors que seuls environ 1,6 Go sont attribuables à Docker (disque virtuel `docker_data.vhdx`). La cause du reste n'a pas été identifiée : fichier d'échange, mises à jour ou caches sont possibles, mais non prouvés. | Surveiller l'espace libre lors des prochains démarrages de Docker |

---

## 10. Bilan du module

| Résultat | État |
|---|---|
| Audit complet de l'environnement réalisé (3 passes) | ✅ |
| Docker Engine 29.3.1 opérationnel | ✅ |
| Test `docker run --rm hello-world` réussi | ✅ |
| Python 3.11.9 accessible explicitement via `py -3.11`, avec `pip` et `venv` | ✅ |
| Port 5433 disponible lors du dernier audit | ✅ |
| Prérequis système supplémentaire nécessaire pour commencer | **Aucun** |

**Conclusion :** l'environnement local est **prêt pour le démarrage du développement de PayFlow**. La RAM est la principale contrainte. Elle est prise en compte par le plafond WSL (6 Go lors de l'audit, 4 Go depuis l'étape 3), l'usage des Compose Profiles et la définition de limites par service.

Les technologies de la stack seront **introduites progressivement**, dans les modules qui en ont besoin. Les **tests sous charge réelle** et l'ajustement des ressources seront réalisés dans ces mêmes modules.

---

*Date de validation technique : 8 décembre 2026.*
