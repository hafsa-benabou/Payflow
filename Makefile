# =============================================================================
# PayFlow — raccourcis pour Linux, macOS et la CI.
# Sous Windows (sans make) : mêmes cibles avec .\pf.ps1 <cible>.
#
#   make up                   démarre et attend l'état healthy
#   make logs SERVICE=kafka   journaux d'un seul service
#
# "check" appelle scripts/check.ps1 : il faut PowerShell 7 (pwsh) installé.
# =============================================================================

COMPOSE      := docker compose
PWSH         ?= pwsh
WAIT_TIMEOUT ?= 240
SERVICE      ?=
# Python of the project virtual environment (python3.11 -m venv .venv).
PYTHON       ?= .venv/bin/python

# Services ponctuels : ils s'arrêtent après leur travail (code 0 attendu).
# "up --wait" considère tout conteneur arrêté comme un échec : ils sont donc
# lancés à part, après les services longs.
ONESHOT      := minio-init kafka-init
# "=" (et non ":=") : la liste n'est calculée qu'au moment où elle sert.
LONG_RUNNING  = $(filter-out $(ONESHOT),$(shell $(COMPOSE) config --services))

# Spark (step 3): one throw-away container per job (profile "spark").
# --name: "compose run" ignores container_name; a fixed name forbids two
# simultaneous jobs (Delta on S3 accepts a single writer).
# --no-deps: "run" would start every depends_on service; the jobs-* targets
# below start only the services each job really needs.
SPARK_RUN    := $(COMPOSE) --profile spark run --rm -T --no-deps --name payflow-spark spark
SPARK_SUBMIT := $(SPARK_RUN) spark-submit --driver-memory 768m
SPARK_JOBS   := /opt/payflow/src/payflow/jobs
SPARK_IMAGE  := payflow/spark:3.5.10-delta3.3.3

# Quality (step 4): Great Expectations + delta-rs, profile "quality", MinIO only.
QUALITY_RUN    := $(COMPOSE) --profile quality run --rm -T --no-deps --name payflow-quality quality
QUALITY_IMAGE  := payflow/quality:gx1.25.0-deltalake1.7.0
QUALITY_PINS   := docker/quality/constraints-quality.txt
# quality-rates: poison messages emitted (producer console summary, not persisted).
POISON_EMITTED ?=
# quality: one suite only (silver_transactions, quarantine_rejected, quarantine_duplicates).
SUITE          ?=

# Memory gate before every heavy job (pf.ps1: Assert-MemoryHeadroom). Linux:
# MemAvailable of the host (or of the Docker VM) must reach MIN_AVAILABLE_MB;
# DROP_CACHES=1 drops the page cache first (needs sudo). macOS: no /proc, the
# check is skipped with a message (watch the memory of Docker Desktop).
MIN_AVAILABLE_MB ?= 800
DROP_CACHES      ?= 0

.DEFAULT_GOAL := help
.PHONY: help up down ps logs check restart clean topics register \
        spark-build bronze silver gold pipeline verify-pan lake spark-test \
        quarantine-backfill quality-build quality quality-test quality-rates reconcile \
        quality-fault quality-probe mem-check jobs-none jobs-minio jobs-kafka

help: ## Affiche cette aide
	@echo "PayFlow - commandes de la plateforme locale"
	@echo ""
	@echo "  make help                 Affiche cette aide"
	@echo "  make up                   Démarre tous les services et attend qu'ils soient sains"
	@echo "  make down                 Arrête les conteneurs (volumes et données conservés)"
	@echo "  make ps                   État des conteneurs (y compris minio-init et kafka-init, terminés)"
	@echo "  make logs [SERVICE=nom]   Suit les journaux (tous les services ou un seul)"
	@echo "  make check                Test de fumée (nécessite pwsh)"
	@echo "  make restart              down puis up"
	@echo "  make clean                Supprime conteneurs ET volumes, après confirmation"
	@echo "  make topics               (Re)crée les topics Kafka (idempotent)"
	@echo "  make register             Compatibilité BACKWARD + schéma Avro v1 (nécessite .venv)"
	@echo ""
	@echo "  Spark / Delta Lake (étape 3)"
	@echo "  make spark-build          Construit l'image Spark et affiche sa taille"
	@echo "  make bronze               Kafka -> s3a://bronze/transactions"
	@echo "  make silver               Bronze -> s3a://silver/transactions + s3a://quarantine/*"
	@echo "  make gold                 Silver -> s3a://gold/* (réécriture complète)"
	@echo "  make pipeline             bronze, silver, quality (porte bloquante), gold"
	@echo "  make verify-pan           Aucun PAN en clair ? (code 0 OK, 1 PAN trouvé, 2 détecteur KO)"
	@echo "  make lake                 Lignes, version, protocole et historique des tables Delta"
	@echo "  make spark-test           Tests pytest Spark dans le conteneur"
	@echo "  make quarantine-backfill  Recalcule la quarantaine depuis tout Bronze (Silver inchangé)"
	@echo ""
	@echo "  Qualité (étape 4, Great Expectations + delta-rs, MinIO seul)"
	@echo "  make quality-build        Construit l'image qualité, compare pip freeze aux épingles"
	@echo "  make quality [SUITE=nom]  Suites GX (code 1 si une expectation critique échoue)"
	@echo "  make quality-test         Tests pytest de la qualité dans le conteneur"
	@echo "  make quality-rates [POISON_EMITTED=n]  Matrice de confusion et taux de rejet"
	@echo "  make reconcile            Loi de conservation Bronze = Silver + quarantaine"
	@echo "  make quality-fault        Panne provoquée sur une copie locale (code 1 attendu)"
	@echo "  make quality-probe        Sonde delta-rs (protocole, lecture réelle)"
	@echo "  make mem-check            Contrôle mémoire (MemAvailable >= MIN_AVAILABLE_MB)"

up: ## Démarre les services longs (healthy), puis les services ponctuels (code 0)
	$(COMPOSE) up --detach --wait --wait-timeout $(WAIT_TIMEOUT) $(LONG_RUNNING)
	@for s in $(ONESHOT); do \
		$(COMPOSE) up --detach $$s || exit 1; \
		id=$$($(COMPOSE) ps --all --quiet $$s); \
		for i in $$(seq 1 60); do \
			[ "$$(docker inspect --format '{{.State.Status}}' $$id)" = "exited" ] && break; sleep 1; \
		done; \
		code=$$(docker inspect --format '{{.State.ExitCode}}' $$id); \
		if [ "$$code" != "0" ]; then echo "$$s a échoué (code $$code) : make logs SERVICE=$$s"; exit 1; fi; \
		echo "$$s terminé avec succès (code 0)."; \
	done
	$(COMPOSE) ps --all

down: ## Arrête les conteneurs, conserve les volumes
	$(COMPOSE) down

ps: ## État des conteneurs
	$(COMPOSE) ps --all

logs: ## Journaux (make logs SERVICE=kafka)
	$(COMPOSE) logs --follow --tail 100 $(SERVICE)

check: ## Test de fumée
	$(PWSH) -NoProfile -File scripts/check.ps1

restart: ## down puis up
	$(MAKE) down
	$(MAKE) up

topics: ## Re-runs the idempotent topic creation in a throw-away container
	$(COMPOSE) run --rm kafka-init

register: ## BACKWARD compatibility on transactions-value + registration of schema v1
	$(PYTHON) -m generator.register_schema --set-compatibility --schema schemas/transaction_v1.avsc

mem-check: ## Memory gate before a heavy job (exit 1 = job not launched)
	@if [ "$(DROP_CACHES)" = "1" ]; then sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null; sleep 10; fi
	@if [ -r /proc/meminfo ]; then \
		avail=$$(awk '/^MemAvailable:/ {print int($$2 / 1024)}' /proc/meminfo); \
		echo "MemAvailable : $$avail Mo (seuil $(MIN_AVAILABLE_MB) Mo)"; \
		if [ "$$avail" -lt "$(MIN_AVAILABLE_MB)" ]; then echo "Mémoire insuffisante : job non lancé."; exit 1; fi; \
	else \
		echo "mem-check : /proc/meminfo absent (macOS) : contrôle indisponible, surveille la mémoire de Docker Desktop."; \
	fi

# Heavy-job preparation, same rules as pf.ps1: postgres stopped (no job uses it),
# only the needed services started, then the memory gate.
jobs-none:
	@$(COMPOSE) stop postgres
	@$(MAKE) --no-print-directory mem-check

jobs-minio:
	@$(COMPOSE) stop postgres
	$(COMPOSE) up --detach --wait --wait-timeout $(WAIT_TIMEOUT) minio
	@$(MAKE) --no-print-directory mem-check

jobs-kafka:
	@$(COMPOSE) stop postgres
	$(COMPOSE) up --detach --wait --wait-timeout $(WAIT_TIMEOUT) kafka schema-registry minio
	@$(MAKE) --no-print-directory mem-check

spark-build: jobs-none ## Builds the Spark image (all downloads happen here) and shows its size
	$(COMPOSE) --profile spark build spark
	@docker image ls $(SPARK_IMAGE) --format 'Image $(SPARK_IMAGE) : {{.Size}}'

bronze: jobs-kafka ## Kafka -> Delta Bronze
	$(SPARK_SUBMIT) $(SPARK_JOBS)/bronze_ingest.py

silver: jobs-minio ## Delta Bronze -> Silver + quarantine (MERGE, re-runnable)
	$(SPARK_SUBMIT) $(SPARK_JOBS)/silver_transform.py

gold: jobs-minio ## Delta Silver -> Gold (full overwrite)
	$(SPARK_SUBMIT) $(SPARK_JOBS)/gold_aggregate.py

# Sequential recipe (never parallel, even with make -j): each line must succeed
# before the next one runs, so make stops at the first failing job. The quality
# gate exits 1 on a critical failure: gold is then not run.
pipeline: ## Bronze -> Silver -> quality (blocking gate) -> Gold
	$(MAKE) bronze
	$(MAKE) silver
	$(MAKE) quality
	$(MAKE) gold

verify-pan: jobs-kafka ## Exit code 0 = no PAN, 1 = PAN found, 2 = detector broken
	$(SPARK_SUBMIT) $(SPARK_JOBS)/verify_no_pan.py

lake: jobs-minio ## Rows, Delta version, protocol and last 3 operations of each table
	$(SPARK_SUBMIT) $(SPARK_JOBS)/lake_status.py

spark-test: jobs-none ## Spark tests in the container (tests folder mounted read-only)
	$(SPARK_RUN) python3 -m pytest -q -p no:cacheprovider /opt/payflow/tests/spark

quarantine-backfill: jobs-minio ## Bronze (all of it) -> quarantine tables; Silver must not change
	$(SPARK_SUBMIT) $(SPARK_JOBS)/quarantine_backfill.py

# pip freeze of the image = constraints file (names and versions normalized the
# same way on both sides; pip, setuptools and wheel of the base image ignored).
quality-build: jobs-none ## Builds the quality image and checks the pinned versions
	$(COMPOSE) --profile quality build quality
	@docker image ls $(QUALITY_IMAGE) --format 'Image $(QUALITY_IMAGE) : {{.Size}}'
	@expected=$$(sed -e 's/#.*//' -e 's/[[:space:]]//g' -e '/^$$/d' $(QUALITY_PINS) | tr 'A-Z' 'a-z' | sed -e 's/[_.]/-/g' | sort); \
	actual=$$(docker run --rm --network none $(QUALITY_IMAGE) python -m pip freeze | grep -viE '^(pip|setuptools|wheel)==' | tr 'A-Z' 'a-z' | sed -e 's/[_.]/-/g' | sort); \
	if [ "$$expected" = "$$actual" ]; then echo "pip freeze = $(QUALITY_PINS) : OK"; \
	else echo "pip freeze != $(QUALITY_PINS) :"; printf '%s\n' "$$expected" > /tmp/payflow-pins.txt; \
		printf '%s\n' "$$actual" | diff /tmp/payflow-pins.txt - ; exit 1; fi

reports/quality:
	mkdir -p reports/quality

quality: jobs-minio reports/quality ## Great Expectations suites (exit 1 = critical failure)
	$(QUALITY_RUN) python -m payflow.quality.run $(if $(SUITE),--suite $(SUITE),)

quality-test: jobs-none reports/quality ## Quality tests in the container (no lake)
	$(QUALITY_RUN) python -m pytest -q -p no:cacheprovider /opt/payflow/tests/quality

quality-rates: jobs-minio reports/quality ## Confusion matrix and rejection rates
	$(QUALITY_RUN) python -m payflow.quality.rates $(if $(POISON_EMITTED),--poison-emitted $(POISON_EMITTED),)

reconcile: jobs-minio reports/quality ## Conservation law Bronze = Silver + rejected + duplicates
	$(QUALITY_RUN) python -m payflow.quality.conservation

quality-fault: jobs-minio reports/quality ## Provoked failure on a local copy (exit 1 expected)
	$(QUALITY_RUN) python -m payflow.quality.fault_drill

quality-probe: jobs-minio reports/quality ## delta-rs probe: protocol and real read of the tables
	$(QUALITY_RUN) python -m payflow.quality.probe

clean: ## Supprime conteneurs ET volumes, après confirmation explicite
	@echo "ATTENTION : suppression des conteneurs ET des volumes"
	@echo "  payflow_kafka_data, payflow_minio_data, payflow_postgres_data"
	@echo "Toutes les données (topics Kafka, buckets MinIO, bases PostgreSQL) seront perdues."
	@printf "Tape 'oui' pour confirmer : "; \
	read answer; \
	if [ "$$answer" = "oui" ]; then \
		$(COMPOSE) down --volumes --remove-orphans; \
	else \
		echo "Annulé : rien n'a été supprimé."; exit 1; \
	fi
