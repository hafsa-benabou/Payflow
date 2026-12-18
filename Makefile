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
SPARK_RUN    := $(COMPOSE) --profile spark run --rm -T --name payflow-spark spark
SPARK_SUBMIT := $(SPARK_RUN) spark-submit --driver-memory 768m
SPARK_JOBS   := /opt/payflow/src/payflow/jobs
SPARK_IMAGE  := payflow/spark:3.5.10-delta3.3.3

.DEFAULT_GOAL := help
.PHONY: help up down ps logs check restart clean topics register \
        spark-build bronze silver gold pipeline verify-pan lake spark-test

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
	@echo "  make silver               Bronze -> s3a://silver/transactions (+ transactions_rejected)"
	@echo "  make gold                 Silver -> s3a://gold/* (réécriture complète)"
	@echo "  make pipeline             bronze, silver, gold ; s'arrête à la première erreur"
	@echo "  make verify-pan           Aucun PAN en clair ? (code 0 OK, 1 PAN trouvé, 2 détecteur KO)"
	@echo "  make lake                 Lignes, version et historique des tables Delta"
	@echo "  make spark-test           Tests pytest Spark dans le conteneur"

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

spark-build: ## Builds the Spark image (all downloads happen here) and shows its size
	$(COMPOSE) --profile spark build spark
	@docker image ls $(SPARK_IMAGE) --format 'Image $(SPARK_IMAGE) : {{.Size}}'

bronze: ## Kafka -> Delta Bronze
	$(SPARK_SUBMIT) $(SPARK_JOBS)/bronze_ingest.py

silver: ## Delta Bronze -> Silver (MERGE, re-runnable)
	$(SPARK_SUBMIT) $(SPARK_JOBS)/silver_transform.py

gold: ## Delta Silver -> Gold (full overwrite)
	$(SPARK_SUBMIT) $(SPARK_JOBS)/gold_aggregate.py

# Sequential recipe (never parallel, even with make -j): each line must succeed
# before the next one runs, so make stops at the first failing job.
pipeline: ## Bronze -> Silver -> Gold
	$(MAKE) bronze
	$(MAKE) silver
	$(MAKE) gold

verify-pan: ## Exit code 0 = no PAN, 1 = PAN found, 2 = detector broken
	$(SPARK_SUBMIT) $(SPARK_JOBS)/verify_no_pan.py

lake: ## Rows, Delta version and last 3 operations of each table
	$(SPARK_SUBMIT) $(SPARK_JOBS)/lake_status.py

spark-test: ## Spark tests in the container (tests folder mounted read-only)
	$(SPARK_RUN) python3 -m pytest -q -p no:cacheprovider /opt/payflow/tests/spark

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
