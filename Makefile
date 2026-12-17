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

.DEFAULT_GOAL := help
.PHONY: help up down ps logs check restart clean topics register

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
