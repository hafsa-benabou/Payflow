<#
.SYNOPSIS
    PayFlow - pilotage de la plateforme locale Docker (remplace "make" sous Windows).

.DESCRIPTION
    Mêmes cibles que le Makefile : help, up, down, ps, logs, check, restart, clean,
    topics, register, et pour Spark (étape 3) : spark-build, bronze, silver, gold,
    pipeline, verify-pan, lake, spark-test.
    Les commandes s'exécutent toujours depuis la racine du dépôt, quel que soit
    le dossier courant. Code retour : 0 en cas de succès, 1 en cas d'échec.

.EXAMPLE
    .\pf.ps1 up

.EXAMPLE
    .\pf.ps1 logs kafka
#>
[CmdletBinding()]
param(
    # Commande à exécuter (help par défaut).
    [Parameter(Position = 0)]
    [string]$Command = 'help',

    # Service ciblé, optionnel (utilisé par "logs").
    [Parameter(Position = 1)]
    [string]$Service
)

# Les échecs de docker sont détectés par leur code retour ($LASTEXITCODE).
# "Continue" évite que Windows PowerShell 5.1 transforme en erreur fatale une
# simple ligne écrite sur stderr par docker (barres de progression, etc.).
$ErrorActionPreference = 'Continue'

# Attente maximale de l'état "healthy" au démarrage, en secondes.
$WaitTimeoutSeconds = 240

# Services ponctuels : ils font leur travail puis s'arrêtent (code 0 attendu).
# "docker compose up --wait" considère tout conteneur arrêté comme un échec,
# même avec le code 0 : ces services sont donc lancés et vérifiés à part.
$OneShotServices = @('minio-init', 'kafka-init')

# Python of the project virtual environment (step 2: py -3.11 -m venv .venv).
$VenvPython = Join-Path $PSScriptRoot '.venv\Scripts\python.exe'

# Spark (step 3): image built by "spark-build", jobs mounted from ./src.
# The driver heap is also set in spark-defaults.conf, but in client mode only the
# command-line option sizes the JVM that is being started.
$SparkImage = 'payflow/spark:3.5.10-delta3.3.3'
$SparkDriverMemory = '768m'
$SparkJobsDir = '/opt/payflow/src/payflow/jobs'

# Code retour final du script (modifié en cas d'échec ou d'annulation).
$script:ExitCode = 0

# --------------------------------------------------------------------------
# Affichage
# --------------------------------------------------------------------------
function Write-Step([string]$Message) { Write-Host "==> $Message" -ForegroundColor Cyan }
function Write-Success([string]$Message) { Write-Host "[OK] $Message" -ForegroundColor Green }
function Write-Failure([string]$Message) { Write-Host "[ERREUR] $Message" -ForegroundColor Red }

function Show-Help {
    Write-Host @"
PayFlow - commandes de la plateforme locale

Usage : .\pf.ps1 <commande> [service]

  help              Affiche cette aide
  up                Démarre tous les services et attend qu'ils soient sains (healthy)
  down              Arrête et supprime les conteneurs (les volumes et données sont conservés)
  ps                Affiche l'état des conteneurs (y compris minio-init et kafka-init, terminés)
  logs [service]    Suit les journaux de tous les services, ou d'un seul (ex. : .\pf.ps1 logs kafka)
  check             Test de fumée : services, Kafka, topics, Schema Registry, MinIO, PostgreSQL, mémoire
  restart           down puis up (prend en compte les modifications du docker-compose.yml)
  clean             Supprime les conteneurs ET les volumes (toutes les données), après confirmation
  topics            (Re)crée les topics Kafka : transactions, fraud-alerts, transactions-dlq (idempotent)
  register          Compatibilité BACKWARD + enregistrement du schéma Avro v1 (nécessite .venv)

Spark / Delta Lake (étape 3, profil "spark" : un conteneur par job, supprimé à la fin)
  spark-build       Construit l'image Spark (JAR et paquets Python inclus) et affiche sa taille
  bronze            Kafka -> s3a://bronze/transactions (PAN masqué + jeton, jamais en clair)
  silver            Bronze -> s3a://silver/transactions et transactions_rejected (MERGE)
  gold              Silver -> s3a://gold/* (agrégats par jour, réécriture complète)
  pipeline          bronze, puis silver, puis gold ; s'arrête à la première erreur
  verify-pan        Contrôle qu'aucun PAN n'est stocké en clair (code 0 OK, 1 PAN trouvé, 2 détecteur KO)
  lake              Lignes, version Delta et 3 dernières opérations de chaque table
  spark-test        Tests pytest Spark dans le conteneur (tests/spark)

Équivalent Linux/macOS : make <commande>  (journaux d'un service : make logs SERVICE=kafka)
"@
}

# --------------------------------------------------------------------------
# Vérifications préalables
# --------------------------------------------------------------------------
function Assert-Docker {
    docker info --format '{{.ServerVersion}}' *> $null
    if ($LASTEXITCODE -ne 0) {
        throw "Docker ne répond pas. Démarre Docker Desktop, puis relance la commande."
    }
}

function Assert-EnvFile {
    if (-not (Test-Path -LiteralPath (Join-Path $PSScriptRoot '.env'))) {
        throw "Fichier .env introuvable. Crée-le à partir du modèle : Copy-Item .env.example .env"
    }
}

# Lance "docker compose <arguments>" et lève une erreur si le code retour est non nul.
function Invoke-Compose([string[]]$Arguments) {
    & docker compose @Arguments
    if ($LASTEXITCODE -ne 0) {
        throw "Échec de 'docker compose $($Arguments -join ' ')' (code retour $LASTEXITCODE)."
    }
}

# --------------------------------------------------------------------------
# Commandes
# --------------------------------------------------------------------------
# Attend la fin d'un service ponctuel et vérifie qu'il s'est terminé avec le code 0.
function Wait-OneShot([string]$Name, [int]$TimeoutSeconds = 60) {
    $id = docker compose ps --all --quiet $Name | Select-Object -First 1
    if (-not $id) { throw "Aucun conteneur trouvé pour le service '$Name'." }
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    do {
        # Exemple de sortie : "exited 0" ou "running 0".
        $status, $code = ("$(docker inspect --format '{{.State.Status}} {{.State.ExitCode}}' $id)".Trim() -split ' ')
        if ($status -eq 'exited' -or $status -eq 'dead') { break }
        Start-Sleep -Seconds 1
    } while ((Get-Date) -lt $deadline)

    if ($status -ne 'exited') {
        throw "'$Name' ne s'est pas terminé en $TimeoutSeconds s (état : $status). Consulte : .\pf.ps1 logs $Name"
    }
    if ($code -ne '0') {
        throw "'$Name' s'est terminé avec le code $code. Consulte : .\pf.ps1 logs $Name"
    }
    Write-Success "'$Name' terminé avec succès (code 0)."
}

function Start-Platform {
    Assert-EnvFile
    $allServices = @(docker compose config --services)
    if ($LASTEXITCODE -ne 0) { throw "docker-compose.yml invalide : lance 'docker compose config' pour voir l'erreur." }
    $longRunning = @($allServices | Where-Object { $OneShotServices -notcontains $_ })

    # 1) Services longs. --wait : rend la main seulement quand ils sont tous
    #    healthy, et échoue si l'un d'eux ne l'est pas dans le délai imparti.
    Write-Step "1/2 Démarrage de $($longRunning -join ', ') (attente de l'état healthy, $WaitTimeoutSeconds s maximum)..."
    Invoke-Compose (@('up', '--detach', '--wait', '--wait-timeout', "$WaitTimeoutSeconds") + $longRunning)

    # 2) Services ponctuels (création des buckets) : lancés, puis code retour vérifié.
    foreach ($name in $OneShotServices) {
        Write-Step "2/2 Exécution du service ponctuel '$name'..."
        Invoke-Compose @('up', '--detach', $name)
        Wait-OneShot $name
    }

    Write-Success "Plateforme démarrée : services healthy, buckets et topics créés."
    Invoke-Compose @('ps', '--all')
    Write-Host ""
    Write-Host "Étape suivante : .\pf.ps1 check" -ForegroundColor DarkGray
}

function Stop-Platform {
    Write-Step "Arrêt des services (les volumes sont conservés)..."
    Invoke-Compose @('down')
    Write-Success "Services arrêtés."
}

function Show-Status {
    Invoke-Compose @('ps', '--all')
}

function Show-Logs {
    $arguments = @('logs', '--follow', '--tail', '100')
    if ($Service) {
        $known = @(docker compose config --services)
        if ($known -notcontains $Service) {
            throw "Service inconnu : '$Service'. Services disponibles : $($known -join ', ')"
        }
        $arguments += $Service
    }
    Write-Step "Journaux $(if ($Service) { "de '$Service'" } else { 'de tous les services' }) (Ctrl+C pour quitter)..."
    Invoke-Compose $arguments
}

function Invoke-Check {
    $checkScript = Join-Path $PSScriptRoot 'scripts\check.ps1'
    & $checkScript
    if ($LASTEXITCODE -ne 0) { $script:ExitCode = 1 }
}

# Re-runs the one-shot topic creation. "run --rm" starts a fresh, throw-away
# container (the one created by "up" stays as it is); --if-not-exists in the
# script makes a second run harmless.
function Update-Topics {
    Write-Step "Création des topics Kafka (idempotente)..."
    Invoke-Compose @('run', '--rm', 'kafka-init')
    Write-Success "Topics prêts : transactions, fraud-alerts, transactions-dlq."
}

function Assert-Venv {
    if (-not (Test-Path -LiteralPath $VenvPython)) {
        throw "Environnement Python introuvable (.venv). Crée-le : py -3.11 -m venv .venv ; .\.venv\Scripts\python -m pip install -r requirements-dev.txt"
    }
}

# Sets BACKWARD compatibility on the subject, then registers schema v1.
# Idempotent: registering the same schema again returns the same ID.
function Register-Schema {
    Assert-Venv
    Write-Step "Compatibilité BACKWARD + enregistrement du schéma v1 (sujet transactions-value)..."
    & $VenvPython -m generator.register_schema --set-compatibility --schema 'schemas/transaction_v1.avsc'
    if ($LASTEXITCODE -ne 0) { throw "Échec de l'enregistrement du schéma (code retour $LASTEXITCODE)." }
    Write-Success "Schéma v1 enregistré."
}

# --------------------------------------------------------------------------
# Spark (step 3)
# --------------------------------------------------------------------------
# Runs a command in a throw-away "spark" container and returns its exit code.
# -T: no pseudo-terminal, so the output can be piped or redirected.
# --name: "compose run" ignores container_name (it would name the container
# payflow-spark-run-<id>); a fixed name makes a second simultaneous job fail at
# once, so only one Spark writer can exist (Delta on S3: single writer).
# "| Out-Host": the container output goes to the console and does not become part
# of the function's return value (only the exit code is returned).
function Invoke-SparkContainer([string[]]$Arguments) {
    Assert-EnvFile
    & docker compose --profile spark run --rm -T --name payflow-spark spark @Arguments | Out-Host
    return $LASTEXITCODE
}

function Get-SparkFailureHint([int]$Code) {
    if ($Code -eq 137) {
        return " Code 137 = conteneur tué, très probablement par manque de mémoire (limite 1,5 Go) : voir docs/etape-3-spark-delta.md, budget mémoire."
    }
    return ''
}

# spark-submit of one job of src/payflow/jobs; returns its exit code.
function Invoke-SparkSubmit([string]$Job) {
    return Invoke-SparkContainer @('spark-submit', '--driver-memory', $SparkDriverMemory, "$SparkJobsDir/$Job.py")
}

function Invoke-SparkJob([string]$Job) {
    Write-Step "Spark : $Job..."
    $code = Invoke-SparkSubmit $Job
    if ($code -ne 0) {
        throw "Le job Spark '$Job' a échoué (code retour $code).$(Get-SparkFailureHint $code)"
    }
    Write-Success "Job '$Job' terminé."
}

function Build-SparkImage {
    Write-Step "Construction de l'image $SparkImage (téléchargements uniquement pendant la construction)..."
    Invoke-Compose @('--profile', 'spark', 'build', 'spark')
    $size = docker image ls $SparkImage --format '{{.Size}}'
    Write-Success "Image $SparkImage construite (taille : $size)."
}

function Invoke-Pipeline {
    foreach ($job in @('bronze_ingest', 'silver_transform', 'gold_aggregate')) {
        Invoke-SparkJob $job
    }
    Write-Success "Pipeline Bronze -> Silver -> Gold terminé."
}

# The exit code is passed through: 0 = no PAN found, 1 = PAN found,
# 2 = detector broken or tables missing.
function Invoke-VerifyPan {
    Write-Step "Recherche de PAN en clair dans le lac (6 tables + journaux Delta + checkpoint)..."
    $code = Invoke-SparkSubmit 'verify_no_pan'
    switch ($code) {
        0 { Write-Success "Aucun PAN en clair (rapport : docs/preuves/etape3_verify_no_pan.txt)." }
        1 { Write-Failure "PAN en clair trouvé : voir docs/preuves/etape3_verify_no_pan.txt." }
        2 { Write-Failure "Détecteur en échec ou tables absentes : le résultat n'est pas fiable." }
        default { Write-Failure "verify_no_pan a échoué (code retour $code).$(Get-SparkFailureHint $code)" }
    }
    $script:ExitCode = $code
}

function Show-Lake {
    Write-Step "État des tables Delta (lignes, version, historique)..."
    $code = Invoke-SparkSubmit 'lake_status'
    if ($code -ne 0) { throw "lake_status a échoué (code retour $code).$(Get-SparkFailureHint $code)" }
}

function Invoke-SparkTests {
    Write-Step "Tests Spark (pytest dans le conteneur, local[1])..."
    # -p no:cacheprovider: the tests folder is mounted read-only.
    $code = Invoke-SparkContainer @('python3', '-m', 'pytest', '-q', '-p', 'no:cacheprovider', '/opt/payflow/tests/spark')
    if ($code -ne 0) { throw "Tests Spark en échec (code retour $code).$(Get-SparkFailureHint $code)" }
    Write-Success "Tests Spark réussis."
}

function Remove-Platform {
    Write-Host "ATTENTION : cette commande supprime les conteneurs ET les volumes :" -ForegroundColor Yellow
    Write-Host "  payflow_kafka_data, payflow_minio_data, payflow_postgres_data" -ForegroundColor Yellow
    Write-Host "Toutes les données (topics Kafka, buckets MinIO, bases PostgreSQL) seront perdues." -ForegroundColor Yellow
    $answer = Read-Host "Tape 'oui' pour confirmer"
    if ($answer -cne 'oui') {
        Write-Host "Annulé : rien n'a été supprimé." -ForegroundColor Yellow
        $script:ExitCode = 1
        return
    }
    Write-Step "Suppression des conteneurs et des volumes..."
    Invoke-Compose @('down', '--volumes', '--remove-orphans')
    Write-Success "Conteneurs et volumes supprimés."
}

# --------------------------------------------------------------------------
# Point d'entrée
# --------------------------------------------------------------------------
$commandName = $Command.ToLowerInvariant()
if ($Service -and $commandName -ne 'logs') {
    Write-Host "Remarque : l'argument '$Service' est ignoré par la commande '$commandName'." -ForegroundColor Yellow
}

# Toutes les commandes docker compose partent de la racine du dépôt.
Push-Location -LiteralPath $PSScriptRoot
try {
    switch ($commandName) {
        'help'    { Show-Help }
        'up'      { Assert-Docker; Start-Platform }
        'down'    { Assert-Docker; Stop-Platform }
        'ps'      { Assert-Docker; Show-Status }
        'logs'    { Assert-Docker; Show-Logs }
        'check'   { Assert-Docker; Invoke-Check }
        'restart' { Assert-Docker; Stop-Platform; Start-Platform }
        'clean'   { Assert-Docker; Remove-Platform }
        'topics'  { Assert-Docker; Update-Topics }
        'register' { Assert-Docker; Register-Schema }
        'spark-build' { Assert-Docker; Build-SparkImage }
        'bronze'      { Assert-Docker; Invoke-SparkJob 'bronze_ingest' }
        'silver'      { Assert-Docker; Invoke-SparkJob 'silver_transform' }
        'gold'        { Assert-Docker; Invoke-SparkJob 'gold_aggregate' }
        'pipeline'    { Assert-Docker; Invoke-Pipeline }
        'verify-pan'  { Assert-Docker; Invoke-VerifyPan }
        'lake'        { Assert-Docker; Show-Lake }
        'spark-test'  { Assert-Docker; Invoke-SparkTests }
        default {
            Write-Failure "Commande inconnue : '$Command'."
            Write-Host ""
            Show-Help
            $script:ExitCode = 1
        }
    }
}
catch {
    Write-Failure $_.Exception.Message
    $script:ExitCode = 1
}
finally {
    Pop-Location
}

exit $script:ExitCode
