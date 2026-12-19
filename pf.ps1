<#
.SYNOPSIS
    PayFlow - pilotage de la plateforme locale Docker (remplace "make" sous Windows).

.DESCRIPTION
    Mêmes cibles que le Makefile : help, up, down, ps, logs, check, restart, clean,
    topics, register, pour Spark (étape 3) : spark-build, bronze, silver, gold,
    pipeline, verify-pan, lake, spark-test, et pour la qualité (étape 4) :
    quality-build, quality, quality-test, quality-rates, reconcile,
    quarantine-backfill, quality-fault, quality-probe.
    Chaque commande lourde (job Spark ou qualité, construction d'image) passe
    d'abord par le contrôle mémoire (Assert-MemoryHeadroom).
    Les commandes s'exécutent toujours depuis la racine du dépôt, quel que soit
    le dossier courant. Code retour : 0 en cas de succès, 1 en cas d'échec.

.EXAMPLE
    .\pf.ps1 up

.EXAMPLE
    .\pf.ps1 logs kafka

.EXAMPLE
    .\pf.ps1 quality-rates -PoisonEmitted 19
#>
[CmdletBinding()]
param(
    # Commande à exécuter (help par défaut).
    [Parameter(Position = 0)]
    [string]$Command = 'help',

    # Service ciblé, optionnel (utilisé par "logs").
    [Parameter(Position = 1)]
    [string]$Service,

    # "quality" : une seule suite (silver_transactions, quarantine_rejected,
    # quarantine_duplicates) au lieu des trois.
    [string]$Suite,

    # "quality-rates" : nombre de messages poison émis, lu dans le résumé console
    # du producteur (non persisté). -1 = inconnu : le critère est "non vérifiable".
    [int]$PoisonEmitted = -1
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

# Quality (step 4): light Python image (Great Expectations + delta-rs, no JVM).
$QualityImage = 'payflow/quality:gx1.25.0-deltalake1.7.0'
$QualityConstraints = Join-Path $PSScriptRoot 'docker\quality\constraints-quality.txt'

# Memory gate before EVERY heavy command (Spark or quality container, image build).
# Windows free virtual memory (commit charge left): the Docker VM, the browsers and
# the IDE all draw on it; below 2 GB the WSL VM crashed in step 3 (event 2004).
# MemAvailable of the WSL VM (4 GB, .wslconfig): what a new container can get
# without the VM swapping.
$MinFreeVirtualMB = 2048
$MinWslAvailableMB = 800
# Pause after drop_caches before measuring: autoMemoryReclaim=dropCache gives the
# freed pages back to Windows progressively (60 s measured in step 4).
$MemorySettleSeconds = if ($env:PAYFLOW_MEMORY_SETTLE_SECONDS) { [int]$env:PAYFLOW_MEMORY_SETTLE_SECONDS } else { 60 }

# Services each heavy command really needs. The others may stay stopped; postgres
# is stopped before every job (no job uses it yet, and it costs ~100 MB).
$KafkaServices = @('kafka', 'schema-registry', 'minio')   # bronze, verify-pan (reads the topic)
$MinioServices = @('minio')                               # silver, gold, lake, backfill, quality...
$JobServices = @{
    'bronze_ingest'               = $KafkaServices
    'verify_no_pan'               = $KafkaServices
    'silver_transform'            = $MinioServices
    'gold_aggregate'              = $MinioServices
    'lake_status'                 = $MinioServices
    'quarantine_backfill'         = $MinioServices
    'bronze_repair_decode_status' = $MinioServices
}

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
  silver            Bronze -> s3a://silver/transactions + s3a://quarantine/* (rejets, doublons ; MERGE)
  gold              Silver -> s3a://gold/* (agrégats par jour, réécriture complète)
  pipeline          bronze, silver, quality (porte bloquante), gold ; s'arrête à la première erreur
  verify-pan        Contrôle qu'aucun PAN n'est stocké en clair (code 0 OK, 1 PAN trouvé, 2 détecteur KO)
  lake              Lignes, version, protocole Delta et 3 dernières opérations de chaque table
  spark-test        Tests pytest Spark dans le conteneur (tests/spark)
  quarantine-backfill  Recalcule la quarantaine depuis TOUT Bronze (Silver inchangé, contrôlé)

Qualité (étape 4, profil "quality" : Great Expectations + delta-rs, sans JVM, MinIO seul)
  quality-build     Construit l'image qualité et compare pip freeze aux versions épinglées
  quality           Suites GX (code 1 si une expectation critique échoue) ; -Suite <nom> pour une seule
  quality-test      Tests pytest de la qualité dans le conteneur (tests/quality)
  quality-rates     Matrice de confusion et taux de rejet ; -PoisonEmitted <n> (compteur du producteur)
  reconcile         Loi de conservation : Bronze = Silver + rejets + doublons (code 1 sinon)
  quality-fault     Panne provoquée sur une copie locale d'un échantillon Silver (code 1 attendu)
  quality-probe     Sonde delta-rs : protocole des tables, lecture réelle, types pandas

Avant chaque commande lourde : drop_caches dans la VM Docker, pause $MemorySettleSeconds s, puis
mémoire virtuelle Windows libre >= $MinFreeVirtualMB Mo et MemAvailable WSL >= $MinWslAvailableMB Mo, sinon arrêt.
Les services nécessaires sont démarrés, postgres est arrêté (docker compose start postgres pour le relancer).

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
# Heavy commands: required services + memory gate (step 4)
# --------------------------------------------------------------------------
# Starts the services the job needs (no-op if they run), stops postgres, and
# lists the running services the job does not need. Every docker output goes to
# the console (Out-Host): the callers return an exit code, nothing else.
function Use-Services([string]$Job, [string[]]$Needed) {
    $running = @(docker compose ps --services --status running 2>$null)
    if ($running -contains 'postgres') {
        Write-Step "Arrêt de postgres pendant '$Job' (aucun job ne l'utilise ; mémoire). Pour le relancer : docker compose start postgres"
        Invoke-Compose @('stop', 'postgres') | Out-Host
    }
    if ($Needed.Count -gt 0) {
        Write-Step "Services nécessaires pour '$Job' : $($Needed -join ', ') (démarrés s'ils ne tournent pas)"
        Invoke-Compose (@('up', '--detach', '--wait', '--wait-timeout', "$WaitTimeoutSeconds") + $Needed) | Out-Host
    }
    else {
        Write-Step "Services nécessaires pour '$Job' : aucun"
    }
    $optional = @($running | Where-Object { $_ -ne 'postgres' -and $Needed -notcontains $_ })
    if ($optional.Count -gt 0) {
        Write-Host "    Démarrés mais inutiles pour ce job : $($optional -join ', ') (mémoire : docker compose stop $($optional -join ' '))" -ForegroundColor DarkGray
    }
}

# drop_caches in the Docker Desktop VM, pause, then measure. Stops (throw, nothing
# launched) if the Windows free virtual memory or the MemAvailable of the WSL VM
# is under its threshold. Never retries by itself.
function Assert-MemoryHeadroom([string]$Job) {
    Write-Step "Contrôle mémoire avant '$Job' : drop_caches dans la VM Docker, pause $MemorySettleSeconds s, mesure..."
    $env:WSL_UTF8 = '1'
    & wsl.exe -d docker-desktop -u root sh -c 'sync; echo 3 > /proc/sys/vm/drop_caches' | Out-Host
    if ($LASTEXITCODE -ne 0) {
        throw "drop_caches impossible (wsl -d docker-desktop, code $LASTEXITCODE) : Docker Desktop est-il démarré ? '$Job' n'est pas lancé."
    }
    if ($MemorySettleSeconds -gt 0) { Start-Sleep -Seconds $MemorySettleSeconds }
    $os = Get-CimInstance Win32_OperatingSystem
    $virtualMB = [int]($os.FreeVirtualMemory / 1KB)
    $ramMB = [int]($os.FreePhysicalMemory / 1KB)
    $meminfo = "$(& wsl.exe -d docker-desktop -u root sh -c 'grep MemAvailable /proc/meminfo')"
    $wslMB = if ($meminfo -match '(\d+)\s*kB') { [int]([long]$Matches[1] / 1024) } else { -1 }
    $measure = "Windows : mémoire virtuelle libre $virtualMB Mo (seuil $MinFreeVirtualMB), RAM libre $ramMB Mo | VM WSL : MemAvailable $wslMB Mo (seuil $MinWslAvailableMB)"
    Write-Host "    $measure"
    if ($wslMB -lt 0) { throw "MemAvailable illisible dans la VM WSL : '$Job' n'est pas lancé." }
    if ($virtualMB -lt $MinFreeVirtualMB -or $wslMB -lt $MinWslAvailableMB) {
        throw "Mémoire insuffisante : '$Job' n'est PAS lancé ($measure). Ferme des applications (navigateurs, IDE) ou arrête les services inutiles, puis relance."
    }
    Write-Success "Mémoire suffisante pour '$Job'."
}

function Enter-HeavyJob([string]$Job, [string[]]$Needed) {
    Use-Services $Job $Needed
    Assert-MemoryHeadroom $Job
}

# --------------------------------------------------------------------------
# Spark (step 3)
# --------------------------------------------------------------------------
# Runs a command in a throw-away "spark" container and returns its exit code.
# -T: no pseudo-terminal, so the output can be piped or redirected.
# --name: "compose run" ignores container_name (it would name the container
# payflow-spark-run-<id>); a fixed name makes a second simultaneous job fail at
# once, so only one Spark writer can exist (Delta on S3: single writer).
# --no-deps: "run" would otherwise start every depends_on service (Kafka and
# Schema Registry for a MinIO-only job); Use-Services starts the needed ones.
# "| Out-Host": the container output goes to the console and does not become part
# of the function's return value (only the exit code is returned).
function Invoke-SparkContainer([string[]]$Arguments) {
    Assert-EnvFile
    & docker compose --profile spark run --rm -T --no-deps --name payflow-spark spark @Arguments | Out-Host
    return $LASTEXITCODE
}

function Get-SparkFailureHint([int]$Code) {
    if ($Code -eq 137) {
        return " Code 137 = conteneur tué, très probablement par manque de mémoire (limite 1,5 Go) : voir docs/etape-3-spark-delta.md, budget mémoire."
    }
    return ''
}

# spark-submit of one job of src/payflow/jobs (after the memory gate); returns its exit code.
function Invoke-SparkSubmit([string]$Job) {
    $needed = if ($JobServices.ContainsKey($Job)) { $JobServices[$Job] } else { $KafkaServices }
    Enter-HeavyJob $Job $needed | Out-Host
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
    Enter-HeavyJob 'spark-build' @()
    Write-Step "Construction de l'image $SparkImage (téléchargements uniquement pendant la construction)..."
    Invoke-Compose @('--profile', 'spark', 'build', 'spark')
    $size = docker image ls $SparkImage --format '{{.Size}}'
    Write-Success "Image $SparkImage construite (taille : $size)."
}

# Step 4: bronze -> silver -> quality (blocking gate) -> gold. If a critical
# expectation fails, gold is NOT run and the script exits with code 1: the Gold
# tables keep their previous (validated) content.
function Invoke-Pipeline {
    Invoke-SparkJob 'bronze_ingest'
    Invoke-SparkJob 'silver_transform'
    $code = Invoke-Quality
    if ($code -ne 0) {
        throw "Porte qualité fermée (code $code) : gold n'est PAS lancé, les tables Gold gardent leur contenu validé précédent."
    }
    Invoke-SparkJob 'gold_aggregate'
    Write-Success "Pipeline Bronze -> Silver -> qualité -> Gold terminé."
}

# The exit code is passed through: 0 = no PAN found, 1 = PAN found,
# 2 = detector broken or tables missing.
function Invoke-VerifyPan {
    Write-Step "Recherche de PAN en clair dans le lac (8 tables dont la quarantaine + journaux Delta + checkpoint)..."
    $code = Invoke-SparkSubmit 'verify_no_pan'
    switch ($code) {
        0 { Write-Success "Aucun PAN en clair (rapport : docs/preuves/etape4_verify_no_pan.txt)." }
        1 { Write-Failure "PAN en clair trouvé : voir docs/preuves/etape4_verify_no_pan.txt." }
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
    Enter-HeavyJob 'spark-test' @()
    Write-Step "Tests Spark (pytest dans le conteneur, local[1])..."
    # -p no:cacheprovider: the tests folder is mounted read-only.
    $code = Invoke-SparkContainer @('python3', '-m', 'pytest', '-q', '-p', 'no:cacheprovider', '/opt/payflow/tests/spark')
    if ($code -ne 0) { throw "Tests Spark en échec (code retour $code).$(Get-SparkFailureHint $code)" }
    Write-Success "Tests Spark réussis."
}

# --------------------------------------------------------------------------
# Quality (step 4): Great Expectations + delta-rs, profile "quality"
# --------------------------------------------------------------------------
# Same pattern as Invoke-SparkContainer: throw-away container, fixed name (one
# quality job at a time), --no-deps (MinIO is started by Use-Services).
function Invoke-QualityContainer([string[]]$Arguments) {
    Assert-EnvFile
    # Bind-mount source of the full GX results (not versioned, .gitignore).
    New-Item -ItemType Directory -Force -Path (Join-Path $PSScriptRoot 'reports\quality') | Out-Null
    & docker compose --profile quality run --rm -T --no-deps --name payflow-quality quality @Arguments | Out-Host
    return $LASTEXITCODE
}

function Get-QualityFailureHint([int]$Code) {
    if ($Code -eq 137) {
        return " Code 137 = conteneur tué, très probablement par manque de mémoire (limite 768 Mo) : voir docs/etape-4-qualite.md, mesures mémoire."
    }
    return ''
}

# "name==version" lines -> @{ normalized name = version } (PEP 503 names:
# lower case, runs of - _ . as one -; pip freeze and the constraints may differ).
function ConvertTo-PinTable([string[]]$Lines) {
    $table = @{}
    foreach ($line in $Lines) {
        $text = ($line -replace '#.*$', '').Trim()
        if ($text -match '^([A-Za-z0-9][A-Za-z0-9._-]*)==([^\s;]+)') {
            $table[($Matches[1].ToLowerInvariant() -replace '[-_.]+', '-')] = $Matches[2]
        }
    }
    return $table
}

# Every package installed in the image must be pinned with the same version in
# constraints-quality.txt, and every pin must be installed (pip, setuptools and
# wheel of the base image excepted).
function Test-QualityPins {
    Write-Step "pip freeze de l'image comparé à docker/quality/constraints-quality.txt..."
    $frozen = @(docker run --rm --network none $QualityImage python -m pip freeze)
    if ($LASTEXITCODE -ne 0) { throw "pip freeze impossible dans $QualityImage (code $LASTEXITCODE)." }
    $installed = ConvertTo-PinTable $frozen
    $expected = ConvertTo-PinTable (Get-Content -LiteralPath $QualityConstraints)
    $ignored = @('pip', 'setuptools', 'wheel')
    $problems = @()
    foreach ($name in $installed.Keys) {
        if ($ignored -contains $name) { continue }
        if (-not $expected.ContainsKey($name)) { $problems += "$name==$($installed[$name]) installé mais non épinglé" }
        elseif ($expected[$name] -ne $installed[$name]) { $problems += "$name installé $($installed[$name]), épinglé $($expected[$name])" }
    }
    foreach ($name in $expected.Keys) {
        if (-not $installed.ContainsKey($name)) { $problems += "$name==$($expected[$name]) épinglé mais non installé" }
    }
    if ($problems.Count -gt 0) {
        $problems | ForEach-Object { Write-Failure $_ }
        throw "Les versions installées ne correspondent pas aux épingles ($($problems.Count) écart(s))."
    }
    Write-Success "$(@($installed.Keys | Where-Object { $ignored -notcontains $_ }).Count) paquets installés, tous à la version épinglée."
}

function Build-QualityImage {
    Enter-HeavyJob 'quality-build' @()
    Write-Step "Construction de l'image $QualityImage (téléchargements uniquement pendant la construction)..."
    Invoke-Compose @('--profile', 'quality', 'build', 'quality')
    $size = docker image ls $QualityImage --format '{{.Size}}'
    Write-Success "Image $QualityImage construite (taille : $size)."
    Test-QualityPins
}

# Returns the exit code of the GX run: 0 = OK, 1 = a critical expectation failed.
function Invoke-Quality {
    Enter-HeavyJob 'quality' $MinioServices | Out-Host
    $arguments = @('python', '-m', 'payflow.quality.run')
    if ($Suite) { $arguments += @('--suite', $Suite) }
    Write-Step "Great Expectations sur Silver et la quarantaine (lecture delta-rs)..."
    $code = Invoke-QualityContainer $arguments
    switch ($code) {
        0 { Write-Success "Qualité OK : aucune expectation critique en échec (résumé : docs/preuves/etape4_gx_summary.json)." }
        1 { Write-Failure "Au moins une expectation critique en échec : voir ci-dessus et reports/quality/." }
        default { Write-Failure "La validation n'a pas pu aller au bout (code $code).$(Get-QualityFailureHint $code)" }
    }
    return $code
}

# Runs one quality module (python -m payflow.quality.<module>) after the memory
# gate; the exit code becomes the exit code of the script.
function Invoke-QualityModule([string]$Name, [string]$Module, [string[]]$ModuleArgs = @(), [string]$Title) {
    Enter-HeavyJob $Name $MinioServices
    Write-Step $Title
    $code = Invoke-QualityContainer (@('python', '-m', "payflow.quality.$Module") + $ModuleArgs)
    if ($code -eq 0) { Write-Success "'$Name' terminé (code 0)." }
    else { Write-Failure "'$Name' : code retour $code.$(Get-QualityFailureHint $code)" }
    $script:ExitCode = $code
}

function Invoke-QualityRates {
    $moduleArgs = @()
    if ($PoisonEmitted -ge 0) { $moduleArgs = @('--poison-emitted', "$PoisonEmitted") }
    Invoke-QualityModule 'quality-rates' 'rates' $moduleArgs "Matrice de confusion et taux de rejet (docs/preuves/etape4_rejection_rates.md)..."
}

# Expected result: exit code 1 (both injected faults caught); 2 = drill outcome
# not as expected. The script exits with that code.
function Invoke-QualityFault {
    Enter-HeavyJob 'quality-fault' $MinioServices
    Write-Step "Panne provoquée : copie altérée d'un échantillon Silver dans /tmp du conteneur (MinIO non modifié)..."
    $code = Invoke-QualityContainer @('python', '-m', 'payflow.quality.fault_drill')
    switch ($code) {
        1 { Write-Success "Panne détectée comme attendu : code 1, expectations silver.amount_range et silver.no_clear_pan[city]." }
        default { Write-Failure "Résultat inattendu de la panne provoquée (code $code, 1 attendu).$(Get-QualityFailureHint $code)" }
    }
    $script:ExitCode = $code
}

function Invoke-QualityTests {
    Enter-HeavyJob 'quality-test' @()
    Write-Step "Tests de la qualité (pytest dans le conteneur qualité, sans lac)..."
    $code = Invoke-QualityContainer @('python', '-m', 'pytest', '-q', '-p', 'no:cacheprovider', '/opt/payflow/tests/quality')
    if ($code -ne 0) { throw "Tests qualité en échec (code retour $code).$(Get-QualityFailureHint $code)" }
    Write-Success "Tests qualité réussis."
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
        'quarantine-backfill' { Assert-Docker; Invoke-SparkJob 'quarantine_backfill' }
        'quality-build' { Assert-Docker; Build-QualityImage }
        'quality'       { Assert-Docker; $script:ExitCode = Invoke-Quality }
        'quality-test'  { Assert-Docker; Invoke-QualityTests }
        'quality-rates' { Assert-Docker; Invoke-QualityRates }
        'reconcile'     { Assert-Docker; Invoke-QualityModule 'reconcile' 'conservation' @() "Réconciliation Bronze = Silver + quarantaine (docs/preuves/etape4_conservation.json)..." }
        'quality-fault' { Assert-Docker; Invoke-QualityFault }
        'quality-probe' { Assert-Docker; Invoke-QualityModule 'quality-probe' 'probe' @() "Sonde delta-rs : protocole et lecture réelle des tables..." }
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
