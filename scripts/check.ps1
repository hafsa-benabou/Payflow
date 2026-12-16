<#
.SYNOPSIS
    PayFlow - test de fumée de la plateforme locale (étape 1).

.DESCRIPTION
    Va au-delà de l'état "healthy" : vérifie que chaque service rend réellement
    le service attendu.
      - Kafka           : liste des topics, puis aller-retour complet d'un message
                          sur un topic temporaire (création, production,
                          consommation, suppression) ;
      - Schema Registry : GET /subjects répond un tableau JSON ([] au départ) ;
      - MinIO           : santé de l'API S3 et présence des 4 buckets ;
      - PostgreSQL      : pg_isready et une vraie requête SQL ;
      - Ports publiés sur Windows, puis mémoire réellement consommée.
    Affiche OK/KO pour chaque contrôle. Code retour : 0 si tout est OK, 1 sinon.

.EXAMPLE
    .\pf.ps1 check
#>
[CmdletBinding()]
param()

# Les échecs sont détectés par code retour ; on ne veut pas qu'une ligne sur
# stderr (warnings des outils Kafka, par exemple) interrompe le script.
$ErrorActionPreference = 'Continue'

$repoRoot = Split-Path -Parent $PSScriptRoot
$startTime = Get-Date
$script:Results = New-Object System.Collections.Generic.List[object]

# --------------------------------------------------------------------------
# Outils d'affichage et d'exécution
# --------------------------------------------------------------------------
function Write-Section([string]$Title) {
    Write-Host ""
    Write-Host "--- $Title" -ForegroundColor Cyan
}

# Enregistre et affiche le résultat d'un contrôle.
function Add-Result {
    param([string]$Section, [string]$Name, [bool]$Ok, [string]$Detail = '')
    $script:Results.Add([pscustomobject]@{ Section = $Section; Name = $Name; Ok = $Ok })
    if ($Ok) { Write-Host "  [ OK ] $Name" -ForegroundColor Green }
    else     { Write-Host "  [ KO ] $Name" -ForegroundColor Red }
    if ($Detail) {
        # En cas d'échec, seules les dernières lignes sont utiles au diagnostic.
        $lines = @($Detail -split "`n" | Where-Object { $_.Trim() })
        if (-not $Ok -and $lines.Count -gt 12) { $lines = $lines[-12..-1] }
        foreach ($line in $lines) { Write-Host "         $line" -ForegroundColor DarkGray }
    }
}

# Exécute une commande native et renvoie son code retour et sa sortie
# (stdout + stderr) sous forme de texte.
function Invoke-Native([string]$Exe, [string[]]$Arguments) {
    $output = & $Exe @Arguments 2>&1 | ForEach-Object { "$_" }
    $code = $LASTEXITCODE
    [pscustomobject]@{ Code = $code; Output = (($output | Where-Object { $_ }) -join "`n").Trim() }
}

# Exécute une commande shell dans le conteneur kafka. Les outils Kafka sont
# des JVM : on réduit leur tas, sinon ils hériteraient de KAFKA_HEAP_OPTS
# (jusqu'à 512 Mo) et pourraient faire dépasser la limite de 1 Go du conteneur.
# Attention : ne pas mettre de guillemets doubles dans $ShellCommand
# (Windows PowerShell 5.1 les transmet mal aux programmes natifs).
function Invoke-KafkaShell([string]$ShellCommand) {
    Invoke-Native 'docker' @('compose', 'exec', '-T', '-e', 'KAFKA_HEAP_OPTS=-Xms32m -Xmx128m', 'kafka', 'bash', '-c', $ShellCommand)
}

# Lit une réponse HTTP en texte, même quand Windows PowerShell 5.1 la renvoie
# en octets (type de contenu qu'il ne reconnaît pas comme du texte).
function Get-ResponseText($Response) {
    if ($Response.Content -is [byte[]]) { return [Text.Encoding]::UTF8.GetString($Response.Content).Trim() }
    return ([string]$Response.Content).Trim()
}

# Échec par défaut : si une erreur inattendue interrompt le script, il ne doit
# pas sortir avec le code 0.
$exitCode = 1

Push-Location -LiteralPath $repoRoot
try {
    Write-Host "PayFlow - test de fumée ($(Get-Date -Format 'yyyy-MM-dd HH:mm:ss'))" -ForegroundColor Cyan

    # ======================================================================
    # Kafka
    # ======================================================================
    Write-Section 'Kafka'
    $bootstrap = 'kafka:29092'       # listener interne (on est dans le conteneur)
    $topic = 'smoke-test'
    $message = 'payflow-smoke-' + (Get-Date -Format 'yyyyMMddHHmmss')

    $r = Invoke-KafkaShell "kafka-topics --bootstrap-server $bootstrap --list"
    $topics = @($r.Output -split "`n" | ForEach-Object { $_.Trim() } | Where-Object { $_ })
    $topicsText = if ($topics.Count) { $topics -join ', ' } else { '(aucun)' }
    Add-Result 'Kafka' 'Liste des topics (kafka-topics --list)' ($r.Code -eq 0) $(if ($r.Code -eq 0) { "Topics : $topicsText" } else { $r.Output })

    if ($r.Code -eq 0) {
        # Reste d'une exécution interrompue : on repart d'un topic vide.
        # La suppression est asynchrone, on attend qu'il ait disparu.
        if ($topics -contains $topic) {
            Invoke-KafkaShell "kafka-topics --bootstrap-server $bootstrap --delete --topic $topic" | Out-Null
            for ($i = 0; $i -lt 15; $i++) {
                Start-Sleep -Seconds 2
                $l = Invoke-KafkaShell "kafka-topics --bootstrap-server $bootstrap --list"
                if (@($l.Output -split "`n" | ForEach-Object { $_.Trim() }) -notcontains $topic) { break }
            }
        }

        # Création explicite (la création automatique est désactivée).
        $r = Invoke-KafkaShell "kafka-topics --bootstrap-server $bootstrap --create --topic $topic --partitions 1 --replication-factor 1"
        $created = ($r.Code -eq 0)
        Add-Result 'Kafka' "Création du topic temporaire '$topic'" $created $r.Output

        if ($created) {
            $r = Invoke-KafkaShell "echo $message | kafka-console-producer --bootstrap-server $bootstrap --topic $topic"
            Add-Result 'Kafka' 'Production d''un message' ($r.Code -eq 0) $(if ($r.Code -eq 0) { "Message envoyé : $message" } else { $r.Output })

            $r = Invoke-KafkaShell "kafka-console-consumer --bootstrap-server $bootstrap --topic $topic --from-beginning --max-messages 1 --timeout-ms 20000"
            $received = ($r.Code -eq 0) -and ($r.Output -match [regex]::Escape($message))
            Add-Result 'Kafka' 'Consommation du même message' $received $(if ($received) { "Message reçu : $message" } else { $r.Output })

            $r = Invoke-KafkaShell "kafka-topics --bootstrap-server $bootstrap --delete --topic $topic"
            Add-Result 'Kafka' "Suppression du topic '$topic'" ($r.Code -eq 0) $r.Output
        }
    }

    # ======================================================================
    # Schema Registry
    # ======================================================================
    Write-Section 'Schema Registry'
    try {
        $resp = Invoke-WebRequest -Uri 'http://localhost:8081/subjects' -UseBasicParsing -TimeoutSec 10 -Headers @{ Accept = 'application/json' }
        $body = Get-ResponseText $resp
        # Un tableau JSON : [] tant qu'aucun schéma n'est enregistré (étape 1).
        $isArray = $body.StartsWith('[') -and $body.EndsWith(']')
        Add-Result 'Schema Registry' 'GET http://localhost:8081/subjects' (($resp.StatusCode -eq 200) -and $isArray) "HTTP $($resp.StatusCode) - réponse : $body"
    }
    catch {
        Add-Result 'Schema Registry' 'GET http://localhost:8081/subjects' $false $_.Exception.Message
    }

    # ======================================================================
    # MinIO
    # ======================================================================
    Write-Section 'MinIO'
    try {
        $resp = Invoke-WebRequest -Uri 'http://localhost:9000/minio/health/live' -UseBasicParsing -TimeoutSec 10
        Add-Result 'MinIO' 'Santé de l''API S3 (GET /minio/health/live)' ($resp.StatusCode -eq 200) "HTTP $($resp.StatusCode)"
    }
    catch {
        Add-Result 'MinIO' 'Santé de l''API S3 (GET /minio/health/live)' $false $_.Exception.Message
    }

    # Liste les buckets avec le client mc, dans un conteneur jetable (--rm)
    # basé sur le service minio-init (qui porte déjà les identifiants).
    # --no-deps : ne (re)démarre pas minio. Sortie JSON : une ligne par bucket.
    $expectedBuckets = @('bronze', 'silver', 'gold', 'quarantine')
    $r = Invoke-Native 'docker' @('compose', 'run', '--rm', '--no-deps', '-T', '--entrypoint', 'sh', 'minio-init', '-c',
        'mc alias set payflow http://minio:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD > /dev/null && mc ls --json payflow')
    $found = @()
    foreach ($line in ($r.Output -split "`n")) {
        try { $item = $line | ConvertFrom-Json -ErrorAction Stop; if ($item.key) { $found += $item.key.TrimEnd('/') } } catch { }
    }
    $missing = @($expectedBuckets | Where-Object { $found -notcontains $_ })
    $bucketsOk = ($r.Code -eq 0) -and ($missing.Count -eq 0)
    $detail = if ($bucketsOk) { "Buckets : $($found -join ', ')" } elseif ($r.Code -ne 0) { $r.Output } else { "Manquants : $($missing -join ', ') - présents : $($found -join ', ')" }
    Add-Result 'MinIO' 'Les 4 buckets existent (bronze, silver, gold, quarantine)' $bucketsOk $detail

    # ======================================================================
    # PostgreSQL
    # ======================================================================
    Write-Section 'PostgreSQL'
    # Les variables $POSTGRES_* sont lues DANS le conteneur : ce script n'a
    # jamais besoin de lire le .env ni d'afficher un mot de passe.
    $r = Invoke-Native 'docker' @('compose', 'exec', '-T', 'postgres', 'sh', '-c', 'pg_isready -U $POSTGRES_USER -d $POSTGRES_DB')
    Add-Result 'PostgreSQL' 'pg_isready' ($r.Code -eq 0) $r.Output

    $r = Invoke-Native 'docker' @('compose', 'exec', '-T', 'postgres', 'sh', '-c', 'psql -U $POSTGRES_USER -d $POSTGRES_DB -tA -c ''SELECT version();''')
    Add-Result 'PostgreSQL' 'SELECT version();' (($r.Code -eq 0) -and ($r.Output -match 'PostgreSQL')) $r.Output

    # ======================================================================
    # Ports publiés sur Windows
    # ======================================================================
    # Vérifie que chaque port est joignable depuis l'hôte (connexion TCP).
    # Pour Kafka, cela prouve que le listener PLAINTEXT_HOST est publié ; un
    # vrai client Kafka côté Windows sera testé à l'étape 2 (générateur Python).
    Write-Section 'Ports publiés sur Windows'
    $ports = @(
        @{ Service = 'kafka';           Port = 9092; Label = 'Kafka (listener PLAINTEXT_HOST)' },
        @{ Service = 'schema-registry'; Port = 8081; Label = 'Schema Registry' },
        @{ Service = 'minio';           Port = 9000; Label = 'MinIO API S3' },
        @{ Service = 'minio';           Port = 9001; Label = 'MinIO console' },
        @{ Service = 'postgres';        Port = 5432; Label = 'PostgreSQL' }
    )
    foreach ($p in $ports) {
        # "docker compose port" donne le port réellement publié (ex. 127.0.0.1:5433).
        $published = (docker compose port $p.Service $p.Port 2>$null | Select-Object -First 1)
        $ok = $false
        if ($published -match ':(\d+)\s*$') {
            $hostPort = [int]$Matches[1]
            $client = New-Object System.Net.Sockets.TcpClient
            try {
                $async = $client.BeginConnect('127.0.0.1', $hostPort, $null, $null)
                $ok = $async.AsyncWaitHandle.WaitOne(3000) -and $client.Connected
            }
            catch { $ok = $false }
            finally { $client.Close() }
            Add-Result 'Ports' ("{0} -> localhost:{1}" -f $p.Label, $hostPort) $ok
        }
        else {
            Add-Result 'Ports' "$($p.Label) : port non publié" $false
        }
    }

    # ======================================================================
    # Mémoire réellement utilisée
    # ======================================================================
    Write-Section 'Mémoire réellement utilisée (docker stats --no-stream)'
    $ids = @(docker compose ps --quiet)
    if ($ids.Count -gt 0) {
        $rows = docker stats --no-stream --format '{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}|{{.MemPerc}}' @ids
        $totalMiB = 0.0
        $table = foreach ($row in $rows) {
            $f = $row -split '\|'
            $used = ($f[2] -split '/')[0].Trim()
            if ($used -match '^([\d\.]+)\s*([KMG]i?B|B)$') {
                $value = [double]::Parse($Matches[1], [Globalization.CultureInfo]::InvariantCulture)
                switch ($Matches[2]) { 'B' { $value /= 1MB } 'KiB' { $value /= 1024 } 'GiB' { $value *= 1024 } }
                $totalMiB += $value
            }
            [pscustomobject]@{ 'CONTENEUR' = $f[0]; 'CPU %' = $f[1]; 'MÉMOIRE UTILISÉE / LIMITE' = $f[2]; 'MÉM %' = $f[3] }
        }
        $table | Format-Table -AutoSize | Out-String -Width 200 | ForEach-Object { Write-Host $_.TrimEnd() }
        $dockerMemGiB = [math]::Round(([double](docker info --format '{{.MemTotal}}')) / 1GB, 2)
        Write-Host ("  Total PayFlow : {0:N0} Mio, sur {1} Gio visibles par Docker (plafond WSL)." -f $totalMiB, $dockerMemGiB)
    }
    else {
        Write-Host "  Aucun conteneur PayFlow en cours d'exécution." -ForegroundColor Yellow
    }

    # ======================================================================
    # Bilan
    # ======================================================================
    $total = $script:Results.Count
    $failed = @($script:Results | Where-Object { -not $_.Ok })
    $duration = [math]::Round(((Get-Date) - $startTime).TotalSeconds)
    Write-Host ""
    if ($failed.Count -eq 0) {
        Write-Host "BILAN : $total/$total contrôles OK (durée : $duration s)" -ForegroundColor Green
        $exitCode = 0
    }
    else {
        Write-Host "BILAN : $($failed.Count) contrôle(s) KO sur $total (durée : $duration s)" -ForegroundColor Red
        foreach ($f in $failed) { Write-Host "  - [$($f.Section)] $($f.Name)" -ForegroundColor Red }
        Write-Host "Pistes : .\pf.ps1 ps   puis   .\pf.ps1 logs <service>" -ForegroundColor Yellow
        $exitCode = 1
    }
}
finally {
    Pop-Location
}

exit $exitCode
