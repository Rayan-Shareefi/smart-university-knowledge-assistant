# =============================================================================
#  Smart University Knowledge Assistant  -  one command to run everything.
#
#      Right-click this file  ->  "Run with PowerShell"
#      or, from a PowerShell window in this folder:   .\RUN.ps1
#
#  It checks the prerequisites, installs anything missing into your home
#  folder (no administrator rights, no Docker, nothing system-wide), runs the
#  whole pipeline, and then answers a question to prove it works.
#
#  Safe to run more than once: every step detects what is already there and
#  skips it.
#
#      .\RUN.ps1              full setup, then run the pipeline
#      .\RUN.ps1 -SetupOnly   install the prerequisites and stop
#      .\RUN.ps1 -Ask "..."   just ask a question
#      .\RUN.ps1 -Airflow     also start the Airflow web interface
# =============================================================================
[CmdletBinding()]
param(
    [switch] $SetupOnly,
    [string] $Ask,
    [switch] $Airflow,
    [switch] $Evidence
)

$ErrorActionPreference = 'Stop'
$script:Distro = 'Ubuntu'

# --------------------------------------------------------------------------- output
function Write-Step   { param($m) Write-Host "`n=== $m " -ForegroundColor Cyan -NoNewline; Write-Host ('=' * [Math]::Max(0, 62 - $m.Length)) -ForegroundColor Cyan }
function Write-Ok     { param($m) Write-Host "  [ok]   $m" -ForegroundColor Green }
function Write-Info   { param($m) Write-Host "  ....   $m" -ForegroundColor Gray }
function Write-Warn2  { param($m) Write-Host "  [!]    $m" -ForegroundColor Yellow }
function Write-Fail   { param($m) Write-Host "  [X]    $m" -ForegroundColor Red }

Write-Host ""
Write-Host "  Smart University Knowledge Assistant" -ForegroundColor White
Write-Host "  SDAIA Academy - Modern Data Engineering for AI Systems" -ForegroundColor DarkGray
Write-Host ""

# --------------------------------------------------------------------------- paths
$RepoWin = $PSScriptRoot
$drive   = $RepoWin.Substring(0, 1).ToLower()
$rest    = $RepoWin.Substring(2).Replace('\', '/')
$Repo    = "/mnt/$drive$rest"

# Run a bash command inside WSL and return ONLY its exit code.
#
# The output is sent straight to the console with Out-Host rather than being
# left in the pipeline. A PowerShell function returns everything it emits, so
# without this the caller would receive the command's output lines followed by
# the exit code, and every `-ne 0` check would compare against a string.
# Wrap a value so bash receives it as one literal word.
#
# Single quotes, never double. When PowerShell hands a string to a native
# executable it re-parses the double quotes inside it, so an inner "..." is
# stripped before wsl ever sees it and bash then word-splits the contents.
# That is how `ask "What is the minimum attendance requirement?"` reached the
# CLI as just `What`. Single quotes pass through untouched.
function ConvertTo-BashArg {
    param([string] $Value)
    return "'" + ($Value -replace "'", "'\''") + "'"
}

function Invoke-Wsl {
    param([string] $Command, [switch] $Quiet)
    $full = "cd '$Repo' && $Command"

    # Windows PowerShell 5.1 turns a native command's stderr into ErrorRecord
    # objects. With $ErrorActionPreference = 'Stop' that aborts the script the
    # moment a perfectly healthy tool writes a progress line to stderr, which
    # uv, pip and Kafka all do. So stderr is left alone (it flows straight to
    # the console) and the preference is relaxed for the duration of the call.
    $previous = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        if ($Quiet) {
            wsl -d $script:Distro -e bash -lc $full | Out-Null
        } else {
            wsl -d $script:Distro -e bash -lc $full | Out-Host
        }
        return $LASTEXITCODE
    }
    finally {
        $ErrorActionPreference = $previous
    }
}

# --------------------------------------------------------------------------- 1. prerequisites
Write-Step "1. Checking prerequisites"

if (-not (Get-Command wsl.exe -ErrorAction SilentlyContinue)) {
    Write-Fail "WSL is not available on this machine."
    Write-Host ""
    Write-Host "  This project needs it. Apache Airflow, which the capstone requires," -ForegroundColor Yellow
    Write-Host "  does not run on Windows: it imports POSIX-only modules. Neither does" -ForegroundColor Yellow
    Write-Host "  the Apache Kafka broker. WSL is the lightest way to provide them," -ForegroundColor Yellow
    Write-Host "  and it is a built-in Windows feature, not a third-party download." -ForegroundColor Yellow
    Write-Host ""
    Write-Host "  Install it by opening PowerShell AS ADMINISTRATOR and running:" -ForegroundColor White
    Write-Host "      wsl --install -d Ubuntu" -ForegroundColor Cyan
    Write-Host "  then restart the computer and run this script again." -ForegroundColor White
    Write-Host ""
    exit 1
}
Write-Ok "WSL is available"

# Which distribution can we use?
$distros = @(wsl.exe --list --quiet 2>$null | ForEach-Object { ($_ -replace "`0", '').Trim() } | Where-Object { $_ })
if (-not $distros -or $distros.Count -eq 0) {
    Write-Fail "WSL is installed but has no Linux distribution."
    Write-Host ""
    Write-Host "  Install Ubuntu by running this in PowerShell AS ADMINISTRATOR:" -ForegroundColor White
    Write-Host "      wsl --install -d Ubuntu" -ForegroundColor Cyan
    Write-Host "  then restart the computer and run this script again." -ForegroundColor White
    Write-Host ""
    exit 1
}

if ($distros -notcontains 'Ubuntu') {
    $script:Distro = $distros[0]
    Write-Warn2 "Ubuntu not found; using the '$($script:Distro)' distribution instead"
} else {
    Write-Ok "Ubuntu distribution found"
}

# Can the distribution actually run something, and see this folder?
$probe = wsl -d $script:Distro -e bash -lc "test -f '$Repo/pyproject.toml' && echo FOUND" 2>$null
if ($probe -notmatch 'FOUND') {
    Write-Fail "WSL cannot see this project folder at $Repo"
    Write-Host "  Make sure the project is on a local drive (C:, D: ...), not a network share." -ForegroundColor Yellow
    exit 1
}
Write-Ok "WSL can read the project at $Repo"

# Internet is needed on the first run only.
Write-Info "checking internet access (needed the first time only)"
$net = wsl -d $script:Distro -e bash -lc "curl -sS -o /dev/null -w '%{http_code}' --max-time 15 https://pypi.org/simple/ 2>/dev/null || echo 000"
if ($net -match '200') { Write-Ok "internet reachable" }
else { Write-Warn2 "could not reach pypi.org - fine if everything is already installed" }

# --------------------------------------------------------------------------- 2. toolchain
Write-Step "2. Installing the toolchain (into your home folder)"
Write-Info "uv, a Java runtime and Apache Kafka - no administrator rights needed"

# Normalise line endings first: the scripts are edited on Windows and run on Linux.
Invoke-Wsl "sed -i 's/\r`$//' scripts/*.sh scripts/suka 2>/dev/null; chmod +x scripts/suka 2>/dev/null; true" -Quiet | Out-Null

if ((Invoke-Wsl "bash scripts/setup_toolchain.sh") -ne 0) {
    Write-Fail "toolchain installation failed - see the messages above"
    exit 1
}
Write-Ok "toolchain ready"

# --------------------------------------------------------------------------- 3. python
Write-Step "3. Creating the Python environments"
$venvReady = wsl -d $script:Distro -e bash -lc "test -x ~/.venvs/suka/bin/python && test -x ~/.venvs/suka-airflow/bin/python && echo READY" 2>$null
if ($venvReady -match 'READY') {
    Write-Ok "both environments already exist - skipping (this saves several minutes)"
} else {
    Write-Info "this takes 3 to 6 minutes the first time"
    if ((Invoke-Wsl "bash scripts/setup_python_envs.sh") -ne 0) {
        Write-Fail "environment creation failed - see the messages above"
        exit 1
    }
    Write-Ok "environments ready"
}

# --------------------------------------------------------------------------- 4. kafka
Write-Step "4. Starting the Kafka broker"
if ((Invoke-Wsl "bash scripts/kafka_start.sh") -ne 0) {
    Write-Fail "the Kafka broker did not start - see the messages above"
    exit 1
}
Write-Ok "broker running on localhost:9092"

if ($SetupOnly) {
    Write-Step "Setup complete"
    Write-Host "  Run the pipeline with:  .\RUN.ps1" -ForegroundColor White
    Write-Host ""
    exit 0
}

# --------------------------------------------------------------------------- 5. a question only
if ($Ask) {
    Write-Step "Asking"
    Invoke-Wsl "./scripts/suka ask $(ConvertTo-BashArg $Ask)" | Out-Null
    Write-Host ""
    exit 0
}

# --------------------------------------------------------------------------- 6. pipeline
Write-Step "5. Running the pipeline"
Write-Info "documents -> Kafka -> contract validation -> Delta Bronze/Silver/Gold -> RAG"
Write-Info "the first run downloads about 180 MB of models"

if ($Evidence) {
    Write-Info "capturing full evidence (clean slate, Airflow DAG, failure paths, tests)"
    $code = Invoke-Wsl "bash scripts/capture_evidence.sh"
} else {
    $code = Invoke-Wsl "./scripts/suka pipeline"
}

if ($code -ne 0) {
    Write-Fail "the pipeline stopped. The messages above name the stage and the reason."
    Write-Host "  Troubleshooting: docs\RUNBOOK.md" -ForegroundColor Yellow
    exit 1
}
Write-Ok "pipeline completed"

# --------------------------------------------------------------------------- 7. prove it
Write-Step "6. Proving it works"
Invoke-Wsl "./scripts/suka ask $(ConvertTo-BashArg 'What is the minimum attendance requirement?')" | Out-Null

# --------------------------------------------------------------------------- 8. airflow
if ($Airflow) {
    Write-Step "7. Starting Airflow"
    Invoke-Wsl "bash scripts/airflow_init.sh" -Quiet | Out-Null
    Invoke-Wsl "bash scripts/airflow_start.sh"
    Write-Host ""
    Write-Ok "Airflow is at http://localhost:8080  (username: suka, password: suka)"
    Write-Host "  Unpause 'suka_document_pipeline' there and press the play button." -ForegroundColor White
    Write-Host "  Stop it later with:  .\suka.ps1 --airflow-stop" -ForegroundColor DarkGray
}

# --------------------------------------------------------------------------- done
Write-Step "Done"
Write-Host @"
  Ask it anything:
      RUN.cmd -Ask "How many credit hours is SWE 321?"

  See what is in the lakehouse:
      suka.cmd status

  Run the Airflow DAG (the orchestration deliverable):
      RUN.cmd -Airflow

  Regenerate all the evidence from a clean slate:
      RUN.cmd -Evidence

  Everything already produced by a real run is in the evidence\ folder,
  and notebooks\01_pipeline_walkthrough.ipynb is an executed notebook
  with all of its output captured.
"@ -ForegroundColor White
Write-Host ""
Write-Host "  Use RUN.cmd rather than RUN.ps1: Windows blocks .ps1 files by" -ForegroundColor DarkGray
Write-Host "  default, and the .cmd wrapper works regardless." -ForegroundColor DarkGray
Write-Host ""
