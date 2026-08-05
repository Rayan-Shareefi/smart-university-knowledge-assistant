# =============================================================================
# Run SUKA from Windows PowerShell.
#
#   .\suka.ps1 ask "What is the minimum attendance requirement?"
#   .\suka.ps1 status
#   .\suka.ps1 pipeline
#
# The pipeline itself runs inside WSL, because Apache Airflow does not run on
# Windows and the Kafka broker wants a POSIX environment. This script just
# forwards the arguments across, quoting them so a question containing spaces
# or apostrophes survives the trip.
# =============================================================================
param(
    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]] $CliArgs
)

$ErrorActionPreference = 'Stop'

if (-not $CliArgs -or $CliArgs.Count -eq 0) {
    $CliArgs = @('--help')
}

# D:\Claude-Code\Data-Engineer  ->  /mnt/d/Claude-Code/Data-Engineer
$drive = $PSScriptRoot.Substring(0, 1).ToLower()
$rest = $PSScriptRoot.Substring(2).Replace('\', '/')
$repo = "/mnt/$drive$rest"

# Wrap every argument in single quotes, escaping any single quote it contains,
# so bash receives exactly the words PowerShell parsed.
$quoted = $CliArgs | ForEach-Object { "'" + ($_ -replace "'", "'\''") + "'" }
$command = "cd '$repo' && bash scripts/suka " + ($quoted -join ' ')

wsl -d Ubuntu -e bash -lc $command
exit $LASTEXITCODE
