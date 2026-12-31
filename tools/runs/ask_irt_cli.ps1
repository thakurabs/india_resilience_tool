<#
.SYNOPSIS
    Start the Ask IRT command-line assistant (interactive chat by default).

.DESCRIPTION
    Sets IRT_PROCESSED_OPTIMISED_ROOT (default C:\irt_data\processed_optimised, the SSD copy;
    an existing value is kept), finds the irt environment's python, and runs
    india_resilience_tool.assistant.cli from the repository root. Needs the local Ollama server.

    With no extra arguments it starts --chat. Any other arguments go to the CLI unchanged.

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File tools/runs/ask_irt_cli.ps1
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File tools/runs/ask_irt_cli.ps1 -GptOss   # the alternative model
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File tools/runs/ask_irt_cli.ps1 --json --trace "Profile Nagpur"
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File tools/runs/ask_irt_cli.ps1 -Phone   # ask from the ntfy phone app
#>
# Positional binding off: a question or --json must never bind to -DataRoot (CHG-1173).
[CmdletBinding(PositionalBinding = $false)]
param(
    [switch]$Qwen,               # qwen3.8:27b with thinking off (the default since CHG-1183; kept for old commands)
    [switch]$GptOss,             # gpt-oss:20b with low thinking instead of the default Qwen (CHG-1183)
    [switch]$Phone,              # answer questions from the ntfy phone app instead of this window (CHG-1178)
    [string]$DataRoot = "",      # overrides IRT_PROCESSED_OPTIMISED_ROOT for this run
    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$CliArgs
)

$ErrorActionPreference = "Stop"
$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path

if ($DataRoot) {
    $env:IRT_PROCESSED_OPTIMISED_ROOT = $DataRoot
} elseif (-not $env:IRT_PROCESSED_OPTIMISED_ROOT) {
    $env:IRT_PROCESSED_OPTIMISED_ROOT = "C:\irt_data\processed_optimised"
}
if (-not (Test-Path $env:IRT_PROCESSED_OPTIMISED_ROOT)) {
    Write-Error "Data folder not found: $env:IRT_PROCESSED_OPTIMISED_ROOT (pass -DataRoot)"
}

# The active irt environment first, then the usual miniconda install.
$Candidates = @()
if ($env:CONDA_PREFIX -and ((Split-Path $env:CONDA_PREFIX -Leaf) -eq "irt")) {
    $Candidates += (Join-Path $env:CONDA_PREFIX "python.exe")
}
$Candidates += (Join-Path $env:USERPROFILE "AppData\Local\miniconda3\envs\irt\python.exe")
$Python = $Candidates | Where-Object { Test-Path $_ } | Select-Object -First 1
if (-not $Python) {
    Write-Error "irt environment python not found; activate it with 'conda activate irt' and retry"
}

$Arguments = @()
if ($GptOss) { $Arguments += @("--model", "gpt-oss:20b", "--think", "low") }
elseif ($Qwen) { $Arguments += @("--model", "qwen3.8:27b", "--think", "false") }
if ($CliArgs) { $Arguments += $CliArgs } elseif (-not $Phone) { $Arguments += "--chat" }
$Module = if ($Phone) { "india_resilience_tool.assistant.ntfy_bridge" } else { "india_resilience_tool.assistant.cli" }

Write-Host "Ask IRT: $Python | data $env:IRT_PROCESSED_OPTIMISED_ROOT"
Push-Location $RepoRoot
try {
    & $Python -m $Module @Arguments
    exit $LASTEXITCODE
} finally {
    Pop-Location
}
