<#
.SYNOPSIS
    Add (or remove) an "Ask IRT" Windows Terminal profile whose background is the Ask IRT picture (CHG-1198).

.DESCRIPTION
    Writes one JSON fragment to %LOCALAPPDATA%\Microsoft\Windows Terminal\Fragments\AskIRT\ask_irt.json. The user's own
    settings.json is not touched. The profile runs tools\runs\ask_irt_cli.ps1 --agent --chat --backdrop: the start-up
    animation fades into the background picture (india_resilience_tool\assistant\assets\ask_irt_backdrop.png), which
    stays behind the chat at -Opacity. Windows Terminal reads fragments when it starts: open a new window, then pick
    "Ask IRT" from the tab menu or run: wt -p "Ask IRT".

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File tools/runs/install_ask_irt_terminal.ps1 -DryRun   # print, write nothing
    powershell -ExecutionPolicy Bypass -File tools/runs/install_ask_irt_terminal.ps1           # install or update
    powershell -ExecutionPolicy Bypass -File tools/runs/install_ask_irt_terminal.ps1 -Remove   # delete the fragment
#>
param(
    [switch]$DryRun,             # print the fragment and where it would go; write nothing
    [switch]$Remove,             # delete the fragment folder (the profile disappears at the next start)
    [double]$Opacity = 0.2,      # background picture opacity, 0-1 (the animation fades to splash.BACKDROP_OPACITY)
    [string]$CliArgs = "--agent --chat"  # what the profile asks the CLI for; --backdrop is always added
)

$ErrorActionPreference = "Stop"
$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$Folder = Join-Path $env:LOCALAPPDATA "Microsoft\Windows Terminal\Fragments\AskIRT"
$Target = Join-Path $Folder "ask_irt.json"

if ($Remove) {
    if ($DryRun) { Write-Host "Would delete $Folder"; exit 0 }
    if (Test-Path $Folder) { Remove-Item -Recurse -Force $Folder; Write-Host "Removed $Folder" }
    else { Write-Host "Nothing to remove: $Folder does not exist" }
    exit 0
}

$Backdrop = Join-Path $RepoRoot "india_resilience_tool\assistant\assets\ask_irt_backdrop.png"
$Icon = Join-Path $RepoRoot "india_resilience_tool\assistant\assets\irt_logo.png"
$Launcher = Join-Path $RepoRoot "tools\runs\ask_irt_cli.ps1"
foreach ($file in @($Backdrop, $Launcher)) {
    if (-not (Test-Path $file)) { Write-Error "Missing $file" }
}
if ($Opacity -lt 0 -or $Opacity -gt 1) { Write-Error "-Opacity must be between 0 and 1" }

$AskProfile = [ordered]@{
    name                      = "Ask IRT"
    guid                      = "{6f1d2c0a-9a4b-4f5e-8f3a-1a5b7c9d0e21}"
    commandline               = "powershell.exe -NoLogo -ExecutionPolicy Bypass -File `"$Launcher`" $CliArgs --backdrop"
    startingDirectory         = $RepoRoot
    icon                      = $Icon
    tabTitle                  = "Ask IRT"
    suppressApplicationTitle  = $true
    background                = "#0C0C0C"
    backgroundImage           = $Backdrop
    backgroundImageOpacity    = $Opacity
    backgroundImageStretchMode = "uniform"
    backgroundImageAlignment  = "center"
}
$Json = @{ profiles = @($AskProfile) } | ConvertTo-Json -Depth 4

if ($DryRun) {
    Write-Host "Would write ${Target}:"
    Write-Host $Json
    exit 0
}
New-Item -ItemType Directory -Force -Path $Folder | Out-Null
# UTF-8 without a byte-order mark (Windows PowerShell's -Encoding UTF8 writes one).
[System.IO.File]::WriteAllText($Target, $Json, (New-Object System.Text.UTF8Encoding $false))
Write-Host "Wrote $Target"
Write-Host "Open a new Windows Terminal window, then pick 'Ask IRT' from the tab menu or run: wt -p `"Ask IRT`""
