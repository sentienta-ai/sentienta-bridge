$ErrorActionPreference = "Stop"

$ProjectRoot = $PSScriptRoot
$BridgeScript = Join-Path $ProjectRoot "sentienta_bridge_v2.py"
$AllowRoot = $ProjectRoot
$ListenPort = 8765

$OpenClawCmdPath = Join-Path $env:USERPROFILE "AppData\Roaming\npm\openclaw.cmd"
$OpenClawCli = if (Test-Path $OpenClawCmdPath) { $OpenClawCmdPath } else { "openclaw" }

if (-not (Test-Path $BridgeScript)) {
    throw "Bridge script not found: $BridgeScript"
}

Set-Location $ProjectRoot

# The Start Bridge button and automatic start. A problem here never stops the Bridge.
$BridgeArgs = @($args | Where-Object { $_ -ne "--ask-startup" })
try {
    if ($args -contains "--ask-startup") { Remove-ItemProperty -Path "HKCU:\Software\Sentienta\Bridge" -Name StartWithWindows -ErrorAction SilentlyContinue }
    & (Join-Path $ProjectRoot "windows_setup.ps1") -Ask:(-not $env:SENTIENTA_BRIDGE_QUIET)
} catch {
    Write-Host "The Start Bridge button could not be set up: $($_.Exception.Message)"
}

python $BridgeScript `
  --allow-root $AllowRoot `
  --service local_fs `
  --service openclaw_exec `
  --service native_browser `
  --openclaw-cli $OpenClawCli `
  --listen-port $ListenPort `
  @BridgeArgs
