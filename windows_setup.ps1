# Lets the Start Bridge button in Sentienta open the Bridge, and can start it when you sign in to Windows.
# Writes only to your own Windows account's settings. Run by start_sentienta_bridge.ps1.
param([switch]$Ask, [string]$Scheme = "sentienta-bridge", [string]$StartupName = "SentientaBridge", [string]$Root = "HKCU:\Software")

$Opener = Join-Path $PSScriptRoot "open_sentienta_bridge.ps1"
# There is no %1: nothing from a link is ever passed to the Bridge.
$Command = '"{0}" -NoProfile -ExecutionPolicy Bypass -WindowStyle Minimized -File "{1}"' -f `
    (Join-Path $env:SystemRoot "System32\WindowsPowerShell\v1.0\powershell.exe"), $Opener

function Set-Value([string]$Path, [string]$Name, [string]$Value) {
    if (-not (Test-Path $Path)) { New-Item -Path $Path -Force | Out-Null }
    if ((Get-ItemProperty -Path $Path).$Name -ne $Value) { Set-ItemProperty -Path $Path -Name $Name -Value $Value }
}

$Link = "$Root\Classes\$Scheme"
Set-Value $Link "(default)" "URL:Sentienta Bridge"
Set-Value $Link "URL Protocol" ""
if ($null -eq (Get-ItemProperty -Path $Link).'URL Protocol') { Set-ItemProperty -Path $Link -Name "URL Protocol" -Value "" }
Set-Value "$Link\shell\open\command" "(default)" $Command

$Startup = "$Root\Microsoft\Windows\CurrentVersion\Run"
$Choices = "$Root\Sentienta\Bridge"
$Existing = if (Test-Path $Startup) { (Get-ItemProperty -Path $Startup).$StartupName }
$Answer = if (Test-Path $Choices) { (Get-ItemProperty -Path $Choices).StartWithWindows }
if ($Existing) {
    Set-Value $Startup $StartupName $Command    # the folder may have moved
} elseif ($Ask -and $Answer -ne "no" -and -not [Console]::IsInputRedirected) {
    Write-Host ""
    Write-Host "Start Sentienta Bridge by itself when you sign in to Windows?" -ForegroundColor Cyan
    Write-Host "You can turn this off any time in Windows Settings > Apps > Startup."
    choice.exe /C YNL /N /T 60 /D L /M "Press Y for yes, N for no, or L to decide later: "
    $Pressed = $LASTEXITCODE
    if ($Pressed -eq 1) {
        Set-Value $Startup $StartupName $Command
        Set-Value $Choices "StartWithWindows" "yes"
        Write-Host "Done. It will start minimized when you sign in."
    } elseif ($Pressed -eq 2) {
        Set-Value $Choices "StartWithWindows" "no"
        Write-Host "It will not. To be asked again, start it with --ask-startup."
    }
}
