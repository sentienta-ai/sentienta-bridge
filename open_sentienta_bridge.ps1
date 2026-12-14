# Opened by the Start Bridge button in Sentienta and when you sign in to Windows.
# Starts the Bridge minimized with its usual settings. Anything passed to this script is ignored.
$env:SENTIENTA_BRIDGE_QUIET = "1"
Start-Process -FilePath (Join-Path $PSScriptRoot "start_sentienta_bridge.cmd") -WorkingDirectory $PSScriptRoot -WindowStyle Minimized
