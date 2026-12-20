# Local Windows setup only. This script never invokes AWS or SAM.
[CmdletBinding(DefaultParameterSetName='Use')]
param(
    [Parameter(Mandatory,ParameterSetName='Prepare')][switch]$Prepare,
    [Parameter(Mandatory,ParameterSetName='Copy')][ValidateSet('ApiKeySha256','TicketSecret')][string]$Copy,
    [Parameter(Mandatory,ParameterSetName='Use')][string]$ApiUrl,
    [Parameter(Mandatory,ParameterSetName='Local')][switch]$Local
)
$ErrorActionPreference='Stop'
if ($Local) {
    $env:ST_SINK='local'
    Remove-Item Env:ST_API_KEY,Env:ST_API_URL -ErrorAction SilentlyContinue
    return
}
if ($env:OS -ne 'Windows_NT') { throw 'This helper requires Windows user encryption.' }
$folder = Join-Path $env:LOCALAPPDATA 'Speedthinking'
$file = Join-Path $folder 'mumbai-v1.xml'
function New-IncidentSecret {
    $random = [Security.Cryptography.RandomNumberGenerator]::Create()
    $bytes = New-Object byte[] 32
    try { $random.GetBytes($bytes) } finally { $random.Dispose() }
    $text = [BitConverter]::ToString($bytes).Replace('-','').ToLowerInvariant()
    ConvertTo-SecureString $text -AsPlainText -Force
}
function Read-IncidentSecret([securestring]$value) {
    [System.Net.NetworkCredential]::new('', $value).Password
}
if ($Prepare) {
    if (-not (Test-Path -LiteralPath $file)) {
        New-Item -ItemType Directory -Path $folder -Force | Out-Null
        # Export-Clixml protects SecureString values with the current Windows user key.
        [pscustomobject]@{Api=New-IncidentSecret; Ticket=New-IncidentSecret} |
            Export-Clixml -LiteralPath $file -NoClobber
    }
    Write-Host 'Local key material is ready. Use -Copy ApiKeySha256 and -Copy TicketSecret at the guided prompts.'
    return
}
if (-not (Test-Path -LiteralPath $file)) { throw 'Prepare the deployment keys on this Windows account first.' }
$keys = Import-Clixml -LiteralPath $file
if ($Copy) {
    if ($Copy -eq 'ApiKeySha256') {
        $sha = [Security.Cryptography.SHA256]::Create()
        try { $bytes = $sha.ComputeHash([Text.Encoding]::ASCII.GetBytes((Read-IncidentSecret $keys.Api))) }
        finally { $sha.Dispose() }
        Set-Clipboard -Value ([BitConverter]::ToString($bytes).Replace('-','').ToLowerInvariant())
    } else {
        Set-Clipboard -Value (Read-IncidentSecret $keys.Ticket)
    }
    Write-Host "Copied $Copy. Paste into the corresponding private SAM prompt and clear the clipboard."
    return
}
$base = $ApiUrl.TrimEnd('/')
if ($base -cnotmatch '^https://[a-z0-9]+\.execute-api\.ap-south-1\.amazonaws\.com$') {
    throw 'Expected the root ApiUrl for the Mumbai HTTP API.'
}
$env:ST_API_URL = $base
$env:ST_API_KEY = Read-IncidentSecret $keys.Api
$env:ST_SINK = 'aws'
Write-Host 'AWS storage selected for this terminal. Restart the corresponding local service.'
