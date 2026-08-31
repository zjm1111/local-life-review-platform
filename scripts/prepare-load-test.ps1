param(
    [int]$Count = 100,
    [string]$Code = '123456',
    [string]$RedisHost = '127.0.0.1',
    [int]$RedisPort = 6379
)

$ErrorActionPreference = 'Stop'
if ($Count -lt 1 -or $Count -gt 99999) { throw 'Count must be between 1 and 99999.' }

$root = Split-Path -Parent $PSScriptRoot
$redisCli = Join-Path $root '.tools\redis\redis-cli.exe'
$outputDir = Join-Path $root 'target\load-test'
$usersFile = Join-Path $outputDir 'users.csv'
if (-not (Test-Path $redisCli)) { throw "Redis CLI was not found: $redisCli" }
New-Item -ItemType Directory -Force -Path $outputDir | Out-Null

Set-Content -Path $usersFile -Value $null -Encoding UTF8
for ($index = 1; $index -le $Count; $index++) {
    $phone = '138' + $index.ToString('00000000')
    & $redisCli -h $RedisHost -p $RedisPort SET "login:code:$phone" $Code EX 600 | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "Unable to seed login code for $phone" }
    "$phone,$Code" | Add-Content -Path $usersFile -Encoding UTF8
}

Write-Host "Prepared $Count simulated users in $usersFile"
Write-Host 'Run JMeter with -JusersCsv=target/load-test/users.csv and use every account before the 10-minute code TTL expires.'
