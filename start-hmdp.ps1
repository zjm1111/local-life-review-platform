param(
    [switch]$Build
)

$ErrorActionPreference = 'Stop'
$projectRoot = $PSScriptRoot
$maven = Join-Path $projectRoot '.tools\apache-maven-3.9.9\bin\mvn.cmd'
$redisServer = Join-Path $projectRoot '.tools\redis\redis-server.exe'
$redisCli = Join-Path $projectRoot '.tools\redis\redis-cli.exe'
$jar = Join-Path $projectRoot 'target\hm-dianping-reliable.jar'
$java = (Get-Command java.exe -ErrorAction Stop).Source
$nginxSource = 'E:\' + [char]0x6C42 + [char]0x804C + '\' + [char]0x9879 + [char]0x76EE + '\nginx-1.18.0'
$nginxRoot = 'C:\tmp\nginx-hmdp'

function Test-Port([int]$Port) {
    $client = New-Object System.Net.Sockets.TcpClient
    try {
        $client.Connect('127.0.0.1', $Port)
        return $true
    } catch {
        return $false
    } finally {
        $client.Dispose()
    }
}

if (-not (Test-Path $redisServer)) { throw "Redis was not found: $redisServer" }
if (-not (Test-Path $maven)) { throw "Maven was not found: $maven" }

if (-not (Test-Port 6379)) {
    Start-Process -FilePath $redisServer -ArgumentList '--port', '6379' -WorkingDirectory (Split-Path $redisServer) -WindowStyle Hidden
    Start-Sleep -Seconds 1
}
& $redisCli -p 6379 PING | Out-Null

if ((& $redisCli -p 6379 EXISTS 'seckill:stock:2') -eq '0') {
    & $redisCli -p 6379 SET 'seckill:stock:2' 100 | Out-Null
}

if (-not (Test-Port 9092)) {
    docker compose -f (Join-Path $projectRoot 'deploy\kafka\docker-compose.yml') up -d
    if ($LASTEXITCODE -ne 0) { throw 'Kafka Docker Compose startup failed.' }
    for ($attempt = 0; $attempt -lt 20 -and -not (Test-Port 9092); $attempt++) { Start-Sleep -Seconds 1 }
}
if (-not (Test-Port 9092)) { throw 'Kafka did not start on port 9092.' }

if ($Build -or -not (Test-Path $jar)) {
    & $maven -DskipTests package
    if ($LASTEXITCODE -ne 0) { throw 'Maven build failed.' }
}

if (-not (Test-Port 8081)) {
    $log = Join-Path $projectRoot 'target\hmdp.log'
    $errorLog = Join-Path $projectRoot 'target\hmdp-error.log'
    Start-Process -FilePath $java -ArgumentList '-jar', $jar, '--spring.profiles.active=local' -WorkingDirectory $projectRoot -RedirectStandardOutput $log -RedirectStandardError $errorLog -WindowStyle Hidden
    Start-Sleep -Seconds 3
}

if (-not (Test-Path $nginxRoot)) {
    Copy-Item -LiteralPath $nginxSource -Destination $nginxRoot -Recurse
}
if (-not (Test-Port 8080)) {
    Start-Process -FilePath (Join-Path $nginxRoot 'nginx.exe') -WorkingDirectory $nginxRoot -WindowStyle Hidden
    Start-Sleep -Seconds 1
}

if (-not (Test-Port 8081)) { throw 'Backend did not start on port 8081. Check target\hmdp-error.log.' }
if (-not (Test-Port 8080)) { throw 'Nginx did not start on port 8080.' }
Write-Host 'HM Dianping is running at http://localhost:8080'
