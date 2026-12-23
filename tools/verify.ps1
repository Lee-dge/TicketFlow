# PowerShell 7. Use a dedicated Compose project with fresh volumes.
param([string]$Project="tfbench", [switch]$Recovery)
$ErrorActionPreference="Stop"
Set-Location "$PSScriptRoot/.."
function Invoke-Stack {
    docker compose -p $Project @args
    if ($LASTEXITCODE) { throw "Compose command failed: $args" }
}
function Read-Database([string]$sql) {
    Invoke-Stack exec -T mysql mysql -utickets -pdemo-pass -N -B tickets -e $sql
}
function Wait-Gateway {
    for ($i=0;$i -lt 90;$i++) {
        try {
            if ((Invoke-RestMethod "$base/events/1" -TimeoutSec 3).event -eq 1) {return}
        } catch {}
        Start-Sleep 1
    }
    throw "Gateway unavailable"
}
function Invoke-Load {
    java -cp $classes Load @args
    if ($LASTEXITCODE) {throw "Load failed"}
}
$base="http://127.0.0.1:8080"
$classes=Join-Path ([IO.Path]::GetTempPath()) ("ticketflow-"+[guid]::NewGuid())
javac -encoding UTF-8 -d $classes tools/Load.java
if ($LASTEXITCODE) {throw "JDK required"}
if ((Read-Database "SELECT COUNT(*) FROM orders") -ne '0') {throw "Use a fresh test project"}
$old=$env:CATALOG_CACHE
try {
    foreach ($setting in "false","true") {
        $env:CATALOG_CACHE=$setting
        "CACHE=$setting"
        Invoke-Stack up -d --no-deps --no-build --force-recreate gateway
        Wait-Gateway
        Invoke-Load read 1500 32
        1..3 | ForEach-Object {Invoke-Load read 5000 32}
    }
} finally { $env:CATALOG_CACHE=$old }
Invoke-Stack exec -T redis redis-cli GET catalog:1
$warm=Invoke-RestMethod -Method Post "$base/events/2/orders?buyer=42"
Start-Sleep 2
Invoke-Load buy 2000 32 10000
$buyer=Read-Database "SELECT MIN(buyer) FROM orders WHERE event_id=1"
Start-Sleep 2
Invoke-Load repeat 100 16 $buyer
for ($i=0;$i -lt 60;$i++) {
    $counts=Read-Database "SELECT CONCAT_WS(',',remaining,COUNT(*),COUNT(DISTINCT buyer),COUNT(DISTINCT ticket_code),SUM(state='CONFIRMED')) FROM orders JOIN events ON event_id=events.id WHERE event_id=1 GROUP BY remaining"
    if ($counts -eq '0,1000,1000,1000,1000') {break}
    Start-Sleep 1
}
"remaining,orders,buyers,tickets,confirmed=$counts"
if ($counts -ne '0,1000,1000,1000,1000') {throw "Inventory or confirmation mismatch"}
if ($Recovery) {
    try {
        Invoke-Stack stop kafka
        $r=Invoke-RestMethod -Method Post "$base/events/2/orders?buyer=43"
        $url="$base/orders/$($r.orderId)"
        Start-Sleep 2
        $state=(Invoke-RestMethod $url).state
        $pending=Read-Database "SELECT COUNT(*) FROM outbox WHERE order_id='$($r.orderId)'"
        "offline=$state outbox=$pending"
        if ($state -ne 'PENDING' -or $pending -ne '1') {throw "Missing pending event"}
    } finally {Invoke-Stack start kafka}
    for ($i=0;$i -lt 150;$i++) {
        Start-Sleep 1
        $receipt=Invoke-RestMethod $url
        if ($receipt.state -eq 'CONFIRMED' -and $receipt.ticketCode) {break}
    }
    $pending=Read-Database "SELECT COUNT(*) FROM outbox"
    "online=$($receipt.state) outbox=$pending"
    if (!$receipt.ticketCode -or $pending -ne '0') {throw "Recovery failed"}
}
