param([switch]$RunTests, [switch]$RunBenchmarks)
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $MyInvocation.MyCommand.Path
$out = Join-Path $root "build\classes"
$tout = Join-Path $root "build\test-classes"
$jar = Join-Path $root "nanogate.jar"
if (Test-Path $out) { Remove-Item $out -Recurse -Force }
if (Test-Path $tout) { Remove-Item $tout -Recurse -Force }
New-Item -ItemType Directory -Force -Path $out, $tout | Out-Null

$src = Get-ChildItem (Join-Path $root "src") -Recurse -Filter "*.java" | ForEach-Object { $_.FullName }
& javac -encoding UTF-8 --release 21 -d $out $src
if ($LASTEXITCODE -ne 0) { throw "javac main failed" }
& jar --create --file $jar --main-class com.yunmmal.nanogate.Main -C $out .
if ($LASTEXITCODE -ne 0) { throw "jar failed" }
Write-Host "Build succeeded: $jar ($((Get-Item $jar).Length) bytes)" -ForegroundColor Green

if ($RunTests) {
    $tsrc = Get-ChildItem (Join-Path $root "tests") -Recurse -Filter "*.java" | ForEach-Object { $_.FullName }
    & javac -encoding UTF-8 --release 21 -cp $out -d $tout $tsrc
    if ($LASTEXITCODE -ne 0) { throw "javac tests failed" }
    & java -cp "$out;$tout" com.yunmmal.nanogate.tests.NanoGateTests
    if ($LASTEXITCODE -ne 0) { throw "NanoGateTests failed" }
    & java -cp "$out;$tout" com.yunmmal.nanogate.tests.LogiKvTests
    if ($LASTEXITCODE -ne 0) { throw "LogiKvTests failed" }
}
if ($RunBenchmarks) {
    & java -jar $jar benchmark --requests 2400 --concurrency 16 --kv-ops 20000
    if ($LASTEXITCODE -ne 0) { throw "benchmark failed" }
}
