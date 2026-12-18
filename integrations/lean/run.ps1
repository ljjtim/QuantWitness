param(
 [Parameter(Mandatory=$true)][string]$FromPackage,
 [Parameter(Mandatory=$true)][string]$CatalogLock,
 [string]$DataDb,
 [string]$InputSnapshotManifest,
 [string]$MinuteRoot,
 [Parameter(Mandatory=$true)][string]$Output,
 [string]$LeanHome,
 [string]$DownloadCache,
 [string]$NugetCache,
 [switch]$RefreshPackage,
 [switch]$PersistInputs,
 [switch]$StrictAudit
)
$ErrorActionPreference='Stop'
if((!!$DataDb) -eq (!!$InputSnapshotManifest)) {
 throw '必须且只能提供 DataDb 或 InputSnapshotManifest'
}
$Output=[IO.Path]::GetFullPath($Output)
if(Test-Path -LiteralPath $Output) { throw '输出目录必须不存在' }
if(!$LeanHome) { $LeanHome=$Output+'-installation' }
if(!(Test-Path -LiteralPath $LeanHome)) {
 & (Join-Path $PSScriptRoot 'install.ps1') -LeanHome $LeanHome -FromPackage $FromPackage -DownloadCache $DownloadCache -NugetCache $NugetCache 1>$null
}
$python=Join-Path $LeanHome 'python-env/Scripts/python.exe'
$env:PYTHONDONTWRITEBYTECODE='1'
Remove-Item Env:PYTHONPATH,Env:PYTHONHOME -ErrorAction SilentlyContinue
$syncArguments=@('--lean-home',$LeanHome)
if($RefreshPackage) { $syncArguments+='--force-package' }
if($NugetCache) { $syncArguments+=@('--nuget-cache',$NugetCache) }
& $python -B -X utf8 (Join-Path $PSScriptRoot 'sync_installation.py') @syncArguments 1>$null
if($LASTEXITCODE -ne 0) { throw 'LEAN源码同步失败，未启动研究' }
$runArguments=@('--from-package',$FromPackage,'--lean-home',$LeanHome,'--catalog-lock',$CatalogLock,'--output',$Output,'--refresh-runtime')
if($DataDb) { $runArguments+=@('--data-db',$DataDb) }
else { $runArguments+=@('--input-snapshot-manifest',$InputSnapshotManifest) }
if($MinuteRoot) { $runArguments+=@('--minute-root',$MinuteRoot) }
if($PersistInputs) { $runArguments+='--persist-inputs' }
$previousStrictAudit=$env:QUANTWITNESS_STRICT_AUDIT
try {
 if($StrictAudit) { $env:QUANTWITNESS_STRICT_AUDIT='1' }
 & $python -B -X utf8 (Join-Path $PSScriptRoot 'accept.py') @runArguments 1>$null
 $exitCode=$LASTEXITCODE
 $record=Join-Path $Output 'acceptance-timing.json'
 if(Test-Path -LiteralPath $record) {
  Write-Output ([IO.File]::ReadAllText($record))
 } elseif($exitCode -eq 0) {
  throw 'LEAN 未交付验收记录'
 }
 if($exitCode -ne 0) { throw "正式验收失败，见 $record" }
} finally {
 $env:QUANTWITNESS_STRICT_AUDIT=$previousStrictAudit
}
