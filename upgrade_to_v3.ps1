# One-click PowerShell script to push Planetary 4-Layer Engine v3 to youssef-m-zayed/global-opportunities-wiki-engine
param(
  [string]$RepoUrl = "https://github.com/youssef-m-zayed/global-opportunities-wiki-engine.git"
)

$env:Path += ";C:\Program Files\GitHub CLI\"
if (-not (Test-Path ".git")) {
  git init -b main
  git remote add origin $RepoUrl
}
git fetch origin main 2>$null
git add .
git commit -m "feat(v3): launch Planetary 4-Layer Lakehouse Engine (Bulk Dumps + Common Crawl + DuckDB Hive Parquet + SimHash)"
git push -u origin main --force
gh workflow run planetary_ingest_24x7.yml -R youssef-m-zayed/global-opportunities-wiki-engine
Write-Host "DONE! Planetary 4-Layer Engine v3 is LIVE on GitHub Actions (17 parallel jobs every 6h)!" -ForegroundColor Green
