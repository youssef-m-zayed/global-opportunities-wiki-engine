# One-click PowerShell deployer for Planetary Engine v6 (Sovereign 30-Column Schema + Supabase ER + Dual Workflows)
param(
  [string]$Repo = "youssef-m-zayed/global-opportunities-wiki-engine",
  [string]$HfToken = "",
  [string]$HfDatasetRepo = "",
  [string]$OpenAlexApiKey = ""
)

$env:Path += ";C:\Program Files\GitHub CLI\"
$RepoUrl = "https://github.com/$Repo.git"

if (-not (Test-Path ".git")) {
  git init -b main
  git remote add origin $RepoUrl
}
git add .
git commit -m "feat(v6): Sovereign 30-Column Canonical Schema + Multi-Faceted Taxonomy + Supabase PostgreSQL ER + Unit Tests"
git push -u origin main --force

gh api -X PUT "repos/$Repo/pages" -f build_type="workflow" 2>$null

if ($HfToken -ne "" -and $HfDatasetRepo -ne "") {
  gh secret set HF_TOKEN -R $Repo --body $HfToken
  gh secret set HF_DATASET_REPO -R $Repo --body $HfDatasetRepo
}
if ($OpenAlexApiKey -ne "") {
  gh secret set OPENALEX_API_KEY -R $Repo --body $OpenAlexApiKey
}

gh workflow run fast_live_ingest_6h.yml -R $Repo
gh workflow run deep_planetary_backfill_daily.yml -R $Repo

Write-Host "DONE! Planetary Engine v6 (Sovereign 30-Column Lakehouse) is LIVE!" -ForegroundColor Green
Write-Host "Live Site:   https://youssef-m-zayed.github.io/global-opportunities-wiki-engine/" -ForegroundColor Yellow
Write-Host "Facets JSON: https://youssef-m-zayed.github.io/global-opportunities-wiki-engine/data/facets.json" -ForegroundColor Yellow
Write-Host "Stats JSON:  https://youssef-m-zayed.github.io/global-opportunities-wiki-engine/data/stats.json" -ForegroundColor Yellow
