# One-click PowerShell script to push v4 (Planetary 4-Layer Engine + DuckDB-WASM Live Web App + Auto GitHub Pages)
param(
  [string]$Repo = "youssef-m-zayed/global-opportunities-wiki-engine",
  [string]$HfToken = "",
  [string]$HfDatasetRepo = ""
)

$env:Path += ";C:\Program Files\GitHub CLI\"
$RepoUrl = "https://github.com/$Repo.git"

if (-not (Test-Path ".git")) {
  git init -b main
  git remote add origin $RepoUrl
}
git add .
git commit -m "feat(v4): Planetary 4-Layer Lakehouse + DuckDB-WASM Interactive World Map Web App + Auto GitHub Pages"
git push -u origin main --force

# Enable GitHub Pages (GitHub Actions source) automatically
gh api -X POST "repos/$Repo/pages" -f build_type="workflow" 2>$null

# Optionally set Hugging Face Secrets for unlimited $0 Parquet storage
if ($HfToken -ne "" -and $HfDatasetRepo -ne "") {
  gh secret set HF_TOKEN -R $Repo --body $HfToken
  gh secret set HF_DATASET_REPO -R $Repo --body $HfDatasetRepo
  Write-Host "Configured Hugging Face Datasets Secrets!" -ForegroundColor Cyan
}

gh workflow run planetary_ingest_24x7.yml -R $Repo
Write-Host "DONE! Planetary Engine v4 + Live Web App deployed!" -ForegroundColor Green
Write-Host "Live Site URL (ready after workflow completes): https://youssef-m-zayed.github.io/global-opportunities-wiki-engine/" -ForegroundColor Yellow
