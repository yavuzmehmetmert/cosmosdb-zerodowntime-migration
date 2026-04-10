# Step 2: Create Target Resource Group (no Cosmos DB account — restored+moved account becomes target)
# Update the parameters below to match your environment

param(
    [string]$TARGET_SUB = "<your-target-subscription-id>",
    [string]$RG = "rg-cosmos-mig-tgt",
    [string]$LOCATION = "germanywestcentral"
)

Write-Host "=== Step 2: Target Resource Group Setup ===" -ForegroundColor Cyan

# Set subscription
Write-Host "`n[1/2] Setting subscription to $TARGET_SUB..."
az account set --subscription $TARGET_SUB

# Create resource group
Write-Host "`n[2/2] Creating resource group: $RG..."
az group create `
    --name $RG `
    --location $LOCATION `
    --output none

Write-Host "`n=== Target RG Ready ===" -ForegroundColor Green
Write-Host "The restored+moved Cosmos DB account will be placed here during migration."
