# Step 1: Create Source Cosmos DB (MongoDB API) with Continuous Backup
# Update the parameters below to match your environment

param(
    [string]$SOURCE_SUB = "<your-source-subscription-id>",
    [string]$RG = "rg-cosmos-mig-src",
    [string]$ACCOUNT = "cosmos-src-demo",
    [string]$LOCATION = "germanywestcentral",
    [string]$DB = "migrationdb"
)

Write-Host "=== Step 1: Source Cosmos DB Setup ===" -ForegroundColor Cyan

# Set subscription
Write-Host "`n[1/5] Setting subscription to $SOURCE_SUB..."
az account set --subscription $SOURCE_SUB

# Create resource group
Write-Host "`n[2/5] Creating resource group: $RG..."
az group create `
    --name $RG `
    --location $LOCATION `
    --output none

# Create Cosmos DB account (MongoDB API, Continuous Backup)
Write-Host "`n[3/5] Creating Cosmos DB account: $ACCOUNT (MongoDB API, Continuous Backup)..."
Write-Host "       This takes 5-10 minutes..." -ForegroundColor Yellow
az cosmosdb create `
    --name $ACCOUNT `
    --resource-group $RG `
    --kind MongoDB `
    --server-version "4.2" `
    --locations regionName=$LOCATION failoverPriority=0 isZoneRedundant=false `
    --backup-policy-type Continuous `
    --continuous-tier Continuous7Days `
    --default-consistency-level Session `
    --enable-automatic-failover false `
    --output none

# Create shared database (400 RU/s shared throughput)
Write-Host "`n[4/5] Creating database: $DB (400 RU/s shared)..."
az cosmosdb mongodb database create `
    --account-name $ACCOUNT `
    --resource-group $RG `
    --name $DB `
    --throughput 400 `
    --output none

# Create collections
Write-Host "`n[5/5] Creating collections..."

# bookings collection - shard key: bookingId
az cosmosdb mongodb collection create `
    --account-name $ACCOUNT `
    --resource-group $RG `
    --database-name $DB `
    --name bookings `
    --shard "bookingId" `
    --output none

Write-Host "       Created: bookings (shard: bookingId)"

# sessions collection - shard key: sessionId
az cosmosdb mongodb collection create `
    --account-name $ACCOUNT `
    --resource-group $RG `
    --database-name $DB `
    --name sessions `
    --shard "sessionId" `
    --output none

Write-Host "       Created: sessions (shard: sessionId)"

# Get connection string
Write-Host "`n=== Source Setup Complete ===" -ForegroundColor Green
Write-Host "Connection string:"
az cosmosdb keys list `
    --name $ACCOUNT `
    --resource-group $RG `
    --type connection-strings `
    --query "connectionStrings[0].connectionString" `
    --output tsv
