// ========================================================
// UK ROAD SAFETY PIPELINE
// Azure Infrastructure as Code - Bicep
// ========================================================

targetScope = 'resourceGroup'

// ========================================================
// 1. Parameters
// ========================================================

@description('Existing Azure Storage Account name')
param storageAccountName string = 'stroadsafetydev01'

@description('Azure region')
param location string = 'uksouth'

@description('ADLS Gen2 filesystem/container name')
param containerName string = 'road-safety'

// ========================================================
// 2. Storage Account
// ========================================================

// Create only if it does not already exist.
// This protects the existing storage account and its data.

@onlyIfNotExists()
resource storageAccount 'Microsoft.Storage/storageAccounts@2026-09-01' = {
  name: storageAccountName
  location: location

  sku: {
    name: 'Standard_LRS'
  }

  kind: 'StorageV2'

  tags: {
    Project: 'RoadSafety'
    Environment: 'Development'
    Owner: 'PersonalLab'
  }

  properties: {
    accessTier: 'Hot'

    allowBlobPublicAccess: false
    allowCrossTenantReplication: false
    allowSharedKeyAccess: true

    defaultToOAuthAuthentication: false

    isHnsEnabled: true
    isSftpEnabled: false

    minimumTlsVersion: 'TLS1_2'
    publicNetworkAccess: 'Enabled'
    supportsHttpsTrafficOnly: true

    networkAcls: {
      defaultAction: 'Allow'
    }

    encryption: {
      keySource: 'Microsoft.Storage'
      requireInfrastructureEncryption: false

      services: {
        blob: {
          enabled: true
          keyType: 'Account'
        }

        file: {
          enabled: true
          keyType: 'Account'
        }
      }
    }
  }
}

// ========================================================
// 3. Blob Service
// ========================================================

// Configure seven-day recovery policies if missing.

@onlyIfNotExists()
resource blobService 'Microsoft.Storage/storageAccounts/blobServices@2026-09-01' = {
  parent: storageAccount
  name: 'default'

  properties: {
    deleteRetentionPolicy: {
      enabled: true
      days: 7
      allowPermanentDelete: false
    }

    containerDeleteRetentionPolicy: {
      enabled: true
      days: 7
    }
  }
}

// ========================================================
// 4. ADLS Gen2 Filesystem
// ========================================================

// Create the private road-safety filesystem if missing.

@onlyIfNotExists()
resource roadSafetyContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2026-09-01' = {
  parent: blobService
  name: containerName

  properties: {
    publicAccess: 'None'
  }
}

// ========================================================
// 5. Outputs
// ========================================================

output storageAccountId string = storageAccount.id

output containerId string = roadSafetyContainer.id

output filesystemName string = roadSafetyContainer.name