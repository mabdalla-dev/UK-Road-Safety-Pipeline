// ========================================================
// UK ROAD SAFETY PIPELINE
// Azure Infrastructure as Code - Bicep
// Managed Infrastructure Template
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

    staticWebsite: {
      enabled: false
    }
  }
}

// ========================================================
// 4. ADLS Gen2 Filesystem
// ========================================================

resource roadSafetyContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2026-09-01' = {
  parent: blobService
  name: containerName

  properties: {
    publicAccess: 'None'
    defaultEncryptionScope: '$account-encryption-key'
    denyEncryptionScopeOverride: false
  }
}

// ========================================================
// 5. Log Analytics Workspace
// ========================================================

resource logAnalyticsWorkspace 'Microsoft.OperationalInsights/workspaces@2026-03-01' = {
  name: 'law-roadsafety-dev'
  location: location

  tags: {
    Project: 'RoadSafety'
    Environment: 'Development'
    Owner: 'PersonalLab'
  }

  properties: {
    features: {
      enableLogAccessUsingOnlyResourcePermissions: true
    }

    publicNetworkAccessForIngestion: 'Enabled'
    publicNetworkAccessForQuery: 'Enabled'

    retentionInDays: 30

    sku: {
      name: 'PerGB2018'
    }

    workspaceCapping: {
      dailyQuotaGb: -1
    }
  }
}

// ========================================================
// 6. Storage Blob Diagnostic Settings
// ========================================================

resource blobDiagnosticSetting 'Microsoft.Insights/diagnosticSettings@2021-05-01-preview' = {
  name: 'diag-blob-to-log-analytics'

  scope: blobService

  properties: {
    workspaceId: logAnalyticsWorkspace.id

    logAnalyticsDestinationType: 'Dedicated'

    logs: [
      {
        category: 'StorageRead'
        enabled: true
        retentionPolicy: {
          days: 0
          enabled: false
        }
      }
      {
        category: 'StorageWrite'
        enabled: true
        retentionPolicy: {
          days: 0
          enabled: false
        }
      }
      {
        category: 'StorageDelete'
        enabled: true
        retentionPolicy: {
          days: 0
          enabled: false
        }
      }
    ]

    metrics: [
      {
        category: 'Transaction'
        enabled: true
        retentionPolicy: {
          days: 0
          enabled: false
        }
      }
      {
        category: 'Capacity'
        enabled: false
        retentionPolicy: {
          days: 0
          enabled: false
        }
      }
    ]
  }
}

// ========================================================
// 7. Failed Storage Requests Alert
// ========================================================

resource failedStorageRequestsAlert 'Microsoft.Insights/scheduledQueryRules@2026-03-01' = {
  name: 'alert-storage-failed-requests'
  location: location
  kind: 'LogAlert'

  identity: {
    type: 'SystemAssigned'
  }

  tags: {
    Project: 'RoadSafety'
    Environment: 'Development'
    Owner: 'PersonalLab'
  }

  properties: {
    displayName: 'Road Safety - Failed Blob Storage Requests'

    description: 'Detects Blob Storage requests returning HTTP status codes of 400 or higher.'

    severity: 3
    enabled: true

    evaluationFrequency: 'PT15M'
    windowSize: 'PT15M'

    scopes: [
      logAnalyticsWorkspace.id
    ]

    autoMitigate: true
    skipQueryValidation: false

    criteria: {
      allOf: [
        {
          query: '''
            StorageBlobLogs
            | where toint(StatusCode) >= 400
          '''

          timeAggregation: 'Count'
          operator: 'GreaterThan'
          threshold: 0

          failingPeriods: {
            numberOfEvaluationPeriods: 1
            minFailingPeriodsToAlert: 1
          }
        }
      ]
    }
  }
}

// ========================================================
// 8. Outputs
// ========================================================

output storageAccountId string = storageAccount.id

output containerId string = roadSafetyContainer.id

output filesystemName string = roadSafetyContainer.name

output logAnalyticsWorkspaceId string = logAnalyticsWorkspace.id

output diagnosticSettingId string = blobDiagnosticSetting.id

output failedStorageRequestsAlertId string = failedStorageRequestsAlert.id

output failedStorageRequestsAlertPrincipalId string = failedStorageRequestsAlert.identity.principalId
