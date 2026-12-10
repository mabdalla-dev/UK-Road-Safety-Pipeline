// ========================================================
// UK ROAD SAFETY PIPELINE
// Azure Infrastructure as Code - Container Apps Compute
// ========================================================

targetScope = 'resourceGroup'

// ========================================================
// 1. Parameters
// ========================================================

@description('Azure region')
param location string = 'uksouth'

@description('Existing Container Apps environment name')
param environmentName string = 'cae-road-safety-dev'

@description('Container image to deploy')
param containerImage string = 'ghcr.io/mabdalla-dev/uk-road-safety-pipeline:latest'

@description('GitHub Container Registry username')
param ghcrUsername string = 'mabdalla-dev'

@secure()
@description('GitHub Container Registry personal access token with read:packages permission')
param ghcrToken string

// ========================================================
// 2. Existing Container Apps Environment
// ========================================================

resource containerAppsEnvironment 'Microsoft.App/managedEnvironments@2025-01-01' existing = {
  name: environmentName
}

// ========================================================
// 3. Azure Container Apps Job
// ========================================================

resource roadSafetySparkJob 'Microsoft.App/jobs@2026-01-01' = {
  name: 'job-road-safety-spark'
  location: location

  identity: {
    type: 'SystemAssigned'
  }

  properties: {
    environmentId: containerAppsEnvironment.id

    configuration: {
      triggerType: 'Manual'

      manualTriggerConfig: {
        parallelism: 1
        replicaCompletionCount: 1
      }

      replicaRetryLimit: 0
      replicaTimeout: 1800

      secrets: [
        {
          name: 'ghcrio-mabdalla-dev'
          value: ghcrToken
        }
      ]

      registries: [
        {
          server: 'ghcr.io'
          username: ghcrUsername
          passwordSecretRef: 'ghcrio-mabdalla-dev'
        }
      ]
    }

    template: {
      containers: [
        {
          name: 'job-road-safety-spark'
          image: containerImage

          resources: {
            cpu: 2
            memory: '4Gi'
          }
        }
      ]
    }
  }
}

// ========================================================
// 4. Outputs
// ========================================================

output jobId string = roadSafetySparkJob.id

output jobPrincipalId string = roadSafetySparkJob.identity.principalId

output jobImage string = containerImage
