// ========================================================
// UK ROAD SAFETY PIPELINE
// Master Azure Infrastructure Template
// ========================================================

targetScope = 'resourceGroup'

// ========================================================
// 1. Parameters
// ========================================================

@description('Azure region')
param location string = 'uksouth'

@description('Existing Azure Storage Account name')
param storageAccountName string = 'stroadsafetydev01'

@description('ADLS Gen2 filesystem/container name')
param containerName string = 'road-safety'

@description('Existing Container Apps environment name')
param environmentName string = 'cae-road-safety-dev'

@description('Container image to deploy')
param containerImage string = 'ghcr.io/mabdalla-dev/uk-road-safety-pipeline:latest'

@description('GitHub Container Registry username')
param ghcrUsername string = 'mabdalla-dev'

@secure()
@description('GitHub Container Registry access token')
param ghcrToken string

// ========================================================
// 2. Core Infrastructure
// ========================================================

module coreInfrastructure './main-managed.bicep' = {
  name: 'road-safety-core-infrastructure'

  params: {
    location: location
    storageAccountName: storageAccountName
    containerName: containerName
  }
}

// ========================================================
// 3. Compute Infrastructure
// ========================================================

module computeInfrastructure './compute.bicep' = {
  name: 'road-safety-compute-infrastructure'

  params: {
    location: location
    environmentName: environmentName
    containerImage: containerImage
    ghcrUsername: ghcrUsername
    ghcrToken: ghcrToken
  }
}

// ========================================================
// 4. Outputs
// ========================================================

output storageAccountId string = coreInfrastructure.outputs.storageAccountId

output containerId string = coreInfrastructure.outputs.containerId

output logAnalyticsWorkspaceId string = coreInfrastructure.outputs.logAnalyticsWorkspaceId

output failedStorageRequestsAlertId string = coreInfrastructure.outputs.failedStorageRequestsAlertId

output sparkJobId string = computeInfrastructure.outputs.jobId

output sparkJobPrincipalId string = computeInfrastructure.outputs.jobPrincipalId

output deployedContainerImage string = computeInfrastructure.outputs.jobImage
