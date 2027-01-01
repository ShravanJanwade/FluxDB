// FluxDB on Azure Container Apps.
//
// Deployed by .github/workflows/deploy-azure.yml on every push to master. The
// shared environment, the storage account and the deployment identity are created
// once by deploy/azure/setup.sh; this template owns the app and the blob container
// its data archives are kept in.
//
// Cost model: the app scales to zero when nobody has used it for a while and is
// billed nothing while it is at zero; the next visit starts it again. In an express
// environment that takes a few seconds and the app goes back to sleep after about
// five idle minutes. A standard environment needs about 20 seconds and waits
// idleShutdownSeconds; during the optional warm-up window after the first deploy, a
// cron rule holds one replica running there whether or not anyone is visiting.

@description('Container image to run, for example ghcr.io/owner/fluxdb:<commit sha>.')
param image string

@description('Name of the existing Container Apps environment.')
param environmentName string

@description('Region of that environment; the app must be in the same one.')
param location string = resourceGroup().location

@description('Name of the container app; also the first label of its public hostname.')
param appName string = 'fluxdb'

@description('Mode of that environment. Express wakes apps faster and accepts fewer settings.')
param environmentMode string = 'WorkloadProfiles'

@description('Storage account that holds the data archives, created by setup.sh.')
param storageAccountName string

@description('Blob container for the archives; created here.')
param archiveContainer string = 'fluxdb-data'

@description('When the signed URL the app reads and writes its archives with expires. Every deploy issues a new one.')
param archiveAccessUntil string = dateTimeAdd(utcNow('yyyy-MM-ddTHH:mm:ssZ'), 'P3Y', 'yyyy-MM-ddTHH:mm:ssZ')

@description('Seconds without a request before the app scales to zero. An express environment decides this itself.')
@minValue(300)
param idleShutdownSeconds int = 1800

@description('Tags the subscription\'s policies require, set by setup.sh as the AZURE_TAGS repository variable.')
param tags object = {}

@description('Warm-up window, as UTC cron expressions "minute hour day month *". Empty once it has passed, and not used in an express environment.')
param warmupCronStart string = ''
param warmupCronEnd string = ''

@description('Warm-up window as ISO timestamps, recorded as tags so later deploys keep the same window.')
param warmupFrom string = ''
param warmupUntil string = ''

@secure()
@description('Administration token for /api/v1. At least 32 characters.')
param fluxdbToken string

@secure()
@description('Signs OAuth state and cookies.')
param sessionSecret string

@secure()
@description('Optional Postgres URL for accounts and projects. Empty keeps them in SQLite inside the archived data directory.')
param databaseUrl string = ''

@description('Optional GitHub OAuth app. Callback: <app URL>/api/cloud/auth/github/callback')
param githubClientId string = ''

@secure()
param githubClientSecret string = ''

@secure()
param geminiApiKey string = ''

param geminiModel string = 'gemini-2.5-flash'

resource environment 'Microsoft.App/managedEnvironments@2025-01-01' existing = {
  name: environmentName
}

resource storage 'Microsoft.Storage/storageAccounts@2023-05-01' existing = {
  name: storageAccountName

  resource blobs 'blobServices' existing = {
    name: 'default'

    resource archives 'containers' = {
      name: archiveContainer
      properties: {
        publicAccess: 'None'
      }
    }
  }
}

// Opens this one container to the app, for reading and replacing blobs in it.
var archiveAccess = storage.listServiceSas('2023-05-01', {
  canonicalizedResource: '/blob/${storageAccountName}/${archiveContainer}'
  signedResource: 'c'
  signedPermission: 'rcw'
  signedProtocol: 'https'
  signedExpiry: archiveAccessUntil
  keyToSign: 'key1'
}).serviceSasToken

var express = toLower(environmentMode) == 'express'

// Known before the app exists, so PUBLIC_BASE_URL is right on the first deploy.
var origin = 'https://${appName}.${environment.properties.defaultDomain}'
var githubOAuth = !empty(githubClientId) && !empty(githubClientSecret)

var secrets = concat(
  [
    { name: 'fluxdb-token', value: fluxdbToken }
    { name: 'session-secret', value: sessionSecret }
    {
      name: 'archive-url'
      value: '${storage.properties.primaryEndpoints.blob}${archiveContainer}?${archiveAccess}'
    }
  ],
  empty(databaseUrl) ? [] : [{ name: 'database-url', value: databaseUrl }],
  githubOAuth ? [{ name: 'github-client-secret', value: githubClientSecret }] : [],
  empty(geminiApiKey) ? [] : [{ name: 'gemini-api-key', value: geminiApiKey }]
)

var settings = concat(
  [
    { name: 'FLUXDB_ADDR', value: '0.0.0.0:8086' }
    // Local disk, which is empty on every start. fluxdb-persist (persist-datadir.sh)
    // restores it from Blob Storage and archives it back.
    { name: 'FLUXDB_DATA_DIR', value: '/app/data' }
    { name: 'FLUXDB_STATIC_DIR', value: '/app/web' }
    { name: 'PERSIST_URL', secretRef: 'archive-url' }
    { name: 'PUBLIC_BASE_URL', value: origin }
    { name: 'FLUXDB_TOKEN', secretRef: 'fluxdb-token' }
    { name: 'FLUXDB_SESSION_SECRET', secretRef: 'session-secret' }
    { name: 'GEMINI_MODEL', value: geminiModel }
  ],
  empty(databaseUrl) ? [] : [{ name: 'DATABASE_URL', secretRef: 'database-url' }],
  githubOAuth
    ? [
        { name: 'GITHUB_CLIENT_ID', value: githubClientId }
        { name: 'GITHUB_CLIENT_SECRET', secretRef: 'github-client-secret' }
      ]
    : [],
  empty(geminiApiKey) ? [] : [{ name: 'GEMINI_API_KEY', secretRef: 'gemini-api-key' }]
)

var warmupRules = express || empty(warmupCronStart)
  ? []
  : [
      {
        name: 'warm-up'
        custom: {
          type: 'cron'
          metadata: {
            timezone: 'Etc/UTC'
            start: warmupCronStart
            end: warmupCronEnd
            desiredReplicas: '1'
          }
        }
      }
    ]

resource app 'Microsoft.App/containerApps@2025-01-01' = {
  name: appName
  location: location
  tags: union(
    tags,
    { project: 'fluxdb' },
    empty(warmupUntil) ? {} : { 'warmup-from': warmupFrom, 'warmup-until': warmupUntil }
  )
  dependsOn: [
    storage::blobs::archives
  ]
  properties: {
    environmentId: environment.id
    // A standard environment's only profile: per-second billing, scale to zero.
    ...(express ? {} : { workloadProfileName: 'Consumption' })
    configuration: {
      activeRevisionsMode: 'Single'
      ...(express ? {} : { maxInactiveRevisions: 3 })
      ingress: {
        external: true
        targetPort: 8086
        transport: 'auto'
        allowInsecure: false
      }
      secrets: secrets
    }
    template: {
      containers: [
        {
          name: 'fluxdb'
          image: image
          resources: {
            cpu: json('0.25')
            memory: '0.5Gi'
          }
          env: settings
          probes: [
            {
              // The server listens once its data is restored and open. Looking
              // every second lets a waiting visitor in as soon as it does; these
              // are the values Azure uses by default.
              type: 'Startup'
              tcpSocket: {
                port: 8086
              }
              initialDelaySeconds: 1
              periodSeconds: 1
              timeoutSeconds: 3
              failureThreshold: 240
            }
            {
              type: 'Readiness'
              httpGet: {
                path: '/health'
                port: 8086
              }
              periodSeconds: 2
              timeoutSeconds: 3
              failureThreshold: 5
            }
            {
              type: 'Liveness'
              httpGet: {
                path: '/health'
                port: 8086
              }
              periodSeconds: 30
              timeoutSeconds: 5
              failureThreshold: 3
            }
          ]
        }
      ]
      scale: {
        // One replica at most: a data directory has a single owner.
        minReplicas: 0
        maxReplicas: 1
        ...(express ? {} : { cooldownPeriod: idleShutdownSeconds, pollingInterval: 30 })
        rules: concat(
          [
            {
              name: 'http'
              http: {
                metadata: {
                  concurrentRequests: '50'
                }
              }
            }
          ],
          warmupRules
        )
      }
    }
  }
}

output url string = origin
output latestRevision string = app.properties.latestRevisionName
