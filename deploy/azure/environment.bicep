// ============================================================
// The shared Container Apps environment
// ============================================================
// Created once by setup.sh and shared with CodeLens. An express
// environment wakes a sleeping app in a few seconds, where a
// standard (workload profiles) one takes about twenty, and costs
// the same. It offers fewer features: no mounted file shares, no
// cron scale rules, no custom domains. Neither app needs them.
//
// No log destination is configured, so nothing is stored in, or
// billed by, Log Analytics; logs are streamed on demand instead.
// ============================================================

param name string
param location string
param tags object = {}

@allowed([
  'Express'
  'WorkloadProfiles'
])
param mode string = 'Express'

resource environment 'Microsoft.App/managedEnvironments@2026-07-01' = {
  name: name
  location: location
  tags: tags
  properties: {
    environmentMode: mode
    ...(mode == 'Express'
      ? {}
      : {
          workloadProfiles: [
            {
              name: 'Consumption'
              workloadProfileType: 'Consumption'
            }
          ]
        })
  }
}

output id string = environment.id
output environmentMode string = environment.properties.environmentMode
