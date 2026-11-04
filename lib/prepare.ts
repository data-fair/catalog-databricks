import type { DatabricksConfig } from '#types'
import type { PrepareContext } from '@data-fair/types-catalogs'
import type { DatabricksCapabilities } from './capabilities.ts'
import { MASKED_SECRET, databricksClient } from './connection.ts'

type SecretKey = 'token' | 'clientSecret'

export default async ({ catalogConfig, secrets }: PrepareContext<DatabricksConfig, DatabricksCapabilities>) => {
  // move a secret from the config to the catalog secrets, and mask it in the config
  const storeSecret = (key: SecretKey) => {
    const value = catalogConfig[key]
    if (value === '') {
      delete secrets[key]
    } else if (value && value !== MASKED_SECRET) {
      secrets[key] = value
      catalogConfig[key] = MASKED_SECRET
    }
  }
  // forget the secret of the authentication method not used
  const dropSecret = (key: SecretKey) => {
    delete secrets[key]
    delete catalogConfig[key]
  }

  if (catalogConfig.authMethod === 'oauth') {
    dropSecret('token')
    storeSecret('clientSecret')
  } else {
    dropSecret('clientSecret')
    delete catalogConfig.clientId
    storeSecret('token')
  }

  // Check the token, the catalog and the warehouse without running a query, so that
  // saving a catalog does not start a warehouse.
  try {
    const client = databricksClient(catalogConfig, secrets)
    await client.get(
      catalogConfig.catalog ? `/api/2.1/unity-catalog/catalogs/${encodeURIComponent(catalogConfig.catalog)}` : '/api/2.1/unity-catalog/catalogs',
      catalogConfig.catalog ? undefined : { max_results: '1' }
    )
    await client.get(`/api/2.0/sql/warehouses/${encodeURIComponent(catalogConfig.warehouseId)}`)
  } catch (error) {
    console.error('Connection test failed:', error)
    throw new Error('Connection test failed: ' + (error as Error).message, { cause: error })
  }

  return {
    catalogConfig,
    secrets
  }
}
