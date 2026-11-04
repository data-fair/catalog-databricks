import type { DatabricksConfig } from '#types'
import type { PrepareContext } from '@data-fair/types-catalogs'
import type { DatabricksCapabilities } from './capabilities.ts'
import { databricksJson } from './connection.ts'

export default async ({ catalogConfig, secrets }: PrepareContext<DatabricksConfig, DatabricksCapabilities>) => {
  if (catalogConfig.token === '') {
    delete secrets.token
  } else if (catalogConfig.token && catalogConfig.token !== '********') {
    secrets.token = catalogConfig.token
    catalogConfig.token = '********'
  }

  // Check the token and the warehouse access without running a query, so that
  // saving a catalog does not start a warehouse.
  try {
    await databricksJson(catalogConfig, secrets, '/api/2.1/unity-catalog/catalogs?max_results=1')
    await databricksJson(catalogConfig, secrets, `/api/2.0/sql/warehouses/${encodeURIComponent(catalogConfig.warehouseId)}`)
  } catch (error) {
    console.error('Connection test failed:', error)
    throw new Error('Connection test failed', { cause: error })
  }

  return {
    catalogConfig,
    secrets
  }
}
