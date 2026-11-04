import type { DatabricksConfig } from '#types'
import type { ListContext, Folder, CatalogPlugin } from '@data-fair/types-catalogs'
import type capabilities from './capabilities.ts'
import { type DatabricksClient, databricksClient } from './connection.ts'
import { buildId, folderSegments } from './ids.ts'

type ResourceList = Awaited<ReturnType<CatalogPlugin['list']>>['results']
type ResourceItem = Extract<ResourceList[number], { type: 'resource' }>

type CatalogInfo = {
  name: string
  comment?: string
  catalog_type?: string
  browse_only?: boolean
}

type SchemaInfo = {
  name: string
  comment?: string
  browse_only?: boolean
}

type TableInfo = {
  name: string
  comment?: string
  updated_at?: number
  table_type?: string
  browse_only?: boolean
}

// the legacy metastore is not governed by Unity Catalog, whose API cannot browse it
const SYSTEM_CATALOGS = new Set(['SYSTEM', 'HIVE_METASTORE'])
const SYSTEM_CATALOG_TYPES = new Set(['SYSTEM_CATALOG', 'INTERNAL_CATALOG'])
const SYSTEM_SCHEMAS = new Set(['INFORMATION_SCHEMA'])
// SELECT * is not supported on a metric view: its measures need MEASURE()
const NOT_EXPORTABLE_TABLE_TYPES = new Set(['METRIC_VIEW'])

const MAX_PAGES = 1000

const folder = (id: string, title: string): Folder => ({ id, title, type: 'folder' })

const resource = (catalog: string, schema: string, table: TableInfo): ResourceItem => {
  const updatedAt = table.updated_at ? new Date(table.updated_at) : undefined
  return {
    id: buildId(catalog, schema, table.name),
    title: table.name,
    type: 'resource',
    description: table.comment ?? '',
    format: 'csv',
    mimeType: 'text/csv',
    ...(updatedAt && !isNaN(updatedAt.getTime()) ? { updatedAt: updatedAt.toISOString() } : {})
  }
}

/**
 * Unity Catalog list endpoints may return an empty page with a next_page_token,
 * so the only reliable end condition is the absence of the token.
 */
const listAll = async <T> (
  client: DatabricksClient,
  path: string,
  key: string,
  query: Record<string, string> = {}
): Promise<T[]> => {
  const results: T[] = []
  let pageToken: string | undefined
  for (let page = 0; page < MAX_PAGES; page++) {
    const data = await client.get<Record<string, any>>(path, {
      ...query,
      max_results: '0',
      ...(pageToken ? { page_token: pageToken } : {})
    })
    results.push(...(data[key] ?? []))
    pageToken = data.next_page_token || undefined
    if (!pageToken) return results
  }
  throw new Error(`Too many pages listed on ${path}`)
}

/**
 * Lists catalogs, schemas or tables/views depending on the current folder.
 *
 * - no `catalog` in the config and no current folder: lists the accessible catalogs
 * - a catalog selected (or `catalog` in the config): lists its schemas
 * - a schema selected: lists its tables and views as importable CSV resources
 */
export const list = async ({ catalogConfig, secrets, params }: ListContext<DatabricksConfig, typeof capabilities>): ReturnType<CatalogPlugin['list']> => {
  const client = databricksClient(catalogConfig, secrets)
  const segments = folderSegments(params.currentFolderId)
  let folders: Folder[] = []
  let resources: ResourceItem[] = []

  if (segments.length === 0 && !catalogConfig.catalog) {
    const catalogs = await listAll<CatalogInfo>(client, '/api/2.1/unity-catalog/catalogs', 'catalogs')
    folders = catalogs
      .filter(catalog => !SYSTEM_CATALOGS.has(catalog.name.toUpperCase()))
      .filter(catalog => !SYSTEM_CATALOG_TYPES.has(catalog.catalog_type ?? '') && !catalog.browse_only)
      .map(catalog => folder(buildId(catalog.name), catalog.name))
  } else {
    const catalog = segments[0] ?? catalogConfig.catalog
    if (!catalog) throw new Error('No catalog selected')

    if (segments.length <= 1) {
      const schemas = await listAll<SchemaInfo>(client, '/api/2.1/unity-catalog/schemas', 'schemas', { catalog_name: catalog })
      folders = schemas
        .filter(schema => !SYSTEM_SCHEMAS.has(schema.name.toUpperCase()) && !schema.browse_only)
        .map(schema => folder(buildId(catalog, schema.name), schema.name))
    } else {
      const schema = segments[1]
      const tables = await listAll<TableInfo>(client, '/api/2.1/unity-catalog/tables', 'tables', {
        catalog_name: catalog,
        schema_name: schema,
        omit_columns: 'true',
        omit_properties: 'true'
      })
      resources = tables
        .filter(table => !table.browse_only && !NOT_EXPORTABLE_TABLE_TYPES.has(table.table_type ?? ''))
        .map(table => resource(catalog, schema, table))
    }
  }

  let results: ResourceList = [...folders, ...resources]
  if (params.q) {
    const q = params.q.toLowerCase()
    results = results.filter(item => item.title.toLowerCase().includes(q))
  }

  const path = segments.map((segment, i) => folder(buildId(...segments.slice(0, i + 1)), segment))

  return {
    count: results.length,
    results,
    path
  }
}
