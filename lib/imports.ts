import type { DatabricksConfig } from '#types'
import type { ListContext, Folder, CatalogPlugin } from '@data-fair/types-catalogs'
import type capabilities from './capabilities.ts'
import { databricksJson } from './connection.ts'
import { folderSegments } from './ids.ts'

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

const SYSTEM_CATALOGS = new Set(['SYSTEM'])
const SYSTEM_SCHEMAS = new Set(['INFORMATION_SCHEMA'])

const folder = (id: string, title: string): Folder => ({ id, title, type: 'folder' })

const resource = (catalog: string, schema: string, table: TableInfo): ResourceItem => {
  const updatedAt = table.updated_at ? new Date(table.updated_at) : undefined
  return {
    id: `${catalog}/${schema}/${table.name}`,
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
  catalogConfig: DatabricksConfig,
  secrets: Record<string, string>,
  path: string,
  key: string,
  query: Record<string, string> = {}
): Promise<T[]> => {
  const results: T[] = []
  let pageToken: string | undefined
  do {
    const params = new URLSearchParams({ ...query, max_results: '0' })
    if (pageToken) params.set('page_token', pageToken)
    const data = await databricksJson<Record<string, any>>(catalogConfig, secrets, `${path}?${params}`)
    results.push(...(data[key] ?? []))
    pageToken = data.next_page_token || undefined
  } while (pageToken)
  return results
}

/**
 * Lists catalogs, schemas or tables/views depending on the current folder.
 *
 * - no `catalog` in the config and no current folder: lists the accessible catalogs
 * - a catalog selected (or `catalog` in the config): lists its schemas
 * - a schema selected: lists its tables and views as importable CSV resources
 */
export const list = async ({ catalogConfig, secrets, params }: ListContext<DatabricksConfig, typeof capabilities>): ReturnType<CatalogPlugin['list']> => {
  const segments = folderSegments(params.currentFolderId)
  let folders: Folder[] = []
  let resources: ResourceItem[] = []

  if (segments.length === 0 && !catalogConfig.catalog) {
    const catalogs = await listAll<CatalogInfo>(catalogConfig, secrets, '/api/2.1/unity-catalog/catalogs', 'catalogs')
    folders = catalogs
      .filter(catalog => !SYSTEM_CATALOGS.has(catalog.name.toUpperCase()))
      .filter(catalog => catalog.catalog_type !== 'SYSTEM_CATALOG' && !catalog.browse_only)
      .map(catalog => folder(catalog.name, catalog.name))
  } else {
    const catalog = segments[0] ?? catalogConfig.catalog
    if (!catalog) throw new Error('No catalog selected')

    if (segments.length <= 1) {
      const schemas = await listAll<SchemaInfo>(catalogConfig, secrets, '/api/2.1/unity-catalog/schemas', 'schemas', { catalog_name: catalog })
      folders = schemas
        .filter(schema => !SYSTEM_SCHEMAS.has(schema.name.toUpperCase()) && !schema.browse_only)
        .map(schema => folder(`${catalog}/${schema.name}`, schema.name))
    } else {
      const schema = segments[1]
      const tables = await listAll<TableInfo>(catalogConfig, secrets, '/api/2.1/unity-catalog/tables', 'tables', {
        catalog_name: catalog,
        schema_name: schema,
        omit_columns: 'true'
      })
      resources = tables
        .filter(table => !table.browse_only)
        .map(table => resource(catalog, schema, table))
    }
  }

  let results: ResourceList = [...folders, ...resources]
  if (params.q) {
    const q = params.q.toLowerCase()
    results = results.filter(item => item.title.toLowerCase().includes(q))
  }

  const path = segments.map((segment, i) => folder(segments.slice(0, i + 1).join('/'), segment))

  return {
    count: results.length,
    results,
    path
  }
}
