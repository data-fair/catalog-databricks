import fs from 'node:fs'
import { Readable } from 'node:stream'
import { pipeline } from 'node:stream/promises'
import { stringify } from 'csv-stringify'
import type { DatabricksConfig } from '#types'
import type { CatalogPlugin, GetResourceContext, LogFunctions, Resource } from '@data-fair/types-catalogs'
import { databricksJson } from './connection.ts'
import { csvFileName, quoteIdentifier, resourceParts } from './ids.ts'

type DataFairField = { key: string, type: string, format?: string, 'x-originalName': string }

type ManifestColumn = { name: string, type_name: string, type_text?: string, position?: number }

type StatementStatus = { state: string, error?: { error_code?: string, message?: string } }

type ExternalLink = { external_link: string, chunk_index?: number, row_count?: number }

type ResultChunk = { external_links?: ExternalLink[], next_chunk_index?: number }

type StatementResponse = {
  statement_id: string
  status: StatementStatus
  manifest?: {
    schema?: { columns?: ManifestColumn[] }
    truncated?: boolean
    total_row_count?: number
    total_chunk_count?: number
  }
  result?: ResultChunk
}

const INTEGER_TYPES = new Set(['BYTE', 'SHORT', 'INT', 'LONG'])
const NUMBER_TYPES = new Set(['FLOAT', 'DOUBLE', 'DECIMAL'])
const TIMESTAMP_TYPES = new Set(['TIMESTAMP', 'TIMESTAMP_NTZ'])

const POLL_INTERVAL_MS = 2000
// Generous cap: a warehouse can take minutes to start, and a 100 GiB export
// can run for hours. The cap only prevents an indefinitely stuck import.
const MAX_POLLS = 7200
const TERMINAL_STATES = new Set(['FAILED', 'CANCELED', 'CLOSED'])

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms))

/**
 * Map the statement manifest columns to data-fair schema fields, so the
 * imported dataset keeps accurate types instead of relying on CSV sniffing.
 */
export const columnsToSchema = (columns: ManifestColumn[]): DataFairField[] =>
  columns.map((column) => {
    const typeName = column.type_name.toUpperCase()
    const field: DataFairField = { key: column.name, type: 'string', 'x-originalName': column.name }
    if (INTEGER_TYPES.has(typeName)) {
      field.type = 'integer'
    } else if (NUMBER_TYPES.has(typeName)) {
      field.type = 'number'
    } else if (typeName === 'BOOLEAN') {
      field.type = 'boolean'
    } else if (typeName === 'DATE') {
      field.format = 'date'
    } else if (TIMESTAMP_TYPES.has(typeName)) {
      field.format = 'date-time'
    }
    return field
  })

/**
 * JSON_ARRAY values are string representations. Timestamps must be turned into
 * ISO 8601 for data-fair, and nulls are preserved (unlike the CSV export, which
 * encodes them as the literal string "null").
 */
const normalizeValue = (value: unknown, column: ManifestColumn): string | null => {
  if (value === null || value === undefined) return null
  if (typeof value === 'string') {
    return TIMESTAMP_TYPES.has(column.type_name.toUpperCase()) ? value.replace(' ', 'T') : value
  }
  if (typeof value === 'object') return JSON.stringify(value)
  return String(value)
}

const writeChunk = async (rows: unknown[][], columns: ManifestColumn[], filePath: string, header: boolean) => {
  const csv = stringify({ header, columns: columns.map(column => column.name) })
  await pipeline(
    Readable.from(rows.map(row => row.map((value, i) => normalizeValue(value, columns[i] ?? { name: String(i), type_name: 'STRING' })))),
    csv,
    fs.createWriteStream(filePath, { flags: header ? 'w' : 'a' })
  )
}

/**
 * External links are presigned URLs that already carry temporary credentials.
 * They must be fetched without the workspace token, and their URL must not be
 * copied into error messages.
 */
const downloadChunk = async (url: string): Promise<unknown[][]> => {
  let response: Response
  try {
    response = await fetch(url)
  } catch (err) {
    throw new Error(`Failed to download Databricks result chunk: ${(err as Error).message}`, { cause: err })
  }
  if (!response.ok) throw new Error(`Failed to download Databricks result chunk (HTTP ${response.status})`)
  const data = await response.json()
  if (!Array.isArray(data)) throw new Error('Unexpected Databricks result chunk format')
  return data
}

const getChunk = (catalogConfig: DatabricksConfig, secrets: Record<string, string>, statementId: string, index: number) =>
  databricksJson<ResultChunk>(catalogConfig, secrets, `/api/2.0/sql/statements/${statementId}/result/chunks/${index}`)

/**
 * The first call waits up to 50 seconds, then the statement continues
 * asynchronously. Poll until it reaches a terminal state.
 */
const waitForStatement = async (
  catalogConfig: DatabricksConfig,
  secrets: Record<string, string>,
  first: StatementResponse,
  log: LogFunctions
): Promise<StatementResponse> => {
  let response = first
  for (let i = 0; response.status.state !== 'SUCCEEDED'; i++) {
    const state = response.status.state
    if (TERMINAL_STATES.has(state)) {
      const error = response.status.error
      throw new Error(`Databricks statement ${state.toLowerCase()}: ${error?.message ?? error?.error_code ?? 'unknown error'}`)
    }
    if (i >= MAX_POLLS) {
      throw new Error(`Databricks statement did not finish after ${MAX_POLLS * POLL_INTERVAL_MS / 60000} minutes`)
    }
    if (i % 15 === 0) await log.info(`Databricks statement ${response.statement_id} is ${state.toLowerCase()}, waiting...`)
    await sleep(POLL_INTERVAL_MS)
    response = await databricksJson<StatementResponse>(catalogConfig, secrets, `/api/2.0/sql/statements/${response.statement_id}`)
  }
  return response
}

/**
 * Export a table (or view) to a CSV file and return the data-fair resource.
 * The query result is fetched chunk by chunk through the Statement Execution
 * API, so the full table is never buffered in memory.
 */
export const getResource = async (context: GetResourceContext<DatabricksConfig>): ReturnType<CatalogPlugin['getResource']> => {
  const { catalogConfig, secrets, resourceId, tmpDir, update, log } = context
  const [catalog, schema, table] = resourceParts(resourceId)
  const sqlText = `SELECT * FROM ${quoteIdentifier(catalog)}.${quoteIdentifier(schema)}.${quoteIdentifier(table)}`
  const filePath = `${tmpDir}/${csvFileName(table)}`

  const first = await databricksJson<StatementResponse>(catalogConfig, secrets, '/api/2.0/sql/statements', {
    method: 'POST',
    body: JSON.stringify({
      warehouse_id: catalogConfig.warehouseId,
      statement: sqlText,
      format: 'JSON_ARRAY',
      disposition: 'EXTERNAL_LINKS',
      wait_timeout: '50s',
      on_wait_timeout: 'CONTINUE'
    })
  })
  const statement = await waitForStatement(catalogConfig, secrets, first, log)

  const manifest = statement.manifest
  const columns = [...(manifest?.schema?.columns ?? [])].sort((a, b) => (a.position ?? 0) - (b.position ?? 0))
  if (columns.length === 0) throw new Error('Databricks returned no result schema')
  if (manifest?.truncated) throw new Error('Databricks result is truncated at the 100 GiB export limit')
  if (!statement.result && (manifest?.total_row_count ?? 0) > 0) throw new Error('Databricks returned no result data')

  let chunk = statement.result
  let chunkIndex = 0
  let rowCount = 0
  while (chunk) {
    for (const link of chunk.external_links ?? []) {
      const rows = await downloadChunk(link.external_link)
      await writeChunk(rows, columns, filePath, chunkIndex === 0)
      rowCount += rows.length
      chunkIndex++
      await log.info(`Downloaded ${rowCount} rows (${chunkIndex}/${manifest?.total_chunk_count ?? '?'} chunks)`)
    }
    if (chunk.next_chunk_index === undefined || chunk.next_chunk_index === null) break
    chunk = await getChunk(catalogConfig, secrets, statement.statement_id, chunk.next_chunk_index)
  }

  // Zero rows: still produce a CSV with the header.
  if (chunkIndex === 0) await writeChunk([], columns, filePath, true)

  await log.info(`Downloaded ${rowCount} rows from ${catalog}.${schema}.${table}`)

  const resource: Resource = {
    id: resourceId,
    title: table,
    format: 'csv',
    filePath,
    ...(update.schema ? { schema: columnsToSchema(columns) } : {})
  }
  return resource
}
