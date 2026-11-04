import fs from 'node:fs'
import path from 'node:path'
import { pipeline } from 'node:stream/promises'
import axios from '@data-fair/lib-node/axios.js'
import { stringify } from 'csv-stringify'
import slugify from 'slugify'
import chain from 'stream-chain'
import { parser } from 'stream-json'
import { streamArray } from 'stream-json/streamers/stream-array.js'
import type { DatabricksConfig } from '#types'
import type { CatalogPlugin, GetResourceContext, LogFunctions, Resource } from '@data-fair/types-catalogs'
import { type DatabricksClient, DatabricksError, databricksClient, retryAfterMs, withRetries } from './connection.ts'
import { csvFileName, quoteIdentifier, resourceParts } from './ids.ts'

type DataFairField = { key: string, type: string, format?: string, 'x-originalName': string }

type ManifestColumn = { name: string, type_name: string, type_text?: string, type_scale?: number, position?: number }

type StatementStatus = { state: string, error?: { error_code?: string, message?: string } }

type ExternalLink = { external_link: string, chunk_index: number }

type ResultChunk = { external_links?: ExternalLink[] }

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

const STATEMENTS_PATH = '/api/2.0/sql/statements'

const INTEGER_TYPES = new Set(['BYTE', 'SHORT', 'INT', 'LONG'])
const NUMBER_TYPES = new Set(['FLOAT', 'DOUBLE', 'DECIMAL'])
const TIMESTAMP_TYPES = new Set(['TIMESTAMP', 'TIMESTAMP_NTZ'])

// a warehouse can take minutes to start, the same timeout as the Snowflake exports then applies
const EXPORT_TIMEOUT_MINUTES = 60
const MIN_POLL_INTERVAL_MS = 1000
const MAX_POLL_INTERVAL_MS = 10_000
const LOG_INTERVAL_MS = 30_000
const CHUNK_TIMEOUT_MS = 15 * 60_000
const MAX_CHUNK_BYTES = 5 * 1024 ** 3

const TERMINAL_STATES = new Set(['SUCCEEDED', 'FAILED', 'CANCELED', 'CLOSED'])

const TIMESTAMP_PATTERN = /^(\d{4,}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})(\.\d+)?(Z|[+-]\d{2}:\d{2})?$/

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms))

/**
 * Same key escaping as data-fair, which matches the given schema with the CSV columns by key.
 */
export const escapeKey = (name: string) => slugify(name, { lower: true, strict: true, replacement: '_' })

/**
 * Map the statement manifest columns to data-fair schema fields.
 * data-fair still detects the final types from the CSV values, and ignores
 * the columns whose name escapes to an empty key.
 */
export const columnsToSchema = (columns: ManifestColumn[]): DataFairField[] =>
  columns
    .map((column) => {
      const typeName = column.type_name.toUpperCase()
      const field: DataFairField = { key: escapeKey(column.name), type: 'string', 'x-originalName': column.name }
      if (INTEGER_TYPES.has(typeName) || (typeName === 'DECIMAL' && column.type_scale === 0)) {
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
    .filter(field => field.key)

/**
 * TIMESTAMP values are instants, written in UTC when they have no time zone: the
 * API returns them in the session time zone, which is UTC unless the warehouse overrides it.
 * TIMESTAMP_NTZ values are written without time zone nor fractional seconds,
 * the only local date-time format detected by data-fair.
 */
const formatTimestamp = (value: string, typeName: string) => {
  const match = TIMESTAMP_PATTERN.exec(value)
  if (!match) return value
  const [, date, time, fraction = '', zone = 'Z'] = match
  return typeName === 'TIMESTAMP_NTZ' ? `${date}T${time}` : `${date}T${time}${fraction}${zone}`
}

/**
 * JSON_ARRAY values are string representations, or null. Unlike the CSV format of
 * the API, this keeps the difference between a null and the "null" string.
 */
const formatRow = (row: (string | null)[], typeNames: string[]) => row.map((value, i) => {
  if (value === null || !TIMESTAMP_TYPES.has(typeNames[i])) return value
  return formatTimestamp(value, typeNames[i])
})

/** Read the rows of a chunk file, without loading it in memory. */
const chunkFileRows = async function * (filePath: string): AsyncGenerator<(string | null)[]> {
  try {
    for await (const { value } of chain([fs.createReadStream(filePath), parser(), streamArray()])) yield value as (string | null)[]
  } catch (err) {
    throw new Error(`Unexpected Databricks result chunk format: ${(err as Error).message}`)
  }
}

/**
 * External links are presigned URLs that already carry temporary credentials.
 * They must be fetched without the workspace token, and they must not appear in
 * the errors. They are given by the workspace, but they are still remote content
 * so the public HTTP client applies.
 */
const saveChunk = async (url: string, index: number, filePath: string) => {
  if (!url.startsWith('https://')) throw new DatabricksError(`Invalid Databricks result chunk link ${index}`)
  try {
    const response = await axios.get(url, {
      responseType: 'stream',
      timeout: CHUNK_TIMEOUT_MS,
      signal: AbortSignal.timeout(CHUNK_TIMEOUT_MS),
      maxContentLength: MAX_CHUNK_BYTES
    })
    await pipeline(response.data, fs.createWriteStream(filePath))
  } catch (err: any) {
    if (err.code === 'ERR_SSRF_BLOCKED') throw new DatabricksError(err.message)
    const reason = err.status ? `HTTP ${err.status}` : err.code ?? 'network error'
    // a failure can come from an expired link: the next attempt asks for a new one
    const delay = err.status === 403 ? 0 : retryAfterMs(err)
    throw new DatabricksError(`Failed to download the Databricks result chunk ${index} (${reason})`, true, delay)
  }
}

/**
 * Download the chunk in a file before reading it: an interrupted download can
 * then restart, whereas rows read from the response would be written twice.
 * Each attempt after the first one asks for a new link, as links last at most 15 minutes.
 */
const downloadChunk = async (client: DatabricksClient, statementId: string, index: number, links: ExternalLink[], filePath: string) => {
  let currentLinks = links
  await withRetries(async (attempt) => {
    let link = attempt === 1 ? currentLinks.find(l => l.chunk_index === index) : undefined
    if (!link) {
      const chunk = await client.get<ResultChunk>(`${STATEMENTS_PATH}/${encodeURIComponent(statementId)}/result/chunks/${index}`)
      currentLinks = chunk.external_links ?? []
      link = currentLinks.find(l => l.chunk_index === index)
    }
    if (!link) throw new DatabricksError(`No link for the Databricks result chunk ${index}`)
    await saveChunk(link.external_link, index, filePath)
  })
  return currentLinks
}

/** Best effort: a warehouse must not keep running, and billing, for an abandoned export. */
const cancelStatement = async (client: DatabricksClient, statementId: string, log: LogFunctions) => {
  try {
    await client.post(`${STATEMENTS_PATH}/${encodeURIComponent(statementId)}/cancel`)
  } catch (err) {
    await log.warning(`Failed to cancel the Databricks statement ${statementId}: ${(err as Error).message}`)
  }
}

/**
 * The first call waits up to 50 seconds, then the statement continues
 * asynchronously. Poll until it reaches a terminal state.
 */
const waitForStatement = async (client: DatabricksClient, first: StatementResponse, log: LogFunctions): Promise<StatementResponse> => {
  const statementId = first.statement_id
  const deadline = Date.now() + EXPORT_TIMEOUT_MINUTES * 60_000
  let response = first
  let interval = MIN_POLL_INTERVAL_MS
  let lastLog = 0

  while (!TERMINAL_STATES.has(response.status.state)) {
    if (Date.now() >= deadline) {
      await cancelStatement(client, statementId, log)
      throw new Error(`Databricks statement did not finish after ${EXPORT_TIMEOUT_MINUTES} minutes`)
    }
    if (Date.now() - lastLog >= LOG_INTERVAL_MS) {
      lastLog = Date.now()
      await log.info(`Databricks statement ${statementId} is ${response.status.state.toLowerCase()}, waiting...`)
    }
    await sleep(interval)
    interval = Math.min(interval * 1.5, MAX_POLL_INTERVAL_MS)
    try {
      response = await client.get<StatementResponse>(`${STATEMENTS_PATH}/${encodeURIComponent(statementId)}`)
    } catch (err) {
      await cancelStatement(client, statementId, log)
      throw err
    }
  }

  const { state, error } = response.status
  if (state !== 'SUCCEEDED') {
    throw new Error(`Databricks statement ${state.toLowerCase()}: ${error?.message ?? error?.error_code ?? 'unknown error'}`)
  }
  return response
}

/**
 * Export a table (or view) to a CSV file and return the data-fair resource.
 * The chunks of the result of the Statement Execution API are streamed to the
 * file one after the other, so neither the table nor a chunk is buffered in memory.
 */
export const getResource = async (context: GetResourceContext<DatabricksConfig>): ReturnType<CatalogPlugin['getResource']> => {
  const { catalogConfig, secrets, resourceId, tmpDir, update, log } = context
  const [catalog, schema, table] = resourceParts(resourceId)
  const sqlText = `SELECT * FROM ${quoteIdentifier(catalog)}.${quoteIdentifier(schema)}.${quoteIdentifier(table)}`
  const filePath = path.join(tmpDir, csvFileName(table))
  const chunkPath = path.join(tmpDir, 'databricks-chunk.json')
  const client = databricksClient(catalogConfig, secrets)

  await log.step(`Export of ${catalog}.${schema}.${table}`)
  const first = await client.post<StatementResponse>(STATEMENTS_PATH, {
    warehouse_id: catalogConfig.warehouseId,
    statement: sqlText,
    format: 'JSON_ARRAY',
    disposition: 'EXTERNAL_LINKS',
    wait_timeout: '50s',
    on_wait_timeout: 'CONTINUE'
  })
  const statement = await waitForStatement(client, first, log)

  const manifest = statement.manifest
  const columns = [...(manifest?.schema?.columns ?? [])].sort((a, b) => (a.position ?? 0) - (b.position ?? 0))
  if (columns.length === 0) throw new Error('Databricks returned no result schema')
  if (manifest?.truncated) throw new Error('Databricks result is truncated at the 100 GiB export limit')

  const typeNames = columns.map(column => column.type_name.toUpperCase())
  const chunkCount = manifest?.total_chunk_count ?? 0
  const expectedRows = manifest?.total_row_count ?? 0
  let rowCount = 0

  const exportRows = async function * () {
    if (chunkCount > 0) await log.task('chunks', 'Download of the result chunks', chunkCount)
    let links = statement.result?.external_links ?? []
    for (let index = 0; index < chunkCount; index++) {
      links = await downloadChunk(client, statement.statement_id, index, links, chunkPath)
      for await (const row of chunkFileRows(chunkPath)) {
        rowCount++
        yield formatRow(row, typeNames)
      }
      await log.progress('chunks', index + 1, chunkCount)
    }
    await fs.promises.rm(chunkPath, { force: true })
  }

  await pipeline(exportRows, stringify({ header: true, columns: columns.map(column => column.name) }), fs.createWriteStream(filePath))

  // the data would otherwise be silently incomplete
  if (rowCount !== expectedRows) throw new Error(`Incomplete Databricks export: ${rowCount} rows received out of ${expectedRows}`)
  await log.info(`${rowCount} rows exported`)

  const resource: Resource = {
    id: resourceId,
    title: table,
    format: 'csv',
    filePath,
    ...(update.schema ? { schema: columnsToSchema(columns) } : {})
  }
  return resource
}
