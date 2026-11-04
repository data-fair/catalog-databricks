import type { DatabricksConfig } from '#types'
import type { CatalogPlugin } from '@data-fair/types-catalogs'

import { strict as assert } from 'node:assert'
import { describe, it, before, after, beforeEach } from 'node:test'
import fs from 'fs-extra'
import { logFunctions } from './test-utils.ts'

type MockResponse = { status?: number, body?: unknown }
type MockCall = { url: string, init?: RequestInit }

let calls: MockCall[] = []
let handler: (url: string, init?: RequestInit) => MockResponse | Promise<MockResponse>

const originalFetch = globalThis.fetch

const installFetchMock = () => {
  globalThis.fetch = (async (input: any, init?: RequestInit) => {
    const url = typeof input === 'string' ? input : input.url
    calls.push({ url, init })
    const { status = 200, body = {} } = await handler(url, init)
    return new Response(typeof body === 'string' ? body : JSON.stringify(body), {
      status,
      headers: { 'content-type': 'application/json' }
    })
  }) as typeof fetch
}

const catalogConfig: DatabricksConfig = {
  host: 'https://dbc-test.cloud.databricks.com',
  token: '********',
  warehouseId: 'wh-123',
  catalog: undefined
}

const secrets = { token: 'dapi-secret' }

const manifest = {
  schema: {
    columns: [
      { name: 'ID', type_name: 'LONG', position: 0 },
      { name: 'PRICE', type_name: 'DECIMAL', type_text: 'DECIMAL(18,2)', position: 1 },
      { name: 'ACTIVE', type_name: 'BOOLEAN', position: 2 },
      { name: 'CREATED', type_name: 'DATE', position: 3 },
      { name: 'UPDATED', type_name: 'TIMESTAMP', position: 4 },
      { name: 'NAME', type_name: 'STRING', position: 5 }
    ]
  },
  truncated: false,
  total_row_count: 3,
  total_chunk_count: 2
}

const chunk0 = {
  external_links: [{ external_link: 'https://storage.example/chunk-0', chunk_index: 0 }],
  next_chunk_index: 1
}

const chunk1 = {
  external_links: [{ external_link: 'https://storage.example/chunk-1', chunk_index: 1 }]
}

const chunkRows0 = [
  ['1', '1.50', 'true', '2024-01-01', '2024-01-02 03:04:05', 'a'],
  ['2', '2.00', 'false', '2024-02-01', null, 'b']
]

const chunkRows1 = [
  ['3', '3.00', 'true', '2024-03-01', '2024-03-02 00:00:00', 'null']
]

describe('databricks catalog', () => {
  before(() => {
    if (!fs.existsSync('./test-it/test-dl')) fs.mkdirSync('./test-it/test-dl', { recursive: true })
    installFetchMock()
  })

  after(() => {
    globalThis.fetch = originalFetch
    fs.removeSync('./test-it/test-dl')
  })

  beforeEach(() => {
    calls = []
    fs.emptyDirSync('./test-it/test-dl')
    handler = () => ({ body: {} })
  })

  const getPlugin = async () => {
    const mod = await import('../index.ts')
    return mod.default as CatalogPlugin
  }

  describe('connection', () => {
    it('should normalize the workspace URL and reject one without protocol', async () => {
      const { databricksBaseUrl, databricksToken } = await import('../lib/connection.ts')
      assert.equal(databricksBaseUrl('https://dbc-test.cloud.databricks.com///'), 'https://dbc-test.cloud.databricks.com')
      assert.throws(() => databricksBaseUrl('dbc-test.cloud.databricks.com'), /Invalid Databricks workspace URL/)
      assert.equal(databricksToken(catalogConfig, secrets), 'dapi-secret')
      assert.equal(databricksToken({ ...catalogConfig, token: 'plain' }, {}), 'plain')
    })
  })

  describe('prepare', () => {
    it('should mask the token and store it as a secret', async () => {
      handler = () => ({ body: {} })
      const plugin = await getPlugin()
      const config = { ...catalogConfig, token: 'dapi-12345' }
      const { catalogConfig: newConfig, secrets: newSecrets } = await plugin.prepare({ catalogConfig: config, secrets: {}, capabilities: [] })
      assert.equal((newConfig as DatabricksConfig).token, '********')
      assert.equal(newSecrets?.token, 'dapi-12345')
      assert.ok(calls.some(call => call.url.includes('/api/2.1/unity-catalog/catalogs')))
      assert.ok(calls.some(call => call.url.includes('/api/2.0/sql/warehouses/wh-123')))
      assert.equal((calls[0].init?.headers as any).Authorization, 'Bearer dapi-12345')
    })

    it('should use the secret token when the config one is masked', async () => {
      handler = () => ({ body: {} })
      const plugin = await getPlugin()
      await plugin.prepare({ catalogConfig: { ...catalogConfig }, secrets: { ...secrets }, capabilities: [] })
      assert.equal((calls[0].init?.headers as any).Authorization, 'Bearer dapi-secret')
    })

    it('should throw Connection test failed on an authentication error', async () => {
      handler = () => ({ status: 401, body: { message: 'Invalid access token' } })
      const plugin = await getPlugin()
      await assert.rejects(
        plugin.prepare({ catalogConfig: { ...catalogConfig }, secrets: { ...secrets }, capabilities: [] }),
        /Connection test failed/
      )
    })
  })

  describe('list', () => {
    it('should list paginated catalogs and filter system catalogs', async () => {
      handler = (url) => {
        if (url.includes('page_token=page2')) return { body: { catalogs: [{ name: 'second' }] } }
        return {
          body: {
            catalogs: [
              { name: 'main', comment: 'Main catalog' },
              { name: 'system', catalog_type: 'SYSTEM_CATALOG' },
              { name: 'browse', browse_only: true }
            ],
            next_page_token: 'page2'
          }
        }
      }
      const plugin = await getPlugin()
      const res = await plugin.list!({ catalogConfig, secrets, params: {} })
      assert.equal(res.count, 2)
      assert.deepEqual(res.results.map(r => r.title), ['main', 'second'])
      assert.ok(res.results.every(r => r.type === 'folder'))
      assert.equal(res.path.length, 0)
      assert.ok(calls.some(call => call.url.includes('max_results=0')))
    })

    it('should list schemas of the configured catalog and filter information_schema', async () => {
      handler = () => ({
        body: {
          schemas: [
            { name: 'default', comment: 'Default schema' },
            { name: 'information_schema' },
            { name: 'browse', browse_only: true }
          ]
        }
      })
      const plugin = await getPlugin()
      const res = await plugin.list!({ catalogConfig: { ...catalogConfig, catalog: 'main' }, secrets, params: {} })
      assert.deepEqual(res.results.map(r => r.title), ['default'])
      assert.deepEqual(res.results.map(r => r.id), ['main/default'])
      assert.ok(calls[0].url.includes('catalog_name=main'))
      assert.equal(res.path.length, 0)
    })

    it('should list schemas of the selected catalog with a path', async () => {
      handler = () => ({ body: { schemas: [{ name: 'default' }] } })
      const plugin = await getPlugin()
      const res = await plugin.list!({ catalogConfig, secrets, params: { currentFolderId: 'main' } })
      assert.deepEqual(res.results.map(r => r.id), ['main/default'])
      assert.equal(res.path.length, 1)
      assert.equal(res.path[0].id, 'main')
    })

    it('should list tables and views as csv resources', async () => {
      handler = () => ({
        body: {
          tables: [
            { name: 'T1', comment: 'Table 1', updated_at: 1704164645000, table_type: 'MANAGED' },
            { name: 'V1', table_type: 'VIEW' },
            { name: 'B1', browse_only: true }
          ]
        }
      })
      const plugin = await getPlugin()
      const res = await plugin.list!({ catalogConfig, secrets, params: { currentFolderId: 'main/default' } })
      assert.equal(res.count, 2)
      const t1 = res.results.find(r => r.title === 'T1')!
      assert.equal(t1.type, 'resource')
      assert.equal(t1.id, 'main/default/T1')
      assert.equal((t1 as any).format, 'csv')
      assert.equal((t1 as any).description, 'Table 1')
      assert.equal((t1 as any).updatedAt, new Date(1704164645000).toISOString())
      assert.equal(res.path.length, 2)
      assert.ok(calls[0].url.includes('omit_columns=true'))
      assert.ok(calls[0].url.includes('schema_name=default'))
    })

    it('should filter results with the search param', async () => {
      handler = () => ({ body: { tables: [{ name: 'T1' }, { name: 'V1' }] } })
      const plugin = await getPlugin()
      const res = await plugin.list!({ catalogConfig, secrets, params: { currentFolderId: 'main/default', q: 'v1' } })
      assert.equal(res.count, 1)
      assert.equal(res.results[0].title, 'V1')
    })
  })

  describe('getResource', () => {
    const succeededHandler = (overrides: Record<string, unknown> = {}) => (url: string) => {
      if (url === 'https://storage.example/chunk-0') return { body: chunkRows0 }
      if (url === 'https://storage.example/chunk-1') return { body: chunkRows1 }
      if (url.endsWith('/result/chunks/1')) return { body: chunk1 }
      if (url.includes('/api/2.0/sql/statements') && !url.match(/statements\/stmt-1/)) {
        return { body: { statement_id: 'stmt-1', status: { state: 'SUCCEEDED' }, manifest, result: chunk0, ...overrides } }
      }
      return { body: {} }
    }

    it('should export the table to a csv file with a mapped schema', async () => {
      handler = succeededHandler()
      const plugin = await getPlugin()
      const res = await plugin.getResource!({
        catalogConfig,
        secrets,
        importConfig: {},
        resourceId: 'main/default/T1',
        tmpDir: './test-it/test-dl',
        log: logFunctions,
        update: { metadata: true, schema: true }
      })
      assert.equal(res.title, 'T1')
      assert.equal(res.format, 'csv')
      assert.equal(res.filePath, './test-it/test-dl/T1.csv')
      assert.ok(await fs.pathExists(res.filePath))
      const lines = (await fs.readFile(res.filePath, 'utf-8')).trim().split('\n')
      assert.equal(lines[0], 'ID,PRICE,ACTIVE,CREATED,UPDATED,NAME')
      assert.equal(lines[1], '1,1.50,true,2024-01-01,2024-01-02T03:04:05,a')
      assert.equal(lines[2], '2,2.00,false,2024-02-01,,b')
      assert.equal(lines[3], '3,3.00,true,2024-03-01,2024-03-02T00:00:00,null')
      assert.deepEqual(res.schema, [
        { key: 'ID', type: 'integer', 'x-originalName': 'ID' },
        { key: 'PRICE', type: 'number', 'x-originalName': 'PRICE' },
        { key: 'ACTIVE', type: 'boolean', 'x-originalName': 'ACTIVE' },
        { key: 'CREATED', type: 'string', format: 'date', 'x-originalName': 'CREATED' },
        { key: 'UPDATED', type: 'string', format: 'date-time', 'x-originalName': 'UPDATED' },
        { key: 'NAME', type: 'string', 'x-originalName': 'NAME' }
      ])

      const post = calls.find(call => call.url.endsWith('/api/2.0/sql/statements'))!
      const body = JSON.parse(post.init!.body as string)
      assert.equal(body.warehouse_id, 'wh-123')
      assert.equal(body.statement, 'SELECT * FROM `main`.`default`.`T1`')
      assert.equal(body.format, 'JSON_ARRAY')
      assert.equal(body.disposition, 'EXTERNAL_LINKS')
      assert.equal((post.init!.headers as any).Authorization, 'Bearer dapi-secret')

      const externalCalls = calls.filter(call => call.url.startsWith('https://storage.example'))
      assert.equal(externalCalls.length, 2)
      assert.ok(externalCalls.every(call => call.init === undefined))
    })

    it('should omit the schema when schema update is disabled', async () => {
      handler = succeededHandler()
      const plugin = await getPlugin()
      const res = await plugin.getResource!({
        catalogConfig,
        secrets,
        importConfig: {},
        resourceId: 'main/default/T1',
        tmpDir: './test-it/test-dl',
        log: logFunctions,
        update: { metadata: false, schema: false }
      })
      assert.equal(res.schema, undefined)
    })

    it('should write the header when the table has no rows', async () => {
      handler = (url) => {
        if (url.includes('/api/2.0/sql/statements')) {
          return { body: { statement_id: 'stmt-1', status: { state: 'SUCCEEDED' }, manifest: { ...manifest, total_row_count: 0, total_chunk_count: 0 } } }
        }
        return { body: {} }
      }
      const plugin = await getPlugin()
      const res = await plugin.getResource!({
        catalogConfig,
        secrets,
        importConfig: {},
        resourceId: 'main/default/T1',
        tmpDir: './test-it/test-dl',
        log: logFunctions,
        update: { metadata: false, schema: false }
      })
      assert.equal((await fs.readFile(res.filePath, 'utf-8')).trim(), 'ID,PRICE,ACTIVE,CREATED,UPDATED,NAME')
    })

    it('should poll until the statement succeeds', async () => {
      let polls = 0
      handler = (url) => {
        if (url.startsWith('https://storage.example')) return { body: chunkRows0 }
        if (url.includes('/result/chunks/1')) return { body: chunk1 }
        if (url.endsWith('/api/2.0/sql/statements')) {
          return { body: { statement_id: 'stmt-1', status: { state: 'PENDING' } } }
        }
        if (url.match(/statements\/stmt-1$/)) {
          polls++
          return polls === 1
            ? { body: { statement_id: 'stmt-1', status: { state: 'RUNNING' } } }
            : { body: { statement_id: 'stmt-1', status: { state: 'SUCCEEDED' }, manifest, result: chunk0 } }
        }
        return { body: {} }
      }
      const plugin = await getPlugin()
      const res = await plugin.getResource!({
        catalogConfig,
        secrets,
        importConfig: {},
        resourceId: 'main/default/T1',
        tmpDir: './test-it/test-dl',
        log: logFunctions,
        update: { metadata: false, schema: false }
      })
      assert.ok(await fs.pathExists(res.filePath))
      assert.equal(polls, 2)
    })

    it('should throw on a failed statement', async () => {
      handler = () => ({ body: { statement_id: 'stmt-1', status: { state: 'FAILED', error: { message: 'Table not found' } } } })
      const plugin = await getPlugin()
      await assert.rejects(
        plugin.getResource!({
          catalogConfig,
          secrets,
          importConfig: {},
          resourceId: 'main/default/T1',
          tmpDir: './test-it/test-dl',
          log: logFunctions,
          update: { metadata: false, schema: false }
        }),
        /Databricks statement failed: Table not found/
      )
    })

    it('should throw instead of importing a truncated result', async () => {
      handler = (url) => {
        if (url.endsWith('/api/2.0/sql/statements')) {
          return { body: { statement_id: 'stmt-1', status: { state: 'SUCCEEDED' }, manifest: { ...manifest, truncated: true }, result: chunk0 } }
        }
        return { body: {} }
      }
      const plugin = await getPlugin()
      await assert.rejects(
        plugin.getResource!({
          catalogConfig,
          secrets,
          importConfig: {},
          resourceId: 'main/default/T1',
          tmpDir: './test-it/test-dl',
          log: logFunctions,
          update: { metadata: false, schema: false }
        }),
        /truncated at the 100 GiB export limit/
      )
      assert.ok(!calls.some(call => call.url.startsWith('https://storage.example')))
    })

    it('should throw on an invalid resource id', async () => {
      const plugin = await getPlugin()
      await assert.rejects(
        plugin.getResource!({
          catalogConfig,
          secrets,
          importConfig: {},
          resourceId: 'main/default',
          tmpDir: './test-it/test-dl',
          log: logFunctions,
          update: { metadata: false, schema: false }
        }),
        /Invalid Databricks resource id/
      )
    })
  })
})
