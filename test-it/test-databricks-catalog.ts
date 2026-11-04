import type { DatabricksConfig } from '#types'
import type { CatalogPlugin } from '@data-fair/types-catalogs'

import { strict as assert } from 'node:assert'
import path from 'node:path'
import { inspect } from 'node:util'
import { describe, it, before, after, beforeEach, afterEach, mock } from 'node:test'
import fs from 'fs-extra'
import nock from 'nock'
import { assertConfigValid } from '#types'
import { logFunctions } from './test-utils.ts'

const HOST = 'https://dbc-test.cloud.databricks.com'
const STORAGE = 'https://storage.example'
const TMP_DIR = './test-it/test-dl'
const STATEMENTS = '/api/2.0/sql/statements'
const LINK_SIGNATURE = 'sig=link-credential'

const catalogConfig: DatabricksConfig = {
  host: HOST,
  token: '********',
  warehouseId: 'wh-123'
}
const oauthConfig: DatabricksConfig = {
  host: HOST,
  authMethod: 'oauth',
  clientId: 'sp-id',
  clientSecret: '********',
  warehouseId: 'wh-123'
}

const secrets = { token: 'dapi-secret' }
const oauthSecrets = { clientSecret: 'oauth-secret' }

const columns = [
  { name: 'ID', type_name: 'LONG', type_text: 'BIGINT', position: 0 },
  { name: 'PRICE', type_name: 'DECIMAL', type_text: 'DECIMAL(18,2)', type_precision: 18, type_scale: 2, position: 1 },
  { name: 'ACTIVE', type_name: 'BOOLEAN', type_text: 'BOOLEAN', position: 2 },
  { name: 'CREATED', type_name: 'DATE', type_text: 'DATE', position: 3 },
  { name: 'UPDATED', type_name: 'TIMESTAMP', type_text: 'TIMESTAMP', position: 4 },
  { name: 'NAME', type_name: 'STRING', type_text: 'STRING', position: 5 }
]

const chunkRows = [
  [
    ['1', '1.50', 'true', '2024-01-01', '2024-01-02T03:04:05.000Z', 'a'],
    ['2', '2.00', 'false', '2024-02-01', null, 'b']
  ],
  [
    ['3', '3.00', 'true', '2024-03-01', '2024-03-02T00:00:00.000Z', 'null']
  ],
  [
    ['4', '4.00', null, null, null, 'with, "quotes"\nand a line break']
  ]
]

const manifest = (rows: unknown[][][] = chunkRows, cols: unknown[] = columns) => ({
  format: 'JSON_ARRAY',
  schema: { column_count: cols.length, columns: cols },
  total_chunk_count: rows.length,
  total_row_count: rows.reduce((sum, chunk) => sum + chunk.length, 0),
  truncated: false
})

// the documented shape: in EXTERNAL_LINKS mode the next chunk is only given by each link
const externalLink = (index: number, total: number) => ({
  chunk_index: index,
  row_offset: index,
  row_count: 1,
  byte_count: 100,
  expiration: '2026-11-04T16:00:00.000Z',
  external_link: `${STORAGE}/chunk-${index}?${LINK_SIGNATURE}`,
  ...(index + 1 < total
    ? { next_chunk_index: index + 1, next_chunk_internal_link: `${STATEMENTS}/stmt-1/result/chunks/${index + 1}` }
    : {})
})

const succeeded = (rows: unknown[][][] = chunkRows, cols: unknown[] = columns) => ({
  statement_id: 'stmt-1',
  status: { state: 'SUCCEEDED' },
  manifest: manifest(rows, cols),
  ...(rows.length ? { result: { external_links: [externalLink(0, rows.length)] } } : {})
})

/** Mock the storage of the result chunks. */
const mockStorage = (rows: unknown[][][] = chunkRows) => {
  rows.forEach((chunk, i) => {
    nock(STORAGE, { badheaders: ['authorization'] }).get(`/chunk-${i}`).query(true).reply(200, chunk)
  })
}

/** Mock the API calls returning a fresh link for the chunks after the first one. */
const mockChunkLinks = (rows: unknown[][][] = chunkRows) => {
  for (let i = 1; i < rows.length; i++) {
    nock(HOST).get(`${STATEMENTS}/stmt-1/result/chunks/${i}`).reply(200, { external_links: [externalLink(i, rows.length)] })
  }
}

const mockExport = (rows: unknown[][][] = chunkRows, cols: unknown[] = columns) => {
  nock(HOST).post(STATEMENTS).reply(200, succeeded(rows, cols))
  mockChunkLinks(rows)
  mockStorage(rows)
}

const getResourceContext = (overrides: Record<string, unknown> = {}) => ({
  catalogConfig,
  secrets,
  importConfig: {},
  resourceId: 'main/default/T1',
  tmpDir: TMP_DIR,
  log: logFunctions,
  update: { metadata: false, schema: false },
  ...overrides
})

const csvLines = async (filePath: string) => (await fs.readFile(filePath, 'utf-8')).trim().split('\n')

describe('databricks catalog', () => {
  before(() => {
    fs.ensureDirSync(TMP_DIR)
    nock.disableNetConnect()
  })

  after(() => {
    nock.enableNetConnect()
    fs.removeSync(TMP_DIR)
  })

  beforeEach(() => {
    fs.emptyDirSync(TMP_DIR)
  })

  afterEach(() => {
    const pending = nock.pendingMocks()
    nock.cleanAll()
    assert.deepEqual(pending, [], 'all the expected requests were sent')
  })

  const getPlugin = async () => {
    const mod = await import('../index.ts')
    return mod.default as CatalogPlugin
  }

  describe('workspace URL', () => {
    const accepted = {
      'https://dbc-a1b2345c-d6e7.cloud.databricks.com': 'https://dbc-a1b2345c-d6e7.cloud.databricks.com',
      'https://dbc-a1b2345c-d6e7.cloud.databricks.com///': 'https://dbc-a1b2345c-d6e7.cloud.databricks.com',
      'https://adb-1234567890123456.7.azuredatabricks.net/?o=1234567890123456': 'https://adb-1234567890123456.7.azuredatabricks.net',
      'https://1234567890123456.7.gcp.databricks.com': 'https://1234567890123456.7.gcp.databricks.com',
      'https://dbc-gov.cloud.databricks.us': 'https://dbc-gov.cloud.databricks.us',
      'https://adb-1.2.databricks.azure.us': 'https://adb-1.2.databricks.azure.us',
      'https://adb-1.2.databricks.azure.cn': 'https://adb-1.2.databricks.azure.cn'
    }
    const refused = [
      'dbc-test.cloud.databricks.com',
      'http://dbc-test.cloud.databricks.com',
      'https://evil.com',
      'https://cloud.databricks.com',
      'https://dbc-test.cloud.databricks.com.evil.com',
      'https://dbc-test.cloud.databricks.com@evil.com',
      'https://evil.com#dbc-test.cloud.databricks.com',
      'https://evil.com/dbc-test.cloud.databricks.com',
      'https://dbc-test.cloud.databricks.com:8443',
      'https://localhost',
      'https://127.0.0.1',
      'https://169.254.169.254',
      'http://data-fair:8080'
    ]

    for (const [host, expected] of Object.entries(accepted)) {
      it(`should accept ${host}`, async () => {
        const { databricksBaseUrl } = await import('../lib/connection.ts')
        assert.equal(databricksBaseUrl(host), expected)
        assertConfigValid({ ...catalogConfig, host })
      })
    }

    for (const host of refused) {
      it(`should refuse ${host}`, async () => {
        const { databricksBaseUrl } = await import('../lib/connection.ts')
        assert.throws(() => databricksBaseUrl(host), /Invalid Databricks workspace URL/)
        assert.throws(() => assertConfigValid({ ...catalogConfig, host }))
      })
    }

    it('should not contact a refused host, even with a stored token', async () => {
      const plugin = await getPlugin()
      await assert.rejects(
        plugin.prepare({ catalogConfig: { ...catalogConfig, host: 'https://evil.com' }, secrets: { ...secrets }, capabilities: [] }),
        /Invalid Databricks workspace URL/
      )
    })
  })

  describe('config schema', () => {
    it('should require the token by default and the client credentials with OAuth', () => {
      assertConfigValid(catalogConfig)
      assertConfigValid(oauthConfig)
      assert.throws(() => assertConfigValid({ host: HOST, warehouseId: 'wh-123' }))
      assert.throws(() => assertConfigValid({ host: HOST, authMethod: 'oauth', warehouseId: 'wh-123' }))
    })
  })

  describe('client', () => {
    const client = async (config: DatabricksConfig = catalogConfig, secret: Record<string, string> = secrets) =>
      (await import('../lib/connection.ts')).databricksClient(config, secret)

    it('should send the token as a bearer token', async () => {
      nock(HOST, { reqheaders: { authorization: 'Bearer dapi-secret' } }).get('/api/test').reply(200, { ok: true })
      assert.deepEqual(await (await client()).get('/api/test'), { ok: true })
    })

    it('should use a token that is not masked yet', async () => {
      nock(HOST, { reqheaders: { authorization: 'Bearer plain' } }).get('/api/test').reply(200, {})
      await (await client({ ...catalogConfig, token: 'plain' }, {})).get('/api/test')
    })

    it('should fail clearly when the secret is missing', async () => {
      await assert.rejects((await client(catalogConfig, {})).get('/api/test'), /No Databricks access token/)
    })

    it('should not follow a redirect with the credentials', async () => {
      nock(HOST).get('/api/test').reply(302, undefined, { location: 'https://evil.example/steal' })
      const evil = nock('https://evil.example').get('/steal').reply(200, {})
      await assert.rejects((await client()).get('/api/test'), /Databricks API error 302/)
      assert.equal(evil.isDone(), false)
      nock.cleanAll()
    })

    it('should retry after a rate limit', async () => {
      nock(HOST).get('/api/test').reply(429, { message: 'slow down' }, { 'retry-after': '0' })
      nock(HOST).get('/api/test').reply(200, { ok: true })
      assert.deepEqual(await (await client()).get('/api/test'), { ok: true })
    })

    it('should retry after a temporary failure', async () => {
      nock(HOST).get('/api/test').reply(503, {}, { 'retry-after': '0' })
      nock(HOST).get('/api/test').reply(504, {}, { 'retry-after': '0' })
      nock(HOST).get('/api/test').reply(200, { ok: true })
      assert.deepEqual(await (await client()).get('/api/test'), { ok: true })
    })

    it('should give up after 5 attempts', async () => {
      const scope = nock(HOST).get('/api/test').times(5).reply(503, { message: 'unavailable' }, { 'retry-after': '0' })
      await assert.rejects((await client()).get('/api/test'), /Databricks API error 503 on \/api\/test: unavailable/)
      assert.ok(scope.isDone())
    })

    it('should not retry a permanent error', async () => {
      nock(HOST).get('/api/test').once().reply(403, { message: 'missing privilege' })
      await assert.rejects((await client()).get('/api/test'), /Databricks API error 403 on \/api\/test: missing privilege/)
    })

    it('should not repeat a POST that may have started', async () => {
      nock(HOST).post('/api/test').once().reply(500, { message: 'boom' })
      await assert.rejects((await client()).post('/api/test', {}), /Databricks API error 500/)
    })

    it('should repeat a POST refused by the rate limit', async () => {
      nock(HOST).post('/api/test').reply(429, {}, { 'retry-after': '0' })
      nock(HOST).post('/api/test').reply(200, { ok: true })
      assert.deepEqual(await (await client()).post('/api/test', {}), { ok: true })
    })

    it('should not expose the token in the errors', async () => {
      nock(HOST).post('/api/test').once().replyWithError('socket hang up')
      const error = await (await client()).post('/api/test').catch(err => err) as Error
      assert.match(error.message, /Databricks request failed on .*socket hang up/)
      assert.ok(!inspect(error, { depth: 10 }).includes('dapi-secret'))
    })
  })

  describe('oauth', () => {
    const tokenRequest = () => nock(HOST, {
      reqheaders: { authorization: `Basic ${Buffer.from('sp-id:oauth-secret').toString('base64')}` }
    }).post('/oidc/v1/token', 'grant_type=client_credentials&scope=all-apis')

    const client = async () => (await import('../lib/connection.ts')).databricksClient(oauthConfig, oauthSecrets)

    it('should get an access token once for several calls', async () => {
      tokenRequest().once().reply(200, { access_token: 'oauth-token', token_type: 'Bearer', expires_in: 3600 })
      nock(HOST, { reqheaders: { authorization: 'Bearer oauth-token' } }).get('/api/test').twice().reply(200, {})
      const databricks = await client()
      await databricks.get('/api/test')
      await databricks.get('/api/test')
    })

    it('should renew an expired access token', async () => {
      tokenRequest().reply(200, { access_token: 'old-token', expires_in: 30 })
      tokenRequest().reply(200, { access_token: 'new-token', expires_in: 3600 })
      nock(HOST, { reqheaders: { authorization: 'Bearer old-token' } }).get('/api/test').reply(200, {})
      nock(HOST, { reqheaders: { authorization: 'Bearer new-token' } }).get('/api/test').reply(200, {})
      const databricks = await client()
      await databricks.get('/api/test')
      await databricks.get('/api/test')
    })

    it('should report a refused client without its secret', async () => {
      tokenRequest().reply(401, { error: 'invalid_client', error_description: 'Client authentication failed' })
      const error = await (await client()).get('/api/test').catch(err => err) as Error
      assert.match(error.message, /Databricks API error 401 on \/oidc\/v1\/token: Client authentication failed/)
      assert.ok(!inspect(error, { depth: 10 }).includes('oauth-secret'))
    })
  })

  describe('prepare', () => {
    const mockConnectionTest = () => {
      nock(HOST).get('/api/2.1/unity-catalog/catalogs').query({ max_results: 1 }).reply(200, { catalogs: [] })
      nock(HOST).get('/api/2.0/sql/warehouses/wh-123').reply(200, { id: 'wh-123', state: 'STOPPED' })
    }

    it('should mask the token and store it as a secret', async () => {
      nock(HOST, { reqheaders: { authorization: 'Bearer dapi-12345' } }).get('/api/2.1/unity-catalog/catalogs').query(true).reply(200, {})
      nock(HOST).get('/api/2.0/sql/warehouses/wh-123').reply(200, {})
      const plugin = await getPlugin()
      const { catalogConfig: newConfig, secrets: newSecrets } = await plugin.prepare({ catalogConfig: { ...catalogConfig, token: 'dapi-12345' }, secrets: {}, capabilities: [] })
      assert.equal((newConfig as DatabricksConfig).token, '********')
      assert.equal(newSecrets?.token, 'dapi-12345')
    })

    it('should use the secret token when the config one is masked', async () => {
      nock(HOST, { reqheaders: { authorization: 'Bearer dapi-secret' } }).get('/api/2.1/unity-catalog/catalogs').query(true).reply(200, {})
      nock(HOST).get('/api/2.0/sql/warehouses/wh-123').reply(200, {})
      const plugin = await getPlugin()
      await plugin.prepare({ catalogConfig: { ...catalogConfig }, secrets: { ...secrets }, capabilities: [] })
    })

    it('should store the client secret and forget the token with OAuth', async () => {
      nock(HOST).post('/oidc/v1/token').reply(200, { access_token: 'oauth-token', expires_in: 3600 })
      mockConnectionTest()
      const plugin = await getPlugin()
      const { catalogConfig: newConfig, secrets: newSecrets } = await plugin.prepare({
        catalogConfig: { ...oauthConfig, clientSecret: 'oauth-secret', token: '********' },
        secrets: { ...secrets },
        capabilities: []
      })
      assert.equal((newConfig as DatabricksConfig).clientSecret, '********')
      assert.equal((newConfig as DatabricksConfig).token, undefined)
      assert.deepEqual(newSecrets, { clientSecret: 'oauth-secret' })
    })

    it('should forget the OAuth credentials with a token', async () => {
      mockConnectionTest()
      const plugin = await getPlugin()
      const { catalogConfig: newConfig, secrets: newSecrets } = await plugin.prepare({
        catalogConfig: { ...catalogConfig, token: 'dapi-12345', clientId: 'sp-id', clientSecret: '********' },
        secrets: { ...oauthSecrets },
        capabilities: []
      })
      assert.equal((newConfig as DatabricksConfig).clientId, undefined)
      assert.equal((newConfig as DatabricksConfig).clientSecret, undefined)
      assert.deepEqual(newSecrets, { token: 'dapi-12345' })
    })

    it('should forget an emptied secret and report it', async () => {
      const plugin = await getPlugin()
      const stored = { ...secrets }
      await assert.rejects(
        plugin.prepare({ catalogConfig: { ...catalogConfig, token: '' }, secrets: stored, capabilities: [] }),
        /Connection test failed: No Databricks access token/
      )
      assert.deepEqual(stored, {})
    })

    it('should give the reason of an authentication error', async () => {
      nock(HOST).get('/api/2.1/unity-catalog/catalogs').query(true).reply(401, { message: 'Invalid access token' })
      const plugin = await getPlugin()
      await assert.rejects(
        plugin.prepare({ catalogConfig: { ...catalogConfig }, secrets: { ...secrets }, capabilities: [] }),
        /Connection test failed: .*Invalid access token/
      )
    })

    it('should check the warehouse without running a statement', async () => {
      nock(HOST).get('/api/2.1/unity-catalog/catalogs').query(true).reply(200, {})
      nock(HOST).get('/api/2.0/sql/warehouses/wh-123').reply(404, { message: 'warehouse not found' })
      const plugin = await getPlugin()
      await assert.rejects(
        plugin.prepare({ catalogConfig: { ...catalogConfig }, secrets: { ...secrets }, capabilities: [] }),
        /Connection test failed: .*warehouse not found/
      )
    })

    it('should check the configured catalog', async () => {
      nock(HOST).get('/api/2.1/unity-catalog/catalogs/my%20catalog').reply(404, { message: 'catalog not found' })
      const plugin = await getPlugin()
      await assert.rejects(
        plugin.prepare({ catalogConfig: { ...catalogConfig, catalog: 'my catalog' }, secrets: { ...secrets }, capabilities: [] }),
        /Connection test failed: .*catalog not found/
      )
    })
  })

  describe('list', () => {
    const tablesPath = '/api/2.1/unity-catalog/tables'
    const schemasPath = '/api/2.1/unity-catalog/schemas'
    const catalogsPath = '/api/2.1/unity-catalog/catalogs'

    it('should list paginated catalogs, without the system and internal ones', async () => {
      nock(HOST).get(catalogsPath).query({ max_results: 0 }).reply(200, {
        catalogs: [
          { name: 'main', comment: 'Main catalog', catalog_type: 'MANAGED_CATALOG' },
          { name: 'system', catalog_type: 'SYSTEM_CATALOG' },
          { name: '__databricks_internal', catalog_type: 'INTERNAL_CATALOG' },
          { name: 'hive_metastore' },
          { name: 'browse', browse_only: true }
        ],
        next_page_token: 'page2'
      })
      // an empty page does not mean the end of the list
      nock(HOST).get(catalogsPath).query({ max_results: 0, page_token: 'page2' }).reply(200, { next_page_token: 'page3' })
      nock(HOST).get(catalogsPath).query({ max_results: 0, page_token: 'page3' }).reply(200, { catalogs: [{ name: 'second' }] })
      const plugin = await getPlugin()
      const res = await plugin.list!({ catalogConfig, secrets, params: {} })
      assert.equal(res.count, 2)
      assert.deepEqual(res.results.map(r => r.title), ['main', 'second'])
      assert.ok(res.results.every(r => r.type === 'folder'))
      assert.equal(res.path.length, 0)
    })

    it('should stop a pagination that never ends', async () => {
      nock(HOST).get(catalogsPath).query(true).times(1000).reply(200, { next_page_token: 'again' })
      const plugin = await getPlugin()
      await assert.rejects(plugin.list!({ catalogConfig, secrets, params: {} }), /Too many pages/)
    })

    it('should list schemas of the configured catalog and filter information_schema', async () => {
      nock(HOST).get(schemasPath).query({ catalog_name: 'main', max_results: 0 }).reply(200, {
        schemas: [
          { name: 'default', comment: 'Default schema' },
          { name: 'information_schema' },
          { name: 'browse', browse_only: true }
        ]
      })
      const plugin = await getPlugin()
      const res = await plugin.list!({ catalogConfig: { ...catalogConfig, catalog: 'main' }, secrets, params: {} })
      assert.deepEqual(res.results.map(r => r.title), ['default'])
      assert.deepEqual(res.results.map(r => r.id), ['main/default'])
      assert.equal(res.path.length, 0)
    })

    it('should list schemas of the selected catalog with a path', async () => {
      nock(HOST).get(schemasPath).query({ catalog_name: 'main', max_results: 0 }).reply(200, { schemas: [{ name: 'default' }] })
      const plugin = await getPlugin()
      const res = await plugin.list!({ catalogConfig, secrets, params: { currentFolderId: 'main' } })
      assert.deepEqual(res.results.map(r => r.id), ['main/default'])
      assert.deepEqual(res.path, [{ id: 'main', title: 'main', type: 'folder' }])
    })

    it('should list tables and views as csv resources, without the metric views', async () => {
      nock(HOST).get(tablesPath).query({
        catalog_name: 'main',
        schema_name: 'default',
        omit_columns: true,
        omit_properties: true,
        max_results: 0
      }).reply(200, {
        tables: [
          { name: 'T1', comment: 'Table 1', updated_at: 1704164645000, table_type: 'MANAGED' },
          { name: 'V1', table_type: 'VIEW' },
          { name: 'M1', table_type: 'METRIC_VIEW' },
          { name: 'B1', browse_only: true }
        ]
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
    })

    it('should filter results with the search param', async () => {
      nock(HOST).get(tablesPath).query(true).reply(200, { tables: [{ name: 'T1' }, { name: 'V1' }] })
      const plugin = await getPlugin()
      const res = await plugin.list!({ catalogConfig, secrets, params: { currentFolderId: 'main/default', q: 'v1' } })
      assert.equal(res.count, 1)
      assert.equal(res.results[0].title, 'V1')
    })

    it('should keep names with a slash or a percent sign in one segment', async () => {
      nock(HOST).get(schemasPath).query(true).reply(200, { schemas: [{ name: 'a/b' }] })
      nock(HOST).get(tablesPath).query({
        catalog_name: 'cat%1',
        schema_name: 'a/b',
        omit_columns: true,
        omit_properties: true,
        max_results: 0
      }).reply(200, { tables: [{ name: 'c/d' }] })
      const plugin = await getPlugin()
      const schemas = await plugin.list!({ catalogConfig, secrets, params: { currentFolderId: 'cat%251' } })
      assert.equal(schemas.results[0].id, 'cat%251/a%2Fb')
      const tables = await plugin.list!({ catalogConfig, secrets, params: { currentFolderId: schemas.results[0].id } })
      assert.equal(tables.results[0].id, 'cat%251/a%2Fb/c%2Fd')
      assert.deepEqual(tables.path.map(p => p.title), ['cat%1', 'a/b'])
      assert.equal(tables.path[1].id, 'cat%251/a%2Fb')
    })
  })

  describe('getResource', () => {
    it('should export every chunk of the documented response to a single csv', async () => {
      mockExport()
      const plugin = await getPlugin()
      const res = await plugin.getResource!(getResourceContext({ update: { metadata: true, schema: true } }))
      assert.equal(res.title, 'T1')
      assert.equal(res.format, 'csv')
      assert.equal(res.filePath, path.join(TMP_DIR, 'T1.csv'))
      assert.deepEqual(await csvLines(res.filePath), [
        'ID,PRICE,ACTIVE,CREATED,UPDATED,NAME',
        '1,1.50,true,2024-01-01,2024-01-02T03:04:05.000Z,a',
        '2,2.00,false,2024-02-01,,b',
        '3,3.00,true,2024-03-01,2024-03-02T00:00:00.000Z,null',
        '4,4.00,,,,"with, ""quotes""',
        'and a line break"'
      ])
      assert.deepEqual(await fs.readdir(TMP_DIR), ['T1.csv'], 'the temporary chunk files are removed')
    })

    it('should run the expected statement', async () => {
      nock(HOST, { reqheaders: { authorization: 'Bearer dapi-secret' } }).post(STATEMENTS, {
        warehouse_id: 'wh-123',
        statement: 'SELECT * FROM `main`.`default`.`T1`',
        format: 'JSON_ARRAY',
        disposition: 'EXTERNAL_LINKS',
        wait_timeout: '50s',
        on_wait_timeout: 'CONTINUE'
      }).reply(200, succeeded(chunkRows.slice(0, 1)))
      mockStorage(chunkRows.slice(0, 1))
      const plugin = await getPlugin()
      await plugin.getResource!(getResourceContext())
    })

    it('should quote the identifiers and keep the file in the working directory', async () => {
      nock(HOST).post(STATEMENTS, (body: any) => body.statement === 'SELECT * FROM `ca``t`.`a/b`.`../../é t`')
        .reply(200, succeeded(chunkRows.slice(0, 1)))
      mockStorage(chunkRows.slice(0, 1))
      const plugin = await getPlugin()
      const res = await plugin.getResource!(getResourceContext({ resourceId: 'ca`t/a%2Fb/..%2F..%2Fé t' }))
      assert.equal(res.title, '../../é t')
      assert.equal(path.dirname(path.resolve(res.filePath)), path.resolve(TMP_DIR))
    })

    it('should use the links of a response giving several chunks at once', async () => {
      nock(HOST).post(STATEMENTS).reply(200, {
        ...succeeded(),
        result: { external_links: [externalLink(0, 3), externalLink(1, 3), externalLink(2, 3)] }
      })
      mockStorage()
      const plugin = await getPlugin()
      const res = await plugin.getResource!(getResourceContext())
      assert.equal((await csvLines(res.filePath)).length, 6)
    })

    it('should fail when rows are missing instead of importing a partial file', async () => {
      const rows = chunkRows.slice(0, 2)
      nock(HOST).post(STATEMENTS).reply(200, { ...succeeded(rows), manifest: { ...manifest(rows), total_row_count: 99 } })
      mockChunkLinks(rows)
      mockStorage(rows)
      const plugin = await getPlugin()
      await assert.rejects(plugin.getResource!(getResourceContext()), /Incomplete Databricks export: 3 rows received out of 99/)
    })

    it('should fail when a chunk has no link', async () => {
      const rows = chunkRows.slice(0, 2)
      nock(HOST).post(STATEMENTS).reply(200, succeeded(rows))
      mockStorage(rows.slice(0, 1))
      nock(HOST).get(`${STATEMENTS}/stmt-1/result/chunks/1`).reply(200, {})
      const plugin = await getPlugin()
      await assert.rejects(plugin.getResource!(getResourceContext()), /No link for the Databricks result chunk 1/)
    })

    it('should write the header when the table has no rows', async () => {
      nock(HOST).post(STATEMENTS).reply(200, succeeded([]))
      const plugin = await getPlugin()
      const res = await plugin.getResource!(getResourceContext())
      assert.deepEqual(await csvLines(res.filePath), ['ID,PRICE,ACTIVE,CREATED,UPDATED,NAME'])
    })

    it('should throw instead of importing a truncated result', async () => {
      nock(HOST).post(STATEMENTS).reply(200, { ...succeeded(), manifest: { ...manifest(), truncated: true } })
      const plugin = await getPlugin()
      await assert.rejects(plugin.getResource!(getResourceContext()), /truncated at the 100 GiB export limit/)
    })

    it('should throw without a result schema', async () => {
      nock(HOST).post(STATEMENTS).reply(200, { statement_id: 'stmt-1', status: { state: 'SUCCEEDED' } })
      const plugin = await getPlugin()
      await assert.rejects(plugin.getResource!(getResourceContext()), /no result schema/)
    })

    it('should throw on an invalid resource id', async () => {
      const plugin = await getPlugin()
      await assert.rejects(plugin.getResource!(getResourceContext({ resourceId: 'main/default' })), /Invalid Databricks resource id/)
    })

    describe('schema', () => {
      const exportSchema = async (cols: unknown[], rows: unknown[][][] = []) => {
        mockExport(rows, cols)
        const plugin = await getPlugin()
        return plugin.getResource!(getResourceContext({ update: { metadata: false, schema: true } }))
      }

      it('should map the types', async () => {
        const res = await exportSchema(columns)
        assert.deepEqual(res.schema, [
          { key: 'id', type: 'integer', 'x-originalName': 'ID' },
          { key: 'price', type: 'number', 'x-originalName': 'PRICE' },
          { key: 'active', type: 'boolean', 'x-originalName': 'ACTIVE' },
          { key: 'created', type: 'string', format: 'date', 'x-originalName': 'CREATED' },
          { key: 'updated', type: 'string', format: 'date-time', 'x-originalName': 'UPDATED' },
          { key: 'name', type: 'string', 'x-originalName': 'NAME' }
        ])
      })

      it('should escape the keys like data-fair', async () => {
        const res = await exportSchema([
          { name: '_rescued_data', type_name: 'STRING', position: 0 },
          { name: 'Prix TTC (€)', type_name: 'DOUBLE', position: 1 },
          { name: '???', type_name: 'STRING', position: 2 }
        ])
        assert.deepEqual(res.schema?.map(field => field.key), ['rescued_data', 'prix_ttc_euro'])
        assert.deepEqual(res.schema?.map((field: any) => field['x-originalName']), ['_rescued_data', 'Prix TTC (€)'])
      })

      it('should map a decimal without scale to an integer', async () => {
        const res = await exportSchema([
          { name: 'a', type_name: 'DECIMAL', type_precision: 10, type_scale: 0, position: 0 },
          { name: 'b', type_name: 'DECIMAL', type_precision: 10, type_scale: 2, position: 1 }
        ])
        assert.deepEqual(res.schema?.map(field => field.type), ['integer', 'number'])
      })

      it('should import the other types as strings', async () => {
        const types = ['BINARY', 'INTERVAL', 'ARRAY', 'STRUCT', 'MAP', 'VARIANT', 'CHAR']
        const res = await exportSchema(types.map((type, position) => ({ name: `c${position}`, type_name: type, position })))
        assert.ok(res.schema?.every(field => field.type === 'string' && !field.format))
      })

      it('should sort the columns by position', async () => {
        const res = await exportSchema([
          { name: 'second', type_name: 'STRING', position: 1 },
          { name: 'first', type_name: 'STRING', position: 0 }
        ], [[['a', 'b']]])
        assert.deepEqual(await csvLines(res.filePath), ['first,second', 'a,b'])
      })

      it('should omit the schema when schema update is disabled', async () => {
        mockExport()
        const plugin = await getPlugin()
        const res = await plugin.getResource!(getResourceContext())
        assert.equal(res.schema, undefined)
      })
    })

    describe('values', () => {
      const exportValue = async (type: string, value: string | null) => {
        const cols = [{ name: 'value', type_name: type, position: 0 }]
        mockExport([[[value]]], cols)
        const plugin = await getPlugin()
        const res = await plugin.getResource!(getResourceContext())
        return (await csvLines(res.filePath))[1]
      }

      const cases: [string, string, string][] = [
        ['TIMESTAMP', '2024-01-02T03:04:05.000Z', '2024-01-02T03:04:05.000Z'],
        ['TIMESTAMP', '2024-01-02T03:04:05+01:00', '2024-01-02T03:04:05+01:00'],
        ['TIMESTAMP', '2024-01-02 03:04:05', '2024-01-02T03:04:05Z'],
        ['TIMESTAMP', '2024-01-02 03:04:05.123', '2024-01-02T03:04:05.123Z'],
        ['TIMESTAMP_NTZ', '2024-01-02T03:04:05.123', '2024-01-02T03:04:05'],
        ['TIMESTAMP_NTZ', '2024-01-02 03:04:05', '2024-01-02T03:04:05'],
        ['TIMESTAMP', 'not a date', 'not a date'],
        ['STRING', '2024-01-02 03:04:05', '2024-01-02 03:04:05']
      ]
      for (const [type, value, expected] of cases) {
        it(`should write the ${type} value "${value}" as "${expected}"`, async () => {
          assert.equal(await exportValue(type, value), expected)
        })
      }

      it('should write a null as an empty value and keep the "null" string', async () => {
        const cols = [{ name: 'a', type_name: 'STRING', position: 0 }, { name: 'b', type_name: 'STRING', position: 1 }]
        mockExport([[[null, 'null']]], cols)
        const plugin = await getPlugin()
        const res = await plugin.getResource!(getResourceContext())
        assert.equal((await csvLines(res.filePath))[1], ',null')
      })
    })

    describe('external links', () => {
      const singleChunk = chunkRows.slice(0, 1)

      it('should request a new link when a link has expired, without duplicating rows', async () => {
        nock(HOST).post(STATEMENTS).reply(200, succeeded(singleChunk))
        nock(STORAGE).get('/chunk-0').query(true).reply(403, '<Error>Request has expired</Error>')
        nock(HOST).get(`${STATEMENTS}/stmt-1/result/chunks/0`).reply(200, { external_links: [externalLink(0, 1)] })
        mockStorage(singleChunk)
        const plugin = await getPlugin()
        const res = await plugin.getResource!(getResourceContext())
        assert.equal((await csvLines(res.filePath)).length, 3)
      })

      it('should restart a chunk interrupted during its download', async () => {
        nock(HOST).post(STATEMENTS).reply(200, succeeded(singleChunk))
        nock(STORAGE).get('/chunk-0').query(true).replyWithError('connection reset')
        nock(HOST).get(`${STATEMENTS}/stmt-1/result/chunks/0`).reply(200, { external_links: [externalLink(0, 1)] })
        mockStorage(singleChunk)
        const plugin = await getPlugin()
        const res = await plugin.getResource!(getResourceContext())
        assert.equal((await csvLines(res.filePath)).length, 3)
      })

      it('should give up on a storage that keeps failing, without exposing the link', async () => {
        nock(HOST).post(STATEMENTS).reply(200, succeeded(singleChunk))
        nock(HOST).get(`${STATEMENTS}/stmt-1/result/chunks/0`).times(4).reply(200, { external_links: [externalLink(0, 1)] })
        nock(STORAGE).get('/chunk-0').query(true).times(5).reply(500, 'storage failure', { 'retry-after': '0' })
        const plugin = await getPlugin()
        const error = await plugin.getResource!(getResourceContext()).catch(err => err) as Error
        assert.match(error.message, /Failed to download the Databricks result chunk 0 \(HTTP 500\)/)
        assert.ok(!inspect(error, { depth: 10 }).includes(LINK_SIGNATURE))
      })

      it('should refuse a chunk that is not a JSON array', async () => {
        nock(HOST).post(STATEMENTS).reply(200, succeeded(singleChunk))
        nock(STORAGE).get('/chunk-0').query(true).reply(200, { rows: [] })
        const plugin = await getPlugin()
        await assert.rejects(plugin.getResource!(getResourceContext()), /Unexpected Databricks result chunk format/)
      })

      it('should refuse a link without https', async () => {
        nock(HOST).post(STATEMENTS).reply(200, {
          ...succeeded(singleChunk),
          result: { external_links: [{ ...externalLink(0, 1), external_link: 'http://storage.example/chunk-0' }] }
        })
        const plugin = await getPlugin()
        await assert.rejects(plugin.getResource!(getResourceContext()), /Invalid Databricks result chunk link/)
      })

      it('should refuse a link to a non public address', async () => {
        // nock is removed for the download, so that the real HTTP agents refuse the connection
        nock(HOST).post(STATEMENTS).reply(200, () => {
          nock.restore()
          return {
            ...succeeded(singleChunk),
            result: { external_links: [{ ...externalLink(0, 1), external_link: 'https://127.0.0.1:9/chunk-0' }] }
          }
        })
        try {
          const plugin = await getPlugin()
          await assert.rejects(plugin.getResource!(getResourceContext()), /it is not a public address/)
        } finally {
          nock.activate()
        }
      })
    })

    describe('statement execution', () => {
      it('should poll until the statement succeeds', async () => {
        nock(HOST).post(STATEMENTS).reply(200, { statement_id: 'stmt-1', status: { state: 'PENDING' } })
        nock(HOST).get(`${STATEMENTS}/stmt-1`).reply(200, { statement_id: 'stmt-1', status: { state: 'RUNNING' } })
        nock(HOST).get(`${STATEMENTS}/stmt-1`).reply(200, succeeded(chunkRows.slice(0, 1)))
        mockStorage(chunkRows.slice(0, 1))
        const plugin = await getPlugin()
        const res = await plugin.getResource!(getResourceContext())
        assert.ok(await fs.pathExists(res.filePath))
      })

      it('should throw on a failed statement', async () => {
        nock(HOST).post(STATEMENTS).reply(200, { statement_id: 'stmt-1', status: { state: 'FAILED', error: { message: 'Table not found' } } })
        const plugin = await getPlugin()
        await assert.rejects(plugin.getResource!(getResourceContext()), /Databricks statement failed: Table not found/)
      })

      it('should throw on a canceled statement', async () => {
        nock(HOST).post(STATEMENTS).reply(200, { statement_id: 'stmt-1', status: { state: 'CANCELED' } })
        const plugin = await getPlugin()
        await assert.rejects(plugin.getResource!(getResourceContext()), /Databricks statement canceled/)
      })

      it('should cancel a statement that exceeds the timeout', async () => {
        let clock = Date.now()
        const now = mock.method(Date, 'now', () => clock)
        nock(HOST).post(STATEMENTS).reply(200, { statement_id: 'stmt-1', status: { state: 'RUNNING' } })
        nock(HOST).get(`${STATEMENTS}/stmt-1`).reply(200, () => {
          clock += 2 * 3600 * 1000
          return { statement_id: 'stmt-1', status: { state: 'RUNNING' } }
        })
        const cancel = nock(HOST).post(`${STATEMENTS}/stmt-1/cancel`).reply(200, {})
        try {
          const plugin = await getPlugin()
          await assert.rejects(plugin.getResource!(getResourceContext()), /did not finish after 60 minutes/)
        } finally {
          now.mock.restore()
        }
        assert.ok(cancel.isDone())
      })

      it('should cancel the statement when the polling fails', async () => {
        nock(HOST).post(STATEMENTS).reply(200, { statement_id: 'stmt-1', status: { state: 'PENDING' } })
        nock(HOST).get(`${STATEMENTS}/stmt-1`).reply(403, { message: 'token revoked' })
        const cancel = nock(HOST).post(`${STATEMENTS}/stmt-1/cancel`).reply(200, {})
        const plugin = await getPlugin()
        await assert.rejects(plugin.getResource!(getResourceContext()), /token revoked/)
        assert.ok(cancel.isDone())
      })

      it('should keep the polling error when the cancellation fails', async () => {
        nock(HOST).post(STATEMENTS).reply(200, { statement_id: 'stmt-1', status: { state: 'PENDING' } })
        nock(HOST).get(`${STATEMENTS}/stmt-1`).reply(403, { message: 'token revoked' })
        nock(HOST).post(`${STATEMENTS}/stmt-1/cancel`).reply(403, { message: 'cancel refused' })
        const plugin = await getPlugin()
        await assert.rejects(plugin.getResource!(getResourceContext()), /token revoked/)
      })

      it('should survive a temporary failure while polling', async () => {
        nock(HOST).post(STATEMENTS).reply(200, { statement_id: 'stmt-1', status: { state: 'PENDING' } })
        nock(HOST).get(`${STATEMENTS}/stmt-1`).reply(503, {}, { 'retry-after': '0' })
        nock(HOST).get(`${STATEMENTS}/stmt-1`).reply(200, succeeded(chunkRows.slice(0, 1)))
        mockStorage(chunkRows.slice(0, 1))
        const plugin = await getPlugin()
        const res = await plugin.getResource!(getResourceContext())
        assert.ok(await fs.pathExists(res.filePath))
      })
    })
  })
})
