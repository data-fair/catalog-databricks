import axios from '@data-fair/lib-node/axios.js'
import type { AxiosRequestConfig } from 'axios'
import type { DatabricksConfig } from '#types'

/** The value displayed in the config in place of a secret stored in the catalog secrets. */
export const MASKED_SECRET = '********'

// the DNS zones of the workspaces in the public, government and sovereign clouds
const WORKSPACE_DNS_ZONES = [
  '.cloud.databricks.com',
  '.cloud.databricks.us',
  '.gcp.databricks.com',
  '.azuredatabricks.net',
  '.databricks.azure.us',
  '.databricks.azure.cn'
]

const REQUEST_TIMEOUT_MS = 60_000
const MAX_ATTEMPTS = 5
const MAX_RETRY_DELAY_MS = 60_000
// renew an OAuth access token before it expires during a request
const TOKEN_EXPIRY_MARGIN_MS = 60_000

/**
 * Only accept the URL of a workspace: credentials are sent to this host, and a user
 * could otherwise send the stored ones to its own server or reach internal services.
 * Anything after the host is ignored, like the "?o=" of the URLs copied from Azure.
 */
export const databricksBaseUrl = (host: string): string => {
  let url: URL | undefined
  try {
    url = new URL(host.trim())
  } catch {}
  const hostname = url?.hostname ?? ''
  const valid = url?.protocol === 'https:' && !url.port && WORKSPACE_DNS_ZONES.some(zone => hostname.endsWith(zone))
  if (!valid) throw new Error(`Invalid Databricks workspace URL: ${host}`)
  return (url as URL).origin
}

const secret = (value: string | undefined, stored: string | undefined) => value === MASKED_SECRET ? stored : value

/**
 * An error safe to log: it never references the request, which holds the credentials.
 */
export class DatabricksError extends Error {
  retryable: boolean
  retryAfterMs?: number

  constructor (message: string, retryable = false, retryAfterMs?: number) {
    super(message)
    this.name = 'DatabricksError'
    this.retryable = retryable
    this.retryAfterMs = retryAfterMs
  }
}

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms))

/** Read the Retry-After header of a failed response, in seconds in the Databricks API. */
export const retryAfterMs = (err: any): number | undefined => {
  const seconds = Number.parseInt(err?.headers?.['retry-after'])
  return Number.isNaN(seconds) ? undefined : Math.min(seconds * 1000, MAX_RETRY_DELAY_MS)
}

/** Repeat an operation on retryable errors, with an exponential backoff. */
export const withRetries = async <T>(operation: (attempt: number) => Promise<T>): Promise<T> => {
  for (let attempt = 1; ; attempt++) {
    try {
      return await operation(attempt)
    } catch (err) {
      if (!(err instanceof DatabricksError) || !err.retryable || attempt >= MAX_ATTEMPTS) throw err
      await sleep(err.retryAfterMs ?? 1000 * 2 ** (attempt - 1))
    }
  }
}

/** Databricks puts the useful message (invalid token, missing privilege) in the body. */
const errorDetail = (data: any): string => {
  const detail = data?.error_description ?? data?.message ?? data
  return (typeof detail === 'string' ? detail : JSON.stringify(detail ?? '')).slice(0, 1000)
}

const isRetryable = (method: 'get' | 'post', status?: number) => {
  if (method === 'get') return status === undefined || status === 429 || status >= 500
  // a POST may have started on the server, only repeat it if it was refused
  return status === 429 || status === 503
}

const toDatabricksError = (err: any, baseUrl: string, method: 'get' | 'post', path: string) => {
  const status: number | undefined = err.status
  if (err.code === 'ERR_SSRF_BLOCKED') return new DatabricksError(err.message)
  const message = status === undefined
    ? `Databricks request failed on ${baseUrl}: ${err.message}`
    : `Databricks API error ${status} on ${path}: ${errorDetail(err.data)}`
  return new DatabricksError(message, isRetryable(method, status), retryAfterMs(err))
}

export type DatabricksClient = {
  get: <T>(path: string, params?: Record<string, string>) => Promise<T>
  post: <T>(path: string, body?: unknown) => Promise<T>
}

/**
 * Build a client of the REST API of the workspace, resolving the credentials
 * of the configured authentication method. Masked secrets ("********") are
 * replaced by the deciphered ones.
 */
export const databricksClient = (catalogConfig: DatabricksConfig, secrets: Record<string, string>): DatabricksClient => {
  const baseUrl = databricksBaseUrl(catalogConfig.host)
  let oauthToken: { value: string, expiresAt: number } | undefined

  const send = async <T>(method: 'get' | 'post', path: string, config: AxiosRequestConfig): Promise<T> => {
    try {
      // credentials must not follow a redirect
      const response = await axios.request<T>({ method, url: `${baseUrl}${path}`, timeout: REQUEST_TIMEOUT_MS, maxRedirects: 0, ...config })
      return response.data
    } catch (err) {
      throw toDatabricksError(err, baseUrl, method, path)
    }
  }

  const accessToken = async (): Promise<string> => {
    if (catalogConfig.authMethod !== 'oauth') {
      const token = secret(catalogConfig.token, secrets.token)
      if (!token) throw new DatabricksError('No Databricks access token')
      return token
    }
    if (oauthToken && Date.now() < oauthToken.expiresAt - TOKEN_EXPIRY_MARGIN_MS) return oauthToken.value
    const clientSecret = secret(catalogConfig.clientSecret, secrets.clientSecret)
    if (!catalogConfig.clientId || !clientSecret) throw new DatabricksError('No Databricks OAuth client credentials')
    const data = await send<{ access_token: string, expires_in: number }>('post', '/oidc/v1/token', {
      auth: { username: catalogConfig.clientId, password: clientSecret },
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      data: 'grant_type=client_credentials&scope=all-apis'
    })
    oauthToken = { value: data.access_token, expiresAt: Date.now() + data.expires_in * 1000 }
    return oauthToken.value
  }

  const authenticated = async <T>(method: 'get' | 'post', path: string, config: AxiosRequestConfig) => withRetries(async () =>
    send<T>(method, path, { ...config, headers: { Authorization: `Bearer ${await accessToken()}` } })
  )

  return {
    get: (path, params) => authenticated('get', path, { params }),
    post: (path, body) => authenticated('post', path, { data: body ?? {} })
  }
}
