import type { DatabricksConfig } from '#types'

/**
 * Normalize the workspace URL and reject a host without protocol, which is a
 * common configuration mistake and produces opaque fetch failures.
 */
export const databricksBaseUrl = (host: string): string => {
  const url = host.trim().replace(/\/+$/, '')
  if (!/^https?:\/\//i.test(url)) throw new Error(`Invalid Databricks workspace URL: ${host}`)
  return url
}

/**
 * Resolve the token for the Databricks driver.
 * The masked token ("********") is replaced by the deciphered secret.
 */
export const databricksToken = (catalogConfig: DatabricksConfig, secrets: Record<string, string>): string =>
  catalogConfig.token === '********' ? secrets.token : catalogConfig.token

/**
 * Call the Databricks REST API with the workspace token.
 * Errors are enriched with the target host and the response body, which is
 * where Databricks puts the useful message (invalid token, missing privilege).
 */
export const databricksFetch = async (
  catalogConfig: DatabricksConfig,
  secrets: Record<string, string>,
  path: string,
  init: RequestInit = {}
): Promise<Response> => {
  const baseUrl = databricksBaseUrl(catalogConfig.host)
  let response: Response
  try {
    response = await fetch(`${baseUrl}${path}`, {
      ...init,
      headers: {
        Authorization: `Bearer ${databricksToken(catalogConfig, secrets)}`,
        ...(init.body ? { 'Content-Type': 'application/json' } : {}),
        ...init.headers
      }
    })
  } catch (err) {
    throw new Error(`Databricks request failed on ${baseUrl}: ${(err as Error).message}`, { cause: err })
  }
  if (!response.ok) {
    const body = await response.text().catch(() => '')
    throw new Error(`Databricks API error ${response.status} on ${path}: ${body.slice(0, 1000)}`)
  }
  return response
}

/** Run a request against the Databricks REST API and return its JSON body. */
export const databricksJson = async <T>(
  catalogConfig: DatabricksConfig,
  secrets: Record<string, string>,
  path: string,
  init?: RequestInit
): Promise<T> => (await databricksFetch(catalogConfig, secrets, path, init)).json() as Promise<T>
