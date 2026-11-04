/**
 * Unity Catalog identifiers can contain almost any character when quoted, so
 * every identifier interpolated in SQL must be wrapped in backticks with the
 * embedded backticks doubled.
 */
export const quoteIdentifier = (name: string) => `\`${name.replace(/`/g, '``')}\``

/**
 * Ids join the identifiers with "/". Only "%" and "/" are escaped inside a segment,
 * so the ids of identifiers without these characters stay unchanged.
 */
const encodeSegment = (name: string) => name.replace(/[%/]/g, c => c === '%' ? '%25' : '%2F')
const decodeSegment = (segment: string) => segment.replace(/%(25|2F)/gi, m => m === '%25' ? '%' : '/')

/** Build a folder or resource id (e.g. "CATALOG/SCHEMA/TABLE") from its identifiers. */
export const buildId = (...names: string[]) => names.map(encodeSegment).join('/')

/** Split a folder id (e.g. "CATALOG/SCHEMA") into its non empty identifiers. */
export const folderSegments = (currentFolderId?: string): string[] =>
  (currentFolderId ?? '').split('/').filter(Boolean).map(decodeSegment)

/** Split a resource id (e.g. "CATALOG/SCHEMA/TABLE") into its three identifiers. */
export const resourceParts = (resourceId: string): [string, string, string] => {
  const parts = folderSegments(resourceId)
  if (parts.length !== 3) throw new Error(`Invalid Databricks resource id: ${resourceId}`)
  return parts as [string, string, string]
}

/** Build a safe file name from a table name, which may contain path separators. */
export const csvFileName = (table: string) => `${table.replace(/[^\p{L}\p{N}._-]+/gu, '_')}.csv`
