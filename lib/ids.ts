/**
 * Unity Catalog identifiers can contain almost any character when quoted, so
 * every identifier interpolated in SQL must be wrapped in backticks with the
 * embedded backticks doubled.
 */
export const quoteIdentifier = (name: string) => `\`${name.replace(/`/g, '``')}\``

/** Split a folder id (e.g. "CATALOG/SCHEMA") into its non empty segments. */
export const folderSegments = (currentFolderId?: string): string[] =>
  (currentFolderId ?? '').replace(/^\.\//, '').split('/').filter(Boolean)

/** Split a resource id (e.g. "CATALOG/SCHEMA/TABLE") into its three identifiers. */
export const resourceParts = (resourceId: string): [string, string, string] => {
  const parts = folderSegments(resourceId)
  if (parts.length !== 3) throw new Error(`Invalid Databricks resource id: ${resourceId}`)
  return parts as [string, string, string]
}

/** Build a safe file name from a table name, which may contain path separators. */
export const csvFileName = (table: string) => `${table.replace(/[^\w.-]+/g, '_')}.csv`
