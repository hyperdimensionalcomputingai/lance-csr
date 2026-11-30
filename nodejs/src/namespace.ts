/**
 * Resolving table names to Lance datasets in a directory.
 *
 * @module
 */

/**
 * Resolves each table name to the Lance dataset `<baseUri>/<name>.lance`.
 *
 * A LanceDB database directory has this layout, locally or on an object store. Pass it to
 * `CypherEngine.create` in place of the `datasets` object, or to
 * `CypherQuery.executeWithNamespace`.
 */
export class DirNamespace {
  /** The directory that holds the datasets. */
  readonly baseUri: string;
  /** Lance storage options every dataset opens with. */
  readonly storageOptions: Record<string, string>;

  /**
   * @param baseUri - The directory that holds the datasets: a local path or an
   * object-store URI such as `s3://bucket/mydb`.
   * @param storageOptions - Lance storage options (credentials, region, endpoint) for
   * every dataset it opens. Left out, the environment's defaults apply, such as the
   * `AWS_*` variables.
   */
  constructor(baseUri: string, storageOptions: Record<string, string> = {}) {
    if (typeof baseUri !== "string") {
      throw new TypeError("baseUri must be a string");
    }
    if (typeof storageOptions !== "object" || storageOptions === null) {
      throw new TypeError("storageOptions must be an object of strings");
    }
    this.baseUri = baseUri.replace(/\/+$/, "");
    this.storageOptions = { ...storageOptions };
  }
}
