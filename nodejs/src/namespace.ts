/**
 * Resolving table names to Lance datasets in a directory.
 *
 * @module
 */

/**
 * A Lance namespace for one directory: the table `name` is `<baseUri>/<name>.lance`.
 *
 * In Lance, a [namespace](https://lance.org/format/namespace/) is whatever organizes a set
 * of tables and says, given a table's name, where its data lives and how to open it. This
 * is the simplest kind, and the layout of a LanceDB database, locally or on an object
 * store. Pass it to `CypherEngine.create` in place of the `datasets` object, or to
 * `CypherQuery.executeWithNamespace`, and each node label and relationship type is opened
 * as the table of that name. A name containing `/` or `\\`, or equal to `.` or `..`, is an
 * error instead of opening a table outside `baseUri`. See
 * [Directory namespaces](https://lance-csr.hdclabs.ai/lance/#directory-namespaces).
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
