export interface MongoWorldConfig {
  uri: string;
  /**
   * Optional database name. If not provided, the name from the connection
   * string will be used. Falls back to `workflow` when absent.
   */
  dbName?: string;
  /**
   * Optional prefix applied to MongoDB collection names so multiple
   * environments can share the same database.
   */
  collectionPrefix?: string;
  /**
   * Number of concurrent queue workers. Currently unused but reserved for
   * future parity with other worlds.
   */
  queueConcurrency?: number;
}
