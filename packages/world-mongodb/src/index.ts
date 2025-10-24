import type { AuthProvider, World } from '@workflow/world';
import { MongoClient } from 'mongodb';
import type { MongoWorldConfig } from './config.js';
import { createQueue } from './queue.js';
import { createStorage, type MongoStorageCollections } from './storage.js';
import { createStreamer, type StreamDocument } from './streamer.js';
import { inferDatabaseName } from './util.js';

const DEFAULT_URI = 'mongodb://127.0.0.1:27017/workflow';

export function createWorld(
  config: MongoWorldConfig = {
    uri: process.env.WORKFLOW_MONGODB_URI || DEFAULT_URI,
    dbName: process.env.WORKFLOW_MONGODB_DB,
    collectionPrefix: process.env.WORKFLOW_MONGODB_COLLECTION_PREFIX,
  }
): World & { start(): Promise<void> } {
  const uri = config.uri ?? DEFAULT_URI;
  const dbName =
    config.dbName ||
    process.env.WORKFLOW_MONGODB_DB ||
    inferDatabaseName(uri) ||
    'workflow';
  const collectionPrefix =
    config.collectionPrefix ||
    process.env.WORKFLOW_MONGODB_COLLECTION_PREFIX ||
    'workflow_';

  const client = new MongoClient(uri, {});
  const connectPromise = client.connect();
  const ready = async () => {
    await connectPromise;
  };
  const db = client.db(dbName);

  const collections: MongoStorageCollections = {
    runs: db.collection(`${collectionPrefix}runs`),
    steps: db.collection(`${collectionPrefix}steps`),
    events: db.collection(`${collectionPrefix}events`),
    hooks: db.collection(`${collectionPrefix}hooks`),
  };

  const streams = db.collection<StreamDocument>(`${collectionPrefix}streams`);

  const storageFactory = createStorage(collections, ready);
  const { ensureIndexes: ensureStorageIndexes, ...storage } = storageFactory;

  const streamerFactory = createStreamer(streams, ready);
  const { ensureIndexes: ensureStreamIndexes, ...streamer } = streamerFactory;

  const queue = createQueue();
  const auth = createAuthProvider(client, dbName, ready);

  return {
    ...storage,
    ...queue,
    ...streamer,
    ...auth,
    async start() {
      await ready();
      await Promise.all([ensureStorageIndexes(), ensureStreamIndexes()]);
    },
  };
}

function createAuthProvider(
  client: MongoClient,
  dbName: string,
  ready: () => Promise<void>
): AuthProvider {
  return {
    async getAuthInfo() {
      return {
        environment: 'mongodb',
        ownerId: 'mongodb',
        projectId: 'mongodb',
      };
    },
    async checkHealth() {
      try {
        await ready();
        await client.db(dbName).command({ ping: 1 });
        return {
          success: true,
          message: 'MongoDB connection is healthy',
          data: { healthy: true },
        };
      } catch (error) {
        return {
          success: false,
          message: error instanceof Error ? error.message : String(error),
          data: { healthy: false },
        };
      }
    },
  };
}
