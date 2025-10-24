import { createTestSuite } from '@workflow/world-testing';
import { MongoMemoryServer } from 'mongodb-memory-server';
import { beforeAll, test } from 'vitest';

let mongo: MongoMemoryServer;

beforeAll(async () => {
  mongo = await MongoMemoryServer.create();
  const uri = mongo.getUri('workflow');

  process.env.WORKFLOW_MONGODB_URI = uri;
  process.env.WORKFLOW_MONGODB_DB = 'workflow';

  return async () => {
    await mongo.stop();
  };
}, 120_000);

test('smoke', () => {});
createTestSuite('./dist/index.js');
