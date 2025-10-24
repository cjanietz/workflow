import type { Queue } from '@workflow/world';
import { createEmbeddedWorld } from '@workflow/world-local';

export function createQueue(): Queue {
  const port = process.env.PORT ? Number(process.env.PORT) : undefined;
  const embeddedWorld = createEmbeddedWorld({ dataDir: undefined, port });
  return {
    queue: embeddedWorld.queue,
    createQueueHandler: embeddedWorld.createQueueHandler,
    async getDeploymentId() {
      return 'mongodb';
    },
  };
}
