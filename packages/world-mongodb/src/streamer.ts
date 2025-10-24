import { EventEmitter } from 'node:events';
import type { Streamer } from '@workflow/world';
import type { Collection } from 'mongodb';
import { monotonicFactory } from 'ulid';
import { getChunkBytes } from './util.js';

export interface StreamDocument {
  _id: string;
  streamId: string;
  chunkId: string;
  data: Buffer;
  eof: boolean;
  createdAt: Date;
}

export interface MongoStreamer extends Streamer {
  ensureIndexes(): Promise<void>;
}

interface StreamChunkEvent {
  id: `chnk_${string}`;
  data: Uint8Array;
  eof: boolean;
}

const monotonic = monotonicFactory();
const genChunkId = () => `chnk_${monotonic()}` as const;

export function createStreamer(
  collection: Collection<StreamDocument>,
  ready: () => Promise<void>
): MongoStreamer {
  const events = new EventEmitter<{
    [key: `stream:${string}`]: [StreamChunkEvent];
  }>();

  async function ensureIndexes() {
    await ready();
    await Promise.all([
      collection.createIndex({ streamId: 1, chunkId: 1 }, { unique: true }),
      collection.createIndex({ streamId: 1, createdAt: 1 }),
    ]);
  }

  async function insertChunk(doc: Omit<StreamDocument, '_id'>) {
    const record = { ...doc, _id: doc.chunkId };
    await collection.insertOne(record);
    events.emit(`stream:${doc.streamId}` as const, {
      id: doc.chunkId as `chnk_${string}`,
      data: getChunkBytes(doc.data),
      eof: doc.eof,
    });
  }

  const streamer: Streamer = {
    async writeToStream(name, chunk) {
      await ready();
      const buffer =
        typeof chunk === 'string'
          ? Buffer.from(chunk)
          : Buffer.isBuffer(chunk)
            ? chunk
            : Buffer.from(chunk);

      await insertChunk({
        streamId: name,
        chunkId: genChunkId(),
        data: buffer,
        eof: false,
        createdAt: new Date(),
      });
    },

    async closeStream(name) {
      await ready();
      await insertChunk({
        streamId: name,
        chunkId: genChunkId(),
        data: Buffer.alloc(0),
        eof: true,
        createdAt: new Date(),
      });
    },

    async readFromStream(name, startIndex = 0) {
      await ready();
      let release: (() => void) | undefined;
      return new ReadableStream<Uint8Array>({
        async start(controller) {
          const key = `stream:${name}` as const;
          let lastChunkId = '';
          let offset = startIndex;
          let buffer: StreamChunkEvent[] | null = [];

          const shouldSkip = (event: StreamChunkEvent) => {
            if (lastChunkId >= event.id) {
              return true;
            }
            if (offset > 0) {
              offset--;
              return true;
            }
            return false;
          };

          const deliver = (event: StreamChunkEvent) => {
            if (event.data.byteLength) {
              controller.enqueue(event.data);
            }
            if (event.eof) {
              release?.();
              controller.close();
            }
            lastChunkId = event.id;
          };

          function enqueue(event: StreamChunkEvent) {
            if (shouldSkip(event)) {
              return;
            }
            deliver(event);
          }

          function onChunk(event: StreamChunkEvent) {
            if (buffer) {
              buffer.push(event);
              return;
            }
            enqueue(event);
          }

          events.on(key, onChunk);
          release = () => {
            events.off(key, onChunk);
          };

          const docs = await collection
            .find({ streamId: name })
            .sort({ chunkId: 1 })
            .toArray();

          for (const doc of docs) {
            enqueue({
              id: doc.chunkId as `chnk_${string}`,
              data: getChunkBytes(doc.data),
              eof: doc.eof,
            });
          }

          if (buffer?.length) {
            const pending = buffer;
            buffer = null;
            for (const event of pending) {
              enqueue(event);
            }
          } else {
            buffer = null;
          }
        },
        cancel() {
          release?.();
        },
      });
    },
  };

  return {
    ...streamer,
    ensureIndexes,
  };
}
