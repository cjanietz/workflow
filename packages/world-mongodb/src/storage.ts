import { WorkflowAPIError } from '@workflow/errors';
import type {
  CreateWorkflowRunRequest,
  Event,
  Hook,
  ListEventsByCorrelationIdParams,
  ListEventsParams,
  ListHooksParams,
  ListWorkflowRunsParams,
  PaginatedResponse,
  Step,
  Storage,
  UpdateStepRequest,
  UpdateWorkflowRunRequest,
  WorkflowRun,
} from '@workflow/world';
import type {
  Collection,
  Filter,
  MongoServerError,
  OptionalUnlessRequiredId,
  UpdateFilter,
} from 'mongodb';
import { monotonicFactory } from 'ulid';
import { map } from './util.js';

type ResolveData = 'none' | 'all';

const DUPLICATE_KEY = 11000;
const DEFAULT_LIMIT = 20;

type Serialized = Record<string, unknown> | undefined;

export interface RunDocument {
  _id: string;
  runId: string;
  deploymentId: string;
  status: WorkflowRun['status'];
  workflowName: string;
  executionContext?: Serialized;
  input: unknown[];
  output?: unknown;
  error?: string;
  errorCode?: string;
  startedAt?: Date;
  completedAt?: Date;
  createdAt: Date;
  updatedAt: Date;
}

export interface StepDocument {
  _id: string;
  runId: string;
  stepId: string;
  stepName: string;
  status: Step['status'];
  input: unknown[];
  output?: unknown;
  error?: string;
  errorCode?: string;
  attempt: number;
  startedAt?: Date;
  completedAt?: Date;
  createdAt: Date;
  updatedAt: Date;
}

export interface EventDocument {
  _id: string;
  runId: string;
  eventId: string;
  eventType: Event['eventType'];
  correlationId?: string;
  eventData?: unknown;
  createdAt: Date;
}

export interface HookDocument {
  _id: string;
  runId: string;
  hookId: string;
  token: string;
  ownerId: string;
  projectId: string;
  environment: string;
  metadata?: unknown;
  createdAt: Date;
}

export interface MongoStorageCollections {
  runs: Collection<RunDocument>;
  steps: Collection<StepDocument>;
  events: Collection<EventDocument>;
  hooks: Collection<HookDocument>;
}

export interface MongoStorage extends Storage {
  ensureIndexes(): Promise<void>;
}

const ulid = monotonicFactory();

export function createStorage(
  collections: MongoStorageCollections,
  ready: () => Promise<void>
): MongoStorage {
  async function ensureIndexes() {
    await ready();
    await Promise.all([
      collections.runs.createIndex({ runId: 1 }, { unique: true }),
      collections.runs.createIndex({ workflowName: 1, runId: -1 }),
      collections.runs.createIndex({ status: 1, runId: -1 }),
      collections.steps.createIndex({ runId: 1, stepId: 1 }, { unique: true }),
      collections.steps.createIndex({ runId: 1, stepId: -1 }),
      collections.events.createIndex({ runId: 1, eventId: 1 }),
      collections.events.createIndex({ eventId: 1 }, { unique: true }),
      collections.events.createIndex({ correlationId: 1, eventId: 1 }),
      collections.hooks.createIndex({ hookId: 1 }, { unique: true }),
      collections.hooks.createIndex({ token: 1 }, { unique: true }),
      collections.hooks.createIndex({ runId: 1, hookId: -1 }),
    ]);
  }

  const runs: Storage['runs'] = {
    async create(data: CreateWorkflowRunRequest) {
      await ready();
      const runId = `wrun_${ulid()}`;
      const now = new Date();
      const doc: OptionalUnlessRequiredId<RunDocument> = {
        _id: runId,
        runId,
        deploymentId: data.deploymentId,
        status: 'pending',
        workflowName: data.workflowName,
        executionContext: map(
          data.executionContext,
          (ctx) => ctx as Serialized
        ),
        input: data.input as unknown[],
        createdAt: now,
        updatedAt: now,
      };

      try {
        await collections.runs.insertOne(doc);
      } catch (error) {
        if (isDuplicateKeyError(error)) {
          throw new WorkflowAPIError(`Run ${runId} already exists`, {
            status: 409,
          });
        }
        throw error;
      }

      return filterRunData(runFromDocument(doc), 'all');
    },

    async get(id, params) {
      await ready();
      const run = await collections.runs.findOne({ runId: id });
      if (!run) {
        throw new WorkflowAPIError(`Run not found: ${id}`, { status: 404 });
      }
      return filterRunData(runFromDocument(run), params?.resolveData ?? 'all');
    },

    async update(id, data) {
      await ready();
      const current = await collections.runs.findOne({ runId: id });
      if (!current) {
        throw new WorkflowAPIError(`Run not found: ${id}`, { status: 404 });
      }

      const now = new Date();
      const ops = createUpdateOps<RunDocument>({ updatedAt: now });
      applyRunStatusUpdate(ops, data, current, now);
      applyRunOptionals(ops, data);

      const updateDoc = buildUpdateDoc(ops);
      const result = await collections.runs.findOneAndUpdate(
        { runId: id },
        updateDoc,
        { returnDocument: 'after' }
      );
      if (!result) {
        throw new WorkflowAPIError(`Run not found: ${id}`, { status: 404 });
      }
      return filterRunData(runFromDocument(result), 'all');
    },

    async list(params?: ListWorkflowRunsParams) {
      await ready();
      const limit = params?.pagination?.limit ?? DEFAULT_LIMIT;
      const sortOrder = params?.pagination?.sortOrder ?? 'desc';
      const filter: Filter<RunDocument> = {};

      if (params?.workflowName) {
        filter.workflowName = params.workflowName;
      }
      if (params?.status) {
        filter.status = params.status;
      }

      const cursorValue = params?.pagination?.cursor;
      if (cursorValue) {
        filter.runId =
          sortOrder === 'desc' ? { $lt: cursorValue } : { $gt: cursorValue };
      }

      const docs = await collections.runs
        .find(filter)
        .sort({ runId: sortOrder === 'desc' ? -1 : 1 })
        .limit(limit + 1)
        .toArray();

      const values = docs.slice(0, limit).map(runFromDocument);
      const hasMore = docs.length > limit;
      const resolveData = params?.resolveData ?? 'all';

      return {
        data: values.map((run) => filterRunData(run, resolveData)),
        hasMore,
        cursor: values.at(-1)?.runId ?? null,
      };
    },

    async cancel(id, params) {
      await ready();
      const now = new Date();
      const result = await collections.runs.findOneAndUpdate(
        { runId: id },
        {
          $set: {
            status: 'cancelled',
            completedAt: now,
            updatedAt: now,
          },
        },
        { returnDocument: 'after' }
      );
      if (!result) {
        throw new WorkflowAPIError(`Run not found: ${id}`, { status: 404 });
      }
      return filterRunData(
        runFromDocument(result),
        params?.resolveData ?? 'all'
      );
    },

    async pause(id, params) {
      await ready();
      const now = new Date();
      const result = await collections.runs.findOneAndUpdate(
        { runId: id },
        {
          $set: {
            status: 'paused',
            updatedAt: now,
          },
        },
        { returnDocument: 'after' }
      );
      if (!result) {
        throw new WorkflowAPIError(`Run not found: ${id}`, { status: 404 });
      }
      return filterRunData(
        runFromDocument(result),
        params?.resolveData ?? 'all'
      );
    },

    async resume(id, params) {
      await ready();
      const now = new Date();
      const result = await collections.runs.findOneAndUpdate(
        { runId: id, status: 'paused' },
        {
          $set: {
            status: 'running',
            updatedAt: now,
          },
        },
        { returnDocument: 'after' }
      );
      if (!result) {
        throw new WorkflowAPIError(`Paused run not found: ${id}`, {
          status: 404,
        });
      }
      return filterRunData(
        runFromDocument(result),
        params?.resolveData ?? 'all'
      );
    },
  };

  const steps: Storage['steps'] = {
    async create(runId, data) {
      await ready();
      const now = new Date();
      const doc: OptionalUnlessRequiredId<StepDocument> = {
        _id: `${runId}:${data.stepId}`,
        runId,
        stepId: data.stepId,
        stepName: data.stepName,
        status: 'pending',
        input: data.input as unknown[],
        attempt: 1,
        createdAt: now,
        updatedAt: now,
      };

      try {
        await collections.steps.insertOne(doc);
      } catch (error) {
        if (isDuplicateKeyError(error)) {
          throw new WorkflowAPIError(`Step ${data.stepId} already exists`, {
            status: 409,
          });
        }
        throw error;
      }

      return stepFromDocument(doc);
    },

    async get(runId, stepId) {
      await ready();
      const step = await collections.steps.findOne({ runId, stepId });
      if (!step) {
        throw new WorkflowAPIError(`Step not found: ${stepId}`, {
          status: 404,
        });
      }
      return stepFromDocument(step);
    },

    async update(runId, stepId, data) {
      await ready();
      const current = await collections.steps.findOne({ runId, stepId });
      if (!current) {
        throw new WorkflowAPIError(`Step not found: ${stepId}`, {
          status: 404,
        });
      }
      const now = new Date();
      const ops = createUpdateOps<StepDocument>({ updatedAt: now });
      applyStepStatusUpdate(ops, data, current, now);
      applyStepOptionals(ops, data);

      const updateDoc = buildUpdateDoc(ops);
      const result = await collections.steps.findOneAndUpdate(
        { runId, stepId },
        updateDoc,
        { returnDocument: 'after' }
      );
      if (!result) {
        throw new WorkflowAPIError(`Step not found: ${stepId}`, {
          status: 404,
        });
      }
      return stepFromDocument(result);
    },

    async list(params) {
      await ready();
      const limit = params?.pagination?.limit ?? DEFAULT_LIMIT;
      const sortOrder = params?.pagination?.sortOrder ?? 'desc';
      const filter: Filter<StepDocument> = { runId: params.runId };
      const cursorValue = params?.pagination?.cursor;
      if (cursorValue) {
        filter.stepId =
          sortOrder === 'desc' ? { $lt: cursorValue } : { $gt: cursorValue };
      }

      const docs = await collections.steps
        .find(filter)
        .sort({ stepId: sortOrder === 'desc' ? -1 : 1 })
        .limit(limit + 1)
        .toArray();
      const values = docs.slice(0, limit).map(stepFromDocument);
      const hasMore = docs.length > limit;
      const resolveData = params?.resolveData ?? 'all';

      return {
        data: values.map((step) => filterStepData(step, resolveData)),
        hasMore,
        cursor: values.at(-1)?.stepId ?? null,
      };
    },
  };

  const events: Storage['events'] = {
    async create(runId, data, params) {
      await ready();
      const eventId = `wevt_${ulid()}`;
      const now = new Date();
      const doc: OptionalUnlessRequiredId<EventDocument> = {
        _id: eventId,
        runId,
        eventId,
        eventType: data.eventType,
        correlationId: data.correlationId,
        eventData: 'eventData' in data ? data.eventData : undefined,
        createdAt: now,
      };

      try {
        await collections.events.insertOne(doc);
      } catch (error) {
        if (isDuplicateKeyError(error)) {
          throw new WorkflowAPIError(`Event ${eventId} already exists`, {
            status: 409,
          });
        }
        throw error;
      }

      return filterEventData(
        eventFromDocument(doc),
        params?.resolveData ?? 'all'
      );
    },

    async list(params: ListEventsParams): Promise<PaginatedResponse<Event>> {
      await ready();
      const limit = params?.pagination?.limit ?? 100;
      const sortOrder = params.pagination?.sortOrder ?? 'asc';
      const filter: Filter<EventDocument> = { runId: params.runId };
      const cursorValue = params?.pagination?.cursor;

      if (cursorValue) {
        filter.eventId =
          sortOrder === 'desc' ? { $lt: cursorValue } : { $gt: cursorValue };
      }

      const docs = await collections.events
        .find(filter)
        .sort({ eventId: sortOrder === 'desc' ? -1 : 1 })
        .limit(limit + 1)
        .toArray();

      const values = docs.slice(0, limit).map(eventFromDocument);
      const hasMore = docs.length > limit;
      const resolveData = params?.resolveData ?? 'all';

      return {
        data: values.map((event) => filterEventData(event, resolveData)),
        hasMore,
        cursor: values.at(-1)?.eventId ?? null,
      };
    },

    async listByCorrelationId(
      params: ListEventsByCorrelationIdParams
    ): Promise<PaginatedResponse<Event>> {
      await ready();
      const limit = params?.pagination?.limit ?? 100;
      const sortOrder = params.pagination?.sortOrder ?? 'asc';
      const filter: Filter<EventDocument> = {
        correlationId: params.correlationId,
      };
      const cursorValue = params?.pagination?.cursor;

      if (cursorValue) {
        filter.eventId =
          sortOrder === 'desc' ? { $lt: cursorValue } : { $gt: cursorValue };
      }

      const docs = await collections.events
        .find(filter)
        .sort({ eventId: sortOrder === 'desc' ? -1 : 1 })
        .limit(limit + 1)
        .toArray();

      const values = docs.slice(0, limit).map(eventFromDocument);
      const hasMore = docs.length > limit;
      const resolveData = params?.resolveData ?? 'all';

      return {
        data: values.map((event) => filterEventData(event, resolveData)),
        hasMore,
        cursor: values.at(-1)?.eventId ?? null,
      };
    },
  };

  const hooks: Storage['hooks'] = {
    async create(runId, data) {
      await ready();
      const now = new Date();
      const doc: OptionalUnlessRequiredId<HookDocument> = {
        _id: data.hookId,
        runId,
        hookId: data.hookId,
        token: data.token,
        ownerId: 'mongodb',
        projectId: 'mongodb',
        environment: 'mongodb',
        metadata: data.metadata,
        createdAt: now,
      };

      try {
        await collections.hooks.insertOne(doc);
      } catch (error) {
        if (isDuplicateKeyError(error)) {
          throw new WorkflowAPIError(`Hook ${data.hookId} already exists`, {
            status: 409,
          });
        }
        throw error;
      }

      return hookFromDocument(doc);
    },

    async get(hookId, params) {
      await ready();
      const hook = await collections.hooks.findOne({ hookId });
      if (!hook) {
        throw new WorkflowAPIError(`Hook not found: ${hookId}`, {
          status: 404,
        });
      }
      return filterHookData(
        hookFromDocument(hook),
        params?.resolveData ?? 'all'
      );
    },

    async getByToken(token, params) {
      await ready();
      const hook = await collections.hooks.findOne({ token });
      if (!hook) {
        throw new WorkflowAPIError(`Hook not found for token: ${token}`, {
          status: 404,
        });
      }
      return filterHookData(
        hookFromDocument(hook),
        params?.resolveData ?? 'all'
      );
    },

    async list(params: ListHooksParams) {
      await ready();
      const limit = params?.pagination?.limit ?? 100;
      const sortOrder = params.pagination?.sortOrder ?? 'desc';
      const filter: Filter<HookDocument> = {};
      if (params.runId) {
        filter.runId = params.runId;
      }
      const cursorValue = params?.pagination?.cursor;
      if (cursorValue) {
        filter.hookId =
          sortOrder === 'desc' ? { $lt: cursorValue } : { $gt: cursorValue };
      }

      const docs = await collections.hooks
        .find(filter)
        .sort({ hookId: sortOrder === 'desc' ? -1 : 1 })
        .limit(limit + 1)
        .toArray();

      const values = docs.slice(0, limit).map(hookFromDocument);
      const hasMore = docs.length > limit;
      const resolveData = params?.resolveData ?? 'all';

      return {
        data: values.map((hook) => filterHookData(hook, resolveData)),
        hasMore,
        cursor: values.at(-1)?.hookId ?? null,
      };
    },

    async dispose(hookId) {
      await ready();
      const result = await collections.hooks.findOneAndDelete({ hookId });
      if (!result) {
        throw new WorkflowAPIError(`Hook not found: ${hookId}`, {
          status: 404,
        });
      }
      return hookFromDocument(result);
    },
  };

  return {
    runs,
    steps,
    events,
    hooks,
    ensureIndexes,
  };
}

type UpdateOps<T extends object> = {
  set: Partial<T>;
  unset: Partial<Record<keyof T, ''>>;
};

function createUpdateOps<T extends object>(
  initial: Partial<T> = {}
): UpdateOps<T> {
  return {
    set: { ...initial },
    unset: {},
  };
}

function setField<T extends object, K extends keyof T>(
  ops: UpdateOps<T>,
  key: K,
  value: T[K]
) {
  ops.set[key] = value;
  delete ops.unset[key];
}

function unsetField<T extends object, K extends keyof T>(
  ops: UpdateOps<T>,
  key: K
) {
  ops.unset[key] = '';
  delete ops.set[key];
}

function applyOptional<T extends object, K extends keyof T>(
  ops: UpdateOps<T>,
  key: K,
  shouldApply: boolean,
  value: T[K] | undefined
) {
  if (!shouldApply) {
    return;
  }
  if (typeof value === 'undefined') {
    unsetField(ops, key);
    return;
  }
  setField(ops, key, value);
}

function buildUpdateDoc<T extends object>(ops: UpdateOps<T>): UpdateFilter<T> {
  const update: UpdateFilter<T> = {};
  if (Object.keys(ops.set).length > 0) {
    update.$set = ops.set as Partial<T>;
  }
  if (Object.keys(ops.unset).length > 0) {
    update.$unset = ops.unset as UpdateFilter<T>['$unset'];
  }
  return update;
}

function applyRunStatusUpdate(
  ops: UpdateOps<RunDocument>,
  data: UpdateWorkflowRunRequest,
  current: RunDocument,
  now: Date
) {
  if (!data.status) {
    return;
  }
  setField(ops, 'status', data.status);
  if (!current.startedAt && data.status === 'running') {
    setField(ops, 'startedAt', now);
  }
  if (
    data.status === 'completed' ||
    data.status === 'failed' ||
    data.status === 'cancelled'
  ) {
    setField(ops, 'completedAt', now);
  }
}

function applyRunOptionals(
  ops: UpdateOps<RunDocument>,
  data: UpdateWorkflowRunRequest
) {
  applyOptional(
    ops,
    'output',
    hasOwn(data, 'output'),
    data.output as RunDocument['output']
  );
  applyOptional(
    ops,
    'executionContext',
    hasOwn(data, 'executionContext'),
    data.executionContext as Serialized
  );
  applyOptional(ops, 'error', hasOwn(data, 'error'), data.error);
  applyOptional(ops, 'errorCode', hasOwn(data, 'errorCode'), data.errorCode);
}

function applyStepStatusUpdate(
  ops: UpdateOps<StepDocument>,
  data: UpdateStepRequest,
  current: StepDocument,
  now: Date
) {
  if (!data.status) {
    return;
  }
  setField(ops, 'status', data.status);
  if (!current.startedAt && data.status === 'running') {
    setField(ops, 'startedAt', now);
  }
  if (data.status === 'completed' || data.status === 'failed') {
    setField(ops, 'completedAt', now);
  }
}

function applyStepOptionals(
  ops: UpdateOps<StepDocument>,
  data: UpdateStepRequest
) {
  if (hasOwn(data, 'attempt') && typeof data.attempt === 'number') {
    setField(ops, 'attempt', data.attempt);
  }
  applyOptional(
    ops,
    'output',
    hasOwn(data, 'output'),
    data.output as StepDocument['output']
  );
  applyOptional(ops, 'error', hasOwn(data, 'error'), data.error);
  applyOptional(ops, 'errorCode', hasOwn(data, 'errorCode'), data.errorCode);
}

function hasOwn<T extends object>(value: T, key: PropertyKey): boolean {
  return Object.hasOwn(value, key);
}

function runFromDocument(doc: RunDocument): WorkflowRun {
  const { _id, ...rest } = doc;
  return rest as WorkflowRun;
}

function stepFromDocument(doc: StepDocument): Step {
  const { _id, ...rest } = doc;
  return rest as Step;
}

function eventFromDocument(doc: EventDocument): Event {
  const { _id, ...rest } = doc;
  return rest as Event;
}

function hookFromDocument(doc: HookDocument): Hook {
  const { _id, ...rest } = doc;
  return rest as Hook;
}

function filterRunData(
  run: WorkflowRun,
  resolveData: ResolveData
): WorkflowRun {
  if (resolveData === 'none') {
    return {
      ...run,
      input: [],
      output: undefined,
    };
  }
  return run;
}

function filterStepData(step: Step, resolveData: ResolveData): Step {
  if (resolveData === 'none') {
    return {
      ...step,
      input: [],
      output: undefined,
    };
  }
  return step;
}

function filterEventData(event: Event, resolveData: ResolveData): Event {
  if (resolveData === 'none') {
    const { eventData: _eventData, ...rest } = event as any;
    return rest;
  }
  return event;
}

function filterHookData(
  hook: ReturnType<typeof hookFromDocument>,
  resolveData: ResolveData
) {
  if (resolveData === 'none') {
    const { metadata: _metadata, ...rest } = hook as any;
    return rest;
  }
  return hook;
}

function isDuplicateKeyError(error: unknown): error is MongoServerError {
  return (
    typeof error === 'object' &&
    error !== null &&
    'code' in error &&
    (error as { code?: number }).code === DUPLICATE_KEY
  );
}
