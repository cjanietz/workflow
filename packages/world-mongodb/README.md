# @workflow/world-mongodb

`@workflow/world-mongodb` provides a MongoDB-backed implementation of the Workflow “World” interfaces. It offers durable storage for workflow runs, steps, events, hooks, and streaming, plus queue integration that reuses the embedded world HTTP handlers for execution.

## Usage

Install the dependencies inside the monorepo with `pnpm install`, then build the package:

```bash
pnpm --filter @workflow/world-mongodb build
```

At runtime set the `WORKFLOW_TARGET_WORLD` environment variable to `@workflow/world-mongodb` (or the built entry point) and configure a MongoDB connection string via `WORKFLOW_MONGODB_URI`. Optional environment variables include:

- `WORKFLOW_MONGODB_DB` – overrides the database name.
- `WORKFLOW_MONGODB_COLLECTION_PREFIX` – custom prefix for collection names.

Run the Vitest suite with:

```bash
pnpm --filter @workflow/world-mongodb test
```

Tests use `mongodb-memory-server`, so no additional services are required locally.
