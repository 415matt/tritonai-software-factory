// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import { SqlError } from "effect/sql/SqlError";

import * as ServerConfig from "../config.ts";
import * as SqlitePersistence from "./Sqlite.ts";
import { setFileJournalMode } from "./journalMode.ts";

const journalConfig = (env: Record<string, string>) =>
  ConfigProvider.layer(ConfigProvider.fromEnv({ env }));

it.layer(NodeServices.layer)("file journal configuration", (it) => {
  it.effect("reopens a WAL database in DELETE mode and preserves committed data", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const directory = yield* fs.makeTempDirectoryScoped({ prefix: "t3-sqlite-journal-" });
      const dbPath = NodePath.join(directory, "statev2.sqlite");
      const persistence = SqlitePersistence.layerFromPath(dbPath);
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        assert.deepEqual(yield* sql`PRAGMA journal_mode`.values, [["wal"]]);
        assert.deepEqual(yield* sql`PRAGMA synchronous`.values, [[1]]);
        yield* sql`CREATE TABLE journal_probe(value TEXT)`;
        yield* sql`INSERT INTO journal_probe VALUES ('before')`;
      }).pipe(Effect.provide(persistence.pipe(Layer.provide(journalConfig({})))));

      const rollback = SqlitePersistence.layerConfig.pipe(
        Layer.provide(ServerConfig.layerTest(directory, directory, { dbPath })),
        Layer.provide(journalConfig({ T3CODE_SQLITE_JOURNAL_MODE: "delete" })),
      );
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        assert.deepEqual(yield* sql`PRAGMA journal_mode`.values, [["delete"]]);
        assert.deepEqual(yield* sql`PRAGMA synchronous`.values, [[3]]);
        yield* sql.withTransaction(sql`INSERT INTO journal_probe VALUES ('after')`);
        assert.isFalse(yield* fs.exists(`${dbPath}-wal`));
        assert.isFalse(yield* fs.exists(`${dbPath}-shm`));
      }).pipe(Effect.provide(rollback));
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        assert.deepEqual(yield* sql`SELECT value FROM journal_probe ORDER BY rowid`.values, [
          ["before"],
          ["after"],
        ]);
      }).pipe(Effect.provide(rollback));
    }).pipe(Effect.scoped),
  );

  it.effect("keeps in-memory databases on their native journal with file mode set to DELETE", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      assert.deepEqual(yield* sql`PRAGMA journal_mode`.values, [["memory"]]);
      assert.deepEqual(yield* sql`PRAGMA synchronous`.values, [[1]]);
    }).pipe(
      Effect.provide(
        SqlitePersistence.layerMemory.pipe(
          Layer.provide(journalConfig({ T3CODE_SQLITE_JOURNAL_MODE: "delete" })),
        ),
      ),
    ),
  );

  it.effect("reports when SQLite cannot enter the selected file mode", () =>
    Effect.gen(function* () {
      const failure = yield* Effect.flip(setFileJournalMode("delete"));
      assert.instanceOf(failure, SqlError);
      assert.isFalse(failure.isRetryable);
      assert.equal(failure.reason.operation, "configureJournalMode");
      assert.deepEqual(failure.reason.cause, { requested: "delete", actual: "memory" });
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("rejects an invalid journal mode before importing the legacy database", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const directory = yield* fs.makeTempDirectoryScoped({ prefix: "t3-sqlite-config-" });
      const dbPath = NodePath.join(directory, "statev2.sqlite");
      yield* fs.writeFileString(NodePath.join(directory, "state.sqlite"), "legacy sentinel");
      const failure = yield* Effect.void.pipe(
        Effect.provide(
          SqlitePersistence.layerConfig.pipe(
            Layer.provide(ServerConfig.layerTest(directory, directory, { dbPath })),
            Layer.provide(journalConfig({ T3CODE_SQLITE_JOURNAL_MODE: "off" })),
          ),
        ),
        Effect.flip,
      );
      assert.instanceOf(failure, SqlError);
      assert.isFalse(failure.isRetryable);
      assert.equal(failure.reason.operation, "configureJournalMode");
      assert.include(failure.message, "T3CODE_SQLITE_JOURNAL_MODE");
      assert.include(failure.reason.cause, { _tag: "ConfigError" });
      assert.isFalse(yield* fs.exists(dbPath));
    }).pipe(Effect.scoped),
  );
});

it.effect("drops planner statistics a database already has", () => {
  const tempDir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-sqlite-stats-"));
  const dbPath = NodePath.join(tempDir, "state.sqlite");
  const persistence = () =>
    SqlitePersistence.layerFromPath(dbPath).pipe(Layer.provide(NodeServices.layer));

  return Effect.gen(function* () {
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* sql`CREATE TABLE walk_probe(node_id TEXT PRIMARY KEY, parent_node_id TEXT)`;
      yield* sql`INSERT INTO walk_probe VALUES ('node-1', NULL), ('node-2', 'node-1')`;
      yield* sql`ANALYZE walk_probe`;
    }).pipe(Effect.provide(persistence()));

    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const stats = yield* sql<{ readonly count: number }>`
        SELECT COUNT(*) AS count FROM sqlite_stat1
      `;
      assert.equal(stats[0]?.count, 0);
      // A connection still using the old stats scans the table at each step.
      const plan = yield* sql<{ readonly detail: string }>`
        EXPLAIN QUERY PLAN
        WITH RECURSIVE retained(node_id) AS (
          SELECT 'node-2'
          UNION
          SELECT parent.parent_node_id FROM walk_probe AS parent
          INNER JOIN retained ON parent.node_id = retained.node_id
        )
        SELECT node_id FROM retained
      `;
      assert.include(
        plan.map((row) => row.detail),
        "SEARCH parent USING INDEX sqlite_autoindex_walk_probe_1 (node_id=?)",
      );
    }).pipe(Effect.provide(persistence()));
  }).pipe(
    Effect.ensuring(Effect.sync(() => NodeFS.rmSync(tempDir, { recursive: true, force: true }))),
  );
});
