import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";

import { runMigrations } from "./Migrations.ts";
import { initializeV2Database } from "./initializeV2Database.ts";
import { journalModeConfig, setFileJournalMode, type JournalMode } from "./journalMode.ts";
import * as ServerConfig from "../config.ts";

const WAL_SIZE_LIMIT_BYTES = 32 * 1024 * 1024;

const layerSetup = Effect.fn("setupSqlitePersistence")(function* (mode: JournalMode | "temporary") {
  const sql = yield* SqlClient.SqlClient;
  // CLI and server write from separate processes; wait rather than fail with SQLITE_BUSY.
  yield* sql`PRAGMA busy_timeout = 5000;`;
  yield* sql`PRAGMA foreign_keys = ON;`;
  if (mode === "delete") {
    yield* setFileJournalMode(mode);
    // EXTRA also syncs the directory after the rollback journal is unlinked at commit.
    yield* sql`PRAGMA synchronous = EXTRA;`;
  }
  // Existing databases need doctor's offline VACUUM to add pointer maps for this mode.
  const tables = yield* sql<{
    readonly count: number;
  }>`SELECT COUNT(*) AS count FROM sqlite_schema WHERE type = 'table'`;
  if (tables[0]?.count === 0) yield* sql`PRAGMA auto_vacuum = INCREMENTAL;`;
  if (mode !== "delete") {
    // A fresh WAL file must have auto_vacuum set before switching journal mode.
    if (mode === "wal") yield* setFileJournalMode(mode);
    // NORMAL syncs the WAL at checkpoints instead of every commit.
    yield* sql`PRAGMA synchronous = NORMAL;`;
    yield* sql`PRAGMA checkpoint_fullfsync = ON;`;
    yield* sql.unsafe(`PRAGMA journal_size_limit = ${WAL_SIZE_LIMIT_BYTES};`);
  }
  yield* runMigrations();
  // Collecting stats scans every page, and stale small-table stats cause scans after growth; use indexes by default.
  // Connections cache stats; reload after deleting them.
  const statTables = yield* sql`SELECT 1 FROM sqlite_schema WHERE name = 'sqlite_stat1'`;
  if (statTables.length > 0) {
    yield* sql`DELETE FROM sqlite_stat1;`;
    yield* sql`ANALYZE sqlite_schema;`;
  }
}, Layer.effectDiscard);

const layerWithMode = Effect.fn("makeSqlitePersistenceLive")(function* (
  dbPath: string,
  mode: JournalMode | "temporary",
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  yield* fs.makeDirectory(path.dirname(dbPath), { recursive: true });

  return Layer.provideMerge(
    layerSetup(mode),
    NodeSqliteClient.layer({
      filename: dbPath,
      readerWorker: mode === "wal",
      // Run checkpoint fsyncs off the event loop so slow disk flushes cannot stall clients.
      checkpointWorker: mode === "wal",
      spanAttributes: {
        "db.name": path.basename(dbPath),
        "service.name": "t3code-server",
      },
    }),
  );
}, Layer.unwrap);

const modeForPath = (dbPath: string) =>
  dbPath === ":memory:" || dbPath === "" ? Effect.succeed("temporary" as const) : journalModeConfig;

export const layerFromPath = (dbPath: string) =>
  Layer.unwrap(Effect.map(modeForPath(dbPath), (mode) => layerWithMode(dbPath, mode)));

export const layerMemory = Layer.provideMerge(
  layerSetup("temporary"),
  NodeSqliteClient.layer({ filename: ":memory:" }),
);

export const layerConfig = Layer.unwrap(
  Effect.gen(function* () {
    const { dbPath } = yield* ServerConfig.ServerConfig;
    const mode = yield* modeForPath(dbPath);
    if (mode !== "temporary") yield* initializeV2Database(dbPath, mode);
    return layerWithMode(dbPath, mode);
  }),
);
