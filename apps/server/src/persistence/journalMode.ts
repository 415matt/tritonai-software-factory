import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import { SqlError, UnknownError } from "effect/sql/SqlError";

const JournalMode = Schema.Literals(["wal", "delete"]);
export type JournalMode = typeof JournalMode.Type;

const journalModeError = (message: string, cause: unknown) =>
  new SqlError({ reason: new UnknownError({ message, cause, operation: "configureJournalMode" }) });

export const journalModeConfig = Config.schema(JournalMode, "T3CODE_SQLITE_JOURNAL_MODE").pipe(
  Config.withDefault("wal"),
  Effect.mapError((cause) =>
    journalModeError('T3CODE_SQLITE_JOURNAL_MODE must be either "wal" or "delete".', cause),
  ),
);

export const readJournalMode = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<{ readonly journal_mode: string }>`PRAGMA journal_mode`;
  return rows[0]?.journal_mode;
});

export const setFileJournalMode = Effect.fn("setFileJournalMode")(function* (mode: JournalMode) {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* mode === "wal"
    ? sql<{ readonly journal_mode: string }>`PRAGMA journal_mode = WAL`
    : sql<{ readonly journal_mode: string }>`PRAGMA journal_mode = DELETE`;
  const actual = rows[0]?.journal_mode ?? "(no result)";
  if (actual !== mode) {
    return yield* journalModeError(
      `Requested SQLite journal mode ${mode}, but SQLite returned ${actual}.`,
      { requested: mode, actual },
    );
  }
});
