import { executeSqliteQuerySync, getNodeSqliteKysely } from "../../infra/kysely-sync.js";
import type { EngineConnection } from "../../infra/sql-connection.js";
import { isIncognitoSessionKey } from "../../shared/incognito-session-key.js";
import type { DB } from "../../state/openclaw-agent-db.generated.js";
import type { TranscriptV2Database } from "../../state/openclaw-agent-transcript-v2-schema.js";

const CONVERSION_BATCH = 500;

type ConversionDatabase = TranscriptV2Database &
  Pick<DB, "session_transcript_index_state" | "session_windows" | "transcript_events">;

/** Moves every chat to V2 in place. A chat whose history has no start keeps V1. */
export function convertTranscriptsToV2(database: EngineConnection): void {
  const db = getNodeSqliteKysely<ConversionDatabase>(database);
  const chats = executeSqliteQuerySync(
    database,
    db
      .selectFrom("session_windows as chat")
      .innerJoin("transcript_events as event", "event.session_id", "chat.session_id")
      .leftJoin("session_transcript_index_state as state", "state.session_id", "chat.session_id")
      .select((eb) => [
        "chat.session_id",
        "chat.session_key",
        eb.fn.countAll<number>().as("count"),
        eb.fn.min("event.seq").as("first"),
        eb.fn.max("event.seq").as("last"),
        eb.fn.max("state.indexed_seq").as("indexed"),
      ])
      .where((eb) =>
        eb.not(
          eb.exists(
            eb
              .selectFrom("transcript_v2_heads as head")
              .select("head.session_id")
              .whereRef("head.session_id", "=", "chat.session_id"),
          ),
        ),
      )
      .groupBy(["chat.session_id", "chat.session_key"]),
  ).rows.filter(
    (chat) =>
      chat.first === 0 &&
      (chat.indexed ?? -1) <= chat.last &&
      !isIncognitoSessionKey(chat.session_key),
  );
  const gaps = chats
    .filter((chat) => chat.count <= chat.last)
    .flatMap(({ session_id }) => {
      const { rows } = executeSqliteQuerySync(
        database,
        db
          .selectFrom("transcript_events")
          .select("seq")
          .where("session_id", "=", session_id)
          .orderBy("seq"),
      );
      return rows.flatMap(({ seq }, index) => {
        const first_seq = (rows[index - 1]?.seq ?? -1) + 1;
        return first_seq < seq ? [{ session_id, first_seq, end_seq: seq }] : [];
      });
    });
  for (let start = 0; start < chats.length; start += CONVERSION_BATCH) {
    const heads = chats
      .slice(start, start + CONVERSION_BATCH)
      .map(({ session_id }) => ({ session_id }));
    executeSqliteQuerySync(database, db.insertInto("transcript_v2_heads").values(heads));
  }
  for (let start = 0; start < gaps.length; start += CONVERSION_BATCH) {
    const batch = gaps.slice(start, start + CONVERSION_BATCH);
    executeSqliteQuerySync(database, db.insertInto("transcript_v2_gaps").values(batch));
  }
}
