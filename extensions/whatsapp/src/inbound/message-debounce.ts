import { normalizeMessageContent } from "baileys";
import {
  createInboundDebouncer,
  type InboundDebounceCreateParams,
} from "openclaw/plugin-sdk/channel-inbound-debounce";
import { fanInChannelIngressLifecycles } from "openclaw/plugin-sdk/channel-ingress-runtime";
import { asOptionalRecord } from "openclaw/plugin-sdk/string-coerce-runtime";
import { getIdentityAliasIds, getPrimaryIdentityId, identitiesOverlap } from "../identity.js";
import { cacheInboundMessageEdit } from "../quoted-message.js";
import { toWhatsappJid } from "../targets-runtime.js";
import type { WhatsAppIngressLifecycle, WhatsAppReadReceiptTarget } from "./durable-receive.js";
import { extractAlbumMember } from "./extract.js";
import { attachWhatsAppIngressLifecycle } from "./ingress-lifecycle.js";
import {
  groupText,
  inboundMedia,
  type AdmittedWebInboundCallbackMessage,
  type WhatsAppGroupText,
} from "./types.js";

export type WhatsAppQueuedInboundMessage = AdmittedWebInboundCallbackMessage & {
  album?: { id: string; expected?: number; index?: number };
  debounceKey?: string;
  debounceKeyTracked?: boolean;
  turnAdoptionLifecycle?: WhatsAppIngressLifecycle;
  readReceipt?: WhatsAppReadReceiptTarget;
  receiveOrder?: number;
};

type BufferedRevision = Pick<
  WhatsAppQueuedInboundMessage,
  "admission" | "event" | "payload" | "quote" | "group" | "wasMentioned"
> & {
  platform: Pick<WhatsAppQueuedInboundMessage["platform"], "sender" | "senderJid">;
};

type BufferedMessage = WhatsAppQueuedInboundMessage & {
  debounceMs: number;
  albumBufferedAt?: number;
  albumMaxWaitMs?: number;
  replayId?: string;
};

function byReceipt(a: BufferedMessage, b: BufferedMessage) {
  return (a.receiveOrder ?? 0) - (b.receiveOrder ?? 0);
}

export function createWhatsAppInboundMessageDebouncer(options: {
  resolveDebounceMs: () => number | undefined;
  applyPendingAlbumRevisions?: (
    member: WhatsAppQueuedInboundMessage,
    apply: (entry: BufferedRevision) => boolean,
  ) => void;
  onMessage: (msg: AdmittedWebInboundCallbackMessage) => Promise<void>;
  shouldDebounce?: (msg: AdmittedWebInboundCallbackMessage) => boolean;
  markRead: (target: WhatsAppReadReceiptTarget | undefined) => Promise<void>;
  onPendingWorkChanged: () => void;
  onError: (error: unknown) => void;
}) {
  const pendingKeys = new Map<
    string,
    {
      count: number;
      senderKey: string;
      forwarded: boolean;
      replayId?: string;
      members?: Set<string>;
      albumSize?: number;
      albumMembers?: Map<string, BufferedMessage>;
    }
  >();
  const activeFlushes = new Set<Promise<void>>();
  const workWaiters = new Set<() => void>();
  const notifyWork = () => {
    const waiters = [...workWaiters];
    workWaiters.clear();
    for (const resolve of waiters) {
      resolve();
    }
  };
  const buildKey = (msg: WhatsAppQueuedInboundMessage): string => {
    const admission = msg.admission;
    return `${admission.accountId}:${admission.conversation.id}`;
  };
  const isHistoryOnlyEdit = (msg: BufferedRevision): boolean =>
    Boolean(msg.event.revision) && msg.wasMentioned === false;
  const matchesBufferedEdit = (
    original: WhatsAppQueuedInboundMessage,
    edit: BufferedRevision,
  ): boolean =>
    !original.event.revision &&
    Boolean(edit.event.id) &&
    original.event.id === edit.event.id &&
    identitiesOverlap(original.platform.sender, edit.platform.sender);
  const shouldDebounce = (msg: AdmittedWebInboundCallbackMessage): boolean =>
    Boolean(msg.event.revision) || (options.shouldDebounce?.(msg) ?? true);

  const applyBufferedEdits = async (entries: BufferedMessage[]) => {
    const messages: WhatsAppQueuedInboundMessage[] = [];
    const apply = (entry: BufferedRevision) => {
      const id = entry.event.id;
      const index = messages.findIndex((msg) => matchesBufferedEdit(msg, entry));
      const original = messages[index];
      if (!original || !id || entry.admission.ingress.admission !== "dispatch") {
        return false;
      }
      if (entry.event.revision === "revoke") {
        messages.splice(index, 1);
        cacheInboundMessageEdit(original.admission.accountId, original.platform.chatJid, id, null);
        return true;
      }
      original.payload =
        original.album && !entry.payload.media?.path
          ? {
              ...original.payload,
              body: entry.payload.body,
              commandBody: entry.payload.commandBody,
            }
          : entry.payload;
      original.quote = entry.quote ?? (original.album ? original.quote : undefined);
      if (original.admission.conversation.kind === "group") {
        original.group = {
          ...original.group,
          mentions: entry.group?.mentions,
          mentionText: isHistoryOnlyEdit(entry)
            ? ""
            : (entry.payload.commandBody ?? entry.payload.body),
        };
      }
      cacheInboundMessageEdit(original.admission.accountId, original.platform.chatJid, id, {
        body: entry.payload.body,
        participant: entry.platform.senderJid,
      });
      return true;
    };
    for (const entry of entries) {
      if (!entry.event.revision) {
        messages.push(entry);
      } else if (
        !apply(entry) &&
        !entry.replayId &&
        entry.admission.conversation.kind === "group"
      ) {
        await options.onMessage(entry);
      }
    }
    const member = entries[0];
    if (member?.album) {
      options.applyPendingAlbumRevisions?.(member, apply);
    }
    return messages;
  };

  // Messages with different sender id sets never share a batch, so each keeps its own tool policy.
  const senderKey = (message: WhatsAppQueuedInboundMessage): string =>
    [
      message.admission.conversation.kind === "group"
        ? (getPrimaryIdentityId(message.platform.sender ?? null) ??
          message.platform.senderJid ??
          message.platform.senderE164 ??
          message.platform.senderName ??
          message.admission.sender.id)
        : message.admission.conversation.id,
      ...(getIdentityAliasIds(message.platform.sender ?? null) ?? []),
    ].join(",");

  const splitTurns = (entries: BufferedMessage[]) => {
    if (entries[0]?.album) {
      return [entries.toSorted(byReceipt)];
    }
    const turns: BufferedMessage[][] = [];
    const turn: BufferedMessage[] = [];
    const ordered = entries.toSorted(
      (a, b) => (a.event.timestamp ?? 0) - (b.event.timestamp ?? 0) || byReceipt(a, b),
    );
    for (const entry of ordered) {
      if (
        entry.event.revision &&
        !entry.replayId &&
        entry.admission.conversation.kind === "group" &&
        !turn.some((msg) => matchesBufferedEdit(msg, entry))
      ) {
        turns.push([entry]);
        continue;
      }
      turn.push(entry);
    }
    if (turn.length) {
      turns.push(turn);
    }
    return turns;
  };

  type Flush = InboundDebounceCreateParams<BufferedMessage>["onFlush"];
  const flushTurns =
    (flushTurn: Flush): Flush =>
    (entries, createFlush) => {
      for (const entry of entries) {
        if (!entry.debounceKey || entry.debounceKeyTracked !== true) {
          continue;
        }
        const pending = pendingKeys.get(entry.debounceKey);
        if (pending && pending.count > 1) {
          pending.count -= 1;
        } else {
          pendingKeys.delete(entry.debounceKey);
        }
      }
      const turns = entries.length > 1 ? splitTurns(entries) : undefined;
      let { admission, completion } = flushTurn(turns?.[0] ?? entries, createFlush);
      if (turns) {
        for (let i = 1; i < turns.length; i++) {
          const next = admission.then(() => flushTurn(turns[i]!, createFlush));
          admission = next.then((flush) => flush.admission);
          completion = Promise.all([
            completion.catch(options.onError),
            next.then((flush) => flush.completion),
          ]).then(() => {});
        }
      }
      activeFlushes.add(completion);
      options.onPendingWorkChanged();
      notifyWork();
      const cleanup = () => {
        activeFlushes.delete(completion);
        options.onPendingWorkChanged();
      };
      void completion.then(cleanup, cleanup);
      return { admission, completion };
    };

  const hasUnsettledReplayMembers = async (entries: readonly BufferedMessage[]) => {
    const replay = entries.find((entry) => entry.replayId);
    if (!replay) {
      return false;
    }
    const missing = new Set(
      entries.flatMap(
        (entry) => entry.turnAdoptionLifecycle?.groupHistory?.restoredIngressIds ?? [],
      ),
    );
    for (const entry of entries) {
      const id = entry.turnAdoptionLifecycle?.groupHistory?.ingressId;
      if (id) {
        missing.delete(id);
      }
    }
    if (!missing.size) {
      return false;
    }
    const backlog = await replay.turnAdoptionLifecycle?.readLaneBacklog?.({
      includeRetryBackoff: true,
    });
    return backlog?.some((row) => missing.has(row.id)) ?? false;
  };

  const hasPendingAlbumWork = async (
    latest: BufferedMessage,
    hasMember: (target: string) => boolean,
  ) => {
    const backlog = await latest.turnAdoptionLifecycle?.readLaneBacklog?.();
    return (
      backlog?.some(({ payload }) => {
        const pending = asOptionalRecord(asOptionalRecord(payload)?.message);
        const message = asOptionalRecord(pending?.message);
        if (!message || !latest.album) {
          return false;
        }
        const normalized = normalizeMessageContent(message);
        const target = normalized?.protocolMessage?.key?.id;
        return (
          extractAlbumMember(message, normalized)?.id === latest.album.id ||
          Boolean(target && hasMember(target))
        );
      }) ?? false
    );
  };

  const debouncer = createInboundDebouncer<BufferedMessage>({
    debounceMs: options.resolveDebounceMs() ?? 0,
    resolveDebounceMs: (entry, pending) =>
      !entry.replayId &&
      entry.event.revision &&
      (!pending ||
        (!isHistoryOnlyEdit(entry) && !pending.some((msg) => matchesBufferedEdit(msg, entry))))
        ? 0
        : entry.debounceMs,
    buildKey: (msg) => msg.debounceKey ?? buildKey(msg),
    shouldDebounce: (msg) => Boolean(msg.album || msg.replayId) || shouldDebounce(msg),
    maxWaitMs: (entry) =>
      entry.replayId
        ? entry.turnAdoptionLifecycle?.deferredHeartbeatIntervalMs
        : entry.albumMaxWaitMs,
    shouldHoldFlush: (entries) => {
      const latest = entries.at(-1);
      if (latest?.albumBufferedAt !== undefined && !latest.replayId) {
        if (
          entries.some((entry) => entry.album?.expected) &&
          performance.now() - latest.albumBufferedAt < 5 * latest.debounceMs
        ) {
          return true;
        }
        return hasPendingAlbumWork(latest, (target) =>
          entries.some((entry) => entry.event.id === target),
        );
      }
      return hasUnsettledReplayMembers(entries);
    },
    onFlush: flushTurns((deliveries, createFlush) => {
      const receipts = deliveries.length > 1 ? deliveries.toSorted(byReceipt) : deliveries;
      const lifecycles = receipts.map((entry) => entry.turnAdoptionLifecycle);
      const first = lifecycles[0];
      const owner = lifecycles.at(-1)?.groupHistory;
      let groupHistory = owner;
      const firstHistory = first?.groupHistory;
      if (first && firstHistory && owner && lifecycles.length > 1) {
        lifecycles[0] = {
          ...first,
          onAdopted: async () => {
            await owner.settled();
            await first.onAdopted();
          },
        };
        groupHistory = {
          ...owner,
          capture: (sessionKey, snapshot) => {
            const ids = lifecycles.flatMap((item) => item?.groupHistory?.ingressId ?? []);
            const membership = firstHistory.capture(sessionKey, snapshot, ids);
            return owner.capture(sessionKey, snapshot, ids, membership);
          },
        };
      }
      const { lifecycle, settle, abandon, cancel } = fanInChannelIngressLifecycles(lifecycles);
      return createFlush({
        lifecycle,
        dispatch: async (admissionLifecycle) => {
          try {
            if (admissionLifecycle.abortSignal.aborted) {
              await cancel();
              return;
            }
            if (deliveries[0]?.replayId && (await hasUnsettledReplayMembers(deliveries))) {
              await abandon();
              return;
            }
            const album = deliveries[0]?.album;
            const revised =
              album ||
              (deliveries.some((entry) => entry.event.revision) &&
                (deliveries.length > 1 ||
                  (groupHistory?.restoredIngressIds?.length ?? 0) > 1 ||
                  deliveries[0]?.admission.conversation.kind === "direct"))
                ? await applyBufferedEdits(deliveries)
                : deliveries;
            const header = album && revised.find((entry) => entry.album?.expected !== undefined);
            const orderedEntries = album ? revised.filter((entry) => entry !== header) : revised;
            if (album && orderedEntries.every((entry) => entry.album?.index !== undefined)) {
              orderedEntries.sort((a, b) => (a.album?.index ?? 0) - (b.album?.index ?? 0));
            }
            const last = orderedEntries.at(-1);
            if (!last) {
              await settle();
              await Promise.all(deliveries.map((entry) => options.markRead(entry.readReceipt)));
              return;
            }
            const turnLifecycle: WhatsAppIngressLifecycle = admissionLifecycle;
            turnLifecycle.onCancelled = lifecycle?.onCancelled;
            turnLifecycle.groupHistory = groupHistory;
            let message: WhatsAppQueuedInboundMessage = last;
            if (orderedEntries.length > 1) {
              const mentioned = new Set<string>();
              for (const entry of orderedEntries) {
                for (const jid of entry.group?.mentions?.jids ?? []) {
                  mentioned.add(jid);
                }
              }
              const combinedMentions =
                mentioned.size > 0
                  ? { ...last.group?.mentions, jids: Array.from(mentioned) }
                  : last.group?.mentions;
              const earlierContext = orderedEntries
                .slice(0, -1)
                .flatMap(
                  ({ payload }) =>
                    payload.channelStructuredContext?.filter(
                      (context) =>
                        (album && context.type === "media") ||
                        context.type === "contact" ||
                        context.type === "contacts" ||
                        context.type === "external_ad_reply",
                    ) ?? [],
                );
              message = {
                ...last,
                turnAdoptionLifecycle: turnLifecycle,
                payload: {
                  ...last.payload,
                  ...(album && {
                    media: orderedEntries[0]?.payload.media,
                    albumMedia: orderedEntries.flatMap(
                      ({ event, payload }) => inboundMedia(payload, event.id) ?? [],
                    ),
                  }),
                  channelStructuredContext: earlierContext.length
                    ? [...earlierContext, ...(last.payload.channelStructuredContext ?? [])]
                    : last.payload.channelStructuredContext,
                  body: orderedEntries
                    .map((entry) => entry.payload.body)
                    .filter(Boolean)
                    .join("\n"),
                  commandBody: orderedEntries
                    .map((entry) => entry.payload.commandBody ?? entry.payload.body)
                    .filter(Boolean)
                    .join("\n"),
                },
                group:
                  last.admission.conversation.kind === "group"
                    ? {
                        ...last.group,
                        mentions: combinedMentions,
                        mentionText: orderedEntries
                          .map(
                            (entry) =>
                              entry.group?.mentionText ??
                              entry.payload.commandBody ??
                              entry.payload.body,
                          )
                          .filter(Boolean)
                          .join("\n"),
                        batchedMessages: orderedEntries.map(({ event, payload, forwarded }) => {
                          const { body, structuredContext } = groupText(payload);
                          const part: WhatsAppGroupText = {
                            id: event.id,
                            timestamp: event.timestamp,
                            body,
                            structuredContext,
                          };
                          if (forwarded) {
                            part.forwarded = true;
                          }
                          return part;
                        }),
                      }
                    : last.group,
                event: { ...last.event, isBatched: true },
              };
            }
            if (album) {
              message.quote ??= header?.quote ?? orderedEntries.find((entry) => entry.quote)?.quote;
              const headerMentions = header?.group?.mentions?.jids;
              if (headerMentions?.length) {
                const jids = new Set([...headerMentions, ...(message.group?.mentions?.jids ?? [])]);
                message.group = {
                  ...message.group,
                  mentions: { ...message.group?.mentions, jids: [...jids] },
                };
              }
            }
            await options.onMessage(attachWhatsAppIngressLifecycle(message, turnLifecycle));
            await settle();
            await Promise.all(deliveries.map((entry) => options.markRead(entry.readReceipt)));
          } catch (error) {
            await abandon();
            throw error;
          }
        },
      });
    }),
    onError: options.onError,
  });

  const enqueue = async (input: WhatsAppQueuedInboundMessage) => {
    if (
      input.event.id &&
      input.event.revision === "revoke" &&
      input.admission.conversation.kind === "direct" &&
      input.admission.ingress.admission === "dispatch"
    ) {
      cacheInboundMessageEdit(
        input.admission.accountId,
        toWhatsappJid(input.admission.conversation.id),
        input.event.id,
        null,
      );
    }
    const history = input.turnAdoptionLifecycle?.groupHistory;
    const ids = history?.restoredIngressIds;
    const targetId = input.event.id;
    let original: BufferedMessage | undefined;
    if (input.event.revision && targetId) {
      for (const batch of pendingKeys.values()) {
        const candidate = batch.albumMembers?.get(targetId);
        if (
          candidate &&
          buildKey(candidate) === buildKey(input) &&
          matchesBufferedEdit(candidate, input)
        ) {
          original = candidate;
          break;
        }
      }
    }
    const album = original?.album ?? input.album;
    const key =
      original?.debounceKey ??
      (input.album
        ? JSON.stringify([
            buildKey(input),
            senderKey(input),
            Boolean(input.platform.fromMe),
            Boolean(input.forwarded),
            input.album.id,
          ])
        : buildKey(input));
    let pending = pendingKeys.get(key);
    const replayId =
      ids?.at(-1) ??
      (history && pending?.members?.has(history.ingressId) ? pending.replayId : undefined);
    const configured = options.resolveDebounceMs();
    const heartbeat = input.turnAdoptionLifecycle?.deferredHeartbeatIntervalMs;
    const message: BufferedMessage = {
      ...input,
      debounceKey: key,
      album,
      albumBufferedAt: album ? performance.now() : undefined,
      albumMaxWaitMs:
        album && configured !== undefined
          ? Math.min(configured, heartbeat ?? configured)
          : album
            ? heartbeat
            : undefined,
      replayId,
      debounceMs: replayId
        ? (history?.replayPollMs ?? 0)
        : album
          ? Math.min(configured ?? 1500, heartbeat ?? 1500)
          : (configured ?? 0),
    };
    if (
      pending &&
      (pending.replayId !== replayId ||
        (!replayId &&
          !message.event.revision &&
          (pending.senderKey !== senderKey(message) ||
            pending.forwarded !== Boolean(message.forwarded))))
    ) {
      await debouncer.flushKey(key);
      pending = pendingKeys.get(key);
    }
    if (message.debounceMs > 0 && debouncer.shouldBuffer(message)) {
      message.debounceKeyTracked = true;
      const batch = pending ?? {
        count: 0,
        senderKey: senderKey(message),
        forwarded: Boolean(message.forwarded),
        replayId,
      };
      batch.count++;
      if (input.album && input.event.id) {
        (batch.albumMembers ??= new Map()).set(input.event.id, message);
        if (input.album.expected) {
          batch.albumSize = input.album.expected + 1;
        }
      }
      if (ids) {
        batch.members ??= new Set(ids);
      }
      pendingKeys.set(key, batch);
      options.onPendingWorkChanged();
      notifyWork();
    }
    await debouncer.enqueue(message);
    const batch = pendingKeys.get(key);
    if (
      batch?.members
        ? batch.count === batch.members.size
        : batch?.albumSize &&
          batch.albumMembers?.size === batch.albumSize &&
          !(await hasPendingAlbumWork(
            message,
            (target) => batch.albumMembers?.has(target) === true,
          ))
    ) {
      await debouncer.flushKey(key);
    }
  };
  const hasPendingWork = () => pendingKeys.size > 0 || activeFlushes.size > 0;
  const pendingWorkCount = () => pendingKeys.size + activeFlushes.size;
  const waitForWorkOrIdle = (handlers: ReadonlyArray<Promise<void>>, handlersIdle: boolean) => {
    if (hasPendingWork() || handlersIdle) {
      return Promise.resolve();
    }
    return new Promise<void>((resolve) => {
      const finish = () => {
        workWaiters.delete(finish);
        resolve();
      };
      workWaiters.add(finish);
      void Promise.allSettled(handlers).then(finish);
    });
  };
  const drain = async () => {
    while (hasPendingWork()) {
      const keys = Array.from(pendingKeys.keys());
      if (keys.length > 0) {
        await Promise.all(keys.map((key) => debouncer.flushKey(key)));
      }
      await debouncer.drain();
      await Promise.resolve();
    }
  };

  return {
    enqueue,
    drain,
    hasPendingWork,
    pendingWorkCount,
    waitForWorkOrIdle,
  } as const;
}
