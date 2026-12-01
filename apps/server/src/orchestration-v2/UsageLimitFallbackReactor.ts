import { CommandId, MessageId, type RunId, type ThreadId } from "@t3tools/contracts";
import { usageLimitBlockedRun } from "@t3tools/shared/orchestrationV2ThreadError";
import { nextFallbackSelection } from "@t3tools/shared/usageLimits";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import { forkParked } from "../serverActivation.ts";
import * as Settings from "../serverSettings.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

export class UsageLimitFallbackReactor extends Context.Service<
  UsageLimitFallbackReactor,
  { readonly start: () => Effect.Effect<void, never, Scope.Scope> }
>()("t3/orchestration-v2/UsageLimitFallbackReactor") {}

/**
 * Continues a thread that ran out of usage on the next usable model in the user's fallback order.
 * The continuation is the one the Resume button sends with another model chosen, so the new
 * provider is handed the thread's history. A thread that waits for its limit to reset by the
 * user's choice stays where it is, and an order that is used up leaves the thread stopped.
 */
const make = Effect.gen(function* () {
  const engine = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const settings = yield* Settings.ServerSettingsService;
  const providerRegistry = yield* ProviderRegistry.ProviderRegistry;

  const handle = Effect.fn("UsageLimitFallbackReactor.handle")(function* (
    threadId: ThreadId,
    runId: RunId,
  ) {
    const serverSettings = yield* settings.getSettings;
    if (!serverSettings.switchModelOnUsageLimit || serverSettings.fallbackModelOrder.length === 0) {
      return;
    }
    const records = yield* projections.getThreadRecords(
      threadId,
      ["runs", "turnItems", "runtimeRequests"],
      {
        latestRunLimit: 5,
        turnItemRunIds: [runId],
        turnItemTypes: ["error"],
        runtimeRequestStatuses: ["pending"],
      },
    );
    const { thread } = records;
    const blocked = usageLimitBlockedRun(records.runs, records.turnItems, null);
    if (
      blocked?.id !== runId ||
      thread.archivedAt !== null ||
      thread.deletedAt !== null ||
      // The user chose to wait for the reset instead.
      thread.limitRecovery?.autoResume === true ||
      records.runtimeRequests.length > 0
    ) {
      return;
    }
    const now = yield* DateTime.now;
    const next = nextFallbackSelection({
      order: serverSettings.fallbackModelOrder,
      current: blocked.modelSelection,
      providers: yield* providerRegistry.getProviders,
      now: DateTime.toEpochMillis(now),
      settings: serverSettings,
      projectId: thread.projectId,
    });
    if (next === null) {
      yield* Effect.logInfo("no fallback model is left for a thread that ran out of usage", {
        threadId,
      });
      return;
    }
    yield* Effect.logInfo("continuing a thread that ran out of usage on its next fallback model", {
      threadId,
      from: blocked.modelSelection.instanceId,
      to: next.instanceId,
    });
    yield* engine.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`server:usage-limit-fallback:${runId}`),
      threadId,
      messageId: MessageId.make(`message:usage-limit-fallback:${runId}`),
      manualContinuationOfRunId: runId,
      // The server replaces this with its own continuation prompt for a manual continuation.
      text: "Continue where you left off.",
      attachments: [],
      modelSelection: next,
      dispatchMode: { type: "start_immediately" },
      createdBy: "agent",
      creationSource: "server",
    });
  });

  const start: UsageLimitFallbackReactor["Service"]["start"] = Effect.fn(
    "UsageLimitFallbackReactor.start",
  )(function* () {
    yield* forkParked(
      Stream.runForEach(engine.streamDomainEvents, (event) =>
        event.type === "run.updated" && event.payload.status === "failed"
          ? handle(event.threadId, event.payload.id).pipe(
              Effect.catchCause((cause) =>
                Effect.logWarning("switching to a fallback model failed", {
                  threadId: event.threadId,
                  cause,
                }),
              ),
            )
          : Effect.void,
      ).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("usage limit fallback event stream failed", { cause }),
        ),
      ),
    );
  });

  return { start } satisfies UsageLimitFallbackReactor["Service"];
});

export const layer = Layer.effect(UsageLimitFallbackReactor, make);
