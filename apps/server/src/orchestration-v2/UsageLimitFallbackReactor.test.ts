import { assert, describe, it } from "@effect/vitest";
import {
  type ModelSelection,
  type OrchestrationV2DomainEvent,
  ProviderDriverKind,
  ProviderInstanceId,
  type ServerProvider,
  ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";

import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as UsageLimitFallbackReactor from "./UsageLimitFallbackReactor.ts";

type Dispatched = Parameters<Orchestrator.OrchestratorV2Shape["dispatch"]>[0];

const threadId = ThreadId.make("thread-limited");
const claude: ModelSelection = {
  instanceId: ProviderInstanceId.make("claude"),
  model: "claude-fable-5-1",
};
const codex: ModelSelection = {
  instanceId: ProviderInstanceId.make("codex"),
  model: "gpt-6.1-sol",
};
const grok: ModelSelection = { instanceId: ProviderInstanceId.make("grok"), model: "grok-5" };
const at = DateTime.makeUnsafe("2026-12-01T12:00:00.000Z");

const provider = (selection: ModelSelection): ServerProvider => ({
  instanceId: selection.instanceId,
  driver: ProviderDriverKind.make(selection.instanceId),
  enabled: true,
  installed: true,
  version: null,
  status: "ready",
  auth: { status: "authenticated" },
  checkedAt: "2026-12-01T11:00:00.000Z",
  models: [],
  slashCommands: [],
  skills: [],
});

const limitedRecords = (input: {
  readonly current: ModelSelection;
  readonly failureClass: string;
  readonly autoResume?: boolean;
}) =>
  ({
    thread: {
      id: threadId,
      projectId: "project",
      archivedAt: null,
      deletedAt: null,
      limitRecovery: input.autoResume ? { autoResume: true } : null,
    },
    runs: [
      {
        id: "run-1",
        rootNodeId: "node-1",
        ordinal: 1,
        status: "failed",
        startedAt: at,
        completedAt: at,
        modelSelection: input.current,
      },
    ],
    turnItems: [
      {
        id: "item-1",
        type: "error",
        status: "failed",
        runId: "run-1",
        nodeId: "node-1",
        ordinal: 1,
        updatedAt: at,
        failure: { class: input.failureClass, message: "limit" },
      },
    ],
    runtimeRequests: [],
  }) as unknown as Effect.Success<
    ReturnType<ProjectionStore.ProjectionStoreV2Shape["getThreadRecords"]>
  >;

const makeHarness = (options: {
  readonly settings: Parameters<typeof ServerSettings.layerTest>[0];
  readonly current?: ModelSelection;
  readonly failureClass?: string;
  readonly autoResume?: boolean;
}) =>
  Effect.gen(function* () {
    const events = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
    const commands = yield* Ref.make<ReadonlyArray<Dispatched>>([]);
    const layer = UsageLimitFallbackReactor.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          ServerSettings.layerTest(options.settings),
          Layer.mock(Orchestrator.OrchestratorV2)({
            streamDomainEvents: Stream.fromQueue(events),
            dispatch: (command) =>
              Ref.update(commands, (all) => [...all, command]).pipe(
                Effect.as({ sequence: 1, storedEvents: [] }),
              ),
          }),
          Layer.mock(ProjectionStore.ProjectionStoreV2)({
            getThreadRecords: () =>
              Effect.succeed(
                limitedRecords({
                  current: options.current ?? claude,
                  failureClass: options.failureClass ?? "usage_limit",
                  ...(options.autoResume === undefined ? {} : { autoResume: options.autoResume }),
                }),
              ),
          }),
          Layer.mock(ProviderRegistry.ProviderRegistry)({
            getProviders: Effect.succeed([claude, codex, grok].map(provider)),
          }),
        ),
      ),
    );
    return { events, commands, layer };
  });

const runFailed = (events: Queue.Queue<OrchestrationV2DomainEvent>) =>
  Queue.offer(events, {
    type: "run.updated",
    threadId,
    payload: { id: "run-1", status: "failed" },
  } as unknown as OrchestrationV2DomainEvent);

const settle = Effect.forEach(Array.from({ length: 50 }), () => Effect.yieldNow);

const dispatched = (harness: Effect.Success<ReturnType<typeof makeHarness>>) =>
  Effect.gen(function* () {
    yield* (yield* UsageLimitFallbackReactor.UsageLimitFallbackReactor).start();
    yield* runFailed(harness.events);
    yield* settle;
    return yield* Ref.get(harness.commands);
  }).pipe(Effect.provide(harness.layer));

const enabledSettings = {
  switchModelOnUsageLimit: true,
  fallbackModelOrder: [claude, codex, grok],
};

describe("UsageLimitFallbackReactor", () => {
  it.effect("continues the thread on the next model in the order", () =>
    Effect.gen(function* () {
      const commands = yield* dispatched(yield* makeHarness({ settings: enabledSettings }));
      assert.strictEqual(commands.length, 1);
      const [command] = commands;
      assert.strictEqual(command?.type, "message.dispatch");
      if (command?.type !== "message.dispatch") return;
      assert.deepStrictEqual(command.modelSelection, codex);
      assert.strictEqual(command.manualContinuationOfRunId, "run-1");
      assert.deepStrictEqual(command.dispatchMode, { type: "start_immediately" });
    }).pipe(Effect.scoped),
  );

  it.effect("does nothing while the setting is off", () =>
    Effect.gen(function* () {
      const commands = yield* dispatched(
        yield* makeHarness({ settings: { ...enabledSettings, switchModelOnUsageLimit: false } }),
      );
      assert.deepStrictEqual(commands, []);
    }).pipe(Effect.scoped),
  );

  it.effect("stops when the order is used up", () =>
    Effect.gen(function* () {
      const commands = yield* dispatched(
        yield* makeHarness({ settings: enabledSettings, current: grok }),
      );
      assert.deepStrictEqual(commands, []);
    }).pipe(Effect.scoped),
  );

  it.effect("leaves a thread alone that waits for its limit to reset", () =>
    Effect.gen(function* () {
      const commands = yield* dispatched(
        yield* makeHarness({ settings: enabledSettings, autoResume: true }),
      );
      assert.deepStrictEqual(commands, []);
    }).pipe(Effect.scoped),
  );

  it.effect("ignores a failure that is not a usage limit", () =>
    Effect.gen(function* () {
      const commands = yield* dispatched(
        yield* makeHarness({ settings: enabledSettings, failureClass: "provider_error" }),
      );
      assert.deepStrictEqual(commands, []);
    }).pipe(Effect.scoped),
  );
});
