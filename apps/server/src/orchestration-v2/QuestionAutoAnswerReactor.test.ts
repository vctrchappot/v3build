import { assert, describe, it } from "@effect/vitest";
import {
  type OrchestrationV2Command,
  type OrchestrationV2DomainEvent,
  RuntimeRequestId,
  ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as QuestionAutoAnswerReactor from "./QuestionAutoAnswerReactor.ts";

const NOW_MS = Date.parse("2026-12-01T12:00:00.000Z");
const MINUTE_MS = 60_000;
const threadId = ThreadId.make("thread-question");
const requestId = RuntimeRequestId.make("request-question");

type Respond = Extract<OrchestrationV2Command, { readonly type: "runtime-request.respond" }>;

const questionContext = (
  labels: ReadonlyArray<string>,
  status: "pending" | "resolved" = "pending",
) =>
  ({
    request: { id: requestId, kind: "user_input", status, responseCapability: { type: "message" } },
    node: undefined,
    session: undefined,
    item: {
      type: "user_input_request",
      requestId,
      questions: [
        {
          id: "choice",
          header: "Choice",
          question: "Which one?",
          options: labels.map((label) => ({ label, description: label })),
        },
      ],
    },
  }) as unknown as ProjectionStore.ProjectionRuntimeResponseContext;

const makeHarness = (options: {
  readonly enabled: boolean;
  readonly labels: ReadonlyArray<string>;
  readonly status?: "pending" | "resolved";
}) =>
  Effect.gen(function* () {
    const events = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
    const responses = yield* Ref.make<ReadonlyArray<Respond>>([]);
    const dependencies = Layer.mergeAll(
      ServerSettings.layerTest({ autoAnswerRecommendedQuestions: options.enabled }),
      Layer.mock(Orchestrator.OrchestratorV2)({
        streamDomainEvents: Stream.fromQueue(events),
        dispatch: (command) =>
          command.type === "runtime-request.respond"
            ? Ref.update(responses, (all) => [...all, command]).pipe(
                Effect.as({ sequence: 1, storedEvents: [] }),
              )
            : Effect.die(new Error(`Unexpected command: ${command.type}`)),
      }),
      Layer.mock(ProjectionStore.ProjectionStoreV2)({
        getRuntimeResponseContext: () =>
          Effect.succeed(questionContext(options.labels, options.status)),
      }),
    ).pipe(Layer.provideMerge(SqlitePersistence.layerMemory));
    return {
      events,
      responses,
      layer: QuestionAutoAnswerReactor.layer.pipe(Layer.provide(dependencies)),
      dependencies,
    };
  });

const announce = (events: Queue.Queue<OrchestrationV2DomainEvent>, createdAt: number) =>
  Queue.offer(events, {
    type: "runtime-request.updated",
    threadId,
    payload: {
      id: requestId,
      kind: "user_input",
      status: "pending",
      createdAt: DateTime.makeUnsafe(createdAt),
    },
  } as unknown as OrchestrationV2DomainEvent);

// The reactor runs on its own fibers; let them take what the clock released.
const settle = Effect.forEach(Array.from({ length: 50 }), () => Effect.yieldNow);

const recorded = (responses: Ref.Ref<ReadonlyArray<Respond>>) =>
  settle.pipe(
    Effect.andThen(Ref.get(responses)),
    Effect.map((all) => all.map((command) => command.answers)),
  );

describe("QuestionAutoAnswerReactor", () => {
  it.effect("answers a waiting question with its recommended option after five minutes", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness({
        enabled: true,
        labels: ["Postgres", "SQLite (Recommended)"],
      });
      yield* TestClock.setTime(NOW_MS);
      yield* Effect.gen(function* () {
        yield* (yield* QuestionAutoAnswerReactor.QuestionAutoAnswerReactor).start();
        yield* announce(harness.events, NOW_MS);
        yield* TestClock.adjust(4 * MINUTE_MS);
        assert.deepStrictEqual(yield* recorded(harness.responses), []);
        yield* TestClock.adjust(MINUTE_MS);
        assert.deepStrictEqual(yield* recorded(harness.responses), [
          { choice: "SQLite (Recommended)" },
        ]);
      }).pipe(Effect.provide(harness.layer));
    }).pipe(Effect.scoped),
  );

  it.effect("leaves the question alone when the setting is off at the deadline", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness({ enabled: false, labels: ["A (Recommended)", "B"] });
      yield* TestClock.setTime(NOW_MS);
      yield* Effect.gen(function* () {
        yield* (yield* QuestionAutoAnswerReactor.QuestionAutoAnswerReactor).start();
        yield* announce(harness.events, NOW_MS);
        yield* TestClock.adjust(6 * MINUTE_MS);
        assert.deepStrictEqual(yield* recorded(harness.responses), []);
      }).pipe(Effect.provide(harness.layer));
    }).pipe(Effect.scoped),
  );

  it.effect("never answers a question that has no recommendation or is no longer pending", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      for (const scenario of [
        { labels: ["A", "B"], status: "pending" as const },
        { labels: ["A (Recommended)", "B"], status: "resolved" as const },
      ]) {
        const harness = yield* makeHarness({ enabled: true, ...scenario });
        yield* Effect.gen(function* () {
          yield* (yield* QuestionAutoAnswerReactor.QuestionAutoAnswerReactor).start();
          yield* announce(harness.events, NOW_MS);
          yield* TestClock.adjust(6 * MINUTE_MS);
          assert.deepStrictEqual(yield* recorded(harness.responses), []);
        }).pipe(Effect.provide(harness.layer));
      }
    }).pipe(Effect.scoped),
  );

  it.effect("answers a question that was already overdue when the server started", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness({ enabled: true, labels: ["A (Recommended)", "B"] });
      yield* TestClock.setTime(NOW_MS);
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* sql`
          INSERT INTO orchestration_v2_projection_runtime_requests (
            runtime_request_id, thread_id, node_id, provider_turn_id, kind, status,
            created_at, resolved_at, payload_json
          ) VALUES (
            ${requestId}, ${threadId}, 'node-question', NULL, 'user_input', 'pending',
            ${DateTime.formatIso(DateTime.makeUnsafe(NOW_MS - 10 * MINUTE_MS))}, NULL, '{}'
          )
        `;
        yield* (yield* QuestionAutoAnswerReactor.QuestionAutoAnswerReactor).start();
        yield* TestClock.adjust(1);
        assert.deepStrictEqual(yield* recorded(harness.responses), [{ choice: "A (Recommended)" }]);
      }).pipe(Effect.provide(Layer.merge(harness.layer, harness.dependencies)));
    }).pipe(Effect.scoped),
  );
});
