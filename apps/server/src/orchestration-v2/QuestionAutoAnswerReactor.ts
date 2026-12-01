import { CommandId, type RuntimeRequestId, type ThreadId } from "@t3tools/contracts";
import {
  AUTO_ANSWER_AFTER_MS,
  recommendedQuestionAnswers,
} from "@t3tools/shared/questionAutoAnswer";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";

import { forkParked } from "../serverActivation.ts";
import * as Settings from "../serverSettings.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

interface PendingQuestion {
  readonly threadId: ThreadId;
  readonly requestId: RuntimeRequestId;
  readonly createdAt: number;
}

export class QuestionAutoAnswerReactor extends Context.Service<
  QuestionAutoAnswerReactor,
  { readonly start: () => Effect.Effect<void, never, Scope.Scope> }
>()("t3/orchestration-v2/QuestionAutoAnswerReactor") {}

/**
 * Answers a multiple-choice question with the option its agent recommended once it has waited
 * [AUTO_ANSWER_AFTER_MS], when the user turned that on. A question without a recommendation stays
 * open, and so does one the user answered in the meantime.
 */
const make = Effect.gen(function* () {
  const engine = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const settings = yield* Settings.ServerSettingsService;
  const sql = yield* SqlClient.SqlClient;

  const answerWhenDue = Effect.fn("QuestionAutoAnswerReactor.answerWhenDue")(function* (
    question: PendingQuestion,
  ) {
    const now = yield* DateTime.now;
    const wait = question.createdAt + AUTO_ANSWER_AFTER_MS - DateTime.toEpochMillis(now);
    if (wait > 0) yield* Effect.sleep(Duration.millis(wait));
    // Read at the deadline: the user may turn this on or off while a question waits.
    const { autoAnswerRecommendedQuestions } = yield* settings.getSettings;
    if (!autoAnswerRecommendedQuestions) return;
    const context = yield* projections.getRuntimeResponseContext(
      question.threadId,
      question.requestId,
    );
    const { request, item } = context;
    if (
      request === undefined ||
      request.kind !== "user_input" ||
      request.status !== "pending" ||
      request.responseCapability.type === "not_resumable" ||
      item?.type !== "user_input_request"
    ) {
      return;
    }
    const answers = recommendedQuestionAnswers(item.questions);
    if (answers === null) return;
    yield* Effect.logInfo("answering a question with its recommended option", {
      threadId: question.threadId,
      requestId: question.requestId,
    });
    yield* engine.dispatch({
      type: "runtime-request.respond",
      commandId: CommandId.make(`server:auto-answer:${question.requestId}`),
      threadId: question.threadId,
      requestId: question.requestId,
      answers,
    });
  });

  // A question is announced again whenever it updates; one wait per question is enough.
  const inFlight = new Set<RuntimeRequestId>();
  const guarded = (question: PendingQuestion) =>
    Effect.suspend(() => {
      if (inFlight.has(question.requestId)) return Effect.void;
      inFlight.add(question.requestId);
      return answerWhenDue(question).pipe(
        Effect.ensuring(Effect.sync(() => inFlight.delete(question.requestId))),
      );
    }).pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("answering a question automatically failed", {
          threadId: question.threadId,
          requestId: question.requestId,
          cause,
        }),
      ),
    );

  // A question already waiting when the server started has no event left to announce it.
  const waitingAtStartup = sql<{
    readonly thread_id: string;
    readonly runtime_request_id: string;
    readonly created_at: string;
  }>`
    SELECT thread_id, runtime_request_id, created_at
    FROM orchestration_v2_projection_runtime_requests
    WHERE status = 'pending' AND kind = 'user_input'
  `.pipe(
    Effect.map((rows) =>
      rows.map((row): PendingQuestion => ({
        threadId: row.thread_id as ThreadId,
        requestId: row.runtime_request_id as RuntimeRequestId,
        createdAt: Date.parse(row.created_at),
      })),
    ),
  );

  const start: QuestionAutoAnswerReactor["Service"]["start"] = Effect.fn(
    "QuestionAutoAnswerReactor.start",
  )(function* () {
    const announced = engine.streamDomainEvents.pipe(
      Stream.flatMap((event) =>
        event.type === "runtime-request.updated" &&
        event.payload.kind === "user_input" &&
        event.payload.status === "pending"
          ? Stream.succeed<PendingQuestion>({
              threadId: event.threadId,
              requestId: event.payload.id,
              createdAt: DateTime.toEpochMillis(event.payload.createdAt),
            })
          : Stream.empty,
      ),
    );
    const waiting = Stream.unwrap(
      waitingAtStartup.pipe(
        Effect.map((questions) => Stream.fromIterable(questions)),
        Effect.catchCause((cause) =>
          Effect.logWarning("reading the waiting questions failed", { cause }).pipe(
            Effect.as(Stream.empty),
          ),
        ),
      ),
    );
    yield* forkParked(
      Stream.merge(waiting, announced).pipe(
        // Each question sleeps until its own deadline, so the waits run side by side.
        Stream.mapEffect(guarded, { concurrency: "unbounded" }),
        Stream.runDrain,
        Effect.catchCause((cause) =>
          Effect.logWarning("question auto-answer event stream failed", { cause }),
        ),
      ),
    );
  });

  return { start } satisfies QuestionAutoAnswerReactor["Service"];
});

export const layer = Layer.effect(QuestionAutoAnswerReactor, make);
