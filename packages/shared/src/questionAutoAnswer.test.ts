import { describe, expect, it } from "vite-plus/test";

import { recommendedQuestionAnswers } from "./questionAutoAnswer.ts";

const choice = (id: string, labels: ReadonlyArray<string>, extra = {}) => ({
  id,
  options: labels.map((label) => ({ label })),
  ...extra,
});

describe("recommendedQuestionAnswers", () => {
  it("takes the option the agent marked as recommended", () => {
    expect(
      recommendedQuestionAnswers([choice("db", ["Postgres", "SQLite (Recommended)"])]),
    ).toEqual({ db: "SQLite (Recommended)" });
  });

  it("answers with the option value when it has one", () => {
    expect(
      recommendedQuestionAnswers([
        { id: "db", options: [{ label: "SQLite (empfohlen)", value: "sqlite" }] },
      ]),
    ).toEqual({ db: "sqlite" });
  });

  it("takes every recommended option of a multi-select question", () => {
    expect(
      recommendedQuestionAnswers([
        choice("x", ["A (Recommended)", "B", "C (recommended)"], { multiSelect: true }),
      ]),
    ).toEqual({ x: ["A (Recommended)", "C (recommended)"] });
  });

  it("answers nothing when a required question has no recommendation", () => {
    expect(
      recommendedQuestionAnswers([
        choice("a", ["One (Recommended)", "Two"]),
        choice("b", ["Left", "Right"]),
      ]),
    ).toBeNull();
  });

  it("skips an optional question without a recommendation", () => {
    expect(
      recommendedQuestionAnswers([
        choice("a", ["One (Recommended)", "Two"]),
        choice("b", ["Left", "Right"], { required: false }),
      ]),
    ).toEqual({ a: "One (Recommended)" });
  });

  it("answers nothing without questions or recommendations", () => {
    expect(recommendedQuestionAnswers([])).toBeNull();
    expect(recommendedQuestionAnswers([choice("a", ["One"], { required: false })])).toBeNull();
  });
});
