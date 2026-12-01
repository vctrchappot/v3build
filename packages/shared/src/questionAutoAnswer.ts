/** How long a multiple-choice question waits for the user before its recommended option is taken. */
export const AUTO_ANSWER_AFTER_MS = 5 * 60_000;

interface AutoAnswerQuestion {
  readonly id: string;
  readonly options: ReadonlyArray<{ readonly label: string; readonly value?: string | undefined }>;
  readonly multiSelect?: boolean | undefined;
  readonly required?: boolean | undefined;
}

/** Agents flag their recommendation in the option label, as in "Use SQLite (Recommended)". */
const RECOMMENDED_LABEL = /\((?:recommended|empfohlen)\)/i;

/**
 * The answers that take every recommended option, or null when any required question has none:
 * a question the agent did not recommend anything for is never answered on the user's behalf.
 * Answers use the shape the composer submits: the option's value (or label) and, for multi-select
 * questions, a list.
 */
export function recommendedQuestionAnswers(
  questions: ReadonlyArray<AutoAnswerQuestion>,
): Record<string, string | ReadonlyArray<string>> | null {
  if (questions.length === 0) return null;
  const answers: Record<string, string | ReadonlyArray<string>> = {};
  for (const question of questions) {
    const recommended = question.options
      .filter((option) => RECOMMENDED_LABEL.test(option.label))
      .map((option) => option.value ?? option.label);
    if (recommended.length === 0) {
      if (question.required === false) continue;
      return null;
    }
    answers[question.id] = question.multiSelect ? recommended : recommended[0]!;
  }
  return Object.keys(answers).length > 0 ? answers : null;
}
