import type { EnvironmentId } from "@t3tools/contracts";
import type {
  DagAttentionItem,
  DagGate,
  DagGateChoice,
  DagInboxSnapshot,
  DagQuestion,
  DagRunSnapshot,
  DagTaskId,
} from "@t3tools/dag-orchestration/contracts";
import { Link } from "@tanstack/react-router";
import { T, useGT } from "gt-react";
import { useEffect, useId, useRef, useState, type ReactNode } from "react";

import { decideGate, escalateQuestion, replyQuestion } from "~/lib/dagClient";
import { buildThreadRouteParams } from "~/threadRoutes";
import ChatMarkdown from "../ChatMarkdown";
import { Badge } from "../ui/badge";
import { Button } from "../ui/button";
import { Textarea } from "../ui/textarea";
import { DagLinks, DagTaskActions } from "./DagPresentation";
import type { DagMutation } from "./useDagData";

export const EMPTY_INBOX: DagInboxSnapshot = { questions: [], gates: [], attention: [] };

export function dagInboxEntries({ questions, gates, attention }: DagInboxSnapshot) {
  return [
    ...questions.map((item) => ({ kind: "question" as const, item, key: item.id })),
    ...gates.map((item) => ({ kind: "gate" as const, item, key: item.id })),
    ...attention.map((item, index) => ({
      kind: "attention" as const,
      item,
      key: `${item.runId}:${item.taskId}:${item.questionId}:${item.gateId}:${item.updatedAt}:${index}`,
    })),
  ];
}

function InboxCard({
  focused,
  children,
}: {
  readonly focused: boolean;
  readonly children: ReactNode;
}) {
  const ref = useRef<HTMLElement>(null);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- move DOM focus to the inbox entry once its selected run is mounted
  useEffect(() => {
    if (!focused) return;
    ref.current?.focus({ preventScroll: true });
    ref.current?.scrollIntoView({ block: "nearest" });
  }, [focused]);
  return (
    <article
      ref={ref}
      tabIndex={-1}
      className="min-w-0 space-y-2 rounded-lg border border-border bg-background p-3 focus:outline-2 focus:outline-ring"
    >
      {children}
    </article>
  );
}

function AttentionLabel({ item }: { readonly item: DagAttentionItem }) {
  return item.kind === "delivery_failure" ? <T>Coordinator wake failed</T> : <T>Needs attention</T>;
}

export function DagInboxList({
  inbox,
  onFocus,
}: {
  readonly inbox: DagInboxSnapshot;
  readonly onFocus: (runId: DagRunSnapshot["run"]["id"], key: string) => void;
}) {
  const entries = dagInboxEntries(inbox);
  if (!entries.length)
    return (
      <p className="px-2 text-xs text-muted-foreground">
        <T>Nothing needs your attention.</T>
      </p>
    );
  return (
    <ul className="space-y-1">
      {entries.map(({ kind, item, key }) => (
        <li key={key}>
          <button
            type="button"
            className="block w-full rounded-md border border-border px-2 py-1.5 text-start hover:bg-muted focus-visible:outline-2 focus-visible:outline-ring"
            onClick={() => onFocus(item.runId, key)}
          >
            <span className="text-xs font-medium text-warning-foreground">
              {kind === "question" ? (
                <T>Question</T>
              ) : kind === "gate" ? (
                <T>Decision gate</T>
              ) : (
                <AttentionLabel item={item} />
              )}
            </span>
            <span className="block truncate text-xs">
              {kind === "question"
                ? item.question
                : kind === "gate"
                  ? item.title
                  : (item.taskTitle ?? item.runTitle)}
            </span>
          </button>
        </li>
      ))}
    </ul>
  );
}

interface CardActions {
  readonly mutate: DagMutation;
  readonly disabled: boolean;
}

function QuestionCard({
  question,
  task,
  mutate,
  disabled,
}: CardActions & {
  readonly question: DagQuestion;
  readonly task: DagRunSnapshot["tasks"][number] | undefined;
}) {
  const gt = useGT();
  const [answer, setAnswer] = useState("");
  const input = useRef<HTMLTextAreaElement>(null);
  return (
    <>
      <h3 className="flex flex-wrap items-center gap-2 text-sm font-semibold">
        <Badge variant="warning">
          <T>Question</T>
        </Badge>
        {task && (
          <>
            <span>{task.title}</span>
            <code className="text-xs text-muted-foreground">{task.key}</code>
          </>
        )}
      </h3>
      <ChatMarkdown text={question.question} cwd={undefined} className="text-sm" />
      {question.target === "coordinator" ? (
        <Button
          size="sm"
          variant="outline"
          disabled={disabled}
          onClick={() => void mutate((prepared) => escalateQuestion(prepared, question.id))}
        >
          <T>Escalate to user</T>
        </Button>
      ) : (
        <form
          className="space-y-2"
          onSubmit={async (event) => {
            event.preventDefault();
            if (disabled || !answer.trim()) return;
            const replied = await mutate((prepared) =>
              replyQuestion(prepared, question.id, { answer: answer.trim() }),
            );
            if (replied) setAnswer("");
          }}
        >
          {question.choices.length > 0 && (
            <div className="flex flex-wrap gap-1">
              {[...new Set(question.choices)].map((choice) => (
                <Button
                  key={choice}
                  type="button"
                  size="xs"
                  variant="outline"
                  disabled={disabled}
                  onClick={() => {
                    setAnswer(choice);
                    input.current?.focus();
                  }}
                >
                  {choice}
                </Button>
              ))}
            </div>
          )}
          <Textarea
            ref={input}
            aria-label={gt`Answer`}
            rows={2}
            value={answer}
            onChange={(event) => setAnswer(event.target.value)}
            disabled={disabled}
          />
          <Button type="submit" size="sm" disabled={disabled || !answer.trim()}>
            <T>Reply</T>
          </Button>
        </form>
      )}
    </>
  );
}

function GateCard({ gate, mutate, disabled }: CardActions & { readonly gate: DagGate }) {
  const gt = useGT();
  const [choice, setChoice] = useState<DagGateChoice | null>(null);
  const [reason, setReason] = useState("");
  const [missing, setMissing] = useState(false);
  const errorId = useId();
  const input = useRef<HTMLTextAreaElement>(null);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- focus the required reason field after its input mounts
  useEffect(() => {
    if (choice !== null) input.current?.focus();
  }, [choice]);
  const reset = () => {
    setChoice(null);
    setReason("");
    setMissing(false);
  };
  return (
    <>
      <h3 className="flex flex-wrap items-center gap-2 text-sm font-semibold">
        <Badge variant="warning">
          <T>Decision gate</T>
        </Badge>
        {gate.title}
      </h3>
      <ChatMarkdown text={gate.prompt} cwd={undefined} className="text-sm" />
      <DagLinks links={gate.links} />
      <div className="flex flex-wrap gap-2">
        {gate.choices.map((option) => (
          <Button
            key={option.id}
            type="button"
            size="sm"
            variant={choice?.id === option.id ? "default" : "outline"}
            aria-description={option.description}
            disabled={disabled}
            onClick={() => {
              if (option.requireReason) {
                setChoice(option);
                setReason("");
                setMissing(false);
                input.current?.focus();
              } else {
                void mutate((prepared) => decideGate(prepared, gate.id, { choice: option.id }));
              }
            }}
          >
            {option.label}
          </Button>
        ))}
      </div>
      {choice !== null && (
        <form
          className="space-y-2"
          onSubmit={async (event) => {
            event.preventDefault();
            if (disabled) return;
            const trimmed = reason.trim();
            if (!trimmed) {
              setMissing(true);
              input.current?.focus();
              return;
            }
            const decided = await mutate((prepared) =>
              decideGate(prepared, gate.id, { choice: choice.id, reason: trimmed }),
            );
            if (decided) reset();
          }}
        >
          <Textarea
            rows={2}
            ref={input}
            aria-label={gt`Reason for this decision`}
            aria-required="true"
            aria-invalid={missing}
            aria-describedby={missing ? errorId : undefined}
            value={reason}
            onChange={(event) => {
              setReason(event.target.value);
              setMissing(false);
            }}
            disabled={disabled}
          />
          {missing && (
            <p id={errorId} role="alert" className="text-xs text-destructive-foreground">
              <T>Enter a reason for this decision.</T>
            </p>
          )}
          <div className="flex gap-2">
            <Button type="submit" size="sm" disabled={disabled}>
              <T>Submit decision</T>
            </Button>
            <Button type="button" size="sm" variant="ghost" onClick={reset}>
              <T>Cancel</T>
            </Button>
          </div>
        </form>
      )}
    </>
  );
}

export function DagNeedsYouTray({
  snapshot,
  inbox,
  focus,
  environmentId,
  onInspect,
  disabled,
  mutate,
}: CardActions & {
  readonly snapshot: DagRunSnapshot;
  readonly inbox: DagInboxSnapshot;
  readonly focus: string | null;
  readonly environmentId: EnvironmentId;
  readonly onInspect: (id: DagTaskId) => void;
}) {
  const gt = useGT();
  const { run, tasks, questions, gates } = snapshot;
  const entries = dagInboxEntries({
    questions: questions.filter(({ status }) => status === "open" || status === "escalated"),
    gates: gates.filter(({ status, owner }) => status === "open" && owner === "user"),
    attention: inbox.attention,
  }).filter(({ item }) => item.runId === run.id);
  if (!entries.length) return null;
  const byId = new Map(tasks.map((task) => [task.id, task]));
  return (
    <section
      aria-label={gt`Run actions that need you`}
      className="space-y-2 rounded-xl border border-warning/25 bg-warning/5 p-3"
    >
      <h2 className="text-sm font-semibold">
        <T>Needs you</T>
      </h2>
      {entries.map(({ kind, item, key }) => {
        const task = item.taskId === null ? undefined : byId.get(item.taskId);
        return (
          <InboxCard key={key} focused={focus === key}>
            {kind === "question" ? (
              <QuestionCard question={item} task={task} mutate={mutate} disabled={disabled} />
            ) : kind === "gate" ? (
              <GateCard gate={item} mutate={mutate} disabled={disabled} />
            ) : (
              <>
                <h3 className="flex flex-wrap items-center gap-2 text-sm font-semibold">
                  <Badge variant="error">
                    <AttentionLabel item={item} />
                  </Badge>
                  {item.taskTitle && <span>{item.taskTitle}</span>}
                  {item.taskKey && (
                    <code className="text-xs text-muted-foreground">{item.taskKey}</code>
                  )}
                </h3>
                <p className="whitespace-pre-wrap wrap-anywhere text-sm">{item.reason}</p>
                <div className="flex flex-wrap gap-1">
                  {task ? (
                    <Button variant="outline" size="xs" onClick={() => onInspect(task.id)}>
                      <T>Inspect thread</T>
                    </Button>
                  ) : item.threadId ? (
                    <Button
                      variant="outline"
                      size="xs"
                      render={
                        <Link
                          to="/$environmentId/$threadId"
                          params={buildThreadRouteParams({
                            environmentId,
                            threadId: item.threadId,
                          })}
                        />
                      }
                    >
                      <T>Inspect thread</T>
                    </Button>
                  ) : null}
                  {task && (
                    <DagTaskActions task={task} run={run} disabled={disabled} mutate={mutate} />
                  )}
                  {item.questionId && (
                    <Button
                      variant="outline"
                      size="xs"
                      disabled={disabled}
                      onClick={() => {
                        const id = item.questionId;
                        if (id !== null) void mutate((prepared) => escalateQuestion(prepared, id));
                      }}
                    >
                      <T>Escalate</T>
                    </Button>
                  )}
                </div>
              </>
            )}
          </InboxCard>
        );
      })}
    </section>
  );
}
