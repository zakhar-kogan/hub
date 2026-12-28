import { createHmac } from "node:crypto";
import { expect, it, onTestFinished, vi } from "vitest";
import { z } from "zod";
import { deriveAgentExecutionCompletionToken } from "../../agent-executions/completion-token.js";
import { createHubApplication } from "../../app.js";
import { OutputExecutorRegistry } from "../../execution-capabilities/outputs.js";
import { takeResponseLifecycle } from "../../http/response-lifecycle.js";
import { authorityWithoutCredentials, fakeDaemonConnection } from "../../test-utils/fake-daemon.js";
import { readMcpMessage } from "../../test-utils/mcp-response.js";
import { createWorkflowV2Fixture } from "../../test-utils/workflow-v2-fixture.js";
import { webhookYaml } from "../../triggers/webhook/test-fixture.js";
import { KaneoWorker } from "./worker.js";
import { kaneoRegistrations } from "./index.js";

const reviewYaml = `  output:
    schema:
      type: object
      required: [summary, readyForReview]
      properties:
        summary: { type: string }
        readyForReview: { type: boolean }
      additionalProperties: false
`;
const result = { summary: "Test passed", readyForReview: true };

async function start(writer: "agent" | "hub") {
  const fx = await createWorkflowV2Fixture();
  onTestFinished(() => fx.close());
  const { database, runtime, entitlements } = fx;
  const { initialWebhookSecret } = await fx.triggerStore.save({
    yaml:
      writer === "hub"
        ? webhookYaml + reviewYaml
        : webhookYaml + "  outputs:\n    kaneo.reply: { max: 1, required: true }\n",
    userId: fx.userId,
  });
  const [endpoint] = await database.webhooks.list(fx.organizationId);
  const secret = "test-signing-secret";
  const task = {
    id: "card",
    title: "Issue",
    number: 1,
    description: "Work",
    projectId: "project",
    status: "in-progress",
  };
  const comments: { taskId: string; comment: string }[] = [];
  const feed: unknown[] = [];
  const moves: string[] = [];
  const faults = { afterComment: false, hideComment: false, loseMove: false };
  function move(id: string, status: string, userId: string) {
    feed.unshift({
      id,
      taskId: task.id,
      type: "status_changed",
      userId,
      eventData: { oldStatus: task.status, newStatus: status },
      createdAt: new Date().toISOString(),
    });
    task.status = status;
  }
  task.status = "to-do";
  move("original", "in-progress", "human");
  const [registration] = kaneoRegistrations(
    {
      PASEO_HUB_KANEO_ORIGIN: "https://kaneo.test",
      PASEO_HUB_KANEO_PROJECT_ID: task.projectId,
      PASEO_HUB_KANEO_ENDPOINT_ID: endpoint!.endpointId,
      PASEO_HUB_KANEO_ENDPOINT_TOKEN: initialWebhookSecret!,
      PASEO_HUB_KANEO_SECRET: secret,
      PASEO_HUB_KANEO_API_KEY: "key",
      PASEO_HUB_KANEO_STATUS: task.status,
      PASEO_HUB_KANEO_LABEL: "agent",
      ...(writer === "hub" ? { PASEO_HUB_KANEO_REVIEW_STATUS: "in-review" } : {}),
    },
    runtime,
    entitlements,
    { authorize: async () => ({ status: "unauthorized" }) },
    async (url, init) => {
      if (url === "https://kaneo.test/api/activity/comment" && typeof init?.body === "string") {
        const parsed = z
          .object({ taskId: z.literal(task.id), comment: z.string() })
          .parse(JSON.parse(init.body));
        comments.push(parsed);
        if (!faults.hideComment)
          feed.unshift({
            id: "comment",
            taskId: task.id,
            type: "comment",
            userId: "bot",
            content: parsed.comment,
            createdAt: new Date().toISOString(),
          });
        if (faults.afterComment) move("override", "done", "human");
        throw new Error("Lost response after POST");
      }
      if (url === "https://kaneo.test/api/user/me") return Response.json({ id: "bot" });
      if (url === "https://kaneo.test/api/activity/card") return Response.json(feed);
      if (
        url === "https://kaneo.test/api/task/status/card" &&
        init?.method === "PUT" &&
        typeof init.body === "string"
      ) {
        const { status } = z
          .object({ status: z.literal("in-review") })
          .parse(JSON.parse(init.body));
        moves.push(status);
        if (!faults.loseMove) move("review", status, "bot");
        throw new Error("Lost response after PUT");
      }
      if (url === "https://kaneo.test/api/label/task/card")
        return Response.json([{ name: "agent" }]);
      if (url === "https://kaneo.test/api/task/card") return Response.json(task);
      throw new Error("Unexpected Kaneo request");
    },
  );
  const body = JSON.stringify({
    event: "task.status_changed",
    timestamp: new Date().toISOString(),
    project: { id: task.projectId },
    task: { id: task.id },
    data: { oldStatus: "to-do", newStatus: task.status },
  });
  const post = () =>
    registration!.requests[0]!.handle(
      new Request("https://hub.test/api/integrations/kaneo/events", {
        method: "POST",
        body,
        headers: { "X-Kaneo-Signature": createHmac("sha256", secret).update(body).digest("hex") },
      }),
    );
  const [first, replay] = await Promise.all([post(), post()]);
  expect([first.status, replay.status]).toEqual([202, 202]);
  const accepted = z
    .object({ receiptId: z.uuid(), status: z.literal("accepted") })
    .parse(await first.json());
  expect(await replay.json()).toEqual(accepted);
  expect((await runtime.query("select id from trigger_runs")).rowCount).toBe(0);
  const worker = registration!.sources[0];
  if (!(worker instanceof KaneoWorker)) throw new Error("Expected Kaneo worker");
  await worker.runOne();
  const runs = await runtime.query(
    "select id, output_context from trigger_runs where provider_event_receipt_id=$1",
    [accepted.receiptId],
  );
  const runId = z.uuid().parse(runs.rows[0]?.["id"]);
  expect(runs.rows).toMatchObject([
    {
      output_context: {
        provider: "kaneo",
        taskId: task.id,
        projectId: task.projectId,
        endpointId: endpoint!.endpointId,
      },
    },
  ]);
  expect((await runtime.query("select * from workflow_wakeups")).rows).toHaveLength(1);

  const outputRegistry = new OutputExecutorRegistry();
  outputRegistry.register(registration!.outputs[0]!);
  const prompted = vi.fn();
  const connection = fakeDaemonConnection({ prompted });
  const completionTokenSecret = "test-execution-secret";
  const app = createHubApplication({
    database,
    entitlements,
    outputRegistry,
    completionTokenSecret,
    publicBaseUrl: "http://localhost:3000",
    publicApi: { status: "unavailable" },
    executionAuthority: authorityWithoutCredentials(),
    daemonConnections: { connection: () => connection, dispatchableDaemonIds: () => [fx.daemonId] },
  });
  onTestFinished(() => app.hub.stop());
  await app.hub.processWorkflowOutbox();
  await vi.waitFor(() => expect(prompted).toHaveBeenCalledTimes(1));
  const [step] = await database.listWorkflowStepRunsForTriggerRun(runId);
  const executionId = z.uuid().parse(step?.agentExecutionId);
  const token = deriveAgentExecutionCompletionToken(completionTokenSecret, executionId);
  const call = async (name: string, args: Record<string, unknown> = {}) => {
    const response = await app.operations.handleExecutionCapabilities(
      new Request(`http://localhost:3000/agent-executions/${executionId}/mcp`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${token}`,
          "content-type": "application/json",
          accept: "application/json, text/event-stream",
        },
        body: JSON.stringify({
          jsonrpc: "2.0",
          id: 1,
          method: "tools/call",
          params: { name, arguments: args },
        }),
      }),
      executionId,
    );
    try {
      return await readMcpMessage(response);
    } finally {
      await takeResponseLifecycle(response)?.onFinish();
    }
  };
  const completion = worker.completion!;
  const record = async () =>
    (
      await runtime.query(
        "select state,reason,comment_id from kaneo_completions where receipt_id=$1",
        [accepted.receiptId],
      )
    ).rows[0];
  const finish = async (output: unknown = result) => {
    expect(await call("finish_execution", { output })).toMatchObject({
      result: { content: [{ text: "Execution finished" }] },
    });
    await app.hub.processWorkflowOutbox();
    expect(await database.findTriggerRunById(runId)).toMatchObject({ status: "succeeded" });
  };
  return {
    app,
    call,
    finish,
    record,
    runId,
    executionId,
    comments,
    moves,
    move,
    task,
    faults,
    database,
    runtime,
    completion,
  };
}

it("requires one agent reply and reconciles a lost response on the original card", async () => {
  const { app, call, runId, executionId, comments, moves, database, completion, record } =
    await start("agent");
  expect(await call("finish_execution")).toMatchObject({
    result: {
      isError: true,
      content: [
        {
          text: "Required output missing: kaneo.reply (call `reply`). Call the named Hub tool, then retry `finish_execution`.",
        },
      ],
    },
  });
  expect(await call("reply", { content: "Test passed", taskId: "other" })).toMatchObject({
    result: { isError: true },
  });
  expect(comments).toEqual([]);
  expect(await call("reply", { content: "Test passed" })).toMatchObject({
    result: { content: [{ text: "Output sent" }] },
  });
  expect(await call("reply", { content: "Again" })).toMatchObject({ result: { isError: true } });
  expect(comments).toEqual([
    { taskId: "card", comment: "Test passed\n\nHub execution " + executionId },
  ]);
  expect(await call("finish_execution")).toMatchObject({
    result: { content: [{ text: "Execution finished" }] },
  });
  await app.hub.processWorkflowOutbox();
  expect(await database.findTriggerRunById(runId)).toMatchObject({ status: "succeeded" });
  expect(await database.findAgentExecutionById(executionId)).toMatchObject({
    outputEmissions: { "kaneo.reply": 1 },
  });
  await completion.runOne();
  expect(await record()).toMatchObject({ state: "done", comment_id: "comment" });
  expect(moves).toEqual([]);
  expect(comments).toHaveLength(1);
}, 60_000);

it("posts one saved result and reconciles both writes, even when both responses are lost", async () => {
  const { call, finish, completion, record, comments, moves } = await start("hub");
  expect(await completion.runOne()).toBe(false);
  await call("reply", { content: "Should be unavailable" });
  expect(comments).toEqual([]);
  await finish();
  await Promise.all([completion.runOne(), completion.runOne()]);
  expect(await record()).toMatchObject({ state: "done", comment_id: "comment" });
  expect(await completion.runOne()).toBe(false);
  expect(comments).toHaveLength(1);
  expect(comments[0]?.comment).toContain(result.summary);
  expect(moves).toEqual(["in-review"]);
}, 60_000);

it("flags a crash after the required comment without posting a second summary", async () => {
  const { call, runtime, runId, completion, record, comments, moves } = await start("agent");
  expect(await call("reply", { content: "The build passed" })).toMatchObject({
    result: { content: [{ text: "Output sent" }] },
  });
  expect(await completion.runOne()).toBe(false);
  await runtime.query("update trigger_runs set status='failed', completed_at=now() where id=$1", [
    runId,
  ]);
  await completion.runOne();
  expect(await record()).toMatchObject({
    state: "attention",
    reason: "run_failed",
    comment_id: "comment",
  });
  expect(await completion.runOne()).toBe(false);
  expect(comments).toHaveLength(1);
  expect(moves).toEqual([]);
}, 60_000);

it.each(["failed", "timed_out", "cancelled"] as const)(
  "flags a %s run even if a step has a result",
  async (status) => {
    const { finish, runtime, runId, completion, record, moves, comments } = await start("hub");
    await finish();
    await runtime.query("update trigger_runs set status=$2 where id=$1", [runId, status]);
    await completion.runOne();
    expect(await record()).toMatchObject({ state: "attention", reason: "run_" + status });
    expect({ moves, comments }).toEqual({ moves: [], comments: [] });
  },
  60_000,
);

it.each([
  ["declined", "review_declined"],
  ["blank", "result_missing"],
  ["missing", "execution_unverified"],
  ["manual", "manual_move"],
  ["new-project", "project_changed"],
  ["after-comment", "manual_move"],
] as const)(
  "does not claim review success for %s",
  async (scenario, reason) => {
    const {
      finish,
      runtime,
      executionId,
      completion,
      record,
      moves,
      comments,
      move,
      faults,
      task,
    } = await start("hub");
    await finish({
      summary: scenario === "blank" ? "  " : "Result",
      readyForReview: scenario !== "declined",
    });
    if (scenario === "missing")
      await runtime.query("update agent_executions set result=null where id=$1", [executionId]);
    if (scenario === "manual") {
      move("away", "to-do", "human");
      move("back", "in-progress", "human");
    }
    if (scenario === "new-project") task.projectId = "another";
    if (scenario === "after-comment") faults.afterComment = true;
    await completion.runOne();
    expect(await record()).toMatchObject({ state: "attention", reason });
    expect(moves).toEqual([]);
    expect(comments).toHaveLength(scenario === "after-comment" ? 1 : 0);
  },
  60_000,
);

it("reconciles an ambiguous comment without issuing a second POST", async () => {
  const { finish, runtime, completion, record, moves, comments, faults } = await start("hub");
  faults.hideComment = true;
  await finish();
  for (let i = 0; i < 4; i++) {
    await runtime.query("update kaneo_completions set available_at=now()");
    await completion.runOne();
  }
  expect(await record()).toMatchObject({ state: "attention", reason: "comment_unconfirmed" });
  expect(comments).toHaveLength(1);
  expect(moves).toEqual([]);
}, 60_000);

it("leaves an uncertain status update for inspection after bounded readbacks", async () => {
  const { finish, runtime, completion, record, moves, comments, faults } = await start("hub");
  faults.loseMove = true;
  await finish();
  for (let i = 0; i < 4; i++) {
    await runtime.query("update kaneo_completions set available_at=now()");
    await completion.runOne();
    expect(await record()).toMatchObject({
      state: i === 3 ? "attention" : "waiting",
      comment_id: "comment",
      reason: "review_unconfirmed",
    });
  }
  expect(comments).toHaveLength(1);
  expect(moves).toEqual(["in-review"]);
}, 60_000);
