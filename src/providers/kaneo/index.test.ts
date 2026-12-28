import { createHmac } from "node:crypto";
import { expect, it, vi } from "vitest";
import { compileTriggerDocument } from "../../triggers/configuration/index.js";
import { webhookYaml } from "../../triggers/webhook/test-fixture.js";
import { KaneoApi, DeliveryError } from "./api.js";
import { handleKaneoEvent, kaneoReply, readKaneoConfig } from "./index.js";
import { failure } from "./worker.js";

const env = {
  PASEO_HUB_KANEO_ORIGIN: "https://kaneo.test",
  PASEO_HUB_KANEO_PROJECT_ID: "project",
  PASEO_HUB_KANEO_ENDPOINT_ID: "wh_" + "a".repeat(32),
  PASEO_HUB_KANEO_ENDPOINT_TOKEN: "whsec_" + "b".repeat(43),
  PASEO_HUB_KANEO_SECRET: "a-test-webhook-secret",
  PASEO_HUB_KANEO_API_KEY: "private-key",
  PASEO_HUB_KANEO_STATUS: "in-progress",
  PASEO_HUB_KANEO_LABEL: "agent",
};
const task = {
  id: "card",
  projectId: "project",
  number: 12,
  title: "Test",
  description: "Details",
  status: "in-progress",
};
function setup() {
  const config = readKaneoConfig(env)!;
  const accept = vi.fn(async () => new Response(null, { status: 202 }));
  const send = vi
    .fn<typeof fetch>()
    .mockImplementation(async (url) =>
      Response.json(
        typeof url === "string" && url.includes("/label/") ? [{ name: "agent" }] : task,
      ),
    );
  const api = new KaneoApi(config, send);
  const event = {
    event: "task.status_changed",
    timestamp: new Date().toISOString(),
    project: { id: "project" },
    task: { id: "card" },
    data: { oldStatus: "todo", newStatus: "in-progress" },
  };
  function post(
    changes: Record<string, unknown> = {},
    secret: string | null = env.PASEO_HUB_KANEO_SECRET,
  ) {
    const body = JSON.stringify({ ...event, ...changes });
    return handleKaneoEvent(
      new Request("https://hub.test/api/integrations/kaneo/events", {
        method: "POST",
        body,
        headers:
          secret === null
            ? {}
            : { "X-Kaneo-Signature": createHmac("sha256", secret).update(body).digest("hex") },
      }),
      config,
      accept,
    );
  }
  return { post, send, accept, reply: kaneoReply(config, api), api };
}

it("requires operator configuration and an explicit output grant", () => {
  expect(readKaneoConfig({})).toBeUndefined();
  expect(() => readKaneoConfig({ ...env, PASEO_HUB_KANEO_SECRET: "" })).toThrow(/configuration/);
  const yaml = webhookYaml + "  outputs:\n    kaneo.reply: { max: 1 }\n";
  expect(compileTriggerDocument(yaml).events[0]?.steps[0]?.allowOutputs).toMatchObject([
    { type: "kaneo.reply", max: 1 },
  ]);
});
it("rejects forged and expired events and ignores unrelated deliveries before API reads", async () => {
  const { post, accept } = setup();
  expect((await post({}, null)).status).toBe(401);
  expect((await post({}, "wrong")).status).toBe(401);
  expect((await post({ padding: "x".repeat(32 * 1024) })).status).toBe(413);
  expect((await post({ timestamp: new Date(0).toISOString() })).status).toBe(401);
  expect((await post({ event: "task.comment_created" })).status).toBe(204);
  expect((await post({ project: { id: "another" } })).status).toBe(204);
  expect((await post({ data: { oldStatus: "todo", newStatus: "done" } })).status).toBe(204);
  expect((await post({ data: { oldStatus: task.status, newStatus: task.status } })).status).toBe(
    204,
  );
  expect((await post({ task: { id: ".." } })).status).toBe(400);
  expect(accept).not.toHaveBeenCalled();
});

it("accepts only verified fields without making any Kaneo reads", async () => {
  const { post, send, accept } = setup();
  expect((await post({ extra: "untrusted" })).status).toBe(202);
  expect((await post({ extra: "untrusted" })).status).toBe(202);
  expect(accept.mock.calls[0]).toEqual(accept.mock.calls[1]);
  expect(accept.mock.calls[0]).toMatchObject([
    { task: { id: "card" } },
    expect.stringMatching(/^[a-f0-9]{64}$/u),
  ]);
  expect(JSON.stringify(accept.mock.calls)).not.toContain("untrusted");
  expect(send).not.toHaveBeenCalled();
});

it("bounds retry delays and never includes response text in errors", async () => {
  const { api, send } = setup();
  send.mockResolvedValueOnce(
    new Response("secret", { status: 429, headers: { "retry-after": "20" } }),
  );
  const retry = await api.task(task.id).catch((error: unknown) => failure(error, 1));
  expect(retry).toEqual({ state: "pending", reason: "kaneo_http_429", delayMs: 20000 });
  expect(failure(new DeliveryError("kaneo_timeout", true), 4)).toEqual({
    state: "failed",
    reason: "kaneo_timeout",
  });
  send.mockResolvedValueOnce(new Response("secret", { status: 401 }));
  await expect(api.task(task.id)).rejects.toThrow(/^kaneo_http_401$/u);
  send.mockResolvedValueOnce(Response.json({ ...task, id: "other" }));
  await expect(api.task(task.id)).rejects.toThrow(/wrong_task/);
  send.mockResolvedValueOnce(new Response("x".repeat(128 * 1024 + 1)));
  await expect(api.task(task.id)).rejects.toThrow(/too_large/);
});

it("scopes a confirmed reply to the verified task", async () => {
  const { reply, send } = setup();
  const target = {
    provider: "kaneo",
    origin: env.PASEO_HUB_KANEO_ORIGIN,
    endpointId: env.PASEO_HUB_KANEO_ENDPOINT_ID,
    projectId: task.projectId,
    taskId: task.id,
  };
  expect(reply.available?.({ provider: "webhook" })).toBe(false);
  expect(reply.available?.(target)).toBe(true);
  const call = {
    agentExecutionId: "execution",
    toolType: "kaneo.reply",
    args: { content: "Ready", taskId: "other" },
    outputContext: target,
  };
  send.mockClear();
  for (const content of [" \n ", "x".repeat(10_001)]) {
    await expect(reply.execute({ ...call, args: { content } })).rejects.toThrow();
  }
  expect(send).not.toHaveBeenCalled();
  send.mockResolvedValueOnce(Response.json(task)).mockResolvedValueOnce(
    Response.json({
      id: "comment",
      taskId: task.id,
      type: "comment",
      userId: "bot",
      content: "Ready",
    }),
  );
  await reply.execute(call);
  expect(send).toHaveBeenLastCalledWith(
    "https://kaneo.test/api/activity/comment",
    expect.objectContaining({
      method: "POST",
      body: JSON.stringify({ taskId: "card", comment: "Ready" }),
    }),
  );
  send
    .mockResolvedValueOnce(Response.json(task))
    .mockResolvedValueOnce(Response.json({ id: "comment", taskId: "other", type: "comment" }));
  await expect(reply.execute(call)).rejects.toThrow(/invalid_kaneo_response/);
  send.mockResolvedValueOnce(Response.json({ ...task, projectId: "other" }));
  await expect(reply.execute(call)).rejects.toThrow(/left/);
  await expect(
    reply.execute({ ...call, outputContext: { ...target, endpointId: "other" } }),
  ).rejects.toThrow();
});
