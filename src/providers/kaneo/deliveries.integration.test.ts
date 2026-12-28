import { randomUUID } from "node:crypto";
import { PostgreSqlContainer } from "@testcontainers/postgresql";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { z } from "zod";
import type { OperationAuthenticator } from "../../auth/operation-auth.js";
import { createPostgresTestRuntime } from "../../db/test-utils/runtime.js";
import { EntitlementsService } from "../../entitlements/service.js";
import { addOrganization } from "../../test-utils/workflow-v2-fixture.js";
import { webhookYaml } from "../../triggers/webhook/test-fixture.js";
import { KaneoApi } from "./api.js";
import { KaneoDeliveries } from "./deliveries.js";
import { handleDeliveryOperation } from "./index.js";
import { KaneoWorker } from "./worker.js";

let postgres: Awaited<ReturnType<PostgreSqlContainer["start"]>>;
let storage: Awaited<ReturnType<typeof createPostgresTestRuntime>>;
beforeAll(async () => {
  postgres = await new PostgreSqlContainer("postgres:17-alpine").start();
  storage = await createPostgresTestRuntime(postgres.getConnectionUri());
}, 120_000);
afterAll(async () => {
  await storage?.database.close();
  await postgres?.stop();
}, 120_000);

async function setup(reviewStatus?: string) {
  const { runtime, database } = storage;
  const { organizationId, triggerStore, userId } = await addOrganization(storage);
  const { trigger, initialWebhookSecret } = await triggerStore.save({ yaml: webhookYaml, userId });
  const [endpoint] = await database.webhooks.list(organizationId);
  const config = {
    reviewStatus,
    origin: "https://kaneo.test",
    projectId: "project",
    endpointId: endpoint!.endpointId,
    token: initialWebhookSecret!,
    secret: "test-webhook-secret",
    apiKey: "private-key",
    label: "agent",
    status: "in-progress",
  };
  const task = {
    id: "card",
    title: "Test",
    number: 1,
    description: "work",
    projectId: config.projectId,
    status: config.status,
  };
  const send = vi.fn<typeof fetch>(async (url) =>
    Response.json(typeof url === "string" && url.includes("/label/") ? [{ name: "agent" }] : task),
  );
  const api = new KaneoApi(config, send);
  const entitlements = new EntitlementsService(database, { seats: async () => 0 });
  const store = new KaneoDeliveries(runtime, config);
  const worker = () => new KaneoWorker(new KaneoDeliveries(runtime, config), api, entitlements);
  const accept = async (digest: string = randomUUID()) => {
    const response = await store.accept(
      {
        timestamp: new Date().toISOString(),
        project: { id: config.projectId },
        task: { id: task.id },
        data: { oldStatus: "to-do", newStatus: config.status },
      },
      digest,
    );
    expect(response.status).toBe(202);
    return z.object({ receiptId: z.uuid() }).parse(await response.json()).receiptId;
  };
  const inspect = async (receiptId: string): Promise<unknown> =>
    (await store.inspect(organizationId, receiptId, false)).json();
  const due = (receiptId: string) =>
    runtime.query("update kaneo_deliveries set available_at=now() where receipt_id=$1", [
      receiptId,
    ]);
  const runs = async () =>
    (await runtime.query("select id from trigger_runs where organization_id=$1", [organizationId]))
      .rowCount;
  return {
    runtime,
    database,
    config,
    trigger,
    triggerStore,
    userId,
    organizationId,
    store,
    worker,
    send,
    task,
    accept,
    inspect,
    due,
    runs,
  };
}

it("acknowledges before reads, fences a crashed worker, serializes a card and permits a later move", async () => {
  const { runtime, organizationId, store, worker, send, accept, inspect, due, runs } =
    await setup();
  const [first, replay] = await Promise.all([accept("same"), accept("same")]);
  expect(replay).toBe(first);
  expect(send).not.toHaveBeenCalled();
  expect(await runs()).toBe(0);
  const abandoned = await store.claim();
  expect(await worker().runOne()).toBe(false);
  await due(first);
  const second = await accept();
  await Promise.all([worker().runOne(), worker().runOne()]);
  await store.finish(abandoned!, { state: "failed", reason: "stale_claim" });
  const statuses = await Promise.all([inspect(first), inspect(second)]);
  expect(statuses).toContainEqual(expect.objectContaining({ state: "dispatched" }));
  expect(statuses).toContainEqual(
    expect.objectContaining({ state: "ignored", reason: "overlapping_move" }),
  );
  expect(await runs()).toBe(1);
  const delayed = await accept();
  await runtime.query(
    "update trigger_runs set status='succeeded',completed_at=now() where organization_id=$1",
    [organizationId],
  );
  await worker().runOne();
  expect(await inspect(delayed)).toMatchObject({ state: "ignored", reason: "overlapping_move" });
  expect(await accept("same")).toBe(first);
  await accept();
  await worker().runOne();
  expect(await runs()).toBe(2);
});

it("applies bounded retries and lets only a scoped operator retry an undispatched failure", async () => {
  const { runtime, organizationId, store, worker, send, accept, inspect, due, runs } =
    await setup();
  const receiptId = await accept();
  send
    .mockRejectedValueOnce(new DOMException("private-key", "TimeoutError"))
    .mockResolvedValueOnce(
      new Response("private-key", { status: 429, headers: { "Retry-After": "90" } }),
    )
    .mockResolvedValueOnce(new Response(null, { status: 502 }))
    .mockResolvedValueOnce(new Response(null, { status: 503 }));
  for (const [i, reason] of [
    "kaneo_timeout",
    "kaneo_http_429",
    "kaneo_http_502",
    "kaneo_http_503",
  ].entries()) {
    await due(receiptId);
    await worker().runOne();
    const result = await inspect(receiptId);
    expect(result).toMatchObject({
      state: i === 3 ? "failed" : "pending",
      attempts: i + 1,
      reason,
    });
    expect(JSON.stringify(result)).not.toContain("private-key");
    if (i === 1)
      expect(
        (
          await runtime.query(
            "select 1 from kaneo_deliveries where receipt_id=$1 and available_at-updated_at >= interval '90 seconds'",
            [receiptId],
          )
        ).rowCount,
      ).toBe(1);
    expect(await worker().runOne()).toBe(false);
  }
  expect(await runs()).toBe(0);
  const request = () =>
    new Request("https://hub.test/api/integrations/kaneo/deliveries", {
      method: "POST",
      body: JSON.stringify({ action: "retry", receiptId }),
    });
  const denied = await handleDeliveryOperation(
    request(),
    { authorize: async () => ({ status: "forbidden" }) },
    store,
  );
  expect(denied.status).toBe(403);
  expect((await store.inspect("another", receiptId, true)).status).toBe(409);
  expect((await store.inspect("another", receiptId, false)).status).toBe(404);
  const auth: OperationAuthenticator = {
    authorize: async (_, scope) => {
      expect(scope).toBe("runs:dispatch");
      return {
        status: "authorized",
        access: { kind: "apiKey", credentialId: "operator", organizationId, scopes: [scope] },
      };
    },
  };
  expect((await handleDeliveryOperation(request(), auth, store)).status).toBe(202);
  await worker().runOne();
  expect(await inspect(receiptId)).toMatchObject({ state: "dispatched", attempts: 1, replays: 1 });
  expect((await store.inspect(organizationId, receiptId, true)).status).toBe(409);
  expect(await runs()).toBe(1);
});

it("fails closed after revocation or an oversized response and rechecks every eligibility condition", async () => {
  const { worker, send, task, accept, inspect, runs } = await setup();
  for (const [response, reason] of [
    [new Response("private-key", { status: 401 }), "kaneo_http_401"],
    [new Response("private-key", { status: 403 }), "kaneo_http_403"],
    [Response.json({ ...task, description: "é".repeat(17_000) }), "task_too_large"],
    [Response.json({ ...task, status: "done" }), "status_changed"],
    [Response.json({ ...task, projectId: "other" }), "project_changed"],
  ] as const) {
    const id = await accept();
    send.mockResolvedValueOnce(response);
    await worker().runOne();
    expect(await inspect(id)).toMatchObject({ reason, attempts: 1 });
    expect(await worker().runOne()).toBe(false);
  }
  const id = await accept();
  send.mockResolvedValueOnce(Response.json(task)).mockResolvedValueOnce(Response.json([]));
  await worker().runOne();
  expect(await inspect(id)).toMatchObject({ state: "ignored", reason: "missing_label" });
  expect(await runs()).toBe(0);
});

it("does not launch an edited trigger or accept a rotated endpoint token", async () => {
  const { database, worker, trigger, triggerStore, userId, organizationId, accept, inspect, runs } =
    await setup();
  const edit = await accept();
  await triggerStore.save({
    yaml: webhookYaml.replace("Summarize", "Review"),
    triggerId: trigger.id,
    userId,
  });
  await worker().runOne();
  expect(await inspect(edit)).toMatchObject({ state: "failed", reason: "trigger_changed" });
  const rotated = await accept();
  await database.webhooks.rotate(organizationId, trigger.id);
  await worker().runOne();
  expect(await inspect(rotated)).toMatchObject({ state: "failed", reason: "endpoint_unavailable" });
  expect(await runs()).toBe(0);
});

it("blocks automatic review without a structured result or when the agent has a competing reply grant", async () => {
  const { userId, trigger, triggerStore, send, accept, inspect, worker, runs, task } =
    await setup("in-review");
  const at = new Date().toISOString();
  const history = [
    {
      id: "move",
      type: "status_changed",
      taskId: task.id,
      createdAt: at,
      eventData: { oldStatus: "to-do", newStatus: task.status },
    },
  ];
  for (const reason of ["review_contract_required", "multiple_summary_writers"]) {
    const receipt = await accept();
    send
      .mockResolvedValueOnce(Response.json(task))
      .mockResolvedValueOnce(Response.json([{ name: "agent" }]))
      .mockResolvedValueOnce(Response.json(history));
    await worker().runOne();
    expect(await inspect(receipt)).toMatchObject({ state: "failed", reason });
    if (reason === "review_contract_required") {
      await triggerStore.save({
        userId,
        triggerId: trigger.id,
        yaml: webhookYaml + "  outputs:\n    kaneo.reply: { max: 1 }\n",
      });
    }
  }
  expect(await runs()).toBe(0);
});
