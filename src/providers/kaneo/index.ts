import { createHash, createHmac, timingSafeEqual } from "node:crypto";
import { z } from "zod";
import { withExecutionLink } from "../../agent-executions/reply-link.js";
import type { EntitlementsService } from "../../entitlements/service.js";
import { replyOutputTool } from "../../execution-capabilities/outputs.js";
import { readBoundedRequestBody } from "../../http/request-body.js";
import type { DatabaseRuntime } from "../../db/runtime/index.js";
import type { OperationAuthenticator } from "../../auth/operation-auth.js";
import { KaneoApi, configuration, id, type KaneoConfig } from "./api.js";
import { transition, KaneoDeliveries } from "./deliveries.js";
import { KaneoCompletion } from "./completion.js";
import { KaneoWorker } from "./worker.js";
import type { ProviderRegistration } from "../registration.js";

export function readKaneoConfig(env: NodeJS.ProcessEnv): KaneoConfig | undefined {
  if (!env["PASEO_HUB_KANEO_ORIGIN"]) return undefined;
  const result = configuration.safeParse({
    origin: env["PASEO_HUB_KANEO_ORIGIN"],
    projectId: env["PASEO_HUB_KANEO_PROJECT_ID"],
    endpointId: env["PASEO_HUB_KANEO_ENDPOINT_ID"],
    token: env["PASEO_HUB_KANEO_ENDPOINT_TOKEN"],
    secret: env["PASEO_HUB_KANEO_SECRET"],
    apiKey: env["PASEO_HUB_KANEO_API_KEY"],
    status: env["PASEO_HUB_KANEO_STATUS"],
    label: env["PASEO_HUB_KANEO_LABEL"],
    reviewStatus: env["PASEO_HUB_KANEO_REVIEW_STATUS"],
  });
  if (!result.success) throw new Error("Invalid Paseo Hub Kaneo configuration");
  return result.data;
}

export async function handleKaneoEvent(
  request: Request,
  config: KaneoConfig,
  accept: KaneoDeliveries["accept"],
) {
  const { projectId, status, secret } = config;
  const signature = request.headers.get("x-kaneo-signature") ?? "";
  if (!/^[a-f0-9]{64}$/u.test(signature)) return new Response(null, { status: 401 });
  const bytes = await readBoundedRequestBody(request, 32 * 1024);
  if (bytes instanceof Response) return bytes;
  const expected = createHmac("sha256", secret).update(bytes).digest();
  if (!timingSafeEqual(expected, Buffer.from(signature, "hex")))
    return new Response(null, { status: 401 });
  let payload: unknown;
  try {
    payload = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
  } catch {
    return new Response(null, { status: 400 });
  }
  const ignored = new Response(null, { status: 204 });
  if (!z.object({ event: z.literal("task.status_changed") }).safeParse(payload).success)
    return ignored;
  const parsed = transition.safeParse(payload);
  if (!parsed.success) return new Response(null, { status: 400 });
  const event = parsed.data;
  if (Math.abs(Date.now() - Date.parse(event.timestamp)) > 300_000)
    return new Response(null, { status: 401 });
  if (
    event.project.id !== projectId ||
    event.data.newStatus !== status ||
    event.data.oldStatus === status
  )
    return ignored;
  return accept(event, createHash("sha256").update(bytes).digest("hex"));
}

const operation = z.strictObject({ action: z.enum(["status", "retry"]), receiptId: z.uuid() });

export async function handleDeliveryOperation(
  request: Request,
  auth: OperationAuthenticator | undefined,
  store: KaneoDeliveries,
) {
  if (!auth) return new Response(null, { status: 503 });
  const access = await auth.authorize(request, "runs:dispatch");
  if (access.status !== "authorized")
    return new Response(null, { status: access.status === "forbidden" ? 403 : 401 });
  const bytes = await readBoundedRequestBody(request, 1024);
  if (bytes instanceof Response) return bytes;
  let input: z.infer<typeof operation>;
  try {
    input = operation.parse(JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes)));
  } catch {
    return new Response(null, { status: 400 });
  }
  return store.inspect(access.access.organizationId, input.receiptId, input.action === "retry");
}

export function kaneoReply(
  config: KaneoConfig,
  api: KaneoApi,
  completion?: KaneoCompletion,
): ProviderRegistration["outputs"][number] {
  const { origin, projectId, endpointId } = config;
  const target = z.object({
    provider: z.literal("kaneo"),
    origin: z.literal(origin),
    projectId: z.literal(projectId),
    endpointId: z.literal(endpointId),
    taskId: id,
    receiptId: z.uuid().optional(),
  });
  return {
    type: "kaneo.reply",
    tool: replyOutputTool,
    available: (context) => target.safeParse(context).success,
    async execute(input) {
      const { taskId, receiptId } = target.parse(input.outputContext);
      const content = z.string().regex(/\S/u).parse(input.args["content"]);
      const comment = z.string().max(10000).parse(withExecutionLink(content, input.openInPaseoUrl));
      if (!(await api.task(taskId))) throw new Error("Kaneo task left the configured project");
      if (receiptId) {
        if (!completion) throw new Error("Kaneo confirmation unavailable");
        await completion.reply(receiptId, input.agentExecutionId, taskId, comment);
      } else await api.comment(taskId, comment);
    },
  };
}

export function kaneoRegistrations(
  env: NodeJS.ProcessEnv,
  runtime: DatabaseRuntime,
  entitlements: EntitlementsService,
  auth: OperationAuthenticator | undefined,
  send: typeof fetch = fetch,
): ProviderRegistration[] {
  const config = readKaneoConfig(env);
  if (!config) return [];
  const store = new KaneoDeliveries(runtime, config);
  const api = new KaneoApi(config, send);
  const completion = new KaneoCompletion(runtime, config, api);
  return [
    {
      connection: { name: "kaneo", status: () => ({}), actions: {} },
      triggerProviders: [],
      sources: [new KaneoWorker(store, api, entitlements, completion)],
      requests: [
        {
          name: "kaneo.events",
          handle: (request) =>
            handleKaneoEvent(request, config, (event, digest) => store.accept(event, digest)),
        },
        {
          name: "kaneo.deliveries",
          handle: (request) => handleDeliveryOperation(request, auth, store),
        },
      ],
      outputs: [kaneoReply(config, api, completion)],
    },
  ];
}
