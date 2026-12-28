import { z } from "zod";
import { readBoundedRequestBody } from "../../http/request-body.js";

export const id = z.string().regex(/^[\w-]+$/u);
export const configuration = z
  .object({
    origin: z
      .string()
      .url()
      .refine((value) => new URL(value).protocol === "https:" && new URL(value).origin === value),
    projectId: id,
    endpointId: z.string().regex(/^wh_[\w-]{32}$/u),
    token: z.string().regex(/^whsec_[\w-]{43}$/u),
    secret: z.string().min(16),
    apiKey: z.string().min(1),
    status: z.string().min(1),
    label: z.string().min(1),
    reviewStatus: id.optional(),
  })
  .refine((config) => config.status !== config.reviewStatus);
export type KaneoConfig = z.infer<typeof configuration>;

const taskSchema = z.object({
  id,
  projectId: id,
  status: z.string(),
  title: z.string(),
  description: z.string().nullable(),
  number: z.number(),
});

// These codes, never remote text, are safe to store and display to an operator.
export class DeliveryError extends Error {
  constructor(
    readonly code: string,
    readonly transient = false,
    readonly retryAfterMs = 0,
  ) {
    super(code);
  }
}

function retryDelay(value: string | null): number {
  if (!value) return 0;
  const ms = /^\d+$/u.test(value) ? Number(value) * 1000 : Date.parse(value) - Date.now();
  return Number.isNaN(ms) ? 0 : Math.max(0, Math.min(ms, 300_000));
}

export class KaneoApi {
  constructor(
    private readonly config: KaneoConfig,
    private readonly send: typeof fetch,
  ) {}

  private async request<T>(
    path: string,
    schema: z.ZodType<T>,
    data?: Record<string, string>,
    method: "POST" | "PUT" = "POST",
  ): Promise<T> {
    const signal = AbortSignal.timeout(5_000);
    try {
      const response = await this.send(this.config.origin + "/api/" + path, {
        headers: {
          Authorization: "Bearer " + this.config.apiKey,
          "Content-Type": "application/json",
        },
        redirect: "error",
        signal,
        ...(data === undefined ? {} : { method, body: JSON.stringify(data) }),
      });
      if (!response.ok) {
        const status = response.status;
        await response.body?.cancel().catch(() => undefined);
        throw new DeliveryError(
          "kaneo_http_" + status,
          status === 408 || status === 429 || status >= 500,
          retryDelay(response.headers.get("retry-after")),
        );
      }
      const bytes = await readBoundedRequestBody(response, 128 * 1024);
      if (bytes instanceof Response) throw new DeliveryError("kaneo_response_too_large");
      const parsed = schema.safeParse(
        JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes)),
      );
      if (!parsed.success) throw new DeliveryError("invalid_kaneo_response");
      return parsed.data;
    } catch (error) {
      if (error instanceof DeliveryError) throw error;
      if (error instanceof SyntaxError) throw new DeliveryError("invalid_kaneo_response");
      if (signal.aborted || (error instanceof Error && error.name === "TimeoutError")) {
        throw new DeliveryError("kaneo_timeout", true);
      }
      throw new DeliveryError("kaneo_unreachable", true);
    }
  }

  async task(taskId: string) {
    const task = await this.request("task/" + taskId, taskSchema);
    if (task.id !== taskId) throw new DeliveryError("wrong_task");
    return task.projectId === this.config.projectId ? task : undefined;
  }

  async hasLabel(taskId: string): Promise<boolean> {
    const labels = await this.request(
      "label/task/" + taskId,
      z.array(z.object({ name: z.string() })),
    );
    return labels.some(({ name }) => name === this.config.label);
  }

  async comment(taskId: string, comment: string) {
    return this.request(
      "activity/comment",
      z.object({
        id,
        type: z.literal("comment"),
        taskId: z.literal(taskId),
        userId: id,
        content: z.literal(comment),
      }),
      { taskId, comment },
    );
  }

  async identity() {
    return (await this.request("user/me", z.object({ id }))).id;
  }

  async activity(taskId: string) {
    return this.request(
      "activity/" + taskId,
      z.array(
        z.object({
          id,
          taskId: z.literal(taskId),
          type: z.string(),
          userId: z.string().nullish(),
          content: z.string().nullish(),
          createdAt: z.iso.datetime({ offset: true }),
          eventData: z.unknown().optional(),
        }),
      ),
    );
  }

  async movement(taskId: string) {
    // Kaneo orders activities newest first. Comparing IDs catches a move out and back.
    const latest = (await this.activity(taskId)).find((entry) => entry.type === "status_changed");
    const change = z
      .object({ oldStatus: z.string(), newStatus: z.string() })
      .safeParse(latest?.eventData);
    if (!latest || !change.success) throw new DeliveryError("status_history_missing");
    return { ...latest, ...change.data };
  }

  async moveToReview(taskId: string, status: string) {
    return this.request(
      "task/status/" + taskId,
      z.object({
        id: z.literal(taskId),
        projectId: z.literal(this.config.projectId),
        status: z.literal(status),
      }),
      { status },
      "PUT",
    );
  }
}
