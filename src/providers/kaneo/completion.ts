import { randomUUID } from "node:crypto";
import { z } from "zod";
import { parseCompiledHubConfig } from "../../config/compiler.js";
import type { DatabaseRuntime } from "../../db/runtime/index.js";
import { logger } from "../../logger.js";
import { activeWebhookRevision, lockWebhook } from "../../triggers/webhook/index.js";
import { DeliveryError, id, type KaneoApi, type KaneoConfig } from "./api.js";
import { postOnce } from "./comment.js";
import { failure, maxAttempts } from "./worker.js";

const reviewContract = z.object({
  type: z.literal("object"),
  required: z
    .array(z.string())
    .refine((keys) => keys.includes("summary") && keys.includes("readyForReview")),
  properties: z.object({
    summary: z.object({ type: z.literal("string") }),
    readyForReview: z.object({ type: z.literal("boolean") }),
  }),
});
const reviewResult = z.object({
  status: z.literal("succeeded"),
  output: z.object({ summary: z.string().trim().min(1), readyForReview: z.boolean() }),
});

export function completionPlan(configuration: unknown, reviewStatus: string | undefined) {
  const steps = parseCompiledHubConfig(configuration).triggers.find(
    (t) => t.on === "webhook.received",
  )?.steps;
  const step = steps?.length === 1 ? steps[0] : undefined;
  const reply = step?.allowOutputs.find((output) => output.type === "kaneo.reply");
  if (!reviewStatus)
    return { kind: reply?.required && reply.max === 1 ? "agent" : "none" } as const;
  if (reply) return { kind: "invalid", reason: "multiple_summary_writers" } as const;
  if (!step || !reviewContract.safeParse(step.output?.schema).success) {
    return { kind: "invalid", reason: "review_contract_required" } as const;
  }
  return { kind: "hub" } as const;
}

interface Completion extends Record<string, unknown> {
  receiptId: string;
  claimId: string;
  attempts: number;
  revisionId: string;
  organizationId: string;
  runStatus: string;
  context: unknown;
  executionId: string | null;
  verified: boolean;
  result: unknown;
  reviewStatus: string | null;
  movementId: string | null;
  commentId: string | null;
  moveStarted: boolean;
  authorId: string | null;
}

export class KaneoCompletion {
  constructor(
    private readonly runtime: DatabaseRuntime,
    private readonly config: KaneoConfig,
    private readonly api: KaneoApi,
  ) {}

  async reply(receiptId: string, executionId: string, taskId: string, content: string) {
    const authorId = await this.api.identity();
    await postOnce(this.runtime, this.api, {
      receiptId,
      executionId,
      taskId,
      authorId,
      content,
      claimId: null,
    });
  }

  // Terminal outcomes are persisted by Hub. A crash between that commit and this worker
  // claiming the card does not depend on a callback being delivered again.
  async runOne(): Promise<boolean> {
    const {
      rows: [job],
    } = await this.runtime.query<Completion>(
      `update kaneo_completions c
       set claim_id=$2,available_at=now()+interval '90 seconds',attempts=attempts+1,updated_at=now()
       from trigger_runs r
       left join workflow_step_runs s on s.trigger_run_id=r.id and s.ordinal=0
       left join agent_executions a on a.id=s.agent_execution_id
       where r.provider_event_receipt_id=c.receipt_id and c.receipt_id=(
         select x.receipt_id from kaneo_completions x
         join kaneo_deliveries d on d.receipt_id=x.receipt_id
         join trigger_runs t on t.provider_event_receipt_id=x.receipt_id
         where d.endpoint_id=$1 and x.state='waiting' and x.available_at<=now()
           and t.status in ('succeeded','failed','timed_out','cancelled','rejected')
         order by x.available_at limit 1 for update of x skip locked
       )
       returning c.receipt_id as "receiptId", c.claim_id as "claimId", c.attempts,
          r.configuration_revision_id as "revisionId",r.organization_id as "organizationId",
          r.status as "runStatus",r.output_context as context,a.id as "executionId", a.result,
          (s.status='succeeded' and a.status='succeeded' and a.completed_by_agent_at is not null
            and a.organization_id=r.organization_id and a.project_id=r.project_id
            and (c.review_status is null or s.output=a.result->'output')) as verified,
          c.review_status as "reviewStatus", c.movement_id as "movementId",c.comment_id as "commentId",
          c.move_started_at is not null as "moveStarted", c.author_id as "authorId"`,
      [this.config.endpointId, randomUUID()],
    );
    if (!job) return false;
    try {
      await this.complete(job);
    } catch (error) {
      const result = failure(
        error instanceof DeliveryError ? error : new DeliveryError("completion_failed"),
        job.attempts,
      );
      if (result.state === "pending")
        await this.settle(job, "waiting", result.reason, result.delayMs);
      else await this.settle(job, "attention", result.reason);
      return true;
    }
    await this.settle(job, "done", null);
    return true;
  }

  private async settle(
    job: Completion,
    state: "waiting" | "done" | "attention",
    reason: string | null,
    delayMs = 0,
  ) {
    const updated = await this.runtime.query(
      `update kaneo_completions set state=$3,reason=$4,claim_id=null,updated_at=now(),
         available_at=now()+$5::int*interval '1 millisecond' where receipt_id=$1 and claim_id=$2`,
      [job.receiptId, job.claimId, state, reason, delayMs],
    );
    if (updated.rowCount && state === "attention") {
      logger.warn(
        { operation: "kaneo.completion", receiptId: job.receiptId, reason },
        "Kaneo task needs human attention",
      );
    }
  }

  private async complete(job: Completion) {
    if (job.attempts > maxAttempts) throw new DeliveryError("completion_leases_exhausted");
    if (job.runStatus !== "succeeded") throw new DeliveryError("run_" + job.runStatus);
    if (!job.verified || !job.executionId) throw new DeliveryError("execution_unverified");
    if (!job.reviewStatus) {
      if (!job.commentId) throw new DeliveryError("agent_reply_missing");
      return;
    }
    const result = reviewResult.safeParse(job.result);
    if (!result.success) throw new DeliveryError("result_missing");
    if (!result.data.output.readyForReview) throw new DeliveryError("review_declined");

    const taskId = await this.authorizedTask(job);
    const authorId = await this.api.identity();
    if (job.authorId && authorId !== job.authorId)
      throw new DeliveryError("comment_author_changed");
    if (!job.moveStarted) {
      if (!job.commentId) {
        await this.requireOriginalMove(job, taskId);
        await postOnce(this.runtime, this.api, {
          receiptId: job.receiptId,
          claimId: job.claimId,
          executionId: job.executionId,
          taskId,
          authorId,
          content: result.data.output.summary,
        });
      }
      await this.move(job, taskId, job.reviewStatus);
    }
    await this.confirmMove(job, taskId, job.reviewStatus, authorId);
  }

  private async authorizedTask(job: Completion) {
    const { origin, projectId, endpointId, token, reviewStatus } = this.config;
    const target = z
      .object({
        provider: z.literal("kaneo"),
        origin: z.literal(origin),
        endpointId: z.literal(endpointId),
        projectId: z.literal(projectId),
        taskId: id,
      })
      .safeParse(job.context);
    if (!target.success || reviewStatus !== job.reviewStatus)
      throw new DeliveryError("binding_changed");
    await this.runtime.transaction(async (client) => {
      const trigger = await lockWebhook(client, endpointId, token);
      if (!trigger?.enabled || trigger.organization_id !== job.organizationId)
        throw new DeliveryError("endpoint_unavailable");
      const revision = await activeWebhookRevision(client, trigger.runtime_project_id);
      if (revision?.id !== job.revisionId) throw new DeliveryError("trigger_changed");
    });
    return target.data.taskId;
  }

  private async move(job: Completion, taskId: string, reviewStatus: string) {
    // The user may have moved the card while the summary was being posted.
    await this.requireOriginalMove(job, taskId);
    const started = await this.runtime.query(
      `update kaneo_completions set move_started_at=now(),updated_at=now()
         where receipt_id=$1 and claim_id=$2 and comment_id is not null and move_started_at is null`,
      [job.receiptId, job.claimId],
    );
    if (!started.rowCount) throw new DeliveryError("review_not_reserved");
    try {
      await this.api.moveToReview(taskId, reviewStatus);
    } catch (error) {
      if (
        error instanceof DeliveryError &&
        !error.transient &&
        error.code !== "invalid_kaneo_response"
      )
        throw error;
    }
  }

  private async confirmMove(
    job: Completion,
    taskId: string,
    reviewStatus: string,
    authorId: string,
  ) {
    // A previously reserved move may already have succeeded. Never blindly repeat a PUT.
    const task = await this.api.task(taskId);
    if (!task) throw new DeliveryError("project_changed");
    const latest = await this.api.movement(taskId);
    if (
      task.status !== reviewStatus ||
      latest.newStatus !== reviewStatus ||
      latest.oldStatus !== this.config.status ||
      latest.userId !== authorId
    ) {
      throw new DeliveryError(
        latest.id === job.movementId ? "review_unconfirmed" : "manual_move",
        latest.id === job.movementId,
      );
    }
  }

  private async requireOriginalMove(job: Completion, taskId: string) {
    const movement = await this.api.movement(taskId);
    const task = await this.api.task(taskId);
    if (!task) throw new DeliveryError("project_changed");
    if (task.status !== this.config.status || movement.id !== job.movementId)
      throw new DeliveryError("manual_move");
  }
}
