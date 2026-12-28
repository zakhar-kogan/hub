import { randomUUID } from "node:crypto";
import { z } from "zod";
import type { DatabaseRuntime, QueryHandle } from "../../db/runtime/index.js";
import { logger } from "../../logger.js";
import {
  acceptanceResponse,
  activeWebhookRevision,
  lockWebhook,
  queueWebhookRun,
  saveWebhookReceipt,
} from "../../triggers/webhook/index.js";
import { completionPlan } from "./completion.js";
import { id, type KaneoConfig } from "./api.js";

export const transition = z.object({
  timestamp: z.string().datetime(),
  project: z.object({ id }),
  task: z.object({ id }),
  data: z.object({
    oldStatus: z.string().refine((value) => !value.includes("\0")),
    newStatus: z.string(),
  }),
});
type Transition = z.infer<typeof transition>;
const saved = transition.extend({
  origin: z.string(),
  label: z.string(),
  reviewStatus: id.optional(),
});
interface DeliveryLease extends Record<string, unknown> {
  receiptId: string;
  claimId: string;
  attempts: number;
  revisionId: string;
  organizationId: string;
  deliveryId: string;
  receivedAt: Date;
  payload: unknown;
}
export type DeliveryClaim = DeliveryLease & { event: z.infer<typeof saved> };
export type Decision =
  | { state: "failed" | "ignored"; reason: string }
  | { state: "pending"; reason: string; delayMs: number }
  | { state: "dispatch"; body: string; movementId?: string };

export class KaneoDeliveries {
  constructor(
    private readonly runtime: DatabaseRuntime,
    private readonly config: KaneoConfig,
  ) {}

  // No outbound requests inside this transaction. A 202 always identifies a committed receipt.
  async accept(event: Transition, digest: string): Promise<Response> {
    const { endpointId, token, origin, label } = this.config;
    const deliveryId = "kaneo:" + endpointId + ":" + digest;
    return this.runtime.transaction(async (client) => {
      const trigger = await lockWebhook(client, endpointId, token);
      if (!trigger) return acceptanceResponse({ status: "unauthorized" });
      const {
        rows: [prior],
      } = await client.query<{ id: string }>(
        `select id from provider_event_receipts where organization_id = $1 and delivery_id = $2`,
        [trigger.organization_id, deliveryId],
      );
      if (prior) return acceptanceResponse({ status: "accepted", receiptId: prior.id });
      if (!trigger.enabled) return acceptanceResponse({ status: "disabled" });
      const receipt = await saveWebhookReceipt(client, trigger, deliveryId, new Date(), {
        ...event,
        reviewStatus: this.config.reviewStatus,
        origin,
        label,
      });
      if (receipt.status !== "accepted") return acceptanceResponse(receipt);
      await client.query(
        `insert into kaneo_deliveries (receipt_id, endpoint_id, configuration_revision_id) values ($1,$2,$3)`,
        [receipt.receiptId, endpointId, receipt.revision.id],
      );
      return acceptanceResponse({ status: "accepted", receiptId: receipt.receiptId });
    });
  }

  // A worker killed after the claim leaves a short lease. Only its current owner can commit.
  async claim(): Promise<DeliveryClaim | undefined> {
    const {
      rows: [claim],
    } = await this.runtime.query<DeliveryLease>(
      `update kaneo_deliveries d
       set claim_id = $2, available_at = now() + interval '30 seconds', attempts = attempts + 1, updated_at = now()
       from provider_event_receipts e
       where d.receipt_id = e.id and d.receipt_id = (
         select receipt_id from kaneo_deliveries
         where endpoint_id = $1 and state = 'pending' and available_at <= now()
         order by available_at, receipt_id limit 1 for update skip locked
       )
       returning d.receipt_id as "receiptId", d.claim_id as "claimId", d.attempts,
         d.configuration_revision_id as "revisionId", e.organization_id as "organizationId",
         e.delivery_id as "deliveryId", e.received_at as "receivedAt", e.payload`,
      [this.config.endpointId, randomUUID()],
    );
    if (!claim) return undefined;
    const parsed = saved.safeParse(claim.payload);
    if (
      !parsed.success ||
      parsed.data.origin !== this.config.origin ||
      parsed.data.project.id !== this.config.projectId ||
      parsed.data.data.newStatus !== this.config.status ||
      parsed.data.reviewStatus !== this.config.reviewStatus ||
      parsed.data.label !== this.config.label
    ) {
      await this.record(this.runtime, claim, { state: "failed", reason: "binding_changed" });
      return undefined;
    }
    return { ...claim, event: parsed.data };
  }

  async finish(claim: DeliveryClaim, decision: Decision) {
    if (decision.state !== "dispatch") {
      await this.runtime.transaction((client) => this.record(client, claim, decision));
      return;
    }
    const { endpointId, token, origin, projectId } = this.config;
    await this.runtime.transaction(async (client) => {
      const trigger = await lockWebhook(client, endpointId, token);
      const owned = await client.query(
        `select receipt_id from kaneo_deliveries where receipt_id=$1 and claim_id=$2 and state='pending' for update`,
        [claim.receiptId, claim.claimId],
      );
      if (!owned.rowCount) return;
      if (!trigger?.enabled || trigger.organization_id !== claim.organizationId) {
        return this.record(client, claim, { state: "failed", reason: "endpoint_unavailable" });
      }
      const revision = await activeWebhookRevision(client, trigger.runtime_project_id);
      if (revision?.id !== claim.revisionId) {
        return this.record(client, claim, { state: "failed", reason: "trigger_changed" });
      }
      const taskId = claim.event.task.id;
      const card = { provider: "kaneo", origin, projectId, taskId };
      // The endpoint lock serializes dispatch. A slow second lookup may finish after the first
      // run did, so also reject moves that occurred before that run completed.
      const overlap = await client.query(
        `select 1 from trigger_runs where organization_id = $1 and output_context @> $2::jsonb
         and (status in ('queued','running','waiting','paused') or completed_at >= $3) limit 1`,
        [claim.organizationId, card, claim.event.timestamp],
      );
      if (overlap.rowCount)
        return this.record(client, claim, { state: "ignored", reason: "overlapping_move" });
      const plan = completionPlan(revision.normalized_configuration, this.config.reviewStatus);
      if (plan.kind === "invalid")
        return this.record(client, claim, { state: "failed", reason: plan.reason });
      if (plan.kind === "hub" && !decision.movementId)
        return this.record(client, claim, { state: "failed", reason: "status_history_missing" });
      await queueWebhookRun(client, {
        trigger,
        revision,
        receiptId: claim.receiptId,
        deliveryId: claim.deliveryId,
        delivery: {
          contentType: "application/json",
          receivedAt: claim.receivedAt.toISOString(),
          body: decision.body,
        },
        outputContext: {
          ...card,
          endpointId,
          ...(plan.kind === "agent" ? { receiptId: claim.receiptId } : {}),
        },
        now: new Date(),
      });
      if (plan.kind !== "none") {
        await client.query(
          `insert into kaneo_completions (receipt_id,review_status,movement_id) values ($1,$2,$3)`,
          [claim.receiptId, this.config.reviewStatus ?? null, decision.movementId ?? null],
        );
      }
      await this.record(client, claim, { state: "dispatched", reason: null });
    });
  }

  private async record(
    client: QueryHandle,
    claim: DeliveryLease,
    result: Exclude<Decision, { state: "dispatch" }> | { state: "dispatched"; reason: null },
  ) {
    const changed = await client.query(
      `update kaneo_deliveries set state=$3, reason=$4, claim_id=null, updated_at=now(),
         available_at=now() + $5::int * interval '1 millisecond'
       where receipt_id=$1 and claim_id=$2 and state='pending'`,
      [
        claim.receiptId,
        claim.claimId,
        result.state,
        result.reason,
        result.state === "pending" ? result.delayMs : 0,
      ],
    );
    if (!changed.rowCount) return;
    if (result.state === "ignored") {
      await client.query(
        "update provider_event_receipts set dropped_reason='trigger_filters_rejected' where id=$1",
        [claim.receiptId],
      );
    }
    if (result.state === "failed" || result.state === "pending") {
      logger.warn(
        {
          operation: "kaneo.delivery",
          receiptId: claim.receiptId,
          attempts: claim.attempts,
          ...result,
        },
        "Kaneo delivery stalled",
      );
    }
  }

  async inspect(organizationId: string, receiptId: string, retry: boolean): Promise<Response> {
    const params = [organizationId, this.config.endpointId, receiptId];
    if (retry) {
      const changed = await this.runtime.query(
        `update kaneo_deliveries d set state='pending', reason=null, attempts=0, replays=replays+1,
          available_at=now(), updated_at=now()
         from provider_event_receipts e where d.receipt_id=e.id and e.organization_id=$1
           and d.endpoint_id=$2 and d.receipt_id=$3 and d.state='failed'
           and not exists (select 1 from trigger_runs where provider_event_receipt_id=d.receipt_id)`,
        params,
      );
      if (!changed.rowCount) return Response.json({ error: "not_replayable" }, { status: 409 });
      return acceptanceResponse({ status: "accepted", receiptId });
    }
    const {
      rows: [row],
    } = await this.runtime.query(
      `select d.receipt_id as "receiptId", d.state, d.reason, d.attempts, d.replays,
         d.updated_at as "updatedAt", r.id as "runId", r.status as "runStatus",
         c.state as "completionState", c.reason as "completionReason", c.comment_id as "commentId"
       from kaneo_deliveries d join provider_event_receipts e on e.id=d.receipt_id
       left join trigger_runs r on r.provider_event_receipt_id=d.receipt_id
       left join kaneo_completions c on c.receipt_id=d.receipt_id
       where e.organization_id=$1 and d.endpoint_id=$2 and d.receipt_id=$3`,
      params,
    );
    return row ? Response.json(row) : new Response(null, { status: 404 });
  }
}
