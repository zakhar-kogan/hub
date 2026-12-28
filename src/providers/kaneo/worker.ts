import type { EntitlementsService } from "../../entitlements/service.js";
import type { KaneoCompletion } from "./completion.js";
import { logger } from "../../logger.js";
import type { TriggerSource } from "../../triggers/index.js";
import { DeliveryError, type KaneoApi } from "./api.js";
import type { Decision, DeliveryClaim, KaneoDeliveries } from "./deliveries.js";

export const maxAttempts = 4;

export function failure(
  error: unknown,
  attempts: number,
): Exclude<Decision, { state: "dispatch" }> {
  if (error instanceof DeliveryError) {
    if (error.transient && attempts < maxAttempts) {
      const delayMs = Math.max(1_000 * 2 ** (attempts - 1), error.retryAfterMs);
      return { state: "pending", reason: error.code, delayMs };
    }
    return { state: "failed", reason: error.code };
  }
  return { state: "failed", reason: "enrichment_failed" };
}

export class KaneoWorker implements TriggerSource {
  private timer?: ReturnType<typeof setTimeout>;
  private active?: Promise<void>;
  private stopped = true;

  constructor(
    private readonly store: KaneoDeliveries,
    private readonly api: KaneoApi,
    private readonly entitlements: EntitlementsService,
    readonly completion?: KaneoCompletion,
  ) {}

  async start() {
    if (!this.stopped) return;
    this.stopped = false;
    this.schedule(0);
  }

  async stop() {
    this.stopped = true;
    clearTimeout(this.timer);
    await this.active;
  }

  private schedule(delay: number) {
    if (this.stopped) return;
    this.timer = setTimeout(() => {
      this.active = this.tick();
    }, delay);
    this.timer.unref();
  }

  private async tick() {
    try {
      const delivered = await this.runOne();
      const completed = await this.completion?.runOne();
      this.schedule(delivered || completed ? 0 : 1_000);
    } catch {
      // A failed database transaction leaves the receipt recoverable after its lease.
      logger.error({ operation: "kaneo.worker" }, "Could not process a Kaneo delivery");
      this.schedule(5_000);
    }
  }

  async runOne(): Promise<boolean> {
    const claim = await this.store.claim();
    if (!claim) return false;
    const decision = await this.enrich(claim).catch((error: unknown) =>
      failure(error, claim.attempts),
    );
    await this.store.finish(claim, decision);
    return true;
  }

  private async enrich({ event, organizationId, attempts }: DeliveryClaim): Promise<Decision> {
    if (attempts > maxAttempts) return { state: "failed", reason: "leases_exhausted" };
    const task = await this.api.task(event.task.id);
    if (!task) return { state: "ignored", reason: "project_changed" };
    if (task.status !== event.data.newStatus) return { state: "ignored", reason: "status_changed" };
    const body = JSON.stringify({
      event: "task.status_changed",
      task,
      label: event.label,
      ...event.data,
    });
    if (Buffer.byteLength(body) > 32 * 1024) return { state: "failed", reason: "task_too_large" };
    if (!(await this.api.hasLabel(task.id))) return { state: "ignored", reason: "missing_label" };
    const { used, limit } = await this.entitlements.usage(organizationId, "executions.monthly");
    if (limit !== null && used >= limit)
      return { state: "failed", reason: "execution_limit_reached" };
    if (event.reviewStatus) {
      const move = await this.api.movement(task.id);
      if (
        move.newStatus !== event.data.newStatus ||
        move.oldStatus !== event.data.oldStatus ||
        Date.parse(move.createdAt) > Date.parse(event.timestamp)
      ) {
        return { state: "ignored", reason: "status_changed" };
      }
      return { state: "dispatch", body, movementId: move.id };
    }
    return { state: "dispatch", body };
  }
}
