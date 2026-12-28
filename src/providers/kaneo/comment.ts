import { createHash } from "node:crypto";
import type { QueryHandle } from "../../db/runtime/index.js";
import { DeliveryError, type KaneoApi } from "./api.js";

interface Comment {
  receiptId: string;
  executionId: string;
  taskId: string;
  authorId: string;
  content: string;
  claimId: string | null;
}

// An execution URL already identifies this write. Include the ID on hosts without HTTPS links.
function identify(content: string, executionId: string) {
  return content.includes(executionId)
    ? content
    : content.trimEnd() + "\n\nHub execution " + executionId;
}

/** A missing response is ambiguous. Only the caller inserting the intent may POST. All subsequent
 * calls verify the service user's exact comment on this task, even if Hub restarted in between. */
export async function postOnce(db: QueryHandle, api: KaneoApi, input: Comment): Promise<string> {
  const { receiptId, executionId, taskId, authorId, claimId } = input;
  const text = identify(input.content, executionId);
  if (text.length > 10_000) throw new DeliveryError("comment_too_large");
  const hash = createHash("sha256").update(text).digest("hex");
  const intent = await db.query(
    `update kaneo_completions c set comment_hash=$4, author_id=$5, updated_at=now()
     from trigger_runs r join workflow_step_runs s on s.trigger_run_id=r.id
     where c.receipt_id=$1 and c.state='waiting' and c.comment_hash is null
       and c.claim_id is not distinct from $2::uuid and (c.review_status is null) = ($2::uuid is null)
       and r.provider_event_receipt_id=c.receipt_id and s.agent_execution_id=$3
       and r.output_context->>'taskId'=$6`,
    [receiptId, claimId, executionId, hash, authorId, taskId],
  );
  let commentId: string | undefined;
  if (intent.rowCount) {
    try {
      const posted = await api.comment(taskId, text);
      if (posted.userId !== authorId) throw new DeliveryError("comment_author_changed");
      commentId = posted.id;
    } catch (error) {
      if (
        error instanceof DeliveryError &&
        !error.transient &&
        error.code !== "invalid_kaneo_response"
      )
        throw error;
    }
  } else {
    const {
      rows: [prior],
    } = await db.query<{ comment_id: string | null }>(
      `select comment_id from kaneo_completions where receipt_id=$1 and state='waiting'
       and claim_id is not distinct from $2::uuid and comment_hash=$3 and author_id=$4`,
      [receiptId, claimId, hash, authorId],
    );
    if (!prior) throw new DeliveryError("comment_intent_changed");
    if (prior.comment_id) return prior.comment_id;
  }
  if (!commentId) {
    const matches = (await api.activity(taskId)).filter(
      (item) => item.type === "comment" && item.userId === authorId && item.content === text,
    );
    if (matches.length !== 1) throw new DeliveryError("comment_unconfirmed", matches.length === 0);
    commentId = matches[0]!.id;
  }
  const recorded = await db.query(
    `update kaneo_completions set comment_id=$3,updated_at=now()
     where receipt_id=$1 and claim_id is not distinct from $2::uuid and state='waiting'
       and (comment_id is null or comment_id=$3)`,
    [receiptId, claimId, commentId],
  );
  if (!recorded.rowCount) throw new DeliveryError("comment_not_recorded");
  return commentId;
}
