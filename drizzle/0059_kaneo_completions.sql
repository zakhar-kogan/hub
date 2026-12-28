CREATE TABLE "kaneo_completions" (
	"receipt_id" uuid PRIMARY KEY NOT NULL,
	"review_status" text,
	"movement_id" text,
	"state" text DEFAULT 'waiting' NOT NULL,
	"reason" text,
	"attempts" integer DEFAULT 0 NOT NULL,
	"available_at" timestamp with time zone DEFAULT now() NOT NULL,
	"claim_id" uuid,
	"comment_hash" text,
	"author_id" text,
	"comment_id" text,
	"move_started_at" timestamp with time zone,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "kaneo_completions_state" CHECK ("kaneo_completions"."state" in ('waiting', 'done', 'attention')),
	CONSTRAINT "kaneo_completions_review" CHECK (("kaneo_completions"."review_status" is null) = ("kaneo_completions"."movement_id" is null)),
	CONSTRAINT "kaneo_completions_write" CHECK ("kaneo_completions"."move_started_at" is null or ("kaneo_completions"."comment_id" is not null and "kaneo_completions"."review_status" is not null))
);
--> statement-breakpoint
ALTER TABLE "kaneo_completions" ADD CONSTRAINT "kaneo_completions_receipt_id_kaneo_deliveries_receipt_id_fk" FOREIGN KEY ("receipt_id") REFERENCES "public"."kaneo_deliveries"("receipt_id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
CREATE INDEX "kaneo_completions_waiting_idx" ON "kaneo_completions" USING btree ("available_at") WHERE "kaneo_completions"."state" = 'waiting';