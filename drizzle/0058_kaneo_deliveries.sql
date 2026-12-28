CREATE TABLE "kaneo_deliveries" (
	"receipt_id" uuid PRIMARY KEY NOT NULL,
	"endpoint_id" text NOT NULL,
	"configuration_revision_id" uuid NOT NULL,
	"state" text DEFAULT 'pending' NOT NULL,
	"reason" text,
	"attempts" integer DEFAULT 0 NOT NULL,
	"replays" integer DEFAULT 0 NOT NULL,
	"claim_id" uuid,
	"available_at" timestamp with time zone DEFAULT now() NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "kaneo_deliveries_state" CHECK ("kaneo_deliveries"."state" in ('pending', 'dispatched', 'ignored', 'failed'))
);
--> statement-breakpoint
ALTER TABLE "kaneo_deliveries" ADD CONSTRAINT "kaneo_deliveries_receipt_id_provider_event_receipts_id_fk" FOREIGN KEY ("receipt_id") REFERENCES "public"."provider_event_receipts"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
CREATE INDEX "kaneo_deliveries_pending_idx" ON "kaneo_deliveries" USING btree ("endpoint_id","available_at") WHERE "kaneo_deliveries"."state" = 'pending';