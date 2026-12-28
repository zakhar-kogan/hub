import { createFileRoute } from "@tanstack/react-router";
import { handleProviderRequest } from "../../../../server/runtime.js";

export const Route = createFileRoute("/api/integrations/kaneo/deliveries")({
  server: {
    handlers: { POST: ({ request }) => handleProviderRequest("kaneo.deliveries", request) },
  },
});
