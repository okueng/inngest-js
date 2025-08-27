/**
 * An adapter for H3 to serve and register any declared functions with Inngest,
 * making them available to be triggered by events.
 *
 * @example
 * ```ts
 * import { createApp, eventHandler, toNodeListener } from "h3";
 * import { serve } from "inngest/h3";
 * import { createServer } from "node:http";
 * import { inngest } from "./inngest/client";
 * import fnA from "./inngest/fnA";
 *
 * const app = createApp();
 * app.use(
 *   "/api/inngest",
 *   eventHandler(
 *     serve({
 *       client: inngest,
 *       functions: [fnA],
 *     })
 *   )
 * );
 *
 * createServer(toNodeListener(app)).listen(process.env.PORT || 3000);
 * ```
 *
 * @module
 */

import {
  getHeader,
  getQuery,
  readBody,
  readRawBody,
  send,
  setHeaders,
  type EventHandlerRequest,
  type H3Event,
} from "h3";
import {
  InngestCommHandler,
  type ServeHandlerOptions,
} from "./components/InngestCommHandler.js";
import { processEnv } from "./helpers/env.js";
import { type SupportedFrameworkName } from "./types.js";

/**
 * Extended Node.js ServerResponse interface that may include optional methods
 * like flush and flushHeaders depending on the Node.js version.
 */
interface ExtendedServerResponse {
  flush?: () => void;
  flushHeaders?: () => void;
}

/**
 * The name of the framework, used to identify the framework in Inngest
 * dashboards and during testing.
 */
export const frameworkName: SupportedFrameworkName = "h3";

/**
 * In h3, serve and register any declared functions with Inngest, making
 * them available to be triggered by events.
 *
 * @example
 * ```ts
 * import { createApp, eventHandler, toNodeListener } from "h3";
 * import { serve } from "inngest/h3";
 * import { createServer } from "node:http";
 * import { inngest } from "./inngest/client";
 * import fnA from "./inngest/fnA";
 *
 * const app = createApp();
 * app.use(
 *   "/api/inngest",
 *   eventHandler(
 *     serve({
 *       client: inngest,
 *       functions: [fnA],
 *     })
 *   )
 * );
 *
 * createServer(toNodeListener(app)).listen(process.env.PORT || 3000);
 * ```
 *
 * @public
 */
// Has explicit return type to avoid JSR-defined "slow types"
export const serve = (
  options: ServeHandlerOptions
): ((event: H3Event<EventHandlerRequest>) => Promise<void>) => {
  const handler = new InngestCommHandler({
    frameworkName,
    ...options,
    handler: (event: H3Event<EventHandlerRequest>) => {
      return {
        body: async () => {
          // Try to parse as JSON first (for normal requests)
          // Fall back to raw body for streaming requests
          try {
            const rawBody = await readRawBody(event, "utf8");
            if (!rawBody) return undefined;
            
            // Try to parse as JSON
            return JSON.parse(rawBody);
          } catch {
            // If JSON parsing fails, try readBody (H3's built-in parser)
            try {
              return await readBody(event);
            } catch {
              return undefined;
            }
          }
        },
        headers: (key) => getHeader(event, key),
        method: () => event.method,
        url: () => {
          let scheme = "https";
          if ((processEnv("NODE_ENV") ?? "dev").startsWith("dev")) {
            scheme = "http";
          }

          return new URL(
            String(event.path),
            `${scheme}://${String(getHeader(event, "host"))}`
          );
        },
        queryString: (key) => {
          const param = getQuery(event)[key];
          if (param) {
            return String(param);
          }
        },
        transformResponse: (actionRes) => {
          const { res } = event.node;
          res.statusCode = actionRes.status;
          setHeaders(event, actionRes.headers);
          return send(event, actionRes.body);
        },
        transformStreamingResponse: async ({ body, headers, status }) => {
          const { res } = event.node;
          const extendedRes = res as typeof res & ExtendedServerResponse;

          // Set status and headers for streaming response
          res.statusCode = status;

          // Set essential headers for streaming
          res.setHeader("Content-Type", "text/event-stream");
          res.setHeader("Cache-Control", "no-cache, no-transform");
          res.setHeader("Connection", "keep-alive");
          res.setHeader("Transfer-Encoding", "chunked");
          res.setHeader("X-Accel-Buffering", "no"); // Disable buffering for proxies

          // Set any additional headers from the response
          for (const [name, value] of Object.entries(headers)) {
            res.setHeader(name, value);
          }

          // Flush headers if supported
          if (typeof extendedRes.flushHeaders === "function") {
            extendedRes.flushHeaders();
          }

          // Read from the stream and write to the response
          const reader = body.getReader();
          try {
            let done = false;
            while (!done) {
              const result = await reader.read();
              done = result.done;
              if (!done && result.value) {
                res.write(result.value);
                // Flush the response if supported
                if (typeof extendedRes.flush === "function") {
                  extendedRes.flush();
                }
              }
            }
            res.end();
          } catch (error) {
            if (error instanceof Error) {
              res.destroy(error);
            } else {
              res.destroy(new Error(String(error)));
            }
          }
        },
      };
    },
  });

  return handler.createHandler();
};
