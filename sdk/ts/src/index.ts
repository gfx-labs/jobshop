import { createClient, type Client, type Interceptor } from "@connectrpc/connect";
import { createConnectTransport } from "@connectrpc/connect-web";
import { DeskService } from "./gen/jobshop/desk/v1/desk_pb.js";

export * from "./gen/jobshop/desk/v1/desk_pb.js";

export const CSRF_HEADER = "X-Jobshop-Desk";

export interface JobshopClientOptions {
  /** Base URL of the Jobshop Desk server (defaults to document.baseURI or window.location.href). */
  baseURL?: string;
  /** Optional custom fetch implementation (for tests or Node). */
  fetch?: typeof globalThis.fetch;
  /** Use JSON instead of binary Protobuf on the wire (binary is smaller; JSON is easier to inspect in DevTools). */
  useBinaryFormat?: boolean;
  /** Additional Connect interceptors. */
  interceptors?: Interceptor[];
}

export function resolveDeskBaseURL(): string {
  if (typeof document !== "undefined" && document.baseURI) {
    return document.baseURI;
  }
  if (typeof window !== "undefined") {
    return window.location.href;
  }
  return "http://127.0.0.1:7480/";
}

function normalizeBaseURL(raw: string): string {
  const url = new URL(raw);
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new TypeError("baseURL must use HTTP or HTTPS");
  }
  if (!url.pathname.endsWith("/")) {
    const slash = url.pathname.lastIndexOf("/");
    url.pathname = slash >= 0 ? url.pathname.slice(0, slash + 1) : "/";
  }
  url.search = "";
  url.hash = "";
  return url.toString().replace(/\/$/, "");
}

const csrfInterceptor: Interceptor = (next) => async (req) => {
  req.header.set(CSRF_HEADER, "1");
  return next(req);
};

export type DeskClient = Client<typeof DeskService>;

/**
 * Create a typed ConnectRPC client for jobshop.desk.v1.DeskService.
 * Works directly from browsers over HTTP/1.1 or HTTP/2 with native server streaming.
 */
export function createJobshopClient(opts: JobshopClientOptions = {}): DeskClient {
  const transport = createConnectTransport({
    baseUrl: normalizeBaseURL(opts.baseURL || resolveDeskBaseURL()),
    useBinaryFormat: opts.useBinaryFormat ?? true,
    fetch: opts.fetch,
    interceptors: [csrfInterceptor, ...(opts.interceptors ?? [])],
  });
  return createClient(DeskService, transport);
}
