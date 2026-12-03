import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";

interface Env {
  MOTTE: DurableObjectNamespace<MotteContainer>;
  D1PROXY: Fetcher;
  R2_ACCOUNT_ID: string;
  R2_BUCKET: string;
  MOTTE_TRUSTED_KEYS: string;
  MOTTE_D1_TOKEN: string;
  R2_ACCESS_KEY_ID: string;
  R2_SECRET_ACCESS_KEY: string;
  CF_VERSION_METADATA?: WorkerVersionMetadata;
}

const PORT = 8080;
const FINGERPRINT_KEY = "config-fingerprint";

// Settings that the Worker sets itself. A Worker var of one of these names is refused.
const OWNED = new Set([
  "MOTTE_LISTEN",
  "MOTTE_META",
  "MOTTE_D1_URL",
  "MOTTE_BUCKET_KIND",
  "MOTTE_BUCKET",
  "MOTTE_S3_ENDPOINT",
  "MOTTE_S3_REGION",
  "MOTTE_S3_PATH_STYLE",
]);

const READY_DEADLINE_MS = 60_000;
const PROBE_TIMEOUT_MS = 2_000;

export class D1Outbound extends WorkerEntrypoint<Env> {
  fetch(request: Request): Promise<Response> {
    return this.env.D1PROXY.fetch(request);
  }
}

export class MotteContainer extends DurableObject<Env> {
  private startup?: Promise<void>;
  private settled = false;

  private containerEnv(): Record<string, string> {
    const env: Record<string, string> = {
      MOTTE_LISTEN: `:${PORT}`,
      MOTTE_META: "d1",
      MOTTE_D1_URL: "http://d1.internal",
      MOTTE_D1_TOKEN: this.env.MOTTE_D1_TOKEN,
      MOTTE_BUCKET_KIND: "s3",
      MOTTE_BUCKET: this.env.R2_BUCKET,
      MOTTE_S3_ENDPOINT: `https://${this.env.R2_ACCOUNT_ID}.r2.cloudflarestorage.com`,
      MOTTE_S3_REGION: "auto",
      MOTTE_S3_PATH_STYLE: "true",
      MOTTE_TRUSTED_KEYS: this.trustedKeys(),
      AWS_ACCESS_KEY_ID: this.env.R2_ACCESS_KEY_ID,
      AWS_SECRET_ACCESS_KEY: this.env.R2_SECRET_ACCESS_KEY,
    };
    for (const [k, v] of Object.entries(this.env)) {
      if (!k.startsWith("MOTTE_") || typeof v !== "string") continue;
      if (OWNED.has(k)) throw new Error(`${k} is set by the Worker and cannot be overridden`);
      if (k === "MOTTE_TRUSTED_KEYS" || k.startsWith("MOTTE_TRUSTED_KEYS_") || k in env) continue;
      if (v) env[k] = v;
    }
    return env;
  }

  // A secret holds at most 5 KB, so the keys come from MOTTE_TRUSTED_KEYS and MOTTE_TRUSTED_KEYS_<suffix>,
  // each a JSON array, merged in name order.
  private trustedKeys(): string {
    const names = Object.keys(this.env)
      .filter((k) => k === "MOTTE_TRUSTED_KEYS" || k.startsWith("MOTTE_TRUSTED_KEYS_"))
      .sort();
    const keys: unknown[] = [];
    for (const name of names) {
      let parsed: unknown;
      try {
        parsed = JSON.parse((this.env as unknown as Record<string, string>)[name]);
      } catch {
        throw new Error(`secret ${name} is not valid JSON`);
      }
      if (!Array.isArray(parsed)) throw new Error(`secret ${name} is not a JSON array`);
      keys.push(...parsed);
    }
    if (keys.length === 0) throw new Error("no trusted keys: set MOTTE_TRUSTED_KEYS");
    return JSON.stringify(keys);
  }

  // Covers the container env and the deployed version, which fixes the image.
  private async fingerprint(env: Record<string, string>): Promise<string> {
    const input = JSON.stringify([this.env.CF_VERSION_METADATA?.id ?? "", Object.entries(env).sort()]);
    const sum = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(input));
    return [...new Uint8Array(sum)].map((b) => b.toString(16).padStart(2, "0")).join("");
  }

  private async reconcile(): Promise<void> {
    const c = this.ctx.container!;
    if (!this.env.R2_ACCOUNT_ID) throw new Error("R2_ACCOUNT_ID is not set");
    const env = this.containerEnv();
    const want = await this.fingerprint(env);
    const have = await this.ctx.storage.get<string>(FINGERPRINT_KEY);
    // A container that runs with another config keeps serving it, so a changed secret needs a restart.
    if (c.running && have !== want) await c.destroy();
    if (!c.running) {
      // Intercepts are not persisted across container restarts.
      await c.interceptOutboundHttp("d1.internal", (this.ctx.exports as any).D1Outbound);
      c.start({
        image: c.images.base,
        // A push body of up to 65 MiB is buffered in memory.
        instance: "standard-1",
        enableInternet: true,
        env,
      });
      await this.ctx.storage.put(FINGERPRINT_KEY, want);
    }
    // 6 hours is the maximum.
    await c.setInactivityTimeout(6 * 60 * 60 * 1000);
    await this.waitReady();
  }

  private ensureStarted(): Promise<void> {
    if (this.settled && !this.ctx.container!.running) this.startup = undefined;
    if (!this.startup) {
      this.settled = false;
      this.startup = this.reconcile().then(
        () => {
          this.settled = true;
        },
        (e) => {
          this.startup = undefined;
          throw e;
        },
      );
    }
    return this.startup;
  }

  private async waitReady(): Promise<void> {
    const port = this.ctx.container!.getTcpPort(PORT);
    const deadline = Date.now() + READY_DEADLINE_MS;
    while (Date.now() < deadline) {
      try {
        const r = await port.fetch("http://container/health", { signal: AbortSignal.timeout(PROBE_TIMEOUT_MS) });
        if (r.ok) return;
      } catch {}
      await new Promise((r) => setTimeout(r, 500));
    }
    throw new Error("motte container did not become healthy");
  }

  async fetch(request: Request): Promise<Response> {
    await this.ensureStarted();
    // The container port accepts only http: URLs, and the request of the custom domain is https.
    const u = new URL(request.url);
    const target = new Request(`http://container${u.pathname}${u.search}`, request);
    return this.ctx.container!.getTcpPort(PORT).fetch(new Request(target, { redirect: "manual" }));
  }
}

export default {
  fetch(request: Request, env: Env): Promise<Response> {
    return env.MOTTE.getByName("motte").fetch(request);
  },
} satisfies ExportedHandler<Env>;
