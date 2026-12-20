interface Env {
  DB: D1Database;
  TOKEN: string;
}

type Param = null | number | string | { $blob: string };
type Statement = { sql: string; params: Param[] };

function bind(db: D1Database, s: Statement): D1PreparedStatement {
  const params = s.params.map((p) => {
    if (p !== null && typeof p === "object") {
      return Uint8Array.from(atob(p.$blob), (c) => c.charCodeAt(0)).buffer;
    }
    return p;
  });
  return db.prepare(s.sql).bind(...params);
}

function toBase64(bytes: number[]): string {
  let binary = "";
  for (let i = 0; i < bytes.length; i += 8192) {
    binary += String.fromCharCode(...bytes.slice(i, i + 8192));
  }
  return btoa(binary);
}

function wire(v: unknown): unknown {
  if (Array.isArray(v)) {
    return { $blob: toBase64(v as number[]) };
  }
  return v;
}

function result(r: D1Result): { rows: unknown[][]; changes: number } {
  const rows = (r.results as Record<string, unknown>[]).map((row) => Object.values(row).map(wire));
  return { rows, changes: r.meta.changes ?? 0 };
}

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
}

const uniqueViolation = "UNIQUE constraint failed";

function refusal(detail: string): string {
  return detail.includes(uniqueViolation) ? uniqueViolation : "D1 refused the request";
}

function authorized(req: Request, token: string): boolean {
  const got = new TextEncoder().encode(req.headers.get("authorization") ?? "");
  const want = new TextEncoder().encode(`Bearer ${token}`);
  return got.length === want.length && crypto.subtle.timingSafeEqual(got, want);
}

export default {
  async fetch(req: Request, env: Env): Promise<Response> {
    if (typeof env.TOKEN !== "string" || env.TOKEN === "") return json({ error: "TOKEN secret is not set" }, 500);
    if (req.method !== "POST") return json({ error: "method not allowed" }, 405);
    if (!authorized(req, env.TOKEN)) return json({ error: "unauthorized" }, 401);
    const path = new URL(req.url).pathname;
    try {
      if (path === "/batch") {
        const { statements } = (await req.json()) as { statements: Statement[] };
        const results = await env.DB.batch(statements.map((s) => bind(env.DB, s)));
        return json({ results: results.map(result) });
      }
      if (path === "/query") {
        const s = (await req.json()) as Statement;
        return json(result(await bind(env.DB, s).all()));
      }
      return json({ error: "not found" }, 404);
    } catch (e) {
      const detail = e instanceof Error ? e.message : String(e);
      console.error("d1proxy: request refused", detail);
      return json({ error: refusal(detail) }, 400);
    }
  },
};
