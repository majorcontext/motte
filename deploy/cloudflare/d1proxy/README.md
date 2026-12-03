# d1proxy

The Worker that `meta/d1` calls. It maps the D1 proxy protocol of `docs/architecture.md` to the D1 binding `DB`.

1. Create the database: `npx wrangler d1 create motte-meta`, and put its ID in `wrangler.jsonc`.
2. Set the bearer secret: `npx wrangler secret put TOKEN`.
3. Deploy: `npx wrangler deploy`.

The config sets `workers_dev` and `preview_urls` to false and has no routes, so the Worker has no public address. Only a service binding from another Worker can call it; add no route. The Worker answers 500 to every request while the `TOKEN` secret is unset.

## How `cmd/motte` reaches the Worker

`cmd/motte` runs in a Cloudflare Container. The Worker of that container, a Durable Object class that extends the `Container` class, intercepts the outbound HTTP of the container with `interceptOutboundHttp("d1.internal", handler)`. The handler forwards each request over a service binding to this Worker, for example `env.D1PROXY.fetch(request)`, where `D1PROXY` is a `services` entry of the container Worker that names `motte-d1proxy`. The container sets `MOTTE_META=d1`, `MOTTE_D1_URL=http://d1.internal` and `MOTTE_D1_TOKEN` to the secret. The handler adds no credential and changes no header: the `Authorization` header that `meta/d1` sends reaches this Worker unchanged, and the Worker still compares it with `TOKEN`. The container Worker is not in this directory.

`cmd/motte` applies the migrations at start through the Worker.
