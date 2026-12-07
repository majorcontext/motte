# worker

The container Worker. It runs `images/motte/Dockerfile` in a Cloudflare Container and forwards every request to it. `wrangler.jsonc` builds the image with the repository root as build context, so deploy from a checkout of this repository.

## Configuration

The Worker passes these values to `cmd/motte`. A value that is not listed is fixed in `src/index.ts`: `MOTTE_META=d1`, `MOTTE_D1_URL=http://d1.internal`, `MOTTE_BUCKET_KIND=s3`, `MOTTE_S3_REGION=auto` and `MOTTE_S3_PATH_STYLE=true`.

| Name | Kind | Container variable |
|---|---|---|
| `R2_ACCOUNT_ID` | var, required | builds `MOTTE_S3_ENDPOINT` |
| `R2_BUCKET` | var, default `motte-packs` | `MOTTE_BUCKET` |
| `MOTTE_D1_TOKEN` | secret | `MOTTE_D1_TOKEN`; the value of the `TOKEN` secret of `d1proxy` |
| `R2_ACCESS_KEY_ID` | secret | `AWS_ACCESS_KEY_ID` |
| `R2_SECRET_ACCESS_KEY` | secret | `AWS_SECRET_ACCESS_KEY` |
| `MOTTE_TRUSTED_KEYS` and `MOTTE_TRUSTED_KEYS_SUFFIX` | secret, each a JSON array; at least one | `MOTTE_TRUSTED_KEYS`, the arrays merged in name order |
| any other `MOTTE_*` | var or secret, optional | the same name, for example `MOTTE_OIDC_ISSUER` or `MOTTE_MAINTENANCE` |

A var named `MOTTE_LISTEN`, `MOTTE_META`, `MOTTE_D1_URL`, `MOTTE_BUCKET_KIND`, `MOTTE_BUCKET` or `MOTTE_S3_*` stops the container from starting, with an error that names the var.

The `D1PROXY` service binding names the Worker `motte-d1proxy`. The Worker answers `http://d1.internal` requests of the container through it with `interceptOutboundHttp`.

## Deploy

`wrangler.jsonc` here has no account value and is for a checkout of this repository. An operator keeps the vars in a private config and runs `npx wrangler deploy --config PATH`, and passes the same `--config` to `wrangler secret`, because a plain `wrangler deploy` replaces the deployed vars with those of the file. `../README.md` shows the private config.

The container reads its settings at start. The Durable Object stores a SHA-256 fingerprint of the settings and the Worker version when it starts the container. A request that finds another fingerprint stops the container and starts it again with the new settings. All requests of a cold start wait for one start. A container that is not healthy after 60 seconds fails that start, each health probe times out after 2 seconds, and the next request starts again.
