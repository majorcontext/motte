# Deploy motte on Cloudflare

A deployment has four parts:

| Part | Path | Owner |
|---|---|---|
| R2 bucket, D1 database, R2 API token, Access application and service token | `tofu/` | OpenTofu |
| Worker that serves the D1 proxy protocol | `d1proxy/` | wrangler |
| Container Worker that runs `cmd/motte` | `worker/` | wrangler |
| Zone | your account | you |

The module in `tofu/` manages no zone, no DNS record, no Worker and no Worker secret; the `routes` entry of the Worker config adds the custom domain.

## 1. Create the resources

Write a private root module that calls the module of a release:

```hcl
terraform {
  required_providers {
    cloudflare = {
      source  = "cloudflare/cloudflare"
      version = "~> 5.0"
    }
  }
}

provider "cloudflare" {}

module "motte" {
  source        = "git::https://github.com/majorcontext/motte.git//deploy/cloudflare/tofu?ref=v1.0.0"
  account_id    = "ACCOUNT_ID"
  zone_id       = "ZONE_ID"
  hostname      = "motte.example.com"
  team_domain   = "example.cloudflareaccess.com"
  access_emails = ["you@example.com"]
}

output "motte" {
  value     = module.motte
  sensitive = true
}
```

Pin the provider in your root before the first apply. OpenTofu reads the lock file of the root only, so the lock file of `tofu/`, which the CI job `tofu` of this repository uses, does not pin your provider. Choose the provider version yourself: with the constraint `~> 5.0`, the first lock file gets the newest 5.x release, which can be a release that nobody has reviewed. To start with the version that this repository tests, set `version = "5.29.0"` in your root. Run `tofu get` to fetch the module, then `tofu providers lock -platform=linux_amd64 -platform=linux_arm64 -platform=darwin_arm64` (add each platform that runs OpenTofu for you). Read the version in the `.terraform.lock.hcl` that it writes, and commit that file. After that, run `tofu init -lockfile=readonly`: it fails when the lock file and the configuration disagree, and a provider changes only when you run `tofu init -upgrade` and commit the new lock file.

Set `CLOUDFLARE_API_TOKEN` to a token with the permissions of every step below, then run `tofu init -lockfile=readonly` and `tofu apply`. Wrangler reads the same variable, so one token serves all steps. Make it in the dashboard under Manage Account, Account API Tokens, with these permissions:

| Scope | Permission | Step |
|---|---|---|
| Account | Workers R2 Storage Write | tofu: bucket |
| Account | D1 Write | tofu: database; wrangler: d1proxy binding |
| Account | Access: Apps and Policies Write | tofu: policies and application |
| Account | Access: Service Tokens Write | tofu: service token |
| Account | Account API Tokens Write | tofu: R2 token |
| Account | Workers Scripts Write | wrangler: both Workers and their secrets |
| Account | Workers Containers Write | wrangler: container image and application |
| Account | Account Settings Read | wrangler |
| Zone | Workers Routes Write | wrangler: custom domain |
| Zone | DNS Write | wrangler: custom domain record |
| Zone | Zone Read | wrangler: custom domain |
| Zone | Access: Apps and Policies Write | tofu: zone-scoped application |

Cloudflare names a permission "Edit" in some tables and "Write" in others; they are one permission. Without a token, run `wrangler login` for the wrangler steps and keep `CLOUDFLARE_API_TOKEN` for tofu only.

### Inputs

| Name | Default | Meaning |
|---|---|---|
| `account_id` | required | Cloudflare account ID |
| `zone_id` | required | zone of `hostname`; the Access application belongs to it |
| `hostname` | required | public hostname |
| `team_domain` | required | Zero Trust team domain, no scheme |
| `access_emails` | required | emails that Access lets in |
| `name_prefix` | `motte` | prefix of the resource names |
| `bucket_name` | `motte-packs` | R2 bucket |
| `d1_name` | `motte-meta` | D1 database |
| `service_token_duration` | `8760h` | lifetime of the service token |

### Outputs

`r2_account_id`, `r2_bucket`, `r2_access_key_id`, `r2_secret_access_key` (sensitive), `d1_database_id`, `d1_database_name`, `access_aud`, `oidc_issuer`, `oidc_keys_url`, `service_token_client_id` and `service_token_client_secret` (sensitive).

The R2 token is an account-owned token (`cloudflare_account_token`), not a user-owned one. It does not stop working when its creator leaves the account. It has the permission group Workers R2 Storage Bucket Item Write on the one bucket. `r2_access_key_id` is the token ID and `r2_secret_access_key` is the SHA-256 of the token value, the S3 credentials of R2.

The Access application has two policies. The `allow` policy lets in `access_emails`. The `non_identity` policy lets in the service token, for a non-browser client that sends `CF-Access-Client-Id` and `CF-Access-Client-Secret`. The Access JWT of a service token has no `email` claim, so a rule of `MOTTE_OIDC_RULES` that matches `email` does not match it.

A `motte-vfsd` daemon reaches the store through Access with the service token. Write the two outputs to a file with mode 0600 and name it in `MOTTE_VFS_HEADERS_FILE`:

```
CF-Access-Client-Id: <service_token_client_id>
CF-Access-Client-Secret: <service_token_client_secret>
```

The daemon sends these lines on every store request and keeps its own `Authorization: Bearer` grant. Access lets the request in, and motte checks the grant, so the daemon also needs a `node` or `read` grant that a trusted key signed (`MOTTE_TRUSTED_KEYS`). A person's Access identity does not reach `/v1/vcs`.

## 2. Deploy d1proxy

Put `d1_database_id` and `d1_database_name` in `d1proxy/wrangler.jsonc`, then:

```
cd deploy/cloudflare/d1proxy
npm ci
npx wrangler deploy
umask 077
mkdir -p ~/.config/motte
openssl rand -hex 32 > ~/.config/motte/d1-token
npx wrangler secret put TOKEN < ~/.config/motte/d1-token
```

Keep the token file outside the checkout. `images/motte/Dockerfile` runs `COPY . .` on the repository root, so a file inside the checkout enters the image build context. Delete the file after step 4.

## 3. Deploy the container Worker

`wrangler deploy` replaces the vars of the deployed Worker with the vars of the config file, and drops a `--var` value of an earlier deploy. Keep the vars in a wrangler config in your private repository and deploy with `--config`. The paths in the file are relative to the file. This example sits in `deploy/` of the private repository, with a checkout of motte at `../motte`:

```jsonc
{
  "name": "motte",
  "main": "../motte/deploy/cloudflare/worker/src/index.ts",
  "compatibility_date": "2025-11-17",
  "compatibility_flags": ["nodejs_compat"],
  "workers_dev": false,
  "preview_urls": false,
  "containers": [
    {
      "class_name": "MotteContainer",
      "scheduling_policy": "durable_object",
      "images": {
        "base": {
          "dockerfile": "../motte/images/motte/Dockerfile",
          "build_context": "../motte"
        }
      }
    }
  ],
  "durable_objects": { "bindings": [{ "name": "MOTTE", "class_name": "MotteContainer" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["MotteContainer"] }],
  "version_metadata": { "binding": "CF_VERSION_METADATA" },
  "services": [{ "binding": "D1PROXY", "service": "motte-d1proxy" }],
  "routes": [{ "pattern": "motte.example.com", "custom_domain": true }],
  "observability": { "enabled": true },
  "vars": {
    "R2_ACCOUNT_ID": "ACCOUNT_ID",
    "R2_BUCKET": "motte-packs",
    "MOTTE_OIDC_HEADER": "Cf-Access-Jwt-Assertion",
    "MOTTE_OIDC_ISSUER": "https://example.cloudflareaccess.com",
    "MOTTE_OIDC_KEYS_URL": "https://example.cloudflareaccess.com/cdn-cgi/access/certs",
    "MOTTE_OIDC_AUDIENCE": "ACCESS_AUD",
    "MOTTE_OIDC_RULES": "[{\"principals\":[\"you@example.com\"],\"repos\":[\"native:REPO\"],\"scope\":\"write\"}]"
  }
}
```

```
cd motte/deploy/cloudflare/worker
npm ci
npx wrangler deploy --config ../../../../deploy/wrangler.jsonc
```

The Worker passes every var or secret whose name starts with `MOTTE_` and holds a string to the container, so any setting of `cmd/motte` works, for example `"MOTTE_MAINTENANCE": "pause"` in `vars` to pause maintenance. It refuses a var that names a setting the Worker sets itself: `MOTTE_LISTEN`, `MOTTE_META`, `MOTTE_D1_URL`, `MOTTE_BUCKET_KIND`, `MOTTE_BUCKET` and `MOTTE_S3_*`. Use `R2_BUCKET` and `R2_ACCOUNT_ID` for the bucket. The vars come from the outputs `r2_account_id`, `oidc_issuer`, `oidc_keys_url` and `access_aud`. Omit the `MOTTE_OIDC_*` vars to run without OIDC. `MOTTE_OIDC_RULES` matches a repository name exactly and has no wildcard, so list each repository, for example `native:REPO` for each `REPO`. A `custom_domain` route makes wrangler create the DNS record of the hostname in a zone of the account. See `worker/README.md` for every setting.

## 4. Set the secrets

Pass the same `--config` as the deploy in step 3 to every wrangler command. Without it, wrangler uses the config of the checkout and writes the secret to its own `motte` Worker.

```
cd motte/deploy/cloudflare/worker
CFG=../../../../deploy/wrangler.jsonc
tofu -chdir=PATH_TO_ROOT output -json motte | jq -r .r2_access_key_id | npx wrangler secret put R2_ACCESS_KEY_ID --config $CFG
tofu -chdir=PATH_TO_ROOT output -json motte | jq -r .r2_secret_access_key | npx wrangler secret put R2_SECRET_ACCESS_KEY --config $CFG
npx wrangler secret put MOTTE_D1_TOKEN --config $CFG < ~/.config/motte/d1-token
npx wrangler secret put MOTTE_TRUSTED_KEYS --config $CFG
```

`MOTTE_TRUSTED_KEYS` is a JSON array of `{"kid","key","scopes"}`. `motte keygen --public FILE` writes the public key for `key`. Run `rm ~/.config/motte/d1-token` after you set `MOTTE_D1_TOKEN`. Each `secret put` deploys a new version. The Worker compares a fingerprint of the container settings and the version with the one of the running container and restarts the container when they differ, so a changed secret takes effect on the next request and a request in flight on the old container can fail.

### Rotate a trusted key

A Worker secret holds at most 5 KB, and one ML-DSA-65 public key is about 2.6 KB, so two keys do not fit one secret. The Worker merges `MOTTE_TRUSTED_KEYS` and every secret named `MOTTE_TRUSTED_KEYS_SUFFIX`, each a JSON array, in name order into one array. To rotate:

1. Put the new key in a second secret: `npx wrangler secret put MOTTE_TRUSTED_KEYS_NEW --config $CFG`.
2. Move signers to the new key.
3. Wait at least the longest lifetime of a grant that the old key signed, so that no grant of the old key is still valid.
4. Remove the old key: `npx wrangler secret delete MOTTE_TRUSTED_KEYS --config $CFG`.

A secret that is not a JSON array stops the container from starting, with an error that names the secret and not its value.

## 5. Check the domain

The `routes` entry of step 3 adds `motte.example.com` as a custom domain. The zone must be in the account. Open `https://motte.example.com/health`; Access asks you to sign in. Without a `routes` entry, add the domain in the dashboard under Workers & Pages, the `motte` Worker, Settings, Domains & Routes.
