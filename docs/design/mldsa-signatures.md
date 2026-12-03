# Post-quantum signatures for grants and tokens

Status: done. Step 4 removed Ed25519 from `signing`. Scope: the motte grant (`mg1.`) and the ward caller token (`wd1.`), the keys that sign them, and the callers that mint them.

## Problem

Before this change, every grant and token was signed with Ed25519. A forged motte grant writes to repositories. A forged ward `check` or `runner` token fakes a passing check. Public guidance now says that 256-bit elliptic-curve signatures may fall to a classical attack. A verifier that accepted an Ed25519 key stayed forgeable for as long as it accepted that key, so the goal was a short window, not only a new algorithm.

## Decision

- Algorithm: ML-DSA-65 (FIPS 204) through `crypto/mldsa`. ML-DSA-44 is not needed: a token with an ML-DSA-65 signature is about 4.7 KB, which fits every header limit on the path (a Go server accepts 1 MiB, common proxies 8 KB or more). ML-DSA-87 buys nothing here.
- One shared package, `signing`, in motte. ward already imports motte, so ward does not carry its own copy.
- Token format does not change: `mg1.<payload>.<signature>` and `wd1.<payload>.<signature>`. The verifier takes the algorithm from the trusted key that the `kid` names, never from the token. A token cannot pick its own algorithm, so there is no downgrade or algorithm confusion.
- Domain separation: an ML-DSA signature covers the payload text under the signing context `motte-grant-v1` or `ward-token-v1`. Ed25519 kept no context, so during the move the tokens that old issuers signed still verified.
- Keys: a public key is the standard base64 of the raw key. During the move, a raw key of 32 bytes was Ed25519 and one of 1952 bytes is ML-DSA-65; since step 4 only the 1952-byte key is accepted. A private key is a PKCS#8 PEM block of an ML-DSA-65 key (seed-only form); step 4 removed the Ed25519 PEM and the legacy base64 text.
- Generation: `motte keygen` and `ward keygen` write a new ML-DSA-65 private key as PEM to standard output and its public key as base64 to the file, pipe or device of `--public`. They refuse to write the private key to a terminal. Terraform `tls_private_key` cannot make these keys, so the keys leave Terraform state.

## Where the private key lives

In Secret Manager, as a secret version that a CI job writes, outside Terraform state. The job (a `workflow_dispatch` workflow with the workload identity of the repository) runs `keygen --public /dev/stderr` and pipes the private key into `gcloud secrets versions add --data-file=-`, so the public key reaches the job log and no key touches a disk. The log shows the public key and nothing else. The private key never touches a disk of a box, a chat message or an MCP call. Terraform declares the secret and its access, never a version. Each service mounts the secret as a file, as it did for the Ed25519 key. Where one service both signs and verifies, it derives the public key from its private key at start and keeps no copy of it in a constant.

## Rotation

A key has a unique `kid` (`grant-2`, not `grant-1`). To rotate: add the public key under the new `kid` to every verifier, deploy, switch the issuer to the new `kid`, wait the longest lifetime, remove the old `kid`. This is the same three steps as the move off Ed25519.

## Rollout

Step 1, accept both. Every verifier of motte and ward accepts an Ed25519 key and an ML-DSA-65 key, chosen by `kid`. The new release also reads an ML-DSA key from the key files that the issuers use. No issuer changes. Release and deploy motte and ward, then the caller that pins them. Step 1 is a gate: no trusted-key list may hold an ML-DSA key until every replica of that verifier runs the step 1 release, because an older release refuses to start on a key that is not 32 bytes. A verifier is never rolled back below step 1 after step 2 starts.

Step 2, issue ML-DSA. Generate one key pair for each issuer, so a motte grant key and a ward token key are never the same key. Add each public key under a new `kid` to `MOTTE_TRUSTED_KEYS` or `WARD_TRUSTED_KEYS` and deploy. Then change each issuer to the new private key and the new `kid` in one rollout, with the secret version pinned beside the `kid`, so the key and its `kid` never differ. A `kid` and a key file are the two halves of one change. The issuers are:

- the caller that mints motte grants and ward check tokens;
- ward itself, which signs motte grants for its mirror and its lands (`WARD_MOTTE_KEY_FILE`, `WARD_MOTTE_KID`);
- the ward runners (`WARD_KEY_FILE` of a runner, `WARD_RUNNER_KID`), whose `kid` is also listed in `WARD_RUNNERS`, which a runner rotation updates in the same change;
- the CSI plugin (`internal/vfs/nodegrant`);
- `motte operator-grant`, `ward land`, `ward token` and `ward runner install`, which generate or read a key.

Step 3, drop Ed25519. Remove every Ed25519 entry from every trusted-key list. A verifier then rejects every Ed25519 signature. Step 3 is due when the longest lifetime in the table below has passed since the last issuer switched. Removing the key works at any time and breaks only a holder of an unexpired Ed25519 token, so the wait protects holders and needs no cap on the lifetime.

Step 4, remove the code. The release deletes Ed25519 from `signing`. A trusted key that is not a 1952-byte ML-DSA-65 key, and a private key that is not an ML-DSA-65 PKCS#8 PEM block, stop the service at start with an error that names the `kid` and points to `motte keygen`. The release also removes the exports `signing.Alg`, its constants `Ed25519` and `MLDSA65`, both `Alg()` methods, `signing.FromEd25519` and `signing.FromEd25519Public`. An importer removes any branch on the algorithm and uses an ML-DSA-65 key from `motte keygen`.

| Token | Lifetime |
| --- | --- |
| motte operator grant, reader client | 60 seconds |
| motte read grant for a git run | 15 minutes |
| motte node grant | 1 hour |
| ward land grant | 5 minutes |
| ward runner token | 10 minutes |
| ward token of a command-line tool | 1 hour |
| operator grant that a person mints with `--ttl` | the value given, 1 hour by default |

The longest lifetime of a machine-minted token is 1 hour, so step 3 is due 1 hour after step 2 ends. A person who minted a longer grant by hand loses it at step 3.

No box breaks at any step if the gate of step 1 holds: step 1 only widens what a verifier accepts, step 2 only changes which trusted key signs, and step 3 only removes a key that nothing signs with.

## Size

An ML-DSA-65 signature is 3309 bytes, 4412 characters of base64, so a grant is about 4.7 KB with a small payload. A merge grant may hold 64 ref patterns, which can reach 22 KB. `Mint` refuses a token longer than 32 KiB and `Verify` refuses one before it decodes. The grants that production mints name one ref.

## Domain separation

An ML-DSA signature covers the payload under the context `motte-grant-v1` or `ward-token-v1`. An Ed25519 signature has no context, so during the window a key that two services trust would let a token of one service replay on the other. Each service therefore trusts its own keys only, and no key appears in both lists.

## Rejected

- A new token format with an `alg` header: it lets a token choose its algorithm.
- Hybrid signatures (Ed25519 and ML-DSA on one token): the Ed25519 half stays forgeable and the token stays larger.
