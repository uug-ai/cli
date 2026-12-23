# uug-ai/cli

This repository contains CLI tools for performing specific automations.

- `vault-to-hub-migration`: Migrating data from a Vault database to a Hub database.
- `reprocess-media`: Re-queue hub media for analysis when analysis is missing.
- `audit-legacy-compat`: Auditing legacy data shape compatibility across domains.
- `migrate-legacy-media`: Backfilling legacy media documents to current media shape.
- `backfill-device-names`: Backfilling the v2 device display `name` from the agent name and removing the pre-release `agent.cameraName` field.
- `backfill-project-channels`: Moving the legacy notification channels and the alerts that use them to project channels.
- `migrate-floor-plan-assets`: Moving existing floor plan images to the Vault assets account, so Vault's retention no longer deletes them; optionally also uploading images still kept as data URLs in the site document.
- `organisations-bootstrap`: Bootstrapping Phase 3 organisation identity and memberships in ordered stages.
- `organisations-authorization-mode`: Development tool: switch a fresh organisation (its owner only) to `rbac` or `shadow` with every built-in role copy and the Owner assignment stored, or back to `legacy`; rerun on an organisation in that mode to store the role copies again.
- `organisations-backfill`: Auditing canonical organisation ownership before the Phase 4 resource backfill.
- `generate-default-labels`: Adding labels to existing users.
- `dlq`: Inspecting, replaying, recovering, and safely seeding dead-letter queues across supported providers.


## Run

You can run these jobs in your cluster. The benefit is that you do not need to expose anything, and use the internal Kubernetes dns.

```sh
kubectl apply -f jobs/vault-to-hub-migration-job.yaml
```

```sh
kubectl apply -f jobs/generate-default-labels-job.yaml
```

```sh
kubectl apply -f jobs/migrate-legacy-media-job.yaml
```

## Installation and contributing

Go 1.26.12, a C compiler, pkg-config and librdkafka 2.16.0 development
headers/libraries are required for production builds. Build with
`-tags dynamic,timetzdata,netgo` and `CGO_ENABLED=1`; the production image
does not use Confluent's opaque bundled native archive.

1. Clone the repository:

   ```sh
   git clone https://github.com/uug-ai/cli.git
   cd cli
   ```

2. Install dependencies:

   ```sh
   go mod tidy
   ```

3. Run example. This will execute the `vault-to-hub-migration` action. Please have a look at the various options you can provide for each action.

   ```sh
   go run main.go -action vault-to-hub-migration \
                  ...options
   ```

## Usage

### Hardened production image

See the [image-hardening standard](https://learn.uug.ai/guides/security/image-hardening/).
The production image is `ghcr.io/uug-ai/cli:<version>`; deploy a verified
immutable digest rather than `latest`. Supported targets are Linux amd64 and
arm64, tested natively in CI.

The Go 1.26.12 toolchain donor and Wolfi build base are digest-pinned.
The native builder installs `librdkafka-dev=2.16.0-r0`; an isolated final
root is created by genuine signed-package `apk --root /runtime --initdb`
installation of `librdkafka=2.16.0-r0`, CA certificates, keys and baselayout.
Final `scratch` copies that entire root, including the authentic installed
package database and the complete dependency closure. No package records are
invented, relabeled, or copied independently of the files they describe.
Go links with `-tags dynamic,timetzdata,netgo`; ELF inspection requires
`librdkafka.so.1`. The native `test` target runs CLI help and the Kafka fixture
inside the actual package-managed runtime as UID/GID 65532, with a 30-second
fixture deadline. The fixture requires librdkafka 2.16.0 and gzip, snappy, LZ4,
zstd, TLS, SASL plain/SCRAM/OAuth, HTTP and OIDC built-in features, checks CA
readability, and verifies a local mock-cluster producer/consumer payload.
Feature availability and a plaintext mock round trip are **not** proof of
external TLS/SASL/OIDC interoperability.
Runtime CA certificates support MongoDB, Vault,
AWS, queue and telemetry TLS. Timezone data is embedded with `timetzdata`.
The image contains no shell, package manager or compiler.

The contract preserves `/main`, the `/` working directory, and every shipped
`/indexes/*.txt` snapshot, including historical migration snapshots.
The entrypoint is `["/main"]`, with UID/GID **65532:65532**. Application and
index files are root-owned and read-only (0555 and 0444 respectively). All
existing actions and flags, including migration, bootstrap, backfill,
seeding, reprocessing, index management and DLQ commands, remain available.
No new environment variable is required. Credentials remain action-specific
flags/secrets; supply them through your platform's secret injection and
avoid logging command lines.

The CLI exposes no ports, metrics, liveness or readiness endpoint, and has no
image health check. Job completion/exit status is the health contract.
`/main --help` is the only automated runtime smoke: it exits before command
dispatch and runs with **no network**, a read-only root filesystem, all
capabilities dropped and privilege escalation disabled. Index fixtures are
compared byte-for-byte against the exported image. No migration, seeding,
backfill, DLQ replay or queue-consuming worker is started by this smoke.
Native fixture/unit tests use in-process MongoDB mocks, not real resources.
The Kafka compatibility fixture creates only an ephemeral localhost mock
broker; it never reads production credentials or connects to a real cluster.

The previous distroless Debian 13 base produced identical findings on both
architectures: 13 libc6 findings, two GCC CVEs repeated across four native
packages (eight findings), and two zlib findings. Debian's published trixie
versions matched those installed, with no fixed versions listed. Updating
Go dependencies could not fix these operating-system packages. The
initial Chainguard glibc runtime resolved these OS findings, but did not
catalog statically bundled librdkafka subcomponents. The dynamic,
package-managed construction closes that inventory gap. Each image hook
retains the real APK database, ELF dependencies/loader and package owners;
missing ownership fails the hook. PR/main checks require every installed
package/version to match both the image scanner's OS catalog and SPDX, not
merely a nonempty native inventory. Both-architecture MEDIUM/HIGH/CRITICAL
image gates and native compatibility fixtures remain mandatory; no ignore,
unfixed filter or severity-policy reduction is used.

Normal operations do not need a writable root filesystem. When using
`-report-file`, mount a narrowly scoped writable volume (for example
`/reports`, owned by UID 65532) and set an absolute report path there;
relative paths under `/` will correctly fail. Do not make the binary or
indexes writable. Add an isolated writable scratch volume only if a
specific operational command requires it. Expected outbound connections
depend on the selected action: MongoDB, Vault/Hub HTTPS, RabbitMQ, Kafka,
AWS SQS/S3, Azure Event Hubs and configured telemetry.

Build locally with BuildKit:

```sh
docker buildx build --target test --progress=plain .
docker buildx build --load -t cli:hardened .
bash image/verify.sh cli:hardened arm64 # use the native architecture
bash image/smoke-test.sh cli:hardened # infer the native architecture
```

If a private module needs authentication, pass only a short-lived read-only
token with `--secret id=github_token,env=GITHUB_TOKEN`. The secret is optional,
is never a build argument, and is not written into Git configuration.
Public checksum verification stays enabled; only `github.com/uug-ai/*` is
scoped private. The allowlist `.dockerignore` excludes local configuration,
credentials, Git metadata, build output and operational data.

PR/main CI blocks on source vulnerability/secret/misconfiguration scanning,
native fixture tests, source **and retained-symbol binary** govulncheck,
image contract checks, offline smoke and final-image MEDIUM/HIGH/CRITICAL scans.
Go uses `-trimpath -buildvcs=false -w -buildid=`; `-s` is intentionally
excluded so binary vulnerability discovery retains symbols. Reports,
rootfs inventories, native gate logs and SPDX SBOMs are uploaded per
architecture. Findings are not blanket suppressed.

**Shared hardened release integration:**
PR validation and release callers pin `uug-ai/workflows` to tested commit
`ff61364bb99093f43f0c02b2f5091f0e22ba9fb6`.
All reusable image callers use isolated `cli` artifact prefixes. The shared gate
requires exact installed APK/scanner OS/native SPDX package-version sets
before staged publication, rechecks immutable published scanner packages
against the installed set, and blocks secrets at every severity.
They use `hardened_profile: standalone`, assert
`hardened_entrypoint: '["/main"]'` and `hardened_workdir: "/"`, and build
Dockerfile target `test` with CGO enabled. PR validation sets `publish: false`;
it never reserves a tag or publishes an image. The required
`bash image/smoke-test.sh IMAGE` hook verifies the native image and all index
fixtures without MongoDB/RabbitMQ services or `smoke_queue`. It honors
`RUNTIME_EVIDENCE_DIR` (the shared runner sets `runtime-evidence`) so smoke
logs and rootfs/fixture inventories are retained. Optional module
authentication uses only BuildKit `github_token` secrets; the current public
module graph uses `use_private_module_auth: false`. Enable it only with a
read-only `secrets.TOKEN` if module visibility changes; never use credential
build arguments. Source/binary/image gates and SPDX evidence remain mandatory.
Publication must generate provenance and SBOM attestations,
rescan immutable per-architecture digests, sign the final multi-platform
manifest with keyless Cosign, and retain base/source/image digests, reports
and signature/provenance evidence before promotion. Bump reserves a draft
release (`draft: true`); only successful verified publication may finalize
it (`finalize_release: true`). Never finalize on a failed gate.
Before deployment verify the published digest with:

```sh
cosign verify \
  --certificate-oidc-issuer=https://token.actions.githubusercontent.com \
  --certificate-identity-regexp='^https://github\.com/uug-ai/workflows/\.github/workflows/release-create\.yml@ff61364bb99093f43f0c02b2f5091f0e22ba9fb6$' \
  ghcr.io/uug-ai/cli@sha256:<verified-manifest-digest>
```

Customers/Helm owners must set `runAsNonRoot: true`, `runAsUser: 65532`,
`runAsGroup: 65532`, `allowPrivilegeEscalation: false`,
`readOnlyRootFilesystem: true`, `capabilities.drop: [ALL]` and
`seccompProfile.type: RuntimeDefault`, use resource limits and a Job
restart/backoff/deadline policy, and inject secrets without baking them into
images. Set report-volume ownership appropriately and restrict egress to
the action's required systems. No worker probes or RabbitMQ readiness
checks belong on a finite CLI Job. Existing `jobs/` examples retain their
command paths; their old image versions are not evidence of a hardened
release. This image work alone does not claim deployment-wide CIS compliance.

### Dead-letter queue administration

The provider-neutral `dlq` command uses the shared `uug-ai/queue`
administrative API and supports RabbitMQ, SQS, Kafka, and Azure Event Hubs.

| Command | Purpose | Mutates the queue by default? |
| --- | --- | --- |
| `dlq inspect` | Count and group dead letters by their recorded source queue. | No |
| `dlq replay` | Republish messages without changing their payloads. | No; add `--execute` |
| `dlq recover` | Validate and safely repair Hub pipeline events before replay. | No; add `--execute` |
| `dlq seed` | Add synthetic envelopes for non-production testing. | No; add `--execute` |

`inspect`, `replay`, and `recover` scan at most `--limit` messages. This is a
bounded scan, not a promise to drain the queue. Always run `replay`, `recover`,
or `seed` without `--execute` first, review the plan, and then repeat the same
command with `--execute`.

#### Configure a provider

Provider flags have matching environment variables where possible. Prefer
environment variables for secrets so credentials are not saved in shell
history. For example, a RabbitMQ session can be configured as follows:

```sh
export RABBITMQ_HOST='<rabbitmq-host>'
export RABBITMQ_USERNAME='<rabbitmq-username>'
export RABBITMQ_PASSWORD='<rabbitmq-password>'
export RABBITMQ_VHOST='/'
```

Use quotes around values containing shell metacharacters. The supported provider
settings are:

| Provider | Required settings | Optional settings |
| --- | --- | --- |
| RabbitMQ | `RABBITMQ_HOST`, `RABBITMQ_USERNAME`, `RABBITMQ_PASSWORD` | `RABBITMQ_VHOST`, `RABBITMQ_CA_CERT_FILE` |
| Kafka | `KAFKA_BROKER` | `KAFKA_GROUP_ID` and `KAFKA_USERNAME`, `KAFKA_PASSWORD`, `KAFKA_MECHANISM`, `KAFKA_SECURITY_PROTOCOL` for SASL |
| Azure Event Hubs | `AZURE_EVENTHUB_CONNECTION_STRING` and an existing, dedicated `KAFKA_GROUP_ID` | `AZURE_EVENTHUB_NAMESPACE` |
| SQS | `AWS_REGION` and the standard AWS credential chain | `SQS_ENDPOINT`, `SQS_SESSION_TOKEN`, `SQS_MESSAGE_GROUP_ID`, or the static credential flags |

`QUEUE_PROVIDER` and `DEAD_LETTER_QUEUE` can replace the common `--provider`
and `--dead-letter` flags. Command-line flags remain useful when operating
multiple queues from the same shell.

#### Dead-letter envelope

Provider-independent messages use the `uug.ai/dead-letter/v1` envelope:

```json
{
  "schema": "uug.ai/dead-letter/v1",
  "payload": "<base64-encoded original message>",
  "deadLetter": {
    "source": "kcloud-sequence-queue",
    "destination": "dead-letter-queue",
    "replayDestination": "kcloud-event-queue",
    "service": "hub-pipeline-sequence",
    "reason": "handler_error",
    "attempts": 1,
    "timestamp": "2026-09-17T12:56:43Z"
  }
}
```

The payload is base64 encoded by JSON so any original byte sequence can be
preserved. Replay publishes the decoded original payload, not the envelope.
Optional metadata records where and why the message was parked and allows
provider-neutral inspection and routing. Messages written before envelopes were
introduced are reported as `Legacy/unknown`; they can still be replayed with an
explicit `--destination`.

#### Inspect the queue

Inspect up to 100 messages:

```sh
go run . dlq inspect \
  --provider rabbitmq \
  --dead-letter dead-letter-queue \
  --limit 100
```

The report groups envelope messages by their recorded source and shows the
oldest and newest dead-letter timestamps in each group. `Scanned` is the number
read during this bounded operation, `TOTAL` is the number matching an optional
`--source` filter, and `Legacy/unknown` counts raw messages without recognized
dead-letter metadata.

To inspect only sequence failures:

```sh
go run . dlq inspect \
  --provider rabbitmq \
  --dead-letter dead-letter-queue \
  --source kcloud-sequence-queue \
  --limit 100
```

Inspection never publishes or settles messages.

#### Replay messages unchanged

Use `replay` when the original payload is still valid and needs no pipeline
repair. First run a dry run:

```sh
go run . dlq replay \
  --provider rabbitmq \
  --dead-letter dead-letter-queue \
  --source kcloud-monitor-queue \
  --limit 100
```

The dry run prints the planned count for each replay destination and finishes
with `No messages were moved`. Execute the reviewed plan by adding
`--execute`:

```sh
go run . dlq replay \
  --provider rabbitmq \
  --dead-letter dead-letter-queue \
  --source kcloud-monitor-queue \
  --limit 100 \
  --execute
```

The destination is selected in this order:

1. `--destination`, when explicitly provided by the operator.
2. The envelope's recorded `replayDestination`.
3. The envelope's recorded source, for older envelopes.

Legacy raw messages have no routing metadata and therefore require
`--destination`. A destination override is also useful when intentionally
routing older messages through a new entry point:

```sh
go run . dlq replay \
  --provider sqs \
  --dead-letter dead-letter-queue \
  --destination kcloud-monitor-queue \
  --limit 100 \
  --execute
```

Replay refuses to publish to the configured dead-letter destination. It
publishes each message before settling its dead-letter copy, so a publish
failure retains the source message. Kafka and Azure Event Hubs do not allow an
executed replay with `--source` because their offsets must be committed
contiguously; an unfiltered executed replay or a filtered dry run is supported.

#### Recover Hub pipeline events

Use `recover` instead of `replay` for Hub pipeline events that may contain
expired persistent-recording URLs or payload fields that are unsafe for the
deployed downstream versions. Recovery resumes the event at its current
`events[0]` stage and sends it through the event router; it does not rerun
stages already removed from `events`.

The router destination is mandatory. The following example scans sequence dead
letters and plans recovery in batches of 10:

```sh
go run . dlq recover \
  --provider rabbitmq \
  --dead-letter dead-letter-queue \
  --source kcloud-sequence-queue \
  --destination kcloud-event-queue \
  --limit 100 \
  --batch-size 10 \
  --batch-delay 2s \
  --timeout 1m \
  --legacy-user-ownership
```

Without `--execute`, recovery:

- validates every candidate and reports its current stage;
- reports recoverable candidates, on-demand bypasses, planned audit
  sanitizations, and planned historical tail suppressions;
- groups rejected messages by an `UNRECOVERABLE REASON`; and
- makes no Vault requests and moves no messages.

For an executed recovery containing persistent recordings, configure Vault and
repeat the reviewed command with `--execute`:

```sh
export KERBEROS_STORAGE_URI='https://<vault-host>/api'
export KERBEROS_STORAGE_ACCESS_KEY='<vault-access-key>'
export KERBEROS_STORAGE_SECRET='<vault-secret>'
export KERBEROS_STORAGE_PROVIDER='<fallback-provider>'

go run . dlq recover \
  --provider rabbitmq \
  --dead-letter dead-letter-queue \
  --source kcloud-sequence-queue \
  --destination kcloud-event-queue \
  --limit 100 \
  --batch-size 10 \
  --batch-delay 2s \
  --timeout 1m \
  --legacy-user-ownership \
  --execute
```

`--limit` bounds the whole run. `--batch-size` controls how many messages are
validated, refreshed, and published together. `--batch-delay` is applied
between executed batches, and `--timeout` applies separately to each batch.
If a later batch fails, earlier successful batches remain completed; the failed
batch is not published and its counters are not reported as completed work.

##### Drop selected current stages

Use `--drop` to remove validated pipeline messages whose current `events[0]`
stage exactly matches one of the comma-separated stage names. A dry run is
still the default:

```sh
go run . dlq recover \
  --provider rabbitmq \
  --dead-letter dead-letter-queue \
  --destination kcloud-event-queue \
  --limit 10000 \
  --batch-size 100 \
  --drop notification,throttler
```

Review `Planned drops` and the current-stage table, then repeat the command with
`--execute` to settle those messages permanently. Dropped messages are not sent
to Vault or published to the pipeline router. Messages at other current stages
continue through normal recovery, so they may still require Vault credentials.
The filter does not match a stage merely because it appears later in `events`.

Dropping is destructive and irreversible. Pause new producers or otherwise
isolate the DLQ during a broad cleanup so newly arriving failures are not
discarded accidentally. `--drop` cannot be combined with
`--allow-historical-tail`.

##### Debug individual recovery messages

Add `--debug` to print one redacted JSON object for each matched message. Debug
records are written to standard output immediately before the normal recovery
summary; the CLI does not create an output file. This is useful for inspecting
the next eligible message or preparing a one-message canary:

```sh
go run . dlq recover \
  --provider rabbitmq \
  --dead-letter dead-letter-queue \
  --destination kcloud-event-queue \
  --limit 1 \
  --batch-size 1 \
  --legacy-user-ownership \
  --debug
```

This command remains a dry run because it does not include `--execute`. It does
not contact Vault, publish, or settle the message. Repeat the reviewed command
with `--execute` to perform the canary.

Each debug record includes:

- `messageId`: the provider's identifier for the fetched DLQ message;
- `legacy`: whether the DLQ entry is a raw message without a recognized
  `uug.ai/dead-letter/v1` envelope; it does not describe the pipeline payload
  version;
- `payload`: an allowlisted, redacted view of the original pipeline payload;
- `recovery.mode`: `dry-run` or `execute`;
- `recovery.status`: `planned` when recovery validation succeeded,
  `drop-planned` when the current stage matches `--drop`, or `retained` when
  validation rejected the message;
- `recovery.reason`: the categorized validation reason for a retained message;
  and
- the destination, current/resulting stages, signed URL action, and planned
  audit or historical-tail transformations for a valid candidate.

For example, a message that cannot safely pass through workers using legacy
user ownership is reported without being moved:

```json
{
  "type": "dlq-recovery-debug",
  "messageId": "1",
  "legacy": false,
  "payload": {
    "events": ["sequence", "analysis", "throttler", "notification"],
    "traceId": "61589a01b4308daf54a0ed1df4897748",
    "redaction": "sensitive, personal, and unbounded fields omitted"
  },
  "recovery": {
    "mode": "dry-run",
    "status": "retained",
    "reason": "legacy-owner-conflict",
    "destination": "kcloud-event-queue",
    "auditSanitization": false,
    "historicalTailSuppression": false
  }
}
```

A `planned` status means that the message passed local recovery validation. It
does not mean that Vault refresh, publication, or downstream processing has
completed. In execute mode, the record is written before the batch requests
Vault URLs or publishes to the replay destination.

Debug output deliberately omits or redacts credentials, user contact details,
signed URLs, byte-range data, device cloud keys, and unknown fields. It is not
a raw payload backup and should still be handled as operationally sensitive
because file names, device identifiers, and ownership identifiers remain
visible.

Debug mode does not pause for operator confirmation, change settlement
behavior, or verify that downstream processing completed. It is an observability
option, not an interactive probe. If writing the debug record fails, the batch
stops before its Vault request or replay publish and its DLQ messages remain
retained.

##### URL refresh behavior

For `request == "persist"`, each executed batch calls Vault's
`POST /api/storage/bulk` endpoint and replaces only `payload.signedUrl` plus any
required safety normalization. Storage provider selection uses the event's
`source`, then its `provider`, then `KERBEROS_STORAGE_PROVIDER`. Unknown JSON
fields are preserved.

For `request == "ondemand"`, recovery does not contact Vault because the
existing URL belongs to the on-demand flow. The payload is replayed byte for
byte when no safety normalization is needed. An on-demand-only execution can
omit all Vault settings. If a persistent candidate is encountered without
Vault settings, that batch stops before publication.

`KERBEROS_STORAGE_URI`, `KERBEROS_STORAGE_ACCESS_KEY`, and
`KERBEROS_STORAGE_SECRET` must be provided together. Equivalent
`--vault-uri`, `--vault-access-key`, and `--vault-secret` flags are available.
Vault must use HTTPS. Plain HTTP is accepted only for loopback development or
with the explicit `--vault-allow-insecure-http` override. Redirects, incomplete
bulk responses, invalid URLs, and oversized responses fail closed before
publishing the affected batch. Transport errors do not print the Vault
endpoint.

##### Pipeline safety behavior

Recovery applies the following checks before publishing:

- Every stage name is validated, including messages that would otherwise reach
  older workers that assume `events[1:]` exists.
- The embedded `monitorStage.user.audit` snapshot is removed. Model generations
  disagree on its shape, and resumed stages do not use it.
- Embedded storage URLs and existing on-demand signed URLs must be valid HTTP
  or HTTPS URLs.
- Malformed, unsupported, or conflicting messages remain in the dead-letter
  queue while other valid messages continue.
- Existing non-empty canonical `organisationId` and `projectId` values are
  never synthesized, removed, or overwritten.

Recordings older than `--historical-tail-max-age` (15 minutes by default)
resume only through stages before `throttler` and `notification`. This prevents
stale monitor snapshots from regressing throttle state and avoids expired
notifications. A message whose current stage is already `throttler` or
`notification` is retained. `--allow-historical-tail` disables this protection
and should be used only after explicitly accepting those downstream effects.

##### Legacy ownership compatibility

Some older sequence and analysis workers ignore canonical monitor ownership and
scope persistence from `monitorStage.user.id`. Add
`--legacy-user-ownership` whenever those versions are deployed.

Known canonical-aware releases begin with sequence `v1.6.27` and analysis
`v1.8.7`. Deployments containing older versions of either worker should use the
legacy compatibility flag.

With this flag, an event is compatible only when every existing canonical
ownership field agrees with the stable user/owner ID. Missing canonical fields
remain compatible with the legacy default-project interpretation:

```text
organisationId = projectId = monitorStage.user.id
```

An event with an existing non-default canonical project cannot be represented
by that legacy model without changing its ownership. Recovery reports it as
`legacy-owner-conflict` and retains it. Do not remove the flag merely to force
replay, replace the canonical project with the user ID, or replace the user ID
with the project ID. Upgrade or backport canonical ownership handling in the
downstream workers before recovering such messages.

Canonical-aware downstream versions should preserve existing canonical fields
and use the stable owner ID only as a fallback when those fields are absent.
They do not require `--legacy-user-ownership`.

##### Read the recovery report

| Field | Meaning |
| --- | --- |
| `Scanned` | Messages read from the bounded dead-letter scan. |
| `Matched` | Messages matching the optional source filter. |
| `Planned` | Valid transformations that would be, or were, published. |
| `Planned drops` | Valid messages whose current stage matched `--drop`. |
| `Recovery candidates` | Valid pipeline messages considered for recovery. |
| `Legacy user audit sanitizations` | Embedded audit snapshots removed. |
| `Historical tail suppressions` | Events whose unsafe tail stages were removed. |
| `URL refresh bypassed` | Exact on-demand requests that kept their existing URL. |
| `URLs refreshed` | Persistent event URLs actually refreshed; always zero in a dry run. |
| `Unrecoverable` | Messages retained because validation failed; see the reason table above it. |
| `Replayed` | Messages successfully published and settled; always zero in a dry run. |
| `Dropped` | Messages settled without publication; always zero in a dry run. |
| `Retained` | Messages left in the dead-letter queue, including all messages in a dry run. |
| `Legacy/unknown` | Messages without a recognized dead-letter envelope. |
| `Unroutable` | Messages for which no safe replay destination was available. |

Each provider holds retained settlement metadata for the entire bounded
operation so a message is scanned at most once. Choose `--limit` as both a work
and memory safety bound. Kafka additionally retains messages after a skipped
message in the same partition because committing a later offset would also
commit the skipped message; other partitions continue.

#### Seed synthetic messages

Use `seed` only with non-production queues. First review the dry run:

```sh
go run . dlq seed \
  --provider rabbitmq \
  --dead-letter test-dead-letter-queue \
  --sources test-monitor-queue,test-analysis-queue \
  --count 10
```

Then add `--execute` to publish the synthetic envelopes:

```sh
go run . dlq seed \
  --provider rabbitmq \
  --dead-letter test-dead-letter-queue \
  --sources test-monitor-queue,test-analysis-queue \
  --count 10 \
  --execute
```

Synthetic payloads contain only a sequence number and source name. Replaying
them publishes those payloads to their recorded source destinations.

Run `go run . dlq inspect --help`, `go run . dlq replay --help`,
`go run . dlq recover --help`, or `go run . dlq seed --help` for the complete
flag reference.

### Organisation identity bootstrap

Run the Phase 3 identity migration in order: `owners`, `sub-users`, then the
read-only `verify` stage. Start each mutating stage in `dry-run`; existing
non-zero selections are preserved.

```sh
go run . -action organisations-bootstrap \
         -stage owners \
         -mode dry-run \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -legacy-org-policy report \
         -report-file organisations-bootstrap-owners.json
```

Repeat with `-stage sub-users` only after the owner stage verifies green, then
run `-stage verify -mode dry-run`. Scope canaries with either `-username` or
`-organisation-id`; those flags are mutually exclusive. Exit codes are `0` for
a green run, `2` for identity conflicts or failed verification, `1` for an
operational failure, and `64` for invalid or unsafe arguments.

Live owner and sub-user runs require the canonical organisation and membership
indexes. They acquire a stage/scope-specific lease in `migration_checkpoints`,
advance only after a complete tenant verifies, and support `-resume` or
`-restart`. Live writes are limited to `organisation`, `organisation_users`,
missing `users.organisationId` values, and the checkpoint. The destructive
`archive-delete` policy remains disabled until guarded archive/reference checks
are implemented.

### Legacy domains to organisation slugs

On multi-tenant deployments a legacy login domain (`users.domain`) is the
tenant: the sign-in page takes it from the subdomain or its Domain field. The
organisation now is the tenant, and its `slug` is its sign-in name (RBAC spec
4.16), so `organisations-domain-slugs` copies a domain to the slug of the
organisation that uses it. `users.domain` is never changed: password sign-in
keeps using it.

A domain (compared without case) is copied only when exactly one organisation
uses it (its master accounts and their sub-accounts), it is a valid, unreserved
slug, that organisation has a document and no slug, and no other organisation
holds the slug. Everything else is reported:

| Outcome | Meaning |
|---|---|
| `copy` | copied (`live`) or would be (`dry-run`) |
| `already_set` | the organisation's slug is the domain already |
| `shared` | several organisations use it; an operator names one |
| `invalid`, `reserved` | not usable as a slug |
| `no_organisation` | the organisation is created at the first sign-in; run again later |
| `has_other_slug` | the organisation chose another slug |
| `taken` | another organisation holds the slug |
| `ambiguous_owner` | the master owns several organisations, none with its id |

```sh
go run . -action organisations-domain-slugs \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -mode dry-run \
         -report-file domain-slugs.json
```

Give a shared domain to one of the organisations using it (the master account
id the report lists):

```sh
go run . -action organisations-domain-slugs ... -mode live \
         -domain uat -organisation-id <master account id>
```

The write sets the slug only while the organisation has none; a slug taken
meanwhile is an error in the report, never an overwrite. Reruns are safe.

### Organisation ownership backfill

This action currently implements the read-only Phase 3e/Phase 4 preflight. It
inventories canonical tenant presence, BSON types, legacy candidate coverage,
and current indexes for registered adapters. The `subscriptions` adapter also
resolves canonical-missing rows through persisted user/master identity, reports
bounded ownership conflicts and proposed writes, inventories observed document
shapes, and verifies required index key order. Live writes, checkpoint writes,
resume/restart, and index creation remain disabled until Phase 4.

```sh
go run . -action organisations-backfill \
         -mode dry-run \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collection sites \
         -adapter-version v1 \
         -report-file organisations-backfill-sites.json
```

Use `-all` instead of `-collection` to inspect every ready adapter. The command
exits `0` when preflight passes, `2` for invalid canonical tenant data, `1` for
operational failures, and `64` for unsafe or invalid arguments.

Subscriptions support an organisation-scoped read-only canary. The scope
includes canonical rows for the organisation and canonical-missing rows whose
legacy payer resolves to that organisation; it does not assume
`user_id == organisation_id`.

```sh
go run . -action organisations-backfill \
         -mode dry-run \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collection subscriptions \
         -adapter-version v1 \
         -organisation-id <organisation-object-id> \
         -report-file organisations-backfill-subscriptions.json
```

The subscription rollout index contracts are versioned in
`indexes/migration-hub-subscription-ownership-21-08-2026.txt`. Audit them before
the backfill with:

```sh
go run . -action check-indexes \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collections subscriptions \
         -mode dry-run \
         -index-version migration-hub-subscription-ownership-21-08-2026
```

Project-scoped marker timeline reads use a stable
`{startTimestamp: -1, _id: -1}` order. The marker ownership index set includes
that order after the organisation, project, and device equality fields so a
limited device timeline does not require a blocking sort. Audit the marker
contracts before installing missing indexes:

```sh
go run . -action check-indexes \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collections markers \
         -mode dry-run \
         -index-version migration-hub-marker-ownership-27-08-2026
```

Marker category options for a time range split the overlap predicate into a
bounded `startTimestamp` branch and a long-marker branch selected by
`duration`. Install the supporting
`{organisationId, projectId, duration, startTimestamp}` index **before**
deploying the Hub API that issues the split query; without it the long-marker
branch scans the tenant's marker history:

```sh
go run . -action check-indexes \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collections markers \
         -mode dry-run \
         -index-version migration-hub-marker-category-options-04-10-2026
```

Timeline marker ranges are read by `organisationId` and sorted by
`{start: 1, _id: 1}`, then filtered by device, project, and range end. The
`{organisationId, start, _id, deviceKey, projectId, end}` index on
`marker_option_ranges` serves that order without a blocking sort:

```sh
go run . -action check-indexes \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collections marker_option_ranges \
         -mode dry-run \
         -index-version migration-hub-marker-option-ranges-timeline-05-10-2026
```

Marker, tag, and event option filters for a time range run
`distinct("value")` over `{organisationId, projectId: {$in: [project, null]},
start: {$lte: rangeEnd}, end: {$gte: rangeStart}}`. Indexes that lead with
`start` can only bound `start <= rangeEnd`, which is the tenant's entire
history. Leading with `end` bounds the scan to ranges that end inside or after
the window, so a recent window reads a handful of keys. Hub API also builds this index in the background at
startup (`database.EnsureHotPathIndexes`); use the contract to verify it or to
build it ahead of a deploy:

```sh
go run . -action check-indexes \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collections marker_option_ranges,marker_tag_option_ranges,marker_event_option_ranges \
         -mode dry-run \
         -index-version migration-hub-marker-option-values-in-range-05-10-2026
```

RBAC teams and role assignments (models#315, #316) need their uniqueness
rules in the database, not only in the writers:

- `teams`: one name per organisation, ignoring case (a `collation: { locale:
  'en', strength: 2 }` unique index), and at most one team per identity
  provider group (unique, partial on `source: 'identityProvider'`);
- `team_members`: a user is in a team once; `{organisationId, userId}` finds
  a member's teams on every request;
- `role_assignments`: one assignment per principal, role and project
  (organisation-level assignments have no project, so one per principal and
  role); the same index serves the per-request lookup by principal. The
  project and role indexes serve the access pages and role usage.

Index files may declare `collation: { locale, strength }`; the checker
creates the index with it and compares locale and strength (strength
defaults to 3, as in Mongo). Create these before the writers ship:

```sh
go run . -action check-indexes \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collections teams,team_members,role_assignments \
         -mode dry-run \
         -index-version migration-hub-rbac-teams-05-11-2026
```

Roles and invitations of organisations in `rbac` mode (hub-api
`/organisation-roles`, `/invitations`) need these as well:

- `organisation_roles`: one custom role name per organisation, ignoring case
  (a `collation: { locale: 'en', strength: 2 }` unique index, partial on
  `kind: 'custom'`). Built-in role copies are outside it: they are identified
  by their key and need not store a name, and hub-api refuses a custom role
  that takes a built-in role's name.
- `organisation_invitations`: the token hash finds an invitation and is
  unique; `{organisationId, email, status}` serves the organisation's open
  invitations for an address and its invitation list; `{email, status}` finds
  an address's pending invitations across organisations at sign-in.

```sh
go run . -action check-indexes \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collections organisation_roles,organisation_invitations \
         -mode dry-run \
         -index-version migration-hub-rbac-roles-invitations-16-11-2026
```

Identity provider connections (RBAC 4.16) are an organisation's OpenID
Connect providers. A connection's name is unique in its organisation ignoring
case (synced teams name the connection by it). `identity_links` ties an
account to a person at a connection: one account per `{connectionId,
subject}` and one link per `{connectionId, userId}`; `{userId}` finds an
account's links. `identity_sign_ins` holds single-use sign-in codes and email
proofs; its TTL index on `expiresAt` removes them once expired. SCIM
provisioning finds a connection by its token hash (unique), keeps its people
in `identity_provider_scim_users` (unique per connection by external id and
by user name ignoring case; invitations looked up) and its groups in
`identity_provider_scim_groups` (unique per connection by external id;
display names may repeat and are looked up ignoring case; member lookups).
Create them before deploying the Hub API identity provider routes:

```sh
go run . -action check-indexes \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collections identity_provider_connections,identity_links,identity_sign_ins,identity_provider_scim_users,identity_provider_scim_groups \
         -mode dry-run \
         -index-version migration-hub-identity-providers-25-11-2026
```

Audit event exports download large ranges in parts. Each part continues from a
`{timestamp, _id}` cursor and is sorted `{timestamp: -1, _id: -1}` within one
organisation, so ties on the same millisecond keep a stable order. The
`{schemaVersion, organisationId, timestamp, _id}` index serves that sort
without an in-memory sort; it also covers every query the older
`audit_event_v1_org_timestamp` prefix serves. Create it before deploying the
Hub API part export:

```sh
go run . -action check-indexes \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collections audit_events \
         -mode dry-run \
         -index-version migration-hub-audit-export-cursor-02-11-2026
```

Notification group and site lookups match a device inside each ownership arm:
`{organisationId, projectId, devices}` for canonical documents and
`{user_id, organisationId: {$in: [null, ""]}, projectId, devices}` for legacy
documents. Every `$or` arm needs an index or MongoDB scans the collection, so
`groups` and `sites` both declare one index per arm. The leading
`{organisationId, projectId}` and `{user_id, projectId}` prefixes also satisfy
the project-list contracts reported by `organisations-backfill`:

```sh
go run . -action check-indexes \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collections groups,sites \
         -mode dry-run \
         -index-version migration-hub-group-site-device-lookup-05-10-2026
```

Workflow camera-group resolution (hub-workflows) finds a device's groups in
three scoped lookups: groups by `devices` and sites by `devices` (covered
above), sites by `groups` (sites listing one of the device's groups), and site
groups by `sites`. The last two declare one index per ownership arm, like the
device lookups:

```sh
go run . -action check-indexes \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collections groups,sites \
         -mode dry-run \
         -index-version migration-hub-workflow-device-groups-08-10-2026
```

Project-scoped notification channels (`channels`, see
`specs/organisations/project-channels-migration.md` in the monorepo) list by
`{organisationId, projectId}`. Channels migrated from `users.channels` and from
custom-alert overrides carry a `source` and a `legacyKey`; the Hub API legacy
write-through and the migration backfill both upsert on
`{organisationId, source, legacyKey}`, so that key is unique. The index is
partial on `source` because channels created through the channel API have
none. Create it before the write-through is deployed, otherwise two concurrent
upserts can insert duplicate legacy channels:

```sh
go run . -action check-indexes \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collections channels \
         -mode dry-run \
         -index-version migration-hub-channels-20-10-2026
```

The Recordings page checks whether the current filter contains any recording
that can be forwarded on demand: a bounded media count (limit 1) with
`forwardable: true`, which matches `storageSolution: "metadata"` plus a source
Vault and source recording ID. Most organisations have no metadata-only
recordings, and then a full index would walk every recording in the filtered
window to answer "none". `media_forwardable_start_id` only holds metadata-only
recordings (partial on `storageSolution: "metadata"`), so that answer is a
near-empty index scan. `storageSolution` is part of the key so the checker,
which compares key signatures only, does not mistake it for the existing
`{organisationId, projectId, startTimestamp, _id}` index:

```sh
go run . -action check-indexes \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collections media \
         -mode dry-run \
         -index-version migration-hub-media-forwardable-26-10-2026
```

Device list scopes are an `$or` of `{organisationId, projectId}` and
`{user_id, organisationId: {$in: [null, ""]}, projectId}`. Canonical devices
keep their organisation in `user_id`, so with only `{user_id: 1}` the legacy
arm fetches every canonical device a second time before rejecting it. The
`{user_id, organisationId, projectId, key}` index bounds that arm in the index
and halves the documents a device list examines; it also makes `{user_id: 1}`
a redundant prefix. Hub API also builds this index in the background at
startup (`database.EnsureHotPathIndexes`); use the contract to verify it or to
build it ahead of a deploy:

```sh
go run . -action check-indexes \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collections devices \
         -mode dry-run \
         -index-version migration-hub-device-legacy-arm-05-10-2026
```

Access tokens use canonical string `organisationId`, then resolve legacy
creator `userId` through the persisted user's stable `user_id` parent or own
`_id`. Mutable user organisation selection is never ownership evidence.
Missing `projectId` resolves to the organisation's deterministic default;
explicit projects must belong to that organisation. Token credentials, scopes,
expiration, and audit provenance are preserved. The read-only report includes
optional normalization writes, observed shapes, conflicts, and ordered
`{organisationId, projectId, _id}`, `{userId, projectId, _id}`, and `{_id}`
index contracts. Runtime requires Hub API v1.9.63 or later.

Use `-organisation-id` with `-collection tokens` for a scoped canary. The
canary includes canonical tokens and canonical-missing tokens whose stable
creator identity resolves to that organisation.

```sh
go run . -action organisations-backfill \
         -mode dry-run \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collection tokens \
         -adapter-version v1 \
         -organisation-id <organisation-object-id> \
         -report-file organisations-backfill-tokens-canary.json
```

Alerts use canonical `organisationId`, then `master_user_id`, then `user_id`
only when every higher-precedence field is absent. Their read-only resolver and
index contracts can be audited with:

```sh
go run . -action organisations-backfill \
         -mode dry-run \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collection alerts \
         -adapter-version v1 \
         -report-file organisations-backfill-alerts.json

go run . -action check-indexes \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collections alerts \
         -mode dry-run \
         -index-version migration-hub-alert-ownership-21-08-2026
```

Workflows and workflow runs have separate project-scoped resolvers. Definitions
use canonical `organisationId`, then `organisation_id`, then stable creator
`user_id` only when both organisation fields are absent. Runs use canonical
`organisationId`, then legacy tenant `userid`; accidental `user_id` is inventoried
but never becomes ownership. Explicit projects must belong to the resolved
organisation. Runs also validate case/media source ownership and database
workflow ownership when those relationships can be resolved; a missing config
workflow definition is not a conflict.

Workflow-run project stamping starts at hub-workflows v1.0.25. The complete
reader floor is Hub API PR 557, hub-workflows PR 61, and Hub Cleanup PR 44.
The run adapter reports the active project-scoped status query plus canonical,
legacy, and global recording/start retention indexes; obsolete grouping indexes
are no longer part of the contract. Audit the ordered definition and run index
families with:

```sh
go run . -action check-indexes \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collections workflows,workflow_runs \
         -mode dry-run \
         -index-version migration-hub-workflow-ownership-26-08-2026
```

Analysis and detections are also project scoped. Analysis resolves canonical
`organisationId`, then legacy tenant `userid`, then `user_id`; missing projects
belong to the resolved organisation's deterministic default project. Detection
ownership is derived from the matching analysis document by recording `key`,
and persisted canonical ownership is checked against that trusted source. A
missing source or ownership mismatch is a conflict rather than guessed from
workflow, device, or actor fields. The detection writer floor includes Hub
Pipeline Analysis PR 95, which keeps legacy tolerance limited to the default
project while requiring exact non-default project matches.

```sh
go run . -action check-indexes \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collections analysis,detections \
         -mode dry-run \
         -index-version migration-hub-analysis-detection-ownership-27-08-2026
```

The `notifications` collection contains two unrelated shapes. Personal mailbox
envelopes have `{user_id, data: [...]}` and are counted but excluded from tenant
normalization. Flat notification events are project scoped and resolve canonical
`organisationId`, then `alert_master_user`, then the persisted recipient
`userid` through its stable primary owner. `alert_user`, email, and message data
remain provenance or payload and never become ownership candidates. Unknown
shapes block an unscoped audit rather than being guessed.

```sh
go run . -action organisations-backfill \
         -mode dry-run \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collection notifications \
         -adapter-version v1 \
         -report-file organisations-backfill-notifications.json

go run . -action check-indexes \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -collections notifications \
         -mode dry-run \
         -index-version migration-hub-notification-ownership-02-09-2026
```

The notification statistics endpoint counts total and unread events through
canonical and legacy ownership branches. Install its covering index before
deploying the corresponding Hub API:

```sh
go run . -action check-indexes \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database Kerberos \
         -collections notifications \
         -mode live \
         -index-version migration-hub-notification-statistics-06-10-2026
```

The analysis pipeline copies every recording's thumbnail and sprite onto the
case (`tasks`) that holds it, matched by `media.metadata.key` inside the
owner's scope. `tasks` only had owner + date indexes, so each copy walked the
organisation's tasks (800 ms per recording in production). One index per
ownership arm bounds that to the recording's own key:

```sh
go run . -action check-indexes \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database Kerberos \
         -collections tasks \
         -mode live \
         -index-version migration-hub-tasks-media-key-15-12-2026
```

`channels` is embedded configuration rather than a standalone collection,
`settings` is platform-global, and the deprecated `sequences` collection is no
longer written. They are explicit exclusions from organisation backfill rather
than incomplete adapters.

`audit_events` requires canonical BSON ObjectID `organisationId` and treats
`actorId` only as provenance. Organisation, membership, role, subscription,
and user actions remain organisation-only. Case, workflow, device, media, and
notification actions resolve project context from their authoritative target;
notification events may resolve through their referenced media source. Missing
or deleted targets, unknown action/target combinations, malformed metadata, and
target/source ownership disagreements are conflicts. A valid agreeing
`metadata.projectId` is evidence only. The report proposes only optional
`projectId` writes and never proposes organisation ownership from an actor.

The adapter reports BSON field types/shapes and exact ordered coverage for
`{organisationId,timestamp:-1}`, `{organisationId,actorId,timestamp:-1}`,
`{organisationId,targetType,targetId,timestamp:-1}`, and
`{organisationId,projectId,timestamp:-1}`.

### Index snapshots

`indexes/hub-19-10-2026.txt` is the full Hub database index set: the
16-09-2026 snapshot, every `migration-hub-*` contract since August, and the
indexes Hub API and Hub Cleanup build at runtime. Where the service code
supersedes a contract (unique `detections` run key, partial legacy
`workflow_runs` retention indexes, device-scoped `live_segments`), the snapshot
follows the code; `check-indexes_snapshot_test.go` lists those exceptions and
fails when a new contract is not added to the snapshot.
`indexes/storage-19-10-2026.txt` is the same for the Vault storage database.

```sh
go run . -action check-indexes \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database Kerberos \
         -collections "" \
         -mode dry-run \
         -index-version hub-19-10-2026
```

Use `-mongodb-destination-database KerberosStorage -index-version
storage-19-10-2026` for the storage database.

`indexes/production-<date>.txt` pins the Hub index set of one production
release: the indexes its service versions need, without indexes added to later
Hub snapshots. Run a production check with the release's file,
for example `-index-version production-2026-12-18`: the 335 indexes of
`hub-19-10-2026`, which is the `production-2026-11-18` set plus
RBAC (teams, role assignments, organisation roles and invitations), identity
providers and SCIM, the export task indexes for superseded zips and
pending edge Vault forwards, and the partial `case_media_archive_pending`
index the case archive sweep reads (rows still to be copied into their
case folder).
`check-indexes_release_test.go` lists the migration contracts each release file
must contain and the collections it must leave out.

A production file covers only the Hub database. Check the Vault storage
database of the same deployment with `storage-19-10-2026` as well, in
particular when Vault runs without `MONGODB_INDEXES_ENABLED=true` and so
creates no indexes itself. From Vault v1.7.27, every sign and delete request
looks the file up by `filename` in `media` (also with the default
`VAULT_STORAGE_AUTHZ=log`). Without an index that starts with `filename`
(`media_filename_idx` or `filename_1_provider_1`), each of those requests scans
the collection. To check only `media`:

```sh
go run . -action check-indexes \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database KerberosStorage \
         -collections media \
         -mode dry-run \
         -index-version storage-19-10-2026
```

### Vault to Hub Migration

This tool migrates data from a Vault database to a Hub database.

#### Flow (how media is selected and routed)

- **Missing sequence**: Vault media that is not present in any Hub sequence is sent through the standard pipeline (`monitor,sequence,...`) using the configured `-pipeline` stages.
- **Sequence present**: If a Hub sequence entry exists for a media item, it will be considered for **analysis-only** migration when `analysis` is included in `-pipeline`.
- **Analysis selection rules (analysis-only path)**:
  - If `analysis_id` is empty on the sequence image, the item is queued for analysis.
  - If `analysis_id` is present but the analysis document is missing, the item is queued for analysis.
  - If `analysis_id` is present and the analysis exists, the item is skipped.
  - If `-operation-count` is set and the analysis exists but has fewer `resolvedoperations` than the threshold, the analysis is deleted and the item is queued for analysis.
  - If no `analysis_id` exists but an analysis exists for the same media key, the item is skipped unless `-operation-count` is set and the resolved count is below the threshold (then it is deleted and reprocessed).

Notes:
- The analysis-only path assumes a valid `-vault-url` so thumbnail/dominantcolor/sprite workers can fetch the media.
- The analysis-only path skips monitor/sequence side effects (activity counters, sequence creation).

#### Command Line Arguments

- `-action`: The action to take (required). For migration, use `vault-to-hub-migration`.
- `-mongodb-uri`: The MongoDB URI (optional if host and port are provided).
- `-mongodb-host`: The MongoDB host (optional if URI is provided).
- `-mongodb-port`: The MongoDB port (optional if URI is provided).
- `-mongodb-source-database`: The source database name (required).
- `-mongodb-destination-database`: The destination database name (required).
- `-mongodb-database-credentials`: The database credentials (optional).
- `-mongodb-username`: The MongoDB username (optional).
- `-mongodb-password`: The MongoDB password (optional).
- `-username`: The username to filter data (required).
- `-queue`: The integration used to transfer events to the hub pipeline.
- `-vault-url`: Optional Vault API URL override (e.g. `https://vault.example.com/api`).
- `-start-timestamp`: The start timestamp for filtering data (required).
- `-end-timestamp`: The end timestamp for filtering data (required).
- `-timezone`: The timezone for converting timestamps (optional, default is `UTC`).
- `-pipeline`: The pipeline to execute (optional, default is `monitor,sequence`).
- `-operation-count`: Minimum resolved operations required to keep an existing analysis. If provided, analyses below this count are deleted and reprocessed (analysis-only path). Set to `0` to disable.
- `-batch-size`: The size of each batch (optional, default is `10`).
- `-batch-delay`: The delay between batches in milliseconds (optional, default is `1000`).
- `-mode`: You can choose to run a `dry-run` or `live`.

#### Example

To run the Vault to Hub migration, use the following command:

```sh
go run main.go -action vault-to-hub-migration \
               -mongodb-uri "mongodb+srv://<username>:<password>@<host>/<database>?retryWrites=true&w=majority&appName=<appName>" \
               -mongodb-source-database=<sourceDatabase> \
               -mongodb-destination-database=<destinationDatabase> \
               -queue <rabbitmq-integration> \
               -vault-url https://vault.kerberos.io/api \
               -username <username> \
               -start-timestamp <startTimestamp> \
               -end-timestamp <endTimestamp> \
               -timezone <timezone> \
               -pipeline 'monitor,sequence,analysis' \
               -operation-count 3 \
               -mode dry-run \
               -batch-size 100 \
               -batch-delay 1000
```

#### Output

            _    _ _    _  _____     _____ _ _
            | |  | | |  | |/ ____|   / ____(_) |
            | |  | | |  | | |  __   | |     _| |
            | |  | | |  | | | |_ |  | |    | | |
            | |__| | |__| | |__| |  | |____| | |
            \____/ \____/ \_____|   \_____|_|_|


      Starting Vault to Hub migration...
      2024/12/12 09:37:39 ====================================
      2024/12/12 09:37:39 Configuration:
      2024/12/12 09:37:39   MongoDB URI: mongodb+srv://xxxx
      2024/12/12 09:37:39   MongoDB Host:
      2024/12/12 09:37:39   MongoDB Port:
      2024/12/12 09:37:39   MongoDB Source Database: KerberosStorage
      2024/12/12 09:37:39   MongoDB Destination Database: Kerberos
      2024/12/12 09:37:39   MongoDB Database Credentials:
      2024/12/12 09:37:39   MongoDB Username:
      2024/12/12 09:37:39   MongoDB Password: ************
      2024/12/12 09:37:39   Queue: rabbitmq-xxxx
      2024/12/12 09:37:39   Username: xxxx
      2024/12/12 09:37:39   Start Time 2024-04-01 08:47:40 +0200 CEST
      2024/12/12 09:37:39   End Time 2025-04-06 17:41:00 +0200 CEST
      2024/12/12 09:37:39   Pipeline monitor,sequence,analysis
      2024/12/12 09:37:39 ====================================

      >> Please wait while we migrate the data. Press Ctrl+C to stop the process.
      Vault to Hub: delta complete   42s [====================================================================] 100%
      Transferring media    1s [====================================================================] 100%
      2024/12/12 09:38:26
      2024/12/12 09:38:26 >>Media transferred:
      2024/12/12 09:38:26
      2024/12/12 09:38:26   +---------------------------------------------------------------------------------------+-----------------+-----------------+-------------------------------------+
      2024/12/12 09:38:26   | File Name                                                                             | File Size       | Timestamp       | Device                              |
      2024/12/12 09:38:26   +---------------------------------------------------------------------------------------+-----------------+-----------------+-------------------------------------+
      2024/12/12 09:38:26   | xxxxxxxx/1733992176_6-967003_melle-insidegarage_200-200-400-400_25819_769.mp4         | 7261430         | 1733992211      | melle-insidegarage                  |
      2024/12/12 09:38:26   | xxxxxxxx/1733991780_6-967003_melle-garage_200-200-400-400_256_769.mp4                 | 14206272        | 1733991818      | melle-garage                        |
      2024/12/12 09:38:26   | xxxxxxxx/1733991781_6-967003_melle-street_200-200-400-400_819_769.mp4                 | 3603494         | 1733991817      | melle-street                        |
      2024/12/12 09:38:26   | xxxxxxxx/1733991587_6-967003_gb-side_200-200-400-400_342_769.mp4                      | 8167534         | 1733991611      | vSQBjrhqGGOXseLoidIBFhKeJjCjTM      |
      2024/12/12 09:38:26   | xxxxxxxx/1733991547_6-967003_gb-side_200-200-400-400_883_769.mp4                      | 12197049        | 1733991586      | vSQBjrhqGGOXseLoidIBFhKeJjCjTM      |
      2024/12/12 09:38:26   | xxxxxxxx/1733991501_6-967003_gb-side_200-200-400-400_1472_769.mp4                     | 12130152        | 1733991538      | vSQBjrhqGGOXseLoidIBFhKeJjCjTM      |
      2024/12/12 09:38:26   | xxxxxxxx/1733990945_6-967003_gb-side_200-200-400-400_6547_769.mp4                     | 7097803         | 1733990966      | vSQBjrhqGGOXseLoidIBFhKeJjCjTM      |
      2024/12/12 09:38:26   | xxxxxxxx/1733990903_6-967003_gb-side_200-200-400-400_9313_769.mp4                     | 7709073         | 1733990928      | vSQBjrhqGGOXseLoidIBFhKeJjCjTM      |
      2024/12/12 09:38:26   | xxxxxxxx/1733990868_6-967003_gb-frontdoor_200-200-400-400_158_769.mp4                 | 1882747         | 1733990885      | lQtymLrehWpHkTavfcNTFgwfDMoSfg      |
      2024/12/12 09:38:26   | xxxxxxxx/1733990742_6-967003_gb-side_200-200-400-400_214198_769.mp4                   | 7015592         | 1733990765      | vSQBjrhqGGOXseLoidIBFhKeJjCjTM      |
      2024/12/12 09:38:26   | xxxxxxxx/1733990698_6-967003_gb-frontdoor_200-200-400-400_155_769.mp4                 | 1487304         | 1733990713      | lQtymLrehWpHkTavfcNTFgwfDMoSfg      |
      2024/12/12 09:38:26   | xxxxxxxx/1733990683_6-967003_gb-frontdoor_200-200-400-400_177_769.mp4                 | 1966309         | 1733990701      | lQtymLrehWpHkTavfcNTFgwfDMoSfg      |
      2024/12/12 09:38:26   | xxxxxxxx/1733990499_6-967003_gb-frontdoor_200-200-400-400_176_769.mp4                 | 3430326         | 1733990530      | lQtymLrehWpHkTavfcNTFgwfDMoSfg      |
      2024/12/12 09:38:26   | xxxxxxxx/1733990314_6-967003_gb-frontdoor_200-200-400-400_168_769.mp4                 | 3667828         | 1733990347      | lQtymLrehWpHkTavfcNTFgwfDMoSfg      |
      2024/12/12 09:38:26   | xxxxxxxx/1733990130_6-967003_gb-frontdoor_200-200-400-400_153_769.mp4                 | 3839485         | 1733990165      | lQtymLrehWpHkTavfcNTFgwfDMoSfg      |
      2024/12/12 09:38:26   | xxxxxxxx/1733989945_6-967003_gb-frontdoor_200-200-400-400_151_769.mp4                 | 3590120         | 1733989979      | lQtymLrehWpHkTavfcNTFgwfDMoSfg      |
      2024/12/12 09:38:26   | xxxxxxxx/1733989761_6-967003_gb-frontdoor_200-200-400-400_164_769.mp4                 | 3730173         | 1733989794      | lQtymLrehWpHkTavfcNTFgwfDMoSfg      |
      2024/12/12 09:38:26   | xxxxxxxx/1733989573_6-967003_gb-frontdoor_200-200-400-400_154_769.mp4                 | 3878792         | 1733989606      | lQtymLrehWpHkTavfcNTFgwfDMoSfg      |
      2024/12/12 09:38:26   | xxxxxxxx/1733989397_6-967003_gb-frontdoor_200-200-400-400_166_769.mp4                 | 3846902         | 1733989430      | lQtymLrehWpHkTavfcNTFgwfDMoSfg      |
      2024/12/12 09:38:26   | xxxxxxxx/1733989379_6-967003_gb-frontdoor_200-200-400-400_162_769.mp4                 | 2107887         | 1733989400      | lQtymLrehWpHkTavfcNTFgwfDMoSfg      |
      2024/12/12 09:38:26   +---------------------------------------------------------------------------------------+-----------------+-----------------+-------------------------------------+


### Audit legacy compatibility

This tool performs a read-only compatibility audit over legacy data, and reports missing required/recommended fields by domain.

#### Command Line Arguments

- `-action`: The action to take (required). For compatibility audit, use `audit-legacy-compat`.
- `-mongodb-uri`: The MongoDB URI (optional if host and port are provided).
- `-mongodb-host`: The MongoDB host (optional if URI is provided).
- `-mongodb-port`: The MongoDB port (optional if URI is provided).
- `-mongodb-source-database`: The source database name (required if destination database is not set).
- `-mongodb-destination-database`: The destination database name (required if source database is not set).
- `-mongodb-database-credentials`: The database credentials (optional).
- `-mongodb-username`: The MongoDB username (optional).
- `-mongodb-password`: The MongoDB password (optional).
- `-username`: Optional username used to resolve organisation scope.
- `-organisation-id`: Optional organisation/user scope ID.
- `-start-timestamp`: Optional start timestamp for time-scoped collections.
- `-end-timestamp`: Optional end timestamp for time-scoped collections.
- `-domains`: Optional comma-separated domain list. Default: `media,analysis,users,devices,groups,sites,settings`.
- `-mode`: Accepted for consistency (`dry-run`/`live`), this action is read-only.

#### Example

```sh
go run main.go -action audit-legacy-compat \
               -mode dry-run \
               -mongodb-uri "mongodb+srv://<username>:<password>@<host>/<database>?retryWrites=true&w=majority&appName=<appName>" \
               -mongodb-destination-database=<database> \
               -organisation-id <organisationId> \
               -start-timestamp <startTimestamp> \
               -end-timestamp <endTimestamp> \
               -domains media,analysis,users
```

### Migrate legacy media

This tool backfills missing fields on legacy media documents and can insert missing media docs from analysis-shaped records.

#### Command Line Arguments

- `-action`: The action to take (required). For this migration, use `migrate-legacy-media`.
- `-mongodb-uri`: The MongoDB URI (optional if host and port are provided).
- `-mongodb-host`: The MongoDB host (optional if URI is provided).
- `-mongodb-port`: The MongoDB port (optional if URI is provided).
- `-mongodb-source-database`: Source database name (optional if destination database is set).
- `-mongodb-destination-database`: Destination database name (optional if source database is set).
- `-mongodb-database-credentials`: The database credentials (optional).
- `-mongodb-username`: The MongoDB username (optional).
- `-mongodb-password`: The MongoDB password (optional).
- `-organisation-id`: Recommended. Scope migration to one organisation.
- `-username`: Optional alternative to resolve organisation scope.
- `-start-timestamp`: Recommended. Use bounded windows for safer runs.
- `-end-timestamp`: Recommended. Use bounded windows for safer runs.
- `-migration-timeout-minutes`: Optional timeout for this action (default `60`). Set to `0` to disable timeout for very large datasets.
- `-skip-matched-count`: Optional performance flag (default `true`). Skips the initial `CountDocuments` pre-scan; report will show `matchedFilter: -1`.
- `-migration-version`: Optional migration-step version selector (default `1`, latest supported). Use this to branch future media migration behavior without changing CLI shape.
- `-check-migration-indexes`: Optional. Checks required indexes for this action and reports missing/existing.
- `-apply-migration-indexes`: Optional. Creates missing required indexes for this action.
- `-mode`: `dry-run` (recommended first) or `live`.
- `-generate-default-marker-options`: Optional. When set, generate default `marker_options` with category `classification`. If `-organisation-id` is provided, it targets that single org/user id. If omitted, it targets all users in `users`. This always seeds a built-in default classification list, then adds any extra discovered classifications from scoped media/analysis data.

#### Recommended run strategy

1. Run `dry-run` first with `-organisation-id` and a bounded timestamp window.
2. Review the report (`Needs`, `Cases`, examples).
3. Run `live` with the same scope.
4. Repeat per time window until complete.

#### Example

```sh
go run main.go -action migrate-legacy-media \
               -mode dry-run \
               -mongodb-uri "mongodb+srv://<username>:<password>@<host>/<database>?retryWrites=true&w=majority&appName=<appName>" \
               -mongodb-destination-database=<database> \
               -organisation-id <organisationId> \
               -migration-version 1 \
               -migration-timeout-minutes 60 \
               -skip-matched-count=true \
               -check-migration-indexes \
               -apply-migration-indexes \
               -generate-default-marker-options \
               -start-timestamp <startTimestamp> \
               -end-timestamp <endTimestamp>
```

### Backfill device names

The v2 device model gives every device a top-level `name` (the display name
users can rename in Hub). New devices get it from their first heartbeat; this
action fills it in for existing documents in the `devices` collection and
removes the pre-release `agent.cameraName` field.

- A device whose `name` is missing, `null`, empty or whitespace gets the agent
  name: `agent.name` when it is a non-empty string, otherwise the last
  `analytics` heartbeat's `cameraname`. On a document that still has
  `agent.cameraName` and no `agent.name`, that value is the agent name. Devices
  with no agent name anywhere are left unchanged and counted as
  `skippedNoAgentName`.
- `agent.cameraName` is `$unset`. When `agent.name` is missing (or blank) and
  `agent.cameraName` is non-empty, the same update copies it to `agent.name`.
- A non-empty `name` is never overwritten. Every update repeats its
  precondition in its filter (`name` still missing/blank; `agent.name` still
  missing/blank and `agent.cameraName` unchanged), so a rename that lands
  between the scan and the write wins, and re-running the action is a no-op.
  Such raced writes are reported as `skippedConcurrentChange`.

The report printed to stdout (and optionally written to `-report-file`)
contains counts only: `scanned`, `namesToSet`, `cameraNameToRemove`,
`agentNameToCopy`, `skippedNoAgentName`, and in `live` mode a `written` block
with `namesSet`, `cameraNameRemoved`, `agentNameCopied`,
`skippedConcurrentChange` and `errors`. Names, keys and document contents are
never printed; failed writes are logged with the first 6 characters of the
device key and the error code.

#### Command Line Arguments

- `-action`: `backfill-device-names`.
- `-mode`: `dry-run` (default, counts only, no writes) or `live` (writes).
- `-mongodb-uri`, or `-mongodb-host`/`-mongodb-port`/`-mongodb-database-credentials`/`-mongodb-username`/`-mongodb-password`: MongoDB connection.
- `-mongodb-destination-database` (or `-mongodb-source-database`): Hub database name (required).
- `-device-collection`: Optional, defaults to `devices`.
- `-batch-size`: Optional, writes per bulk batch (default `500` for this action).
- `-migration-timeout-minutes`: Optional timeout (default `60`, `0` disables).
- `-report-file`: Optional path for the JSON report.

Exit codes are `0` on success, `1` for operational failures or failed writes
(re-run to retry), and `64` for invalid arguments.

#### Example

```sh
go run . -action backfill-device-names \
         -mode dry-run \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database>
```

Review the counts, then repeat with `-mode live`.

### Backfill project channels

Moves the legacy notification channels (`users.channels` and the addresses or
keys stored on custom alerts) to the project-scoped `channels` collection, and
points existing custom alerts at them through `channelIds`. It has three
stages, set with `-stage`:

1. `channels` inserts each organisation's configured providers as channels in
   its default project. Existing channels are never changed.
2. `alerts` gives each custom alert without `channelIds` the channels it sends
   through today. An alert's own address or key becomes a channel of that alert.
   An "all channels" alert gets a list, because in the new model "all" also
   covers channels made for other alerts. An alert outside the default project
   gets a copy of the provider in its own project.
3. `verify` compares where every converted alert sends with where the legacy
   path would send. It never writes. Alerts whose channels were picked in the
   alert editor are counted apart, as they may differ on purpose. An alert whose
   member picked only migrated channels, or none, cannot be told apart from a
   converted one, so it is listed as a difference to check by hand.

Owner accounts without an `organisation` document yet (before
`organisations-bootstrap`) are included: their account id is the organisation id.

An alert is only converted when its destinations stay the same, and only while
it is unchanged since it was read. Other alerts keep using the legacy path and
are listed in the report under `leftOnLegacy` and `details`. All stages can be
run again.

Custom alerts deliver through a provider the owner switched off; a project
channel that is off never delivers. `-disabled-providers` decides what happens
to such alerts: `skip` leaves them on the legacy path (default), `stop` converts
them and they no longer send there, `keep` converts them with an enabled channel
of their own.

`startsSendingWithoutNotifyAll` counts alerts using a type the legacy pipeline
only sends with `NOTIFY_ALL_CHANNEL_TYPES=true`. Project channels always send
every type, so without that setting these alerts start sending once converted.

Run `check-indexes` for the `channels` collection first: its unique index keeps
the Hub API and this action from creating the same channel twice.

#### Command Line Arguments

- `-action`: `backfill-project-channels`.
- `-stage`: `channels`, `alerts` or `verify` (required).
- `-mode`: `dry-run` (default, no writes) or `live`.
- `-disabled-providers`: `skip` (default), `stop` or `keep`.
- `-organisation-id`: Optional, only this organisation.
- `-mongodb-uri`, or the separate `-mongodb-*` connection arguments.
- `-mongodb-destination-database` (or `-mongodb-source-database`): Hub database name (required).
- `-migration-timeout-minutes`: Optional timeout (default `60`, `0` disables).
- `-report-file`: Optional path for the JSON report. It holds counts, ids and channel types, never addresses, keys or titles.

Exit codes are `0` on success, `1` for operational failures or failed writes
(re-run to retry), `2` when `verify` finds an alert that sends elsewhere, and
`64` for invalid arguments.

#### Example

```sh
go run . -action backfill-project-channels \
         -stage alerts \
         -mode dry-run \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database>
```

### Migrate floor plan assets

Hub stores the image of a site floor plan in Vault. Images uploaded before an
install set up the Vault assets account (`kerberosvault.assets` in the hub
chart, or `VAULT_ASSETS_ACCESS_KEY`/`VAULT_ASSETS_SECRET_KEY` on hub-api) are
in the user's own storage account, and Vault's retention deletes them with
that account's recordings. This action moves them to the assets account.

No image data moves: Vault stores a file under its provider's path, not under
the account. For each floor plan with an image in the user's account
(`imageAsset.account` empty), the action:

1. finds the image's `media` record in Vault (same `filename` and
   `provider`). Without one, retention already deleted the image: it is
   reported as `lost` and left alone;
2. checks that the image's provider is one of the assets account's providers.
   If not, it is reported as `otherProvider`: upload the image again on the
   site to move it;
3. sets the floor plan's `imageAsset.account` to `assets` in Hub, so hub-api
   signs and deletes the image with the assets keys. The update only matches
   while the floor plan still holds the scanned image, so a replace or delete
   in the meantime wins (`changedMeanwhile`);
4. gives the image's `media` records in Vault to the assets account, so the
   retention sweep skips it.

Hub goes first: the assets account uses directory `*`, so hub-api can already
sign the image before step 4, and the floor plan keeps showing. A floor plan
already marked `assets` whose `media` record is still in another account only
gets step 4: re-running finishes a run that stopped between the two writes.
Floor plans whose image file name doesn't start with `floor-plans/`, or whose
`imageAsset.account` is neither empty nor `assets`, are never touched.

#### Images kept in the site document

Floor plans saved before Hub stored floor plan images in Vault keep the image
as a `data:` URL in the site document. Retention can't delete these, but they
make site documents large. By default the action only counts them
(`inlineImages`). With `-move-inline-images` it also moves them, the way
hub-api stores a new upload:

1. it checks each image like hub-api: PNG or JPEG, declared and detected type
   agree, at most 10 MiB. Others are reported as `inlineInvalid` and left
   alone;
2. it uploads the image to the assets account through Vault's API
   (`-vault-url`), under `floor-plans/<organisation>/<project>/<site>/<floor plan>/`.
   The organisation and project come from the site's owner, as hub-api
   resolves them;
3. it checks in Vault's database that the upload belongs to `-assets-account`.
   If not, the keys belong to another account: it removes the upload and
   stops;
4. it replaces the floor plan's `image` with an `imageAsset` (file, provider,
   content type, size, SHA-256, account `assets`), only while the floor plan
   still holds that exact image and no asset. If it changed meanwhile, the
   upload is removed again (`inlineChangedMeanwhile`).

The assets account's keys come from the environment, with the names hub-api
uses: `VAULT_ASSETS_ACCESS_KEY`, `VAULT_ASSETS_SECRET_KEY` and optionally
`VAULT_ASSETS_PROVIDER` (empty: the account's main provider). They never go
on the command line. A dry run with `-move-inline-images` reads and checks the
images (`inlineToMove`, `inlineInvalid`) without uploading.

Before changing anything, the action checks the assets account in Vault's
`accounts` collection (without reading its keys): it must exist, and every
account with that name must keep its files, with unlimited retention (Vault
v1.7.30 and later) or a day limit of at least 3650 days. Accounts defined in
Vault's environment instead of its database are not supported.

The report printed to stdout (and optionally written to `-report-file`) has
`floorPlans` (images in Vault), `withoutVaultImage` (map floor plans and images
kept in the site document, which retention can't delete), `alreadyMoved`,
`toMove` (of which `toMoveVaultOnly`), `lost`, `otherProvider`,
`unknownAccount`, `unexpectedFile`, `inlineImages`, `inlineToMove`,
`inlineInvalid`, and in `live` mode a `written` block with `moved`,
`changedMeanwhile`, `inlineMoved`, `inlineChangedMeanwhile` and `errors`. Every floor plan that isn't already
moved is also logged with its site, floor plan, file and outcome.

#### Command Line Arguments

- `-action`: `migrate-floor-plan-assets`.
- `-mode`: `dry-run` (default, no writes) or `live`.
- `-mongodb-uri`, or `-mongodb-host`/`-mongodb-port`/`-mongodb-database-credentials`/`-mongodb-username`/`-mongodb-password`: MongoDB connection.
- `-mongodb-destination-database`: Hub's database, with the `sites` collection (required).
- `-mongodb-source-database`: Vault's database, with `media` and `accounts` (required).
- `-vault-mongodb-uri`: Optional, Vault's MongoDB when it is on another cluster than Hub's.
- `-assets-account`: The Vault account name of the assets account (required).
- `-move-inline-images`: Optional, also move images kept as `data:` URLs in the site document. Needs `-vault-url` and `VAULT_ASSETS_ACCESS_KEY` / `VAULT_ASSETS_SECRET_KEY` (and optionally `VAULT_ASSETS_PROVIDER`) in the environment.
- `-vault-url`: Vault's API URL, e.g. `https://vault.example.com/api` (with `-move-inline-images`).
- `-migration-timeout-minutes`: Optional timeout (default `60`, `0` disables).
- `-report-file`: Optional path for the JSON report.

Exit codes are `0` on success, `1` for operational failures, a refused assets
account or failed writes (re-run to retry), and `64` for invalid arguments.
Re-running after a successful run changes nothing.

#### Example

```sh
go run . -action migrate-floor-plan-assets \
         -mode dry-run \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database Kerberos \
         -mongodb-source-database KerberosStorage \
         -assets-account <assets account>
```

Review the report, then repeat with `-mode live`. To move the images kept in
site documents as well:

```sh
export VAULT_ASSETS_ACCESS_KEY=<assets access key>
export VAULT_ASSETS_SECRET_KEY=<assets secret key>
go run . -action migrate-floor-plan-assets \
         -mode dry-run \
         -move-inline-images \
         -vault-url https://<vault>/api \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database Kerberos \
         -mongodb-source-database KerberosStorage \
         -assets-account <assets account>
```

In a cluster, use `jobs/migrate-floor-plan-assets-job.yaml`.

### Generate default labels

This tool adds starting labels to existing users in the database.

#### Command Line Arguments

- `-action`: The action to take (required). For labels, use `generate-default-labels`.
- `-mongodb-uri`: The MongoDB URI (optional if host and port are provided).
- `-mongodb-host`: The MongoDB host (optional if URI is provided).
- `-mongodb-port`: The MongoDB port (optional if URI is provided).
- `-mongodb-source-database`: The source database name (required).
- `-mongodb-database-credentials`: The database credentials (optional).
- `-mongodb-username`: The MongoDB username (optional).
- `-mongodb-password`: The MongoDB password (optional).
- `-label-names`: The names of the labels to add. Comma separated. Will add predefined default values if not provided.
- `-username`: A specific user to add labels to (optional).
- `-mode`: You can choose to run a `dry-run` or `live`.

#### Example

To run the default label generation, use the following command:

```sh
go run main.go -action generate-default-labels \
               -mode dry-run \
               -mongodb-uri "mongodb+srv://<username>:<password>@<host>/<database>?retryWrites=true&w=majority&appName=<appName>" \
               -mongodb-source-database=<sourceDatabase> \
               -label-names=<labelNames> \

```

Add -username to add labels to just one specific user

### Reprocess media

This tool re-queues media for analysis when analysis has not been created yet.

#### Command Line Arguments

- `-action`: The action to take (required). For reprocessing, use `reprocess-media`.
- `-mongodb-uri`: The MongoDB URI (optional if host and port are provided).
- `-mongodb-host`: The MongoDB host (optional if URI is provided).
- `-mongodb-port`: The MongoDB port (optional if URI is provided).
- `-mongodb-source-database`: The Vault database name (required, used to fetch queue config).
- `-mongodb-destination-database`: Ignored for this action (reprocess runs within the source database).
- `-mongodb-database-credentials`: The database credentials (optional).
- `-mongodb-username`: The MongoDB username (optional).
- `-mongodb-password`: The MongoDB password (optional).
- `-queue`: The queue used to send analysis events (required).
- `-user-id`: The hub user ID to reprocess.
- `-start-timestamp`: The start timestamp for filtering media (required).
- `-end-timestamp`: The end timestamp for filtering media (required).
- `-timezone`: The timezone for converting timestamps (optional, default is `UTC`).
- `-mode`: You can choose to run a `dry-run` or `live`.
- `-batch-size`: The size of each batch (optional, default is `10`).
- `-batch-delay`: The delay between batches in milliseconds (optional, default is `1000`).

#### Example

```sh
go run main.go -action reprocess-media \
               -mongodb-uri "mongodb+srv://<username>:<password>@<host>/<database>?retryWrites=true&w=majority&appName=<appName>" \
               -mongodb-source-database=<vaultDatabase> \
               -mongodb-destination-database=<ignored> \
               -queue <analysis-queue> \
               -user-id <userId> \
               -start-timestamp <startTimestamp> \
               -end-timestamp <endTimestamp> \
               -timezone <timezone> \
               -mode dry-run \
               -batch-size 100 \
               -batch-delay 1000
```

### Organisation authorization mode (development)

Hub decides access per organisation from its `authorizationMode` (RBAC spec
7.2): `legacy` (unset) uses the legacy user fields, `shadow` also compares the
stored documents, `rbac` uses only the stored roles and assignments. To develop
against an `rbac` organisation, bootstrap a fresh owner and switch it:

```sh
go run . -action organisations-bootstrap -mode live -username <owner> ...
go run . -action organisations-authorization-mode \
         -mongodb-uri "mongodb://<host>" \
         -mongodb-destination-database <database> \
         -organisation-id <organisation id> \
         -authorization-mode rbac \
         -mode dry-run
```

For `rbac` and `shadow` the action upserts a copy of every built-in role in
`organisation_roles` (`models.OrganisationBuiltInRoles`: Owner, the system roles
such as Viewer and Editor, and the legacy roles), so each can be assigned, and
the Owner assignment `models.MapLegacyAccess` produces for the owner in
`role_assignments`, all with the derived ids the migration command will use. It
sets the mode last. It refuses to switch an organisation with other members or
sub-accounts: those need the migration command.

Run again on an organisation already in that mode, it upserts the built-in role
copies only, whatever its members, and assigns nothing. An organisation
switched before every copy was stored gets the roles it can assign this way.
`-authorization-mode legacy` only sets the mode back and keeps the documents.
