# benchmark-status.sparecores.net: design and threat model

Design and threat model of the benchmark status page. The code is in this directory; the infrastructure (bucket,
CloudFront, IAM, the collector's app definition) is in sc-infra, and the names both sides share are fixed in its
interface contract.

## What the page shows

- **Now**: the server BenchmarkRuns that are running or queued. A run in phase Provisioning is "Starting server", or
  "Waiting for capacity" (see below). Each shows cloud, server type, phase, done/total
  tasks with the state of each task, spot or on-demand, region, attempt and age. When nothing is running, the page
  says the cluster is idle and when the last run finished.
- **Servers over time**: one box per benchmark server of the last 7 days, grouped by cloud and region, drawn on a canvas
  (`timeline.js`; time axis in the visitor's local time). The light part of a box is the start-up (`api_start` to the
  first task of the attempt, or `node_ready` in a record), the solid part the benchmark. Colour is the capacity type (spot
  or on-demand); a `SpotInterrupted` end has a red cap and a `NodeLost` end a yellow one. A server that is up now ends at
  "now" with a white edge. A Provisioning run with no node yet is a dashed outline: yellow when it is waiting for capacity
  (the rule below), grey when it is starting; it has no region yet, so it sits in a row "not launched yet", last within
  its cloud. The zoom range is 10 minutes to 7 days (buttons for 1 h to 7 days, 6 h by default), "Follow now" keeps the
  view moving with the present (any pan stops it), and the view survives the minute refresh. Rows are packed from the boxes in view only, so empty regions
  and clouds disappear; on a phone the region name sits above its lanes. Only benchmark servers are shown: control-plane
  and other nodes are not in these sources, and the collector has no other API access.
- **Finished runs, last 14 days**: finished runs per day.
- **Coverage by cloud**, per vendor:
  - *can run*: types SCarpenter can start today (`available: true` in the offered listing, so within our quotas);
  - *covered*: of those, the types with at least one successful task result (`exit_code: 0`);
  - *all time*: every type with a successful result, including types the cluster can no longer start.
  - The hint links to the sparecores.com benchmark coverage page, which counts against every priced type in Keeper's
    catalog and counts imported scores, so its numbers differ by design.
- **Last 7 days by cloud**: completed and not completed runs, the share of runs that ended on spot, spot reclaims,
  the median run time of completed runs, and the number of new types.
- **Server provisioning (last 30 days)**, per vendor, from the run records (attempts count by their end time, runs by the
  end of their last attempt). Medians and 90th percentiles are nearest-rank values of the sorted samples, never means.
  Every statistic comes with its sample size `n`; the page shows a value only when `n` is at least 20 and otherwise
  only `n=<count>` (dimmed), so a small sample is never shown as a rate. A cloud without samples shows "–".
  - *Start time*, separately for spot and on-demand attempts that got a node (they have a `region`): `api_start` to
    `node_ready` whenever those two are in order, median and p90, plus the median of each part, always shown on the page
    (no hover-only information): cloud API (`api_start` to `api_end`), boot (`api_end` to `machine_start`) and cluster
    join (`machine_start` to `node_ready`). A cloud whose create call blocks until the machine boots reports
    `machine_start` before `api_end` (Azure always, UpCloud often): its boot is 0 and its join counts from `api_end`. A part
    that lacks a timestamp, or is still negative, is left out. `n` is the number of attempts with a total.
  - *Spot wait*: `capacity_wait_s` of the spot attempt that got a run's first node (a later attempt that got a node
    after an interruption is a replacement, not counted). The controller computes it (`cost.capacity_wait`): the seconds
    from the run's first try, which is the SKU's first counted spot try when an earlier run found no spot, until the
    cloud launched the node (`api_end`). Types that never got spot are not in it; it is absent in older records, which are
    left out. Median and p90 only.
  - *Types without spot*: server types, not runs, because a type without spot is retried in every slot. A type tried
    spot in the window when it got a spot node (an attempt on spot with a node), had an attempt that ended
    `SpotUnavailable` (`runner._spot_unavailable`: spot-only attempts with evidence of missing capacity), or had a spot
    launch candidate in `launch_attempts` that failed with `InsufficientCapacity` or `ZoneUnusable`. It is without spot
    when it did not get a spot node in the window. `SpotRejected`, spot candidates refused as `Unsupported` or
    `InvalidOffering`, and spot attempts without a node and without `launch_attempts` (older `ProvisioningFailed`
    records) say nothing about capacity and leave the type out. The page shows "x of y types".
  - *Interruptions*: for spot attempts that got a node, `SpotInterrupted` per 100 spot node-hours (node hours run from
    `node_ready`, else `api_end`, to the attempt's `end`), shown only from 50 node-hours and 20 spot attempts, and the share
    of those attempts that ended `Completed` (`NodeLost` and failed attempts are in neither count).
  - *Launches hitting no capacity*: of the attempts with `launch_attempts_tried` (a launch is one attempt's NodeClaim
    Creates), the share with at least one `launch_attempts` entry whose `outcome` is `InsufficientCapacity` or
    `ZoneUnusable` (`runner.CAPACITY_CLASSES`), spot and on-demand together. It counts launches, not tries, because one
    launch sweeps up to 35 zones (AWS) or 9 offerings (OCI). `QuotaExceeded`, `Unsupported`, `Fatal` and the rest do not
    count. Launches the controller gave up without a record, such as on-demand capacity deferrals (`_defer_launch`)
    and spot launches held back for quota (`quota_busy`), are not in any record and so not in this share.
- **New this week**: types whose earliest successful task result is less than 7 days old (newest 50 listed). Task
  results are overwritten on a rerun, so a type whose every task was rerun this week also shows as new. Reruns of all
  tasks are rare, so this is accepted.
- **Recently finished**: the last 25 runs, with outcome, tasks, duration, capacity type and spot reclaims.
- Server types link to `https://sparecores.com/server/<vendor>/<sku>` (the SKU is Keeper's `api_reference`) and
  clouds to `https://sparecores.com/vendors/<vendor>`. The page builds these from a fixed origin and the same patterns
  as the collector; anything else renders as plain text.

*Waiting for capacity*: a Provisioning run whose latest launch failure (`status.launchFailures`, the newest by time) is a
capacity refusal and has no launch since. The refusal test is the controller's (`launch.reason_of_class` giving ICE): the
message's first SCarpenter class is `InsufficientCapacity` or `ZoneUnusable`, or the message starts `insufficient
capacity,` and its class is not `QuotaExceeded`. Nothing launched since means no `Launched` claim in
`status.uninitializedClaims` and no `launched` outcome in the current attempt's `launchEvents` that is newer than the
refusal. Quota, rejections and other failures stay "Starting server". The page also shows how many offerings of the
attempt were refused for capacity (`launchEvents[].failed` with `InsufficientCapacity` or `ZoneUnusable`) and when the last
refusal was. Only the decision, that count and that time are published, never the messages.

DBaaS runs are left out everywhere.

## Shape

```
 k8s API (LIST runs, GET 9 named CMs) ──┐
 github.com sc-inspector-data (public) ─┼─► collector Pod ──PutObject data/status.json┐
 keeper.sparecores.net /table/vendor ───┘   (no inbound, IAM role via cluster OIDC)│
                                                                                    ▼
 k8s-inspector CI (GitHub OIDC role) ──PutObject site files──► S3 bucket (private, eu-central-1)
                                                                                    │ OAC
                                     browser ──► CloudFront benchmark-status.sparecores.net
```

Nothing in the cluster serves the page. The page is static files plus one JSON document in a private S3 bucket,
served only through CloudFront. The two writers never overlap: the collector writes only `data/status.json`, the
site deploy only keys outside `data/`.

1. **collector** (an appkit app of the cluster-apps layer, namespace `app-benchmark-status`):
   - One Python file, standard library plus the `git` binary. Singleton Deployment (`run=Continuous(singleton=True)`),
     loops every 60 s.
   - Every 10 minutes it refreshes the results repo and the vendor names and logos, and re-parses the results only then.
   - Kubernetes RBAC, read only (the app's `kube_read`; the Pod gets the normal ServiceAccount token):
     - `list` on `benchmarkruns` in `inspector`;
     - `get` on `scarpenter-system/scarpenter-offered-bench-<vendor>` by `resourceNames` (9 names).
   - AWS: the IAM role `frankenscube-site-benchmark-status` (the app's `aws_role`, set by its `site` field) trusts only
     the ServiceAccount `app-benchmark-status:benchmark-status` through the cluster's OIDC provider. The Pod gets a
     projected token (audience `sts.amazonaws.com`), `AWS_ROLE_ARN` and `AWS_WEB_IDENTITY_TOKEN_FILE`, and exchanges
     the token for one-hour keys itself (`AssumeRoleWithWebIdentity`). The role may only `s3:PutObject` on the one key `data/status.json`: no tagging,
     ACL, delete or version actions. No long-lived AWS key exists; the projected token itself is the credential, so
     anyone who can create Pods or ServiceAccount tokens in `app-benchmark-status`, or who controls the cluster's OIDC
     issuer documents, can assume the role.
   - The upload is signed with SigV4 in about 40 lines of standard library code (no boto3). A test checks the
     signature against botocore's signer.
   - Each upload sets `Content-Type: application/json` and `Cache-Control: public, max-age=30`. CloudFront does not
     trust either (see below).
   - The S3 URL must be `https://…amazonaws.com`. Each upload signs with the current time, so a slow git refresh can't
     age the signature or the keys, and a 400 or 403 from S3 drops the cached keys.
   - If the results refresh keeps failing, the collector stops uploading once the last successful refresh is more than
     an hour old (see T8). A failed daily re-clone is retried from scratch on the next refresh.
   - No Service, no inbound traffic. On error it logs the exception type, and for HTTP errors the status and which
     call failed (STS or S3), never bodies or payloads.
2. **site** (spare-cores stack, the generic static-site layer; this is its first site, declared in
   `lib/scinfra/sites/benchmark_status.py`):
   - S3 bucket `sc-site-benchmark-status-<account id>` in eu-central-1: Block Public Access on all four settings, ACLs disabled (bucket owner enforced),
     SSE-S3 with SSE-C blocked, versioning on, so an overwritten object can be restored. Noncurrent versions expire
     after 7 days, and at most 50 are kept. Rollback is: restore the version, then invalidate the path.
   - The bucket policy lets only this CloudFront distribution read (OAC, `AWS:SourceArn` condition), and denies any
     `PutObject` from anyone that uses SSE-C, SSE-KMS, a storage class other than STANDARD, a website redirect
     header, or plain HTTP.
   - The site files (`index.html`, `404.html`, `app.js`, `timeline.js`, `style.css`, `assets/`) sit at the bucket root and are uploaded
     by the `k8s-inspector` CI through the GitHub OIDC role `sc-site-benchmark-status-deploy`:
     - trust: `StringEquals` on `aud` (`sts.amazonaws.com`) and on the exact `sub` of the GitHub environment
       `benchmark-status` (`repo:SpareCores@<org id>/k8s-inspector@<repo id>:environment:benchmark-status`); the
       environment allows deployments from `main` only;
     - permissions: `s3:PutObject` and `s3:DeleteObject` on the bucket with an explicit deny on `data/*`,
       `s3:ListBucket` for the sync, and `cloudfront:CreateInvalidation` and `cloudfront:GetInvalidation` (the deploy
       waits for the invalidation) on this distribution; sessions of one hour;
     - the deploy syncs with `--exclude "data/*"`.

## Output allowlist (`status.json`, schema 1, about 150 KB, capped at 1 MiB)

| Field | Validation |
|---|---|
| `vendor` | `^[a-z][a-z0-9-]{1,31}$`; only vendors from the deployment's vendor list appear in the coverage table |
| `sku` | `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$` |
| `phase` | enum Pending, Provisioning, Running, Releasing, Publishing, Done, Failed, Cancelled |
| `capacity` | enum spot, on-demand |
| `region` | `^[A-Za-z0-9][A-Za-z0-9-]{1,39}$` (OVH has uppercase regions); a zone is published only in `timeline` |
| `waitingForCapacity` | boolean computed from the checks above; `offeringsRefused`: small int or null; `lastRefusedAt`: time to the minute or null |
| `attempt`, `done`, `total`, `tasks` count, `spotReclaims`, `minutes` | small non-negative ints |
| `tasks[].name`, `tasks[].state` | name `^[a-z0-9_]{1,40}$`; state mapped to done, running, failed or pending |
| `queuedAt`, `startedAt`, `endedAt`, `firstAt`, `generatedAt`, `resultsAt` | parsed times between 2020 and now+1d, re-emitted to the minute |
| `name` (vendor display name, Keeper) | `^[A-Za-z0-9][A-Za-z0-9 ()-]{0,39}$` |
| `logo` (vendor logo URL, Keeper) | `^https://sparecores\.com/assets/images/vendors/[a-z0-9-]{1,40}\.svg$`, else null; the client checks the same pattern |
| per-vendor counts, `medianMinutes7d` | computed integers |
| `timeline` | `{"days": 7, "servers": [...]}`, sorted by start: the finished servers from the run records (at most the newest 5000) plus the servers of runs still in the cluster, trimmed to at most 700 KB of JSON and to the room the rest of the document leaves under the 1 MiB cap: the oldest finished servers go first and, as a last resort, the newest live ones, so the timeline can never make the document too large. A server is an array of 9 values, `[vendor, region, zone, sku, capacity, start, startupEnd, end, state]`: `vendor`, `sku`, `region` as above; `zone` `^[A-Za-z0-9][A-Za-z0-9_.-]{0,39}$` or null; `capacity` enum or null; `region`, `zone` and `capacity` are null for `waiting` and `starting` servers, which are not launched yet; `start`, `startupEnd`, `end` integer epoch seconds from times between 2020 and now+1h (`startupEnd` and `end` null when unknown or still up); `state` one of the attempt outcomes (Completed, SpotInterrupted, NodeLost, ProvisioningFailed, LaunchFailed, SpotUnavailable, SpotRejected, Cancelled, HarnessError) or `running`, `waiting`, `starting`. A server whose end is before its start is dropped; a `startupEnd` outside start and end is set to null |
| `provisioning[]` (per vendor in the deployment's list) | `vendor` as above; `startSpot`, `startOnDemand` (`n`, `medianS`, `p90S`, `apiS`, `bootS`, `joinS`), `spotWait` (`n`, `medianS`, `p90S`): integer seconds computed from validated times, or `capacity_wait_s` checked to be a number from 0 to 90 days; `spotTypes`, `spotTypesWithoutSpot`, `spotAttempts`, `spotInterrupted`, `spotCompleted`, `launches`, `launchesNoCapacity`: computed counts (an attempt's `outcome`, `capacity_type`, launch candidate outcomes and `launch_attempts_tried` are checked against enums and a small-int range first); `spotNodeHours`: computed, one decimal |

The schema number changes only when a field changes meaning or goes away; new fields are additive, and the page treats a
missing `provisioning` as empty, hides the timeline section when `timeline` is missing, and ignores keys it does not
know (an older document's `waves`), so the page and the collector can be deployed in either order.

The timeline comes from two sources the collector already reads, and adds no API access:
- *Finished servers*: every attempt of a run record that got a node (`api_start`, `end` and `region` present) and ended
  in the last 7 days: `api_start`, `node_ready`, `end`, `capacity_type`, `outcome` and `zone` of the attempt.
- *Live servers*: the BenchmarkRuns still in the cluster (any phase but Pending), current attempt
  (`status.attempts[-1]`) only. With a `node`, region, zone and capacity come from the status (the node is there),
  `start` is the attempt's start and `startupEnd` the earliest `start` of the `status.tasks` of that attempt number. The
  server is `running` until the controller closes the attempt (`end` and a valid `outcome`, which happens before
  Publishing); from then on it is a finished server with that outcome, also in Done, Failed and Cancelled runs not yet
  deleted. Without a node, a Provisioning run is `waiting` (the rule below) or `starting`, from the attempt's start (else
  the run's creation time), with no region: the status region belongs to an earlier attempt, and launch failures carry no
  region. Earlier attempts of a live run (an interrupted one, say) appear only when the run's record lands. A live box
  starts at the attempt's start and the record's `api_start` replaces it; both include the capacity wait, so a box does
  not jump much when its record arrives. A live run whose run record exists already is skipped (matched by run id,
  which is never published), so a server never shows twice. Finished live servers older than 7 days are left out.

Never published:
- node and NodeClaim names, IPs, run ids, labels, annotations and conditions;
- zones, except in `timeline`;
- `status.step` (images, commands, env), launch events and failures, `errorMsg`, exit codes;
- prices and costs, `spec.regions`, the capacity policy, the controller config (`autoPlan`, the pause);
- logs, Secrets, the commit hash, and the offered listing's refresh time.

A malformed run or record is skipped; it never stops the update. The collector never replaces a good document with
an empty history.

## Web hardening (CloudFront)

- **Certificate**: ACM in us-east-1 for `benchmark-status.sparecores.net`, validated in the Route 53 zone by the
  existing `dns_validated_certificate` helper. DNS is an alias record to the distribution. TLS policy
  `TLSv1.2_2021` (the shared `cf_viewer_certificate_acm` helper hard-codes `TLSv1.2_2018`, so it is not reused
  as is), HTTPS only (HTTP redirects), HTTP/2 and HTTP/3, `PriceClass_100`.
- **Requests**: `GET` and `HEAD` only. The cache and origin request policies forward no query strings, cookies or
  headers, so a query string can't bypass the cache or reach S3. `default_root_object` serves `index.html`.
- **Two cache behaviors**:
  - `/data/*` (the collector's object): cache policy with `max_ttl` 60. A viewer-response CloudFront Function forces
    `Content-Type: application/json`, `Cache-Control: public, max-age=30` and
    `Content-Security-Policy: default-src 'none'; sandbox`, and removes `Content-Encoding` and
    `Content-Disposition`. So nothing the collector role sets on the object reaches a browser: it can't serve HTML on
    the page's origin, pin a long cache lifetime, or break decoding.
  - default (the site files): `max_ttl` 300 for the page, JS and CSS, and objects' `Cache-Control` within that;
    `/assets/*` up to one day. A site deploy invalidates `/*` (one path). The free monthly invalidation paths are already used up in this account, so each deploy costs about $0.005.
- **Headers**: one custom response headers policy on both behaviors:
  - `Content-Security-Policy: default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' https://sparecores.com; font-src 'self'; connect-src 'self'; manifest-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'; require-trusted-types-for 'script'; trusted-types 'none'`
    (on `/data/*` the Function's sandbox CSP replaces it);
  - HSTS (one year, includeSubDomains), `nosniff`, `no-referrer`, `X-Frame-Options: DENY`;
  - custom headers: COOP/CORP `same-origin` and `Permissions-Policy` (camera, microphone, geolocation, payment,
    usb off). CORP `same-origin` means other sites' scripts can't read `status.json`; that is intended, and the data
    is published openly in sc-inspector-data anyway.
- **Errors**: S3 returns 403 for a missing key (the policy grants no `ListBucket` to CloudFront, so nothing can be
  listed). A custom error response maps 403 to `/404.html` with status 404, cached for 5 minutes.
- **Post-deploy test**, run against the real distribution: every known path, a missing path, a query string, POST,
  and `/data/status.json` served as JSON with the sandbox CSP and a `max-age` of at most 60 (`tests/post_deploy.py`). It also requests `/data/status.json`, `/` and `/app.js` with
  `Accept-Encoding: br, gzip`: the body must match its `Content-Encoding`, and the data object must have none.
  That the Function's headers win over the object's own metadata is checked by hand once, after the infrastructure
  changes. The test checks the security headers on all requests, including errors CloudFront generates itself.
- **The default hostname**: the distribution's `*.cloudfront.net` name serves the same content. That is accepted:
  same files, same headers.
- **Rendering**: the DOM is built with `createElement`/`textContent` only, enforced by Trusted Types. Lookups use
  `Map`, and CSS class values are allowlisted on the client too. The page refuses a `status.json` over 2 MB (the collector caps it at 1 MiB).
- **No third parties**: no inline script or style, no third-party scripts or CDNs. Images (the cloud logos, the header
  logo and the favicon) load from `https://sparecores.com/assets/images/...`, Spare Cores' own site; the cloud logos
  come through Keeper's vendor `logo` field, which the collector publishes per vendor. Fonts stay in the site (Inter
  and Roboto Mono, OFL), because sparecores.com sends no CORS headers for fonts. Logos sit on a white rounded tile, as
  on sparecores.com, so dark-text logos stay readable.
- **No visitor state**: no cookies, analytics or forms. CloudFront access logging stays off, so visitor IPs are not
  stored.
- **Cost guards** (CloudFront metrics live in us-east-1): CloudWatch alarms on the distribution's `Requests` and
  `BytesDownloaded`, and an AWS Budgets alert on CloudFront spend. A WAF rate-based rule is written but disabled,
  ready to switch on.
- **Collector container**: non-root, `readOnlyRootFilesystem` (a scratch volume mounted at `/scratch` for the git
  object store, about 45 MB used), `allowPrivilegeEscalation: false`, drop ALL capabilities, seccomp RuntimeDefault, PSA
  `restricted`, memory limit 384 Mi (about 160 MB peak), image pinned by digest. No Kubernetes write access.

## Git hardening (public results repo)

- A bare, shallow, blobless clone with no working tree: nothing from the repo is ever written out as a file, so paths,
  symlinks and file modes in the repo can't affect the Pod's filesystem.
- `git ls-tree` lists the paths (trees only, no blobs). Files are picked by exact, validated path, mode `100644`
  only: run records `data/<vendor>/<sku>/runs/r<id>.json` and task results `data/<vendor>/<sku>/<N>/<task>/meta.json`.
- Only those blobs are fetched, by object id, and read with `git cat-file --batch`. From a task result only
  `exit_code` and `end` are used. The first fetch is about 35 MB and takes about 15 s; later refreshes fetch only
  blobs not seen before. `GIT_NO_LAZY_FETCH=1` stops git from fetching anything else one object at a time.
- Settings: `core.hooksPath=/dev/null`, HTTPS only, `transfer.fsckObjects=true`, no system or user config,
  `HOME=/nonexistent`. Submodules and LFS are never used.
- Limits: 256 KB per record and 64 KB per task result (checked from the blob size before parsing; a file that does not parse, or is nested too deeply to, is skipped), at most 100k
  records and 500k task results, and the scratch volume's size limit as the hard byte cap. The repo is cloned again once a
  day.

## Restarts

The collector is a singleton on a consolidating node pool, so it can be moved at any time. It keeps no state beyond its `/scratch` clone: a new pod clones again (about 15 s) and uploads within a minute or two. During a longer gap the page keeps the last document and shows its stale warning after 10 minutes.

## Threat model

| # | Threat | Mitigation | Residual |
|---|---|---|---|
| T1 | Internal data leaks through the JSON | allowlist plus a pattern or enum per field; poisoned-input unit tests (markup in SKU, secret-like env, bad times, wrong types) | low |
| T2 | Stored XSS through vendor-supplied names | server-side patterns; client `textContent` only; CSP plus Trusted Types | very low |
| T2b | A hostile or broken logo URL or image (Keeper data, or sparecores.com compromised or down) | the URL is checked by a regex on the server and again on the client; SVGs load as `<img>`, so their scripts never run; `img-src` allows only the site and sparecores.com; `Referrer-Policy: no-referrer` sends no referrer; if sparecores.com is down, the page shows text only (a failed image is removed) | very low; a compromised sparecores.com could show a wrong image |
| T3 | Compromise of the serving layer | nothing in the cluster serves the page; S3 and CloudFront are managed; the bucket is private and readable only by this distribution | very low |
| T4 | Collector compromise or bug | read-only Kubernetes RBAC; no inbound; no Secrets; it can read full BenchmarkRun objects, which hold no Secret values (Secrets arrive through `secretKeyRef`). Its AWS role can only overwrite `data/status.json`, and CloudFront forces that path's content type, cache lifetime and a sandbox CSP, so it can't change the page's code or serve HTML. It could upload wrong numbers, or a large object (S3 has no size condition) to run up egress; the page refuses over 2 MB, the cost alarms fire, and versions allow rollback. **Egress is not restricted:** the SCarpenter-made Flatcar workers run no NetworkPolicy enforcer, so an egress policy would be intent, not a control. The real limits are the read-only RBAC, the PutObject-only role, the non-root read-only container and the absence of secrets | low; once an enforcer runs on the workers, add default-deny egress except DNS, the API server, GitHub, Keeper, and STS and S3 in eu-central-1, and prove it from the pod (a request to any other host must fail) |
| T5a | Keeper unavailable, slow or serving stale or wrong answers | Keeper supplies only cosmetic data: cloud display names and logo URLs. On an error or an unusable answer the collector keeps the last good values (on a fresh start: vendor ids and no logos). Nothing else on the page depends on Keeper, and no Keeper API key is used | none |
| T5 | Hostile content in sc-inspector-data (public; push needs SpareCores write access) or Keeper | same validation as T1 and T2; git hardening above; a bad record is skipped | wrong numbers possible; no code execution |
| T6 | Request flood | CloudFront absorbs it; no origin in the cluster or the shared tunnel is involved; no query strings; `PriceClass_100`. There is no rate limit by default, and the account is already near the free tier, so a flood is billed from the first byte (about $0.085/GB and $0.01 per 10k requests); an attacker would pull the largest assets | medium; request, bytes and budget alarms, and a prepared WAF rate rule (about $6+/month while on) to switch on |
| T7 | Page defaced through the site files | only the CI role can write them, and its trust policy admits only the `benchmark-status` environment, which deploys from `main` only; the role can't touch `data/`; bucket versioning for rollback | low |
| T8 | Stale or broken data shown as current | `generatedAt` is shown, with a warning after 10 min; the last good document stays in S3; a site deploy can't delete it. `generatedAt` alone would keep advancing while the results are frozen, so the collector skips the upload when its last successful results refresh is more than 1 hour old, and the warning fires | low |
| T9 | Operational intel (which cloud, region and type runs when) | region and, on the timeline, zone; no prices or node identities; results and task names are public already | accepted; failure counts shown, the owner's call |
| T10 | Framing, referrer leaks | `frame-ancestors 'none'`, XFO DENY, `no-referrer` | none |
| T11 | Supply chain: git clone RCE bugs (e.g. CVE-2024-32002, CVE-2025-48384), base images | bare clone with no checkout, which those bugs need; no JS deps; stdlib-only Python; the collector image is rebuilt weekly without the layer cache, which picks up Alpine's git fixes, and sc-infra's automated pin bump rolls the new digest out | low |
| T12 | Visitor privacy | no cookies, analytics, third-party requests or access logs | low |

## Deployment

- **Code** (this directory, `status-page/`): `collector.py`, `web/`, `Dockerfile`, `deploy.sh` and `tests/` (sanitizer
  poison tests, the SigV4 check against botocore, the post-deploy header test). The workflow
  `.github/workflows/status-page.yml` runs the tests, builds the multi-arch image
  `ghcr.io/sparecores/benchmark-status-collector` (tag `main`, pinned by digest in sc-infra's
  `prod/cluster-apps/pins.json`) on pushes and weekly, and runs the `deploy-site` job in the `benchmark-status`
  environment on a push to `main` or a manual run, only when the ref is `refs/heads/main`; deploys are serialized and
  never cancelled. `deploy.sh` refuses symlinks in `web/` and syncs without following them, with per-type
  `Cache-Control` and `Content-Type`. It uploads assets, then CSS and JS, then HTML, without `--delete`, then runs one
  delete pass for files gone from `web/`; every pass excludes `data/*`. It then invalidates `/*`, waits for the
  invalidation, and runs the post-deploy test, which fails while `/data/status.json` does not exist yet. The job does
  nothing while the environment's `AWS_ROLE_ARN` variable is unset.
- **sc-infra**:
  - spare-cores stack, the site layer: the bucket, OAC and bucket policy, the ACM certificate and DNS in
    `sparecores.net`, the response headers policy, the `/data/*` Function, the distribution, the GitHub OIDC role and
    environment for `k8s-inspector`, the alarms and budget, and the disabled WAF rule;
  - cluster-apps layer, `apps/benchmark-status.py`: the app, its `kube_read` access, the writer role and the scratch
    volume.
- **Cost**: within CloudFront's always-free 1 TB and 10M requests a month, which the account shares with the other
  sites; this page adds little. S3 writes about $0.20 a month.
