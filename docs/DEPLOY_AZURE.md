# Deploying FluxDB to Azure Container Apps

FluxDB runs as one container on Azure Container Apps that only runs while it is
being used, which keeps a year of hosting well inside the $100 Azure for
Students credit, shared with CodeLens.

- **Sleeps when nobody is using it.** Zero replicas cost nothing, and the next
  visit starts it again. The environment is an
  [express](https://learn.microsoft.com/en-us/azure/container-apps/express-overview)
  one: it stops the app about five minutes after the last request, and wakes it
  in a few seconds.
- **Keeps its data.** The engine works on the container's fast local disk, and
  `deploy/azure/persist-datadir.sh` archives the data directory to Azure Blob
  Storage every five minutes when something changed and again on every stop. The
  next start restores the newest archive.
- **Deploys itself.** Every push to `master` builds the image, publishes it to
  GitHub Container Registry and updates the app.

## What it costs

| Resource | Why | Cost |
| --- | --- | --- |
| Container Apps environment `cae-portfolio` | Shared with CodeLens. No dedicated plan and no Log Analytics workspace. | $0 |
| Container app `fluxdb` (0.25 vCPU, 0.5 GiB) | Billed per second, only while running. | $0 for the first ~200 running hours a month (free grant), then about $0.03/hour |
| Storage account, container `fluxdb-data` | Data archives. Billed for the few MB used. | a few cents a month |
| GitHub Container Registry | Holds the image. Free for public images. | $0 (Azure Container Registry would be ~$5/month) |
| Managed identity, budget alert | Deploy sign-in and spend emails. | $0 |

The monthly free grant (180,000 vCPU-seconds and 360,000 GiB-seconds per
subscription) is shared by both apps. A few visits a day keeps both inside it;
even both apps awake eight hours every day would cost roughly $4–14 a month.
Running both around the clock would be about $16 a month while idle and $50
while busy, which is why nothing here is always on. (Prices are East US list
prices and vary a little by region.)

`fluxdb-studio/public/robots.txt` asks search crawlers not to crawl the demo,
since every crawler visit would wake it.

## How the data survives sleeping

The server's own disk is empty every time the app wakes, so the wrapper that
starts it restores the data directory first:

- **Every five minutes**, if anything changed, the server is paused for the
  fraction of a second it takes to `tar` the directory to local disk, then
  resumed while the archive is compressed and uploaded. A paused copy is what
  a crash at that instant would leave, and the engine is built to recover from
  exactly that: the WAL tail is repaired on open, and SSTables and the
  manifest are written to `.pending` files and renamed into place.
- **On every stop** the server flushes its memtables and exits, and the final
  archive is taken.
- **The showcase is never archived.** The server seeds an empty showcase on
  start, so its incident is always about 90 minutes old instead of days.

Accounts, projects and API keys live in SQLite inside the same directory, so
they are archived too. Setting `DATABASE_URL` to a free Postgres instance (the
Neon or Supabase one from the Render deployment works unchanged) moves them out
of the archive: existing accounts carry over, and a crash cannot lose them. A
crash can lose at most the last five minutes of points.

If the server ever fails to open a restored archive, the wrapper keeps it as
`fluxdb-data.tar.gz.quarantined` next to the new one and starts with an empty
directory rather than keeping the demo down. If storage does not answer, it
starts empty too, and saves nothing over the archive it could not read.

## Step 1 — Get this on `master`

The deploy workflow only runs from `master`. Merge the pull request that added
`deploy/azure/` and `.github/workflows/deploy-azure.yml`.

## Step 2 — Run the setup script in Azure Cloud Shell

1. Sign in at <https://portal.azure.com> with the account that has Azure for
   Students, and open **Cloud Shell** (the `>_` icon in the top bar). Choose
   **Bash**. If it asks about storage, pick **No storage account required**.
2. Optional but convenient: run `gh auth login` and follow the prompts. The
   script then sets the GitHub variables and starts the first deploy itself.
3. Run:

   ```bash
   git clone https://github.com/ShravanJanwade/FluxDB.git
   bash FluxDB/deploy/azure/setup.sh
   ```

It takes about five minutes and is safe to run again. It creates (or reuses,
if you already ran the CodeLens one) the resource group `rg-portfolio`, the
environment, the storage account, the managed identity GitHub Actions signs in
as, and a monthly budget that emails you. The last lines print
the address FluxDB will have, of the form
`https://fluxdb.<random-name>.<region>.azurecontainerapps.io`.

Northeastern's Azure tenant refuses a resource group without three tags, so the
script puts them on everything it creates: `Owner` (your sign-in email),
`Cost Center` (`Azure for Students`, since the rule only checks that the tag
exists) and `IaC managed` (this repository). To use other values, prefix the
command, for example `TAG_COST_CENTER=12345 bash FluxDB/deploy/azure/setup.sh`.
If a policy asks for a tag the script doesn't set, add it with
`EXTRA_TAGS='Name=value'`, separating several with `;`.

## Step 3 — Repository variables

Skip this if the script said it set them. Otherwise open
**Settings → Secrets and variables → Actions → Variables** on the repository and
add the six values the script printed:

| Variable | Example |
| --- | --- |
| `AZURE_CLIENT_ID` | `00000000-0000-0000-0000-000000000000` |
| `AZURE_TENANT_ID` | `00000000-0000-0000-0000-000000000000` |
| `AZURE_SUBSCRIPTION_ID` | `00000000-0000-0000-0000-000000000000` |
| `AZURE_RESOURCE_GROUP` | `rg-portfolio` |
| `AZURE_CONTAINERAPPS_ENVIRONMENT` | `cae-portfolio` |
| `AZURE_TAGS` | `{"Owner":"you@northeastern.edu","Cost Center":"Azure for Students","IaC managed":"ShravanJanwade/FluxDB"}` |

None of these are secrets. GitHub Actions signs in with OpenID Connect, so no
Azure password or key is stored in GitHub.

If you want accounts in Postgres, add the `DATABASE_URL` **secret** now, before
the first deploy (see optional settings).

## Step 4 — Deploy

Open **Actions → Deploy to Azure → Run workflow** (skip if the script started
it). The first run compiles the Rust workspace in release mode and takes about
fifteen minutes; later runs reuse the layer cache.

**The first run will probably stop at "Check that Azure can pull the image".**
New GitHub packages are private, and Azure pulls the image without credentials.
Open the link in the error (or **your profile → Packages → fluxdb → Package
settings**), choose **Change visibility → Public**, then **Re-run jobs**. This
is a one-time step.

`FLUXDB_TOKEN` and `FLUXDB_SESSION_SECRET` are generated on the first deploy and
kept in the container app, so later deploys reuse them.

## Step 5 — Check it

```bash
BASE=https://fluxdb.<your-domain>
curl --fail $BASE/health
curl --fail $BASE/api/cloud/config                              # demo_project_id is there
curl -o /dev/null -w '%{http_code}\n' $BASE/api/v1/databases    # must be 401
```

Then open the address and click **Explore the demo**. After a quiet spell the
first load waits a few seconds for the app to start; that is the scale-to-zero
working. To keep it awake for an interview, and then let it sleep again:

```bash
az containerapp update -n fluxdb -g rg-portfolio --min-replicas 1
az containerapp update -n fluxdb -g rg-portfolio --min-replicas 0
```

Logs are streamed rather than stored (storing them in Log Analytics is billed
per GB). While the app is running:

```bash
az containerapp logs show -n fluxdb -g rg-portfolio --follow --tail 200
```

Lines starting with `[persist]` come from the archive wrapper. To read the
generated administration token for the `/api/v1` SDKs:

```bash
az containerapp secret show -n fluxdb -g rg-portfolio --secret-name fluxdb-token --query value -o tsv
```

## Moving an older environment to express

An environment the setup script made before January 2027 is a standard one,
where Azure takes about twenty seconds to wake a sleeping app. It is shared with
CodeLens, whose **Switch to Azure Express** workflow changes it in place for both
projects and at the same price. Let both deploy their current `master` first:
older versions kept their data on an Azure Files share, which express cannot
mount, and the deploy copies the last archive to Blob Storage by itself. The
steps, and what happens if something goes wrong, are in
[CodeLens's guide](https://github.com/ShravanJanwade/CodeLens/blob/master/docs/deploy-azure.md#moving-an-older-environment-to-express).

## The warm-up window of a standard environment

In a standard environment (`ENVIRONMENT_MODE=WorkloadProfiles` in the setup
script), FluxDB stays on for its first 48 hours, visitors or not. The first
deploy records the window in tags on the app (`warmup-from`, `warmup-until`) and
adds a KEDA cron rule that holds one replica during it. Later deploys keep the
same window, and the first deploy after it closes drops the rule. The window
takes about a quarter of one month's free grant, so it normally costs nothing.

- **Different length for the first deploy:** set the repository variable
  `FLUXDB_WARMUP_HOURS` before it runs (`0` turns the warm-up off).
- **A new window later:** **Actions → Deploy to Azure → Run workflow**, and enter
  a number of hours in `warmup_hours`. It starts immediately.

An express environment has no scale rule that runs by the clock, and ignores
both.

## GitHub sign-in

GitHub only lets you create the OAuth app this needs in the browser. In Cloud
Shell, after `gh auth login`, run:

```bash
bash FluxDB/deploy/azure/github-signin.sh
```

It prints the homepage and callback URLs to enter at
<https://github.com/settings/applications/new> (callback
`https://fluxdb.<your-domain>/api/cloud/auth/github/callback`), asks for the client
ID and secret in a hidden prompt, stores them as the `GH_OAUTH_*` secrets and
redeploys. Re-run it to switch to a new OAuth app or secret.

## Optional settings

Add these under **Settings → Secrets and variables → Actions**, then re-run the
workflow.

| Name | Kind | Effect |
| --- | --- | --- |
| `DATABASE_URL` | secret | Postgres for accounts, projects and API keys, for example the Render deployment's Neon URL with `?sslmode=require`. |
| `GH_OAUTH_CLIENT_ID`, `GH_OAUTH_CLIENT_SECRET` | secrets | Enable GitHub sign-in; `github-signin.sh` sets both (see above). |
| `GEMINI_API_KEY` | secret | Enables the assistant and agent for registered accounts. |
| `GEMINI_MODEL` | variable | Default `gemini-2.5-flash`. |
| `IDLE_SHUTDOWN_SECONDS` | variable | Idle time before scaling to zero in a standard environment, default `1800`, minimum `300`. An express one decides this itself. |
| `FLUXDB_WARMUP_HOURS` | variable | Length of the first deploy's warm-up in a standard environment, default `48`. |
| `FLUXDB_TOKEN`, `FLUXDB_SESSION_SECRET` | secrets | Override the generated values, for example to keep Render's token. |

GitHub secret names cannot start with `GITHUB_`, hence `GH_OAUTH_…`.

A Neon database suspends its own compute a few minutes after the last query,
and FluxDB only queries it while the app is awake, so it sleeps along with it.

## Step 6 — Turn the Render service into a redirect

Resumes already sent out link to `fluxdb-demo.onrender.com`, and only Render can
answer that address. So rather than deleting the service, run
`deploy/render-redirect` on it: a few lines of Node that send every request to
the same path on Azure. It stays on Render's free plan, so it costs nothing. In
the Render dashboard, open the **fluxdb-demo** service:

1. **Settings → Build & Deploy**: set **Dockerfile Path** to
   `./deploy/render-redirect/Dockerfile` and **Docker Build Context** to
   `./deploy/render-redirect`. Optionally set **Build Filters → Included Paths**
   to `deploy/render-redirect/**`, so other pushes don't rebuild it.
2. **Environment**: add `REDIRECT_TO` with the Azure origin,
   `https://fluxdb.<your-domain>`, and nothing after it. The old variables can
   stay or go.
3. **Manual Deploy → Deploy latest commit**, then open
   <https://fluxdb-demo.onrender.com>; it should land on the Azure FluxDB.

Render's free plan sleeps after 15 idle minutes, so an old link can take up to a
minute before it forwards. Browsers remember the redirect for a day. Don't run a
Blueprint sync from `render.yaml` afterwards: it still describes the full app
(for anyone deploying FluxDB on Render) and would put it back.

## Keeping an eye on the credit

- Remaining credit: <https://www.microsoftazuresponsorships.com/Balance>, or the
  **Education** page in the portal.
- Spend by resource: **Cost Management → Cost analysis**, scoped to
  `rg-portfolio`.
- The budget created by the setup script emails you at 50% and 100% of $8 a
  month, and when the forecast passes $8. Twelve months of $8 is the whole
  credit; normal use is far below it.
- To stop FluxDB completely: `az containerapp delete -n fluxdb -g rg-portfolio`.
  The archives stay in Blob Storage, and the next deploy restores them.
- To remove everything for both projects: `az group delete -n rg-portfolio`.

## Troubleshooting

**`RequestDisallowedByPolicy` … "A tag named … is required".** A policy in your
organization wants tags the script didn't set or different values. Set the
values with `TAG_OWNER`, `TAG_COST_CENTER` or `TAG_IAC_MANAGED`, add missing tags
with `EXTRA_TAGS='Name=value'`, and re-run.

**`ExpressEnvironmentResourceNotSupported` ('Storage' resources are not supported
on express environments).** A version from before January 2027, which mounts a
file share, is being deployed to an express environment. Deploy the current
`master`, or run the latest setup script.

**The environment fails in one region with an Azure-side error** (for example
"There is not enough space on the disk"). The script removes the half-created
environment and tries the next allowed region on its own; re-running is safe.

**`RequestDisallowedByAzure` during setup.** Azure for Students only allows a
few regions. The script reads the allowed list and tries them in order; if it
still fails, find the list under **Policy → Assignments → Allowed resource
deployment regions** and run `LOCATION=<region> bash FluxDB/deploy/azure/setup.sh`.

**`AADSTS700213` / "No matching federated identity record" at Azure login.**
The identity only trusts workflows running on `master` of this repository. Run
the workflow from `master`, or re-run the setup script if the repository was
renamed.

**"The image is private".** See step 4.

**"Control plane could not start".** `DATABASE_URL` is wrong or unreachable;
the log line includes the underlying error.

**The app never becomes healthy.** Look at the logs (step 5).
`az containerapp revision list -n fluxdb -g rg-portfolio -o table` shows whether
the newest revision started.

**Points went back in time.** Archives are taken every five minutes while data
changes and on every graceful stop, so only a crash loses writes, and at most
the last five minutes of them. During a deploy, writes that reach the old
version in its final seconds can also be lost.
