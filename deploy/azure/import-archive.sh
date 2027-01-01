#!/usr/bin/env bash
# ============================================================
# Bring an archive over from Azure Files
# ============================================================
# Archives used to be files on an Azure Files share mounted into
# the container; they are now blobs. The deploy workflow runs this
# before every deploy, and it copies the share's last archive
#
#   - while the version that is serving still keeps its archives
#     on the share, replacing any earlier copy, or
#   - when there is a share but no blob yet.
#
# From then on it finds nothing to do. The copy is made inside the
# storage account, and the share stays as it is, as a backup.
#
#   import-archive.sh <app> <share and blob container> <file>
#
# It stops the deploy when it cannot tell, or cannot copy: the next
# version would otherwise start without the data.
# ============================================================
set -euo pipefail

app="$1"
container="$2"
file="$3"
: "${SUBSCRIPTION_ID:?}" "${RESOURCE_GROUP:?}" "${STORAGE_ACCOUNT:?}"

fail() { echo "::error::$*"; exit 1; }

# ---- what the serving version uses -------------------------------------------

app_url="https://management.azure.com/subscriptions/$SUBSCRIPTION_ID/resourceGroups/$RESOURCE_GROUP/providers/Microsoft.App/containerApps/$app"
api="api-version=2025-01-01"
on_share=0
deployed="$(az resource list --resource-group "$RESOURCE_GROUP" --resource-type Microsoft.App/containerApps \
  --query "length([?name=='$app'])" -o tsv)"
if [ "$deployed" != "0" ]; then
  revision="$(az rest --method get --url "$app_url?$api" | jq -r '.properties.latestReadyRevisionName // empty')"
  if [ -n "$revision" ]; then
    on_share="$(az rest --method get --url "$app_url/revisions/$revision?$api" |
      jq '[.properties.template.volumes[]? | select(.storageType == "AzureFile")] | length')"
  fi
fi

# ---- what is stored ----------------------------------------------------------

AZURE_STORAGE_ACCOUNT="$STORAGE_ACCOUNT"
AZURE_STORAGE_KEY="$(az storage account keys list --resource-group "$RESOURCE_GROUP" \
  --account-name "$STORAGE_ACCOUNT" --query '[0].value' -o tsv)"
if [ -n "${GITHUB_ACTIONS:-}" ]; then echo "::add-mask::$AZURE_STORAGE_KEY"; fi
export AZURE_STORAGE_ACCOUNT AZURE_STORAGE_KEY AZURE_CORE_ONLY_SHOW_ERRORS=true

az storage container create --name "$container" -o none
if [ "$on_share" = "0" ] &&
  [ "$(az storage blob exists --container-name "$container" --name "$file" --query exists -o tsv)" = "true" ]; then
  echo "$file is in Blob Storage; nothing to bring over."
  exit 0
fi
if [ "$(az storage share exists --name "$container" --query exists -o tsv)" != "true" ] ||
  [ "$(az storage file exists --share-name "$container" --path "$file" --query exists -o tsv)" != "true" ]; then
  echo "There is no $file on a file share; nothing to bring over."
  exit 0
fi

# ---- copy --------------------------------------------------------------------

az storage blob copy start --destination-container "$container" --destination-blob "$file" \
  --source-share "$container" --source-path "$file" -o none
copy=pending
for _ in $(seq 1 60); do
  copy="$(az storage blob show --container-name "$container" --name "$file" --query properties.copy.status -o tsv)"
  [ "$copy" = "pending" ] || break
  sleep 1
done
[ "$copy" = "success" ] || fail "Copying $file from the $container share to Blob Storage ended as '$copy'. Re-run this job to try again."
size="$(az storage blob show --container-name "$container" --name "$file" --query properties.contentLength -o tsv)"
echo "Copied $file ($size bytes) from the $container share to Blob Storage."
