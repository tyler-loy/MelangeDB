# Azure Blob probe

Step 0 of [phase 39](../../docs/road-to-0.7/plan-phase-39.md): what append blobs do on a real
storage account. It is a tool to run by hand, never part of CI, and it does not use MelangeDB.

For each account it:

1. **Repeats the plan's emulator table** (sealing, append position, `If-Match`, races) and says
   where the account behaves differently. It adds one check the table lacks: writers append while
   another client seals, and every accepted append must be in the sealed blob.
2. **Times a takeover's parts:** sealing, replacing a manifest, downloading a 256 MiB segment.
3. **Measures append latency** with 1 and 16 writers at 1 KiB, 16 KiB and 256 KiB, 5 minutes each,
   one append in flight per writer, capped at 200 a second (20 at 256 KiB).
4. **Soaks** for an hour: 16 writers, 4 KiB, 20 appends a second each, with percentiles per minute.

It works in a container of its own and deletes it afterwards, including after Ctrl+C or `SIGTERM`.
The report never names the storage account.

## What a run costs

With the defaults, at most 3,294,000 appends per account: about **$16 on Standard and $6 on
Premium** at East US LRS list prices (2026-11-28). It prints the estimate before it starts and
stops an account at `--max-writes` (5,000,000). Add a few hours of VM time; a `Standard_D4as_v5`
was $0.172 an hour. One account takes about 1.5 hours.

To measure what `CommitLog:FsyncPolicy = Interval` would cost instead, add `--interval-ms 500`:
every writer then appends once per 500 ms, a 1 MiB cell is added, and an account costs about $1.

## Set up

In Windows PowerShell, signed in with `az login`. Storage account names are global, lowercase
letters and digits; replace `<standard>` and `<premium>`.

```powershell
az group create --name melange-probe --location eastus

az storage account create --resource-group melange-probe --name <standard> --location eastus `
  --sku Standard_LRS --kind StorageV2 --access-tier Hot
az storage account create --resource-group melange-probe --name <premium> --location eastus `
  --sku Premium_LRS --kind BlockBlobStorage

# The VM must be in the same region, or the numbers measure the network in between.
az vm create --resource-group melange-probe --name probe-vm --image Ubuntu2404 `
  --size Standard_D4as_v5 --assign-identity --admin-username azureuser --generate-ssh-keys

# Let the VM's own identity use both accounts, so no key is copied anywhere.
$principal = az vm show --resource-group melange-probe --name probe-vm --query identity.principalId --output tsv
$scope = az group show --name melange-probe --query id --output tsv
az role assignment create --assignee-object-id $principal --assignee-principal-type ServicePrincipal `
  --role "Storage Blob Data Contributor" --scope $scope
```

Leave hierarchical namespace off (it is by default).

## Run

Build a single Linux file and copy it to the VM, from the repository root. `<ip>` is the
`publicIpAddress` that `az vm create` printed.

```powershell
dotnet publish tools/MelangeDB.AzureProbe -c Release -r linux-x64 --self-contained `
  -p:PublishSingleFile=true -o artifacts/azure-probe
scp artifacts/azure-probe/melange-azure-probe azureuser@<ip>:
ssh azureuser@<ip>
```

On the VM. `nohup` keeps it running if the SSH session drops:

```bash
chmod +x melange-azure-probe

# A minute's check first: the behaviour table alone, a few cents.
./melange-azure-probe behaviour \
  --account standard=https://<standard>.blob.core.windows.net \
  --account premium=https://<premium>.blob.core.windows.net

# The whole thing, about 3 hours.
nohup ./melange-azure-probe all \
  --account standard=https://<standard>.blob.core.windows.net \
  --account premium=https://<premium>.blob.core.windows.net > probe.log 2>&1 &
tail -f probe.log
```

A 403 in the first minutes usually means the role assignment has not reached the account yet; wait
and run again.

## Afterwards

```powershell
scp -r azureuser@<ip>:probe-results .
az group delete --name melange-probe
```

Each run's folder holds `report.md` and `latency.csv` (every cell, and per minute). Deleting the
resource group removes the VM, both accounts and everything billed with them.

Exit codes: 0 clean; 2 something differed from the emulator or failed (the report says what); 130
interrupted.

## Against the emulator

To try a change without paying for it, point `env:<NAME>` at a variable holding an
[Azurite](https://github.com/Azure/Azurite) connection string:

```powershell
melange-azure-probe all --account emulator=env:AZURITE --minutes 0.1 --soak-minutes 0.25
```

An emulator's latency figures mean nothing.
