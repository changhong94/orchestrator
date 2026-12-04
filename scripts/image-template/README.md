# Idle image snapshot templates

This opt-in path prepares an idle E2B image once, then selects its reusable
snapshot for ordinary image-ID create requests. It does not run the image's
interpreter or application during preparation, and does not maintain a separate
running VM pool per image.

Build the guest-runtime bundle with its `image-metadata` helper first. Run
`prepare.py` with the native console credential file, immutable image registry
record, proxy URL, and a private output catalog path. `--read-budget 0` prepares
only image-tree metadata. A nonzero budget (maximum 512 MiB) reads regular files
uniformly, without following symlinks or crossing filesystems. This is an
explicit preparation cost, not part of measured warm create latency.

Add the resulting absolute catalog paths to the conductor's
`image_template_catalogs` array. Catalogs are scoped to the exact image ID and
credential fingerprint. Requests with custom metadata, environment, workspaces,
MMDS headers or auto-reset keep their existing cold-create behavior. Direct
snapshot requests and running-parent forks remain separate operations. The
returned sandbox records its actual snapshot template as its template ID.

For the private-RAM local template fast path, set
`KUASAR_TEMPLATE_MEMORY_CACHE=1` **only on the intended runner service**. The
sandboxer's restore code then prepares a sparse, read-only RAM representation
in private tmpfs. Each instance pins its inode and Cloud Hypervisor maps it
`MAP_PRIVATE`; writes do not modify the template. The cache requires a standalone immutable
snapshot reference and is namespaced by the customer-key fingerprint. Durable
Snapshot S, its disk graph and normal authentication remain authoritative; the
cache is not a replacement snapshot format or persistence destination.

Cache preparation is one-time work and must be reported separately. It is
triggered by the first restore; `prepare.py` now performs and reports this
priming restore before publishing a catalog. Do not discard this cost as a warmup. Cache contents can be regenerated from the durable snapshot after
host restart. The current total allocated-data budget is 1 GiB. Active VM pins
prevent eviction. If there is insufficient budget, restore retains the existing
on-demand paging path. Disk writes and checkpoints continue through the native
persistent CoW owner and its synchronization barriers.

## Generic prepared restore slots

Configure a runner pool with `prepared_vm: true` and `prepared_restore: true`.
This pool starts an empty CH process and calls `vmm.prepare` for its configured
CPU profile. No guest is booted and no image, snapshot, guest RAM or tenant
credential is installed in an idle slot. The same reserve accepts different
image snapshot templates. Keep an ordinary runner pool for cold/custom creates
and incompatible requests. A booted late-bind image pool uses `prepared_vm`
without `prepared_restore`; those slots are never confused with restore slots.

On claim, the normal durable assignment transfers the preallocated network
lease. Validated snapshot and disk state are prepared normally, then the
existing CH process receives `vm.restore` in CopyOnWrite mode. The existing KVM
and vCPU handles are retained. Network identity renewal, guest acknowledgement,
route readiness and persistence barriers remain in the normal restore path.
The runner owns and reaps an unused child; successful transfer hands the one
child reaper to ServeAndWait. Cancellation or restore failure closes the holder.
If the bounded RAM cache cannot admit a snapshot, its empty holder is released
before the ordinary on-demand restore path is used. This fallback is reported
in runner logs, not counted as KVM reuse.

Custom create options currently use the cold image path rather than modifying
a captured guest state. Running-parent fork remains a distinct operation with
its existing process/memory inheritance semantics.

Measure API request to the client's shell Ready marker and fresh interpreter
print separately. Use the same digest, command and cache preparation policy for
both products; report image preparation, first cache fill and idle-slot/refill
costs separately. Confirm reuse using the same CH PID and a trace showing no
KVM_CREATE_VM or KVM_CREATE_VCPU during claim, not merely the configured flag.

## Deployment validation

Publish catalogs and the matching generic restore-pool flag together with
`activate_catalogs.py --config CONDUCTOR.json --credential CONSOLE.json
--catalog PYTHON.json --catalog NODE.json --catalog RUBY.json --pool-name prepared`.
Run this only after template preparation succeeds and before restarting the conductor.
The helper validates all catalogs before an atomic, fsynced configuration update.
The current prepared-artifact cache requires local snapshot references. Preserve
normal checkpoint destination configuration; remote checkpoint policy does not imply
that these reusable image catalogs must use remote references.

Keep prepared-artifact cache directories private (0700). An empty catalog list with
restore-only slots causes ordinary image requests to take the cold-create fallback;
a configured pool alone does not prove that the image request used it. Validate an
ordinary image-ID request and inspect the prepared restore submission/cache-hit logs.

Keep small durable instance-state files on a suitable persistent filesystem. A
loopback filesystem adds another synchronization layer; measure file and directory
fsync latency before attributing that time to restore processing. Never remove the
state publication barrier or use volatile storage to improve benchmark latency.

## On-demand product preparation

Enable `image_template_preparation` in the conductor configuration to block the
first eligible image-create request until an idle template is durable and its
first restore has passed validation. Concurrent requests for the same owner,
image and preparation command join the same publication lock. This is product
admission, not a benchmark hook. Custom initialization requests retain their
original cold-create semantics; a preparation seed cannot recursively prepare
itself.

```json
{
  "image_template_preparation": {
    "directory": "/srv/fork2/on-demand-templates",
    "command": [
      "/usr/bin/python3", "/opt/fork2/image-template/on_demand.py",
      "--api", "http://127.0.0.1:18080",
      "--proxy", "http://127.0.0.1:18081",
      "--read-budget", "536870912"
    ]
  }
}
```

Use the actual private API/proxy addresses and install `prepare.py` alongside
`on_demand.py`, with the E2B Python SDK available to that interpreter. The command
is operator-owned and invoked without a shell. Credentials are passed on stdin,
not argv; credential/catalog files stay in an owner-only directory. Changing
command arguments changes the catalog key. After changing guest/kernel or other
preparation inputs, use a new directory or command policy revision so that a
stale template is not selected. Invalid catalogs fail validation rather than
silently claiming preparation succeeded.

The example explicitly retains the historical generic 512 MiB file-reading
limit. It does not start the guest Python interpreter. Set `--read-budget 0` for
no guest file-content warming; do not compare the two policies as identical
starts. The helper defaults to zero, not hidden language-specific preparation.
Checkpoint persistence follows the product checkpoint configuration.

Configure the sandboxer/shared controller and runners consistently:

```text
KUASAR_TEMPLATE_MEMORY_CACHE=1
KUASAR_TEMPLATE_MEMORY_CACHE_DIR=/srv/fork2/template-ram
KUASAR_TEMPLATE_CACHE_DEMAND_PREPARE=1
KUASAR_TEMPLATE_MEMORY_BUDGET_BYTES=536870912
```

The budget covers managed expanded template RAM backing, charged by allocated
bytes including nonresident pages, across the cache directory. It is NOT a cap
on total host memory, guest private RAM, encrypted-source page cache or service
PSS. Default without the budget setting remains 1 GiB; zero disables admission.
Use an empty isolated cache when first enabling or reducing the budget; do not
change budgets inconsistently between processes sharing a directory.

On a miss, an eligible base template is prepared synchronously before restore
continues. Snapshot restores also prepare their authenticated shared parent on
a miss; they do not allocate one full prepared RAM copy per child snapshot.
Admission evicts the least-used eligible backing, breaking ties by earliest
admission time. Active leases/hard links are never evicted. Counts are cache
borrows, including parent reuse, not a count of external HTTP requests. Usage
metadata survives ordinary process restart but is disposable, not a security
receipt. Preparation-only accesses do not count as demand use.

If a backing exceeds the budget or all candidates are live, normal authenticated
paging remains available without exceeding the admission budget. Thus one warmup
does not guarantee all 50 subsequent runs are hits under an undersized budget.
Report first-request preparation separately and check actual cache-hit logs.
Durable snapshots are not deleted by cache eviction.

This local policy is deliberately annotated in the code: a separate management
service should ultimately own template lifecycle, budget allocation and eviction
across nodes/workers. No existing service is automatically reconfigured by this
code change.
