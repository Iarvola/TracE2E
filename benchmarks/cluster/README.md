# Cluster provenance benchmark

This benchmark drives the existing middleware on physical nodes. Source workers
read distinct files and send one byte each to a receiver using `stde2e`. The
receiver combines the provenance into one file. Measurement workers repeatedly
read that file through `stde2e`, causing real remote compliance checks.
Workers use real processes, files and TCP sockets; no mock transport is used.

## Preparation

- Reserve dedicated nodes with your cluster's scheduler if applicable. Run the
  coordinator inside the allocation on a node that can SSH to all selected nodes.
- Start the normal middleware on each node with its public **IPv4** address as
  `--address`. M2M currently connects to port 50051 on remote nodes. Do not
  restart or reconfigure shared middleware for this benchmark.
- Enable noninteractive SSH and host-key verification. Python 3 is required on
  the coordinator; `timeout`, `sha256sum`, `readlink`, and `cat` are required
  on the workers. The receiver port must be free and reachable from sources.
- Build the worker and copy the same binary to the same absolute path on every
  node (including the receiver):

  ```sh
  cargo build --release -p stde2e --example cluster_bench
  ```

- Copy [example.json](example.json) and edit its paths, SSH hosts, middleware
  node addresses, interfaces and cases. `workdir` must already exist, be
  writable and be its canonical absolute path on every node. The interface
  must be the one carrying the traffic of interest. Set optional
  `middleware_url` on a node if its local P2M/O2M endpoint is not
  `http://[::1]:50051`. Set `worker_revision` and `middleware_revision` to
  their actual commits and indicate any uncommitted changes. Preserve any
  patches needed to reconstruct a dirty build. Additional configuration
  fields, such as deployment settings, are preserved in the manifest.

Run once from the coordinator:

```sh
python3 benchmarks/cluster/run.py experiment.json --output results/run-001
```

The output directory must not exist. The runner checks SSH, worker hashes,
middleware node IDs, paths and interface counters before beginning. It stops
on the first failed case and saves the error in the manifest. Each remote
command has a timeout; if SSH disconnects unexpectedly, a remote process may
remain until that timeout. The runner removes its receiver file; source workers
remove their own files on normal exit. If a worker is forcibly terminated,
uniquely named `trace2e-bench-<run-id>-*` files may remain in `workdir`.
Never delete unrelated files or restart middleware to clean up a run.

## Cases and results

Each case selects the **first** `sources` entries, distributes `files` as
evenly as possible among them, and runs `clients` concurrent reader processes
on the receiver. Use zero sources and zero files for a local-only case;
otherwise use at least one file per source. For each repetition a new set of
paths and processes is used. The middleware itself retains in-memory state, so
use dedicated, consistently configured middleware instances and record their
state/restart procedure separately.

`files` counts distinct source files, **not** total references. Processes and
the receiver file can contribute additional references. Before measuring, the
runner queries the result file and checks that every expected source file and
source node appears and that no unexpected remote node appears. A mismatch
aborts the run. `*-samples.csv` contains individual operation latencies;
`case-*-rep-*.json` contains the full observed provenance, summary percentiles,
setup duration and interface-counter deltas. `manifest.json` records the
configuration, node information, binary hashes and run status.

Latency covers a traced one-byte file read, including authorization and report,
but excludes seeking, file opening, setup and warm-up. Multiple clients begin
through an SSH-controlled readiness barrier; starts are not simultaneous at
the nanosecond level. The reported throughput uses coordinator wall time and
therefore includes SSH control and result-collection overhead; longer sample
runs reduce its influence.

Interface counters include **all** traffic on the interface, including SSH,
background traffic and any application traffic; they do not isolate M2M bytes.
RX and TX on different nodes are separate observations of traffic and must not
be added as unique network bytes. Measure idle/background traffic separately,
and use fabric-specific counters if `/sys/class/net` does not represent the
HPC interconnect. This benchmark measures Trace2E scaling, not overhead against
an uninstrumented baseline.
