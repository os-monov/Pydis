# Benchmarks

The [harness suite](harness/README.md) measures pydis on four synthetic workloads: long-history requests, cold continuation with tools, subagent discovery and an SDK-shaped file-reading session.

Every workload passes semantic and persistence checks before timing. Model output is scripted; file-view tools perform real local I/O. The suite retains raw samples and the runtime/source information needed to reproduce the results.

[Current results](harness/results/current/README.md) · [Run the suite](harness/README.md)
