# YARN Scheduler Benchmark: Pre-Experiment Predictions

Prepared before the complete Capacity and Fair Scheduler run matrix.

## Test assumptions

- Hadoop 3.3.6
- Two NodeManagers
- 6144 MiB YARN memory and 4 vcores total
- Three workload scenarios: baseline, contention, and multi_queue
- Three repetitions per scheduler and scenario
- FIFO, Capacity Scheduler, and Fair Scheduler

## Predictions

| Scenario | Scheduling expectation | Rough estimate |
|---|---|---|
| Baseline | FIFO should be simple and predictable. Capacity and Fair should produce turnaround times close to FIFO because only one or two short jobs compete. | Mean wait: 20-60 s; mean turnaround: 60-130 s |
| Contention | FIFO may place the long job first and queue the short jobs behind it. Capacity should reserve or isolate batch and interactive queues. Fair should reduce long-job dominance and improve short-job wait times. | FIFO short-job wait: 40-90 s; Capacity/Fair short-job wait: 20-70 s |
| Multi_queue | Capacity should give the interactive queue a 40% share and batch a 60% share. Fair should weight interactive jobs twice as heavily. | Interactive wait 15-50 s; batch wait 30-80 s |

## Scheduler hypotheses

1. **FIFO:** The earliest submitted application will receive resources first. The contention scenario is expected to have the weakest short-job latency.
2. **Capacity:** Queue isolation should provide predictable batch/interactive shares, but an undersized queue or AM/container startup overhead may reduce measured isolation.
3. **Fair:** The interactive queue should receive preferential weighted resource allocation, while competing applications should converge toward their queue weights over time.

## Numerical hypotheses

- Throughput: 0.5-1.5 completed jobs per minute.
- Mean memory utilization: 20-70% while applications are active.
- Mean vCore utilization: 25-100%, depending on container startup and map/reduce overlap.
- Jain's fairness index: 0.90-1.00 for three similarly sized memory-second allocations.

## Expected mismatches

- Docker Desktop emulation on Apple Silicon may produce slower Hadoop startup and scheduler transitions.
- YARN application elapsed times can include AM/container startup overhead, so they may not match synthetic workload work_ms values.
- Queue utilization percentages may remain low because completed applications are not active during the final collector poll.
- Capacity queue share may differ from configured 40/60 percentages during single-queue scenarios.

## Actual results

Actual measurements will be recorded in the generated per-run and cross-scheduler result files. Mismatches will be explained in the final report using the measured plots and tables.
