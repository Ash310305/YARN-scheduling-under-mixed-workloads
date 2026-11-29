# Agent guide

## Scope

These instructions apply to the full repository. Keep changes small, reproducible, and directly related to YARN benchmarking, Docker cluster configuration, Hadoop Streaming workloads, metrics collection, analysis, or project documentation.

## Project conventions

- Preserve the existing three-scheduler structure: FIFO, Capacity, and Fair.
- Keep active XML configurations as generated outputs under `config/active/`.
- Source shared XML settings from `config/base/`.
- Source scheduler-specific XML settings from `config/schedulers/<scheduler>/`.
- Prefer Python 3 standard-library code unless a script already requires analysis dependencies.
- Host-side tools use Python 3; the embedded Hadoop Streaming mapper and reducer use the bundled Python 2.7 runtime for compatibility with the Hadoop image. Keep those streaming scripts Python 2.7-compatible unless the container runtime is deliberately replaced.
- Use ASCII in source files unless Unicode is already required for a report or notebook.
- Do not commit Docker volumes, HDFS data, virtual environments, raw logs, notebook checkpoints, or local `runs/` output.

## Files to update together

When changing cluster resources or container limits:

- Update `docker/docker-compose.yml`
- Update `docker/env/cluster.env`
- Update the relevant base or scheduler XML files
- Update README resource documentation

When changing workload definitions:

- Update `scripts/workload_generator.py`
- Preserve backward-compatible scenario names: `baseline`, `contention`, and `multi_queue`
- Update submission/collection code if job fields or output records change
- Update README examples and metric documentation

When changing run artifacts:

- Preserve existing top-level run directories under `runs/<run_id>/`
- Keep machine-readable JSON/CSV fields stable when possible
- Document new fields in `collect_metrics.py`, README, and the analysis notebook

## Validation

Use the smallest relevant validation:

```bash
python3 -m compileall scripts
bash -n scripts/apply_scheduler.sh scripts/prepare_hdfs_data.sh
python3 scripts/workload_generator.py --scheduler fifo --scenario contention --dry-run
python3 scripts/collect_metrics.py --help
```

For Docker changes, validate configuration and service startup:

```bash
docker compose -f docker/docker-compose.yml --env-file docker/env/cluster.env config
./scripts/apply_scheduler.sh fifo up
curl --fail http://localhost:8088/ws/v1/cluster/info
```

For a workload change, run one isolated benchmark and verify success in:

- `runs/<run_id>/harness_summary.json`
- `runs/<run_id>/jobs.csv`
- `runs/<run_id>/enriched_jobs.csv`
- `runs/<run_id>/run_metadata.json`

Do not run destructive Docker volume removal commands unless the user explicitly requests a clean reset.

## Editing rules

- Read neighboring scripts and XML before modifying scheduler or metrics behavior.
- Follow existing CLI patterns and print useful success/error messages.
- Avoid destructive shell commands and broad deletion.
- Do not add secrets or environment-specific absolute paths.
- Do not rewrite existing benchmark results unless asked to update or regenerate them.
- Verify documentation commands against the scripts and Compose files before changing README instructions.
