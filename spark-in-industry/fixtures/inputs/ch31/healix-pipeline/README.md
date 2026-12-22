# healix-pipeline: run book (reference, Chapter 31)

## 1. The answer first
The job `healix-hourly` writes `<output_dir>/hourly_status_counts/` (Parquet: hour_start_utc, hour_local,
facility_code, status, events) and `<output_dir>/run-manifest.json`. A run is the expected one when its manifest's
SHA-256 is the one fixed for its configuration: for the `test` profile, `691abd8d...ea6a` (96 rows, total 472). The
manifest changes when a setting changes, an input file changes, the package version changes or Spark's version changes;
it does not change with the output folder, the time or the host.

## 2. Build and install (from the workspace root)
    rm -rf labs/ch31/healix-pipeline/build labs/ch31/healix-pipeline/src/healix_pipeline.egg-info wheelhouse/ch31
    python -m pip wheel labs/ch31/healix-pipeline --no-deps --no-build-isolation -w wheelhouse/ch31
    python -m pip install --no-deps --force-reinstall wheelhouse/ch31/healix_pipeline-0.31.0-py3-none-any.whl
The first line deletes what an earlier build left: `build/lib/` keeps files that are no longer declared, and a wheel
built on top of it can contain them (it works here and not on a clean machine).

## 3. Configure
Keys: app_name, session_time_zone (must be UTC), shuffle_partitions (at least 1), clinics (sorted, no repeats),
input_files (in order), output_dir (under output/ch31/). A key takes the value of the last layer that sets it:
1. packaged defaults (`defaults.toml` inside the package), e.g. clinics = all three;
2. the profile `<conf-dir>/<profile>.toml`, e.g. `--profile test` sets the eight input files;
3. the environment `HEALIX_<KEY>`, e.g. `HEALIX_CLINICS=HX-CBD` (scenario c);
4. `--set key=value`, in order, e.g. `--set clinics=HX-PAR,HX-BLK` beats the environment (scenario d).
`HEALIX_PROFILE` and `HEALIX_CONF_DIR` are not keys: they choose the profile and the folder, and `--profile` and
`--conf-dir` beat them (scenario e uses them). Check a change before it goes live with `--check-config`: it prints the
resolved configuration as one line of JSON and starts nothing.

## 4. What a refusal looks like
Exit code 2, nothing on standard output, one line on standard error, no Spark started. For example
`CONFIG ERROR: shuffle_partitions: expected a positive integer, got '0'` and
`CONFIG ERROR: unknown key 'shufle_partitions' in typo.toml`.

## 5. What not to do
- Do not install editable on the server (`pip install -e`): the code that runs is the source tree, not the wheel.
- Do not edit code to change a setting: use a profile, `HEALIX_<KEY>` or `--set`.
- Do not put the source on `PYTHONPATH` instead of installing: there is no command and no package metadata, so the
  manifest cannot be written.

No duration, throughput or size claim is made here.
