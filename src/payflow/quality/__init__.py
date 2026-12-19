"""Data quality of the lake (step 4), run in the "quality" container (no JVM).

    lake_io       Delta tables read with delta-rs (s3:// URIs, MinIO storage_options)
    params        quality parameters read from config/silver_rules.yaml
    frames        pandas computed columns for the checks that span several columns
    suites        Great Expectations suites (GX Core 1.x API, ephemeral context)
    run           .\\pf.ps1 quality        (blocking gate of the pipeline)
    conservation  .\\pf.ps1 reconcile      (each Bronze row in exactly one output table)
    rates         .\\pf.ps1 quality-rates  (measured vs injected rejection rates)
    fault_drill   .\\pf.ps1 quality-fault  (provoked failure on a local altered copy)
    probe         delta-rs read test of the tables (step 4, phase A)
"""
