"""Fraud engine of step 5 (docs/etape-5-fraude.md).

Pure Python modules (no pyspark import): the same functions run inside the Spark
streaming job (applyInPandasWithState, src/payflow/jobs/fraud_stream.py), in the
offline replay of the evaluation and in the host tests.
    config.py   load and validate config/fraud_rules.yaml
    geo.py      haversine distance, implied speed
    rules.py    CardState and process_card(): the three rules for one card
    alert.py    alert identifier and alert record (Avro contract fraud_alert_v1)
    metrics.py  precision / recall helpers, detectable fraud by construction
    simulate.py in-memory simulation of the engine (host, fraud-sim)
    dump_alerts.py  alerts of one run, Kafka -> data/fraud/*.jsonl (host, fraud-dump)
    evaluate.py     evaluation of one run against the lake (quality container, fraud-eval)
    fault_drill.py  provoked failure of the evaluation (quality container, fraud-fault)
"""
