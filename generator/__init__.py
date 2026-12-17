"""PayFlow transaction simulator (step 2).

Modules:
  config            settings from .env and the command line
  reference_data    closed lists, cities, thresholds (mirror of docs/modele_donnees.md)
  pan               synthetic card numbers and Luhn check
  profiles          customer and merchant pools, generated once at start-up
  scenarios         normal flow, labelled fraud scenarios and anomalies
  producer          Kafka producer (Avro, Schema Registry)
  console_consumer  Kafka console consumer (Avro, schema resolution demo)
  register_schema   Schema Registry: compatibility level, checks, registration
"""
