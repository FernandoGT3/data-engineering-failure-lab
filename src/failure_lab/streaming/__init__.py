"""Streaming and CDC experiments: PostgreSQL, Debezium, Kafka, a consumer and DuckDB.

Optional. Nothing outside this package imports it, except the command line when asked to, and
it needs the ``streaming`` extra and Docker. From the batch lab it takes the generator of orders,
the comparison of states and the journal. It has its own oracle, because it judges another truth.
"""
