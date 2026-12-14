"""Offline mode: the same pipeline with no AWS account and no network.

    python -m offline.run --rows 1000000

Made-up claims stand in for the OpenFEMA download, DuckDB stands in for Glue
and Athena, and the dbt models, the data tests and the API are the same ones
the AWS deployment uses.
"""
