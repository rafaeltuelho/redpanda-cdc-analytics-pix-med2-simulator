"""MED 2.0 recovery engine.

The engine plays DICT/GRAF, the BCB component that traces, prioritizes and coordinates a funds
recovery across institutions. It reads only through Redpanda SQL (live topics + Iceberg
history) and acts only by writing to the banks' Postgres, as each bank's MED back office would.
CDC brings every action back into the topics, where the engine confirms it.
"""
