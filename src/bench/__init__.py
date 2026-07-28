"""Performance measurement harness.

Deliberately separate from `pipeline/`: nothing here runs in production, and
nothing in the pipeline imports it. Its job is to run the same pipeline code
under different Spark configurations and read the cost back out of Spark's own
event log, so `docs/performance.md` quotes numbers someone else can regenerate
rather than numbers someone once saw in a UI.
"""
