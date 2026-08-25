"""Core, source-independent pipeline logic — schema and conversion helpers.

Extracted from pipeline/data_pipeline.py (DATA_PLAN.md Task 5, step 1). This is a
conservative move: the vocabularies and pure helpers now live here, with
data_pipeline.py importing them so nothing downstream breaks. The duplicate
converters (rebuild_tables.py, batch_convert_wc_women.py,
consolidate_wc_women.py, thefosh_scraper.py) have NOT been ported yet — that is
later, incremental work.
"""
