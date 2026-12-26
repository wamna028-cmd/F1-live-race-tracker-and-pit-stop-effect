from prometheus_client import Counter, Histogram

batches_processed = Counter("batches_processed", "Batches processed successfully")
batches_failed = Counter("batches_failed", "Batch processing attempts that failed")
rows_written = Counter("rows_written", "Rows written to PostgreSQL", ["table"])
rows_rejected = Counter("rows_rejected", "Rows rejected during cleaning", ["reason"])
dead_letter = Counter("dead_letter", "Batches sent to the dead-letter queue")
processing_seconds = Histogram(
    "processing_seconds", "Wall time to process one batch",
    buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30))
