"""RabbitMQ topology shared by ingestor, worker and scripts (keep identical in both images)."""
QUEUE = "batches.raw"
DEAD_QUEUE = "batches.dead"
DLX = "batches.dlx"
DEAD_KEY = "dead"


def declare_topology(channel) -> None:
    channel.exchange_declare(exchange=DLX, exchange_type="direct", durable=True)
    channel.queue_declare(queue=DEAD_QUEUE, durable=True)
    channel.queue_bind(queue=DEAD_QUEUE, exchange=DLX, routing_key=DEAD_KEY)
    channel.queue_declare(
        queue=QUEUE, durable=True,
        arguments={"x-dead-letter-exchange": DLX, "x-dead-letter-routing-key": DEAD_KEY},
    )
