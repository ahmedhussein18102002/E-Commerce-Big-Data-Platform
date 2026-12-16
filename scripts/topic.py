"""Create the single clickstream topic, idempotently."""
import os

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError


def create_topic():
    broker = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
    topic = os.getenv("CLICKSTREAM_TOPIC", "clickstream")
    admin = KafkaAdminClient(bootstrap_servers=broker, client_id="clickstream-admin")
    try:
        try:
            admin.create_topics([NewTopic(name=topic, num_partitions=1, replication_factor=1)])
        except TopicAlreadyExistsError:
            pass
    finally:
        admin.close()


if __name__ == "__main__":
    create_topic()
    print("Kafka clickstream topic ready.")
