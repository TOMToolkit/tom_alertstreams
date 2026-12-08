"""The requests that ``readstreams`` makes to the Kafka broker of a stream.

write_available_topics() asks each broker for its topics, which the Django admin offers as
suggestions. It asks with get_available_topics() of the stream class, so it also writes the topics
of a stream class that reads from a service other than Kafka (Google Pub/Sub, for example).

get_kafka_consumer_configuration_of_stream() and ConsumerGroupOffsets are for ``readstreams
set-offset``. For each consumer group, a Kafka broker stores how far the group has read in each
partition of a topic: the offset of the next alert that the group receives. A stream that connects
continues from the stored offsets of its group. The offsets are read and changed with the admin
client of the confluent-kafka library, for each stream class that returns its configuration
properties from get_kafka_consumer_configuration().
"""
from __future__ import annotations

import logging
from typing import Any, ClassVar, Literal

from confluent_kafka import ConsumerGroupTopicPartitions, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec

from django.conf import settings
from django.utils import timezone
from django.utils.module_loading import import_string

from tom_alertstreams.models import AlertStreamState

logger = logging.getLogger(__name__)


def write_available_topics() -> None:
    """Ask the broker of each ALERT_STREAMS entry for its topics and write them to the AlertStreamState record.

    ``readstreams`` calls this once, when it starts. The record of a stream is left as it is when
    its stream class does not list topics, and when the request fails.
    """
    for alert_streams_entry in settings.ALERT_STREAMS:
        stream_class_path = alert_streams_entry['STREAM_CLASS_PATH']
        stream_class = import_string(stream_class_path)

        # This stream is created only to ask for the topics. It has no topic handlers, and its
        # listen() is not called.
        alert_stream = stream_class(topic_handlers={}, **alert_streams_entry.get('OPTIONS', {}))
        try:
            available_topics = alert_stream.get_available_topics()
        except NotImplementedError:
            continue
        except Exception as error:
            # Whatever the client library raises (a broker that does not answer, credentials
            # that are refused), readstreams goes on without the suggestions of this stream.
            logger.warning(
                f'{stream_class.__qualname__}: the topics of the broker could not be fetched '
                f'({type(error).__name__}: {error}).'
            )
            continue

        # The names are stored in alphabetical order, which is the order the admin offers them in.
        AlertStreamState.objects.filter(stream_class_path=stream_class_path).update(
            available_topics=sorted(available_topics), available_topics_time=timezone.now()
        )
        logger.info(f'{stream_class.__qualname__}: the broker has {len(available_topics)} topics.')


def get_kafka_consumer_configuration_of_stream(stream_class_path: str) -> dict[str, Any]:
    """Return the confluent-kafka configuration properties of a stream whose stored offsets can be changed now.

    Args:
        stream_class_path: The STREAM_CLASS_PATH of an ALERT_STREAMS entry.

    Returns:
        What ``get_kafka_consumer_configuration()`` of the stream returns. It has a ``group.id``.

    Raises:
        ValueError: If ALERT_STREAMS has no such entry, or if the configuration has no ``group.id``.
        RuntimeError: If ``readstreams`` is listening to the stream.
        NotImplementedError: If the stream class supplies no Kafka configuration.
    """
    # 1. The OPTIONS of the stream's ALERT_STREAMS entry.
    options_by_stream_class_path = {
        alert_streams_entry['STREAM_CLASS_PATH']: alert_streams_entry.get('OPTIONS', {})
        for alert_streams_entry in settings.ALERT_STREAMS
    }
    if stream_class_path not in options_by_stream_class_path:
        raise ValueError(
            f'ALERT_STREAMS has no entry with the STREAM_CLASS_PATH {stream_class_path!r}. '
            f'"readstreams list" prints the STREAM_CLASS_PATH of each stream.'
        )

    # 2. Refuse while a running readstreams has a thread for the stream. A Hopskotch stream that
    # is connected writes its own position over a changed offset, and GCN's broker refuses a
    # change while a stream is connected.
    alert_stream_state = AlertStreamState.objects.filter(stream_class_path=stream_class_path).first()
    statuses_of_a_stream_with_a_thread = (
        AlertStreamState.ReportedStatus.LISTENING, AlertStreamState.ReportedStatus.ERROR,
    )
    if (
        alert_stream_state is not None
        and alert_stream_state.reported_status_is_valid()
        and alert_stream_state.reported_status in statuses_of_a_stream_with_a_thread
    ):
        raise RuntimeError(
            f'readstreams is listening to {stream_class_path}. Set the stream inactive in the Django admin '
            f'and wait until "readstreams list" prints the status "stopped", or stop readstreams. '
            f'Then run the command again.'
        )

    # 3. The configuration of the stream. The stream is created only to ask for it; its listen()
    # is not called. The base class raises NotImplementedError.
    alert_stream = import_string(stream_class_path)(
        topic_handlers={}, **options_by_stream_class_path[stream_class_path]
    )
    kafka_consumer_configuration = alert_stream.get_kafka_consumer_configuration()

    if 'group.id' not in kafka_consumer_configuration:
        raise ValueError(
            f'The Kafka configuration of {stream_class_path} has no group.id. The stream then connects with a '
            f'new consumer group ID each time, and the broker stores no offsets that it continues from. '
            f'Give the stream a group ID in the OPTIONS of its ALERT_STREAMS entry.'
        )
    return kafka_consumer_configuration


class ConsumerGroupOffsets:
    """Reads and changes the offsets that a Kafka broker stores for one consumer group.

    An instance is one connection to the broker. ``readstreams set-offset`` reads and changes the
    offsets with one instance, because GCN limits how often a new client may connect.
    """

    # Each request to the broker waits this long, at most, for the answer.
    REQUEST_TIMEOUT_SECONDS: ClassVar[float] = 10.0

    def __init__(self, kafka_consumer_configuration: dict[str, Any]) -> None:
        """Create the admin client. It connects to the broker when the first request is made.

        Args:
            kafka_consumer_configuration: confluent-kafka configuration properties, with ``group.id``.
        """
        self.group_id: str = kafka_consumer_configuration['group.id']
        # group.id is a property of a consumer: an admin client that is given it logs a warning.
        self.admin_client = AdminClient({
            name: value for name, value in kafka_consumer_configuration.items() if name != 'group.id'
        })

    def get_stored_and_new_offsets(
        self, topic: str, position: Literal['earliest', 'latest']
    ) -> tuple[list[TopicPartition], list[TopicPartition]]:
        """Read, for each partition of a topic, the group's stored offset and the offset of a position.

        Nothing is changed.

        Args:
            topic: The name of one topic of the broker.
            position: ``'earliest'`` for the offset of the oldest alert that the broker still has,
                ``'latest'`` for the offset that the next new alert gets.

        Returns:
            Two lists, each with one ``confluent_kafka.TopicPartition`` for each partition of the
            topic, in the order of the partition numbers. The ``offset`` of the first list is the
            stored offset of the group (below 0 when the broker stores none for the partition);
            the ``offset`` of the second list is the offset of the position.

        Raises:
            ValueError: If the broker has no such topic.
            confluent_kafka.KafkaException: If the broker does not answer or does not accept the
                credentials.
        """
        # The partitions of the topic.
        topic_metadata = self.admin_client.list_topics(topic, timeout=self.REQUEST_TIMEOUT_SECONDS).topics[topic]
        if topic_metadata.error is not None:
            raise ValueError(
                f'The broker gives no partitions for topic {topic!r} ({topic_metadata.error.str()}). GCN and '
                f'Hopskotch answer "Topic authorization failed" for a topic that does not exist.'
            )
        topic_partitions = [TopicPartition(topic, partition_id) for partition_id in sorted(topic_metadata.partitions)]

        # The offsets that the broker stores for the group. The broker returns them in any order.
        stored_offsets_future = self.admin_client.list_consumer_group_offsets(
            [ConsumerGroupTopicPartitions(self.group_id, topic_partitions)],
            request_timeout=self.REQUEST_TIMEOUT_SECONDS,
        )[self.group_id]
        stored_offsets = sorted(
            stored_offsets_future.result().topic_partitions,
            key=lambda topic_partition: topic_partition.partition,
        )

        # The offset of the position in each partition. list_offsets() returns one future for each partition.
        offset_spec = OffsetSpec.earliest() if position == 'earliest' else OffsetSpec.latest()
        offset_futures = self.admin_client.list_offsets(
            {topic_partition: offset_spec for topic_partition in topic_partitions},
            request_timeout=self.REQUEST_TIMEOUT_SECONDS,
        )
        new_offsets = sorted(
            (
                TopicPartition(topic, topic_partition.partition, offset_future.result().offset)
                for topic_partition, offset_future in offset_futures.items()
            ),
            key=lambda topic_partition: topic_partition.partition,
        )

        return stored_offsets, new_offsets

    def set_offsets(self, new_offsets: list[TopicPartition]) -> None:
        """Make the broker store the given offsets for the consumer group.

        Args:
            new_offsets: One ``confluent_kafka.TopicPartition`` for each partition to change, with
                the new offset: the second list that ``get_stored_and_new_offsets()`` returns.

        Raises:
            confluent_kafka.KafkaException: If the broker does not store an offset. A broker
                refuses with "Unknown member" while a consumer that has joined the consumer group
                is connected.
        """
        changed_offsets_future = self.admin_client.alter_consumer_group_offsets(
            [ConsumerGroupTopicPartitions(self.group_id, new_offsets)], request_timeout=self.REQUEST_TIMEOUT_SECONDS
        )[self.group_id]
        # result() does not raise when the broker refuses the offset of a partition: the refusal
        # is the ``error`` of that partition in the result.
        for topic_partition in changed_offsets_future.result().topic_partitions:
            if topic_partition.error is not None:
                raise KafkaException(topic_partition.error)
