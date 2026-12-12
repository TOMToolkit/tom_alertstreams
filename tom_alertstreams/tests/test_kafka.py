"""Tests for tom_alertstreams/services/kafka.py and the ``readstreams`` sub-commands that ask a broker.

The sub-commands are ``refresh-topics``, ``set-offset`` and ``list --offsets``.

The GCN stream class is the one that lists topics in these tests. ``gcn_kafka.Consumer`` is replaced
by a mock, so no test connects to GCN.

The GCN stream class is also the one with a Kafka configuration. The ``AdminClient`` class that the
module imported is replaced by a mock, so no test of the offsets connects to a broker.
"""
from __future__ import annotations

import datetime
import io
import logging
from unittest.mock import Mock, patch

from confluent_kafka import ConsumerGroupTopicPartitions, KafkaError, KafkaException, TopicPartition
from confluent_kafka.admin import OffsetSpec

from django.core.management import call_command
from django.core.management.base import CommandError
from django.test import SimpleTestCase, TestCase, override_settings
from django.utils import timezone

from tom_alertstreams.models import AlertStreamState, TopicHandlerMapping
from tom_alertstreams.services.kafka import (
    ConsumerGroupOffsets,
    get_kafka_consumer_configuration_for_offset_change,
    get_kafka_consumer_configuration_of_stream,
    write_available_topics,
)
from tom_alertstreams.tests.tests import FAKE_OPTIONS

logger = logging.getLogger(__name__)

KAFKA_MODULE = 'tom_alertstreams.services.kafka'  # the tested module; its logger has this name
GCN_MODULE = 'tom_alertstreams.alertstreams.gcn'  # the first part of the patch target for Consumer

GCN_CLASS_PATH = 'tom_alertstreams.alertstreams.gcn.GCNKafkaAlertStream'
# FakeAlertStream overrides neither get_available_topics() nor get_kafka_consumer_configuration().
FAKE_CLASS_PATH = 'tom_alertstreams.tests.tests.FakeAlertStream'
LOG_ALERT_PATH = 'tom_alertstreams.alert_handlers.log_alert'

GCN_ENTRY = {
    'STREAM_CLASS_PATH': GCN_CLASS_PATH,
    'OPTIONS': {'GCN_KAFKA_CLIENT_ID': 'a client ID', 'GCN_KAFKA_CLIENT_SECRET': 'a client secret'},
}
FAKE_ENTRY = {'STREAM_CLASS_PATH': FAKE_CLASS_PATH, 'OPTIONS': FAKE_OPTIONS}

# The offsets that a broker stores belong to a consumer group, so the tests of the offsets use an
# entry whose stream has a group ID.
GROUP_ID = 'group-id-for-tests'
GCN_ENTRY_WITH_GROUP_ID = {
    'STREAM_CLASS_PATH': GCN_CLASS_PATH,
    'OPTIONS': {**GCN_ENTRY['OPTIONS'], 'KAFKA_CONFIG': {'group.id': GROUP_ID}},
}


@override_settings(ALERT_STREAMS=[GCN_ENTRY, FAKE_ENTRY])
class WriteAvailableTopicsTest(TestCase):
    """write_available_topics() writes the topics of each broker that can be asked for them."""

    def setUp(self) -> None:
        super().setUp()
        consumer_class_patcher = patch(f'{GCN_MODULE}.Consumer')
        self.gcn_consumer_mock = consumer_class_patcher.start().return_value
        self.addCleanup(consumer_class_patcher.stop)

        self.gcn_stream_state = AlertStreamState.objects.create(stream_class_path=GCN_CLASS_PATH)
        self.fake_stream_state = AlertStreamState.objects.create(stream_class_path=FAKE_CLASS_PATH)

    def test_topics_of_the_broker_and_the_time_are_written_to_the_record_of_the_stream(self) -> None:
        self.gcn_consumer_mock.list_topics.return_value.topics = {'gcn.heartbeat': Mock(), 'gcn.circulars': Mock()}

        write_available_topics()

        self.gcn_stream_state.refresh_from_db()
        self.assertEqual(self.gcn_stream_state.available_topics, ['gcn.circulars', 'gcn.heartbeat'])
        self.assertIsNotNone(self.gcn_stream_state.available_topics_time)

    def test_record_of_a_stream_class_that_does_not_list_topics_is_left_as_it_is(self) -> None:
        self.gcn_consumer_mock.list_topics.return_value.topics = {}

        write_available_topics()

        self.fake_stream_state.refresh_from_db()
        self.assertEqual(self.fake_stream_state.available_topics, [])
        self.assertIsNone(self.fake_stream_state.available_topics_time)

    def test_request_that_fails_is_logged_and_the_record_is_left_as_it_is(self) -> None:
        self.gcn_consumer_mock.list_topics.side_effect = KafkaException(
            KafkaError(KafkaError._TRANSPORT, 'Failed to get metadata: Local: Broker transport failure')
        )

        with self.assertLogs(KAFKA_MODULE, level='WARNING') as captured_logs:
            write_available_topics()

        self.assertIn('GCNKafkaAlertStream: the topics of the broker could not be fetched', captured_logs.output[0])
        self.gcn_stream_state.refresh_from_db()
        self.assertIsNone(self.gcn_stream_state.available_topics_time)

    def test_broker_is_not_asked_when_the_topics_were_written_less_than_24_hours_ago(self) -> None:
        AlertStreamState.objects.filter(pk=self.gcn_stream_state.pk).update(
            available_topics=['gcn.heartbeat'], available_topics_time=timezone.now() - datetime.timedelta(hours=23)
        )

        write_available_topics()

        self.gcn_consumer_mock.list_topics.assert_not_called()
        self.gcn_stream_state.refresh_from_db()
        self.assertEqual(self.gcn_stream_state.available_topics, ['gcn.heartbeat'])

    def test_broker_is_asked_when_max_age_is_zero_and_the_topics_were_written_now(self) -> None:
        AlertStreamState.objects.filter(pk=self.gcn_stream_state.pk).update(
            available_topics=['gcn.heartbeat'], available_topics_time=timezone.now()
        )
        self.gcn_consumer_mock.list_topics.return_value.topics = {'gcn.heartbeat': Mock(), 'gcn.circulars': Mock()}

        write_available_topics(max_age=datetime.timedelta(0))

        self.gcn_stream_state.refresh_from_db()
        self.assertEqual(self.gcn_stream_state.available_topics, ['gcn.circulars', 'gcn.heartbeat'])

    def test_broker_is_asked_when_the_topics_were_written_more_than_24_hours_ago(self) -> None:
        AlertStreamState.objects.filter(pk=self.gcn_stream_state.pk).update(
            available_topics=['gcn.heartbeat'], available_topics_time=timezone.now() - datetime.timedelta(hours=25)
        )
        self.gcn_consumer_mock.list_topics.return_value.topics = {'gcn.heartbeat': Mock(), 'gcn.circulars': Mock()}

        write_available_topics()

        self.gcn_stream_state.refresh_from_db()
        self.assertEqual(self.gcn_stream_state.available_topics, ['gcn.circulars', 'gcn.heartbeat'])


@override_settings(ALERT_STREAMS=[GCN_ENTRY, FAKE_ENTRY])
class ReadstreamsRefreshTopicsTest(TestCase):
    """``readstreams refresh-topics`` asks every broker, and prints what the record of each stream then has."""

    def setUp(self) -> None:
        super().setUp()
        consumer_class_patcher = patch(f'{GCN_MODULE}.Consumer')
        self.gcn_consumer_mock = consumer_class_patcher.start().return_value
        self.addCleanup(consumer_class_patcher.stop)

        self.printed_text = io.StringIO()  # what the command prints

    def test_broker_is_asked_although_its_topics_were_written_now_and_their_number_is_printed(self) -> None:
        AlertStreamState.objects.create(
            stream_class_path=GCN_CLASS_PATH, available_topics=['gcn.heartbeat'], available_topics_time=timezone.now()
        )
        self.gcn_consumer_mock.list_topics.return_value.topics = {'gcn.heartbeat': Mock(), 'gcn.circulars': Mock()}

        call_command('readstreams', 'refresh-topics', stdout=self.printed_text)

        self.gcn_consumer_mock.list_topics.assert_called_once()
        self.assertIn(f'{GCN_CLASS_PATH}: 2 topics, written ', self.printed_text.getvalue())

    def test_stream_whose_class_does_not_list_topics_is_printed_with_no_topics(self) -> None:
        AlertStreamState.objects.create(stream_class_path=FAKE_CLASS_PATH)
        self.gcn_consumer_mock.list_topics.return_value.topics = {}

        call_command('readstreams', 'refresh-topics', stdout=self.printed_text)

        self.assertIn(f'{FAKE_CLASS_PATH}: no topics written', self.printed_text.getvalue())


def create_alert_stream_state(reported_status: str, report_is_valid: bool) -> AlertStreamState:
    """Create the record of the GCN stream as readstreams leaves it after a report of the given status."""
    report_time = timezone.now() - datetime.timedelta(seconds=0 if report_is_valid else 3600)
    return AlertStreamState.objects.create(
        stream_class_path=GCN_CLASS_PATH,
        reported_status=reported_status,
        reported_status_time=report_time,
        reported_status_valid_until=report_time + datetime.timedelta(seconds=15),
    )


def make_admin_client_answer(
    admin_client_mock: Mock, topic: str, stored_offsets: dict[int, int], offsets_of_position: dict[int, int]
) -> None:
    """Make the mock of the admin client answer as a broker that has the given topic.

    Args:
        admin_client_mock: The mock that the tested code gets from ``AdminClient(...)``.
        topic: The name of the topic.
        stored_offsets: For each partition number, the offset that the broker stores for the group.
        offsets_of_position: For each partition number, the offset that ``list_offsets()`` gives.
    """
    # list_topics() returns the metadata of the cluster, whose ``topics`` is a dict by topic name.
    admin_client_mock.list_topics.return_value.topics = {
        topic: Mock(error=None, partitions=dict.fromkeys(offsets_of_position))
    }

    # A broker returns the stored offsets in any order. Here: the highest partition number first.
    stored_offsets_future = Mock()
    stored_offsets_future.result.return_value.topic_partitions = [
        TopicPartition(topic, partition_id, offset)
        for partition_id, offset in sorted(stored_offsets.items(), reverse=True)
    ]
    admin_client_mock.list_consumer_group_offsets.return_value = {GROUP_ID: stored_offsets_future}

    # list_offsets() returns one future for each partition. Its result has the ``offset``.
    admin_client_mock.list_offsets.return_value = {
        TopicPartition(topic, partition_id): Mock(**{'result.return_value.offset': offset})
        for partition_id, offset in offsets_of_position.items()
    }

    # alter_consumer_group_offsets() answers with the offsets it was given, as a broker that stored them.
    def alter_consumer_group_offsets(
        requests: list[ConsumerGroupTopicPartitions], request_timeout: float
    ) -> dict[str, Mock]:
        changed_offsets_future = Mock()
        changed_offsets_future.result.return_value.topic_partitions = requests[0].topic_partitions
        return {requests[0].group_id: changed_offsets_future}

    admin_client_mock.alter_consumer_group_offsets.side_effect = alter_consumer_group_offsets


def partitions_and_offsets(topic_partitions: list[TopicPartition]) -> list[tuple[int, int]]:
    """Return (partition number, offset) of each TopicPartition, for assertEqual."""
    return [(topic_partition.partition, topic_partition.offset) for topic_partition in topic_partitions]


@override_settings(ALERT_STREAMS=[GCN_ENTRY_WITH_GROUP_ID, FAKE_ENTRY])
class GetKafkaConsumerConfigurationOfStreamTest(TestCase):
    """The configuration is returned at any time to read the offsets, and to change them only for a stopped stream.

    get_kafka_consumer_configuration_of_stream() is for reading the stored offsets, and
    get_kafka_consumer_configuration_for_offset_change() is for changing them.
    """

    def test_configuration_of_the_stream_of_the_entry_is_returned(self) -> None:
        kafka_consumer_configuration = get_kafka_consumer_configuration_of_stream(GCN_CLASS_PATH)

        self.assertEqual(kafka_consumer_configuration['group.id'], GROUP_ID)
        self.assertEqual(kafka_consumer_configuration['bootstrap.servers'], 'kafka.gcn.nasa.gov')

    def test_stream_class_path_with_no_entry_is_refused(self) -> None:
        with self.assertRaises(ValueError) as raised:
            get_kafka_consumer_configuration_of_stream('my_tom.alertstreams.MyAlertStream')

        self.assertIn("no entry with the STREAM_CLASS_PATH 'my_tom.alertstreams.MyAlertStream'", str(raised.exception))

    def test_stream_that_a_running_readstreams_has_a_thread_for_is_refused(self) -> None:
        for reported_status in (AlertStreamState.ReportedStatus.LISTENING, AlertStreamState.ReportedStatus.ERROR):
            with self.subTest(reported_status=reported_status):
                alert_stream_state = create_alert_stream_state(reported_status, report_is_valid=True)

                with self.assertRaises(RuntimeError) as raised:
                    get_kafka_consumer_configuration_for_offset_change(GCN_CLASS_PATH)

                self.assertIn(
                    f'The status of {GCN_CLASS_PATH} is "{reported_status.value}"', str(raised.exception)
                )
                alert_stream_state.delete()

    def test_stream_that_readstreams_does_not_listen_to_is_not_refused(self) -> None:
        # readstreams has stopped the stream, or the last report is from a readstreams that no longer runs.
        for reported_status, report_is_valid in (
            (AlertStreamState.ReportedStatus.STOPPED, True),
            (AlertStreamState.ReportedStatus.NO_TOPIC_HANDLER_MAPPINGS, True),
            (AlertStreamState.ReportedStatus.LISTENING, False),
        ):
            with self.subTest(reported_status=reported_status, report_is_valid=report_is_valid):
                alert_stream_state = create_alert_stream_state(reported_status, report_is_valid)

                kafka_consumer_configuration = get_kafka_consumer_configuration_for_offset_change(GCN_CLASS_PATH)

                self.assertEqual(kafka_consumer_configuration['group.id'], GROUP_ID)
                alert_stream_state.delete()

    def test_configuration_to_read_the_offsets_is_returned_for_a_stream_that_readstreams_listens_to(self) -> None:
        create_alert_stream_state(AlertStreamState.ReportedStatus.LISTENING, report_is_valid=True)

        kafka_consumer_configuration = get_kafka_consumer_configuration_of_stream(GCN_CLASS_PATH)

        self.assertEqual(kafka_consumer_configuration['group.id'], GROUP_ID)

    def test_stream_class_that_supplies_no_kafka_configuration_is_refused(self) -> None:
        with self.assertRaises(NotImplementedError) as raised:
            get_kafka_consumer_configuration_of_stream(FAKE_CLASS_PATH)

        self.assertIn('FakeAlertStream does not supply a Kafka configuration', str(raised.exception))

    @override_settings(ALERT_STREAMS=[GCN_ENTRY])
    def test_configuration_with_no_group_id_is_refused(self) -> None:
        with self.assertRaises(ValueError) as raised:
            get_kafka_consumer_configuration_of_stream(GCN_CLASS_PATH)

        self.assertIn('has no group.id', str(raised.exception))


class ConsumerGroupOffsetsTest(SimpleTestCase):
    """ConsumerGroupOffsets reads and changes the offsets of its group with one admin client."""

    def setUp(self) -> None:
        super().setUp()
        admin_client_class_patcher = patch(f'{KAFKA_MODULE}.AdminClient')
        self.admin_client_class_mock = admin_client_class_patcher.start()
        self.addCleanup(admin_client_class_patcher.stop)
        self.admin_client_mock = self.admin_client_class_mock.return_value

        self.consumer_group_offsets = ConsumerGroupOffsets(
            {'bootstrap.servers': 'kafka.example.org', 'group.id': GROUP_ID}
        )

    def test_admin_client_is_created_once_with_the_properties_other_than_the_group_id(self) -> None:
        make_admin_client_answer(
            self.admin_client_mock, 'gcn.heartbeat', stored_offsets={0: 500}, offsets_of_position={0: 900}
        )

        _, new_offsets = self.consumer_group_offsets.get_stored_and_new_offsets('gcn.heartbeat', 'latest')
        self.consumer_group_offsets.set_offsets(new_offsets)

        self.admin_client_class_mock.assert_called_once_with({'bootstrap.servers': 'kafka.example.org'})

    def test_stored_and_new_offsets_are_returned_in_the_order_of_the_partition_numbers(self) -> None:
        make_admin_client_answer(
            self.admin_client_mock, 'gcn.heartbeat',
            stored_offsets={0: 500, 1: 70}, offsets_of_position={0: 900, 1: 80},
        )

        stored_offsets, new_offsets = self.consumer_group_offsets.get_stored_and_new_offsets(
            'gcn.heartbeat', 'latest'
        )

        self.assertEqual(partitions_and_offsets(stored_offsets), [(0, 500), (1, 70)])
        self.assertEqual(partitions_and_offsets(new_offsets), [(0, 900), (1, 80)])

    def test_position_decides_which_offset_of_each_partition_the_broker_is_asked_for(self) -> None:
        make_admin_client_answer(
            self.admin_client_mock, 'gcn.heartbeat', stored_offsets={0: 500}, offsets_of_position={0: 100}
        )

        for position, offset_spec in (('earliest', OffsetSpec.earliest()), ('latest', OffsetSpec.latest())):
            with self.subTest(position=position):
                self.consumer_group_offsets.get_stored_and_new_offsets('gcn.heartbeat', position)

                # list_offsets() was given a dict: TopicPartition -> OffsetSpec.
                requested_offset_specs = self.admin_client_mock.list_offsets.call_args.args[0]
                self.assertEqual(list(requested_offset_specs.values()), [offset_spec])

    def test_topic_that_the_broker_does_not_have_is_refused(self) -> None:
        # GCN and Hopskotch answer with this error for a topic that does not exist.
        topic_authorization_failed = KafkaError(
            KafkaError.TOPIC_AUTHORIZATION_FAILED, 'Broker: Topic authorization failed'
        )
        self.admin_client_mock.list_topics.return_value.topics = {
            'gcn.heartbeet': Mock(error=topic_authorization_failed, partitions={})
        }

        with self.assertRaises(ValueError) as raised:
            self.consumer_group_offsets.get_stored_and_new_offsets('gcn.heartbeet', 'latest')

        self.assertIn(
            "no partitions for topic 'gcn.heartbeet' (Broker: Topic authorization failed)", str(raised.exception)
        )

    def test_new_offsets_are_given_to_the_broker_for_the_group(self) -> None:
        make_admin_client_answer(
            self.admin_client_mock, 'gcn.heartbeat', stored_offsets={0: 500}, offsets_of_position={0: 900}
        )
        new_offsets = [TopicPartition('gcn.heartbeat', 0, 900)]

        self.consumer_group_offsets.set_offsets(new_offsets)

        # alter_consumer_group_offsets() was given a list with one ConsumerGroupTopicPartitions.
        request = self.admin_client_mock.alter_consumer_group_offsets.call_args.args[0][0]
        self.assertEqual(request.group_id, GROUP_ID)
        self.assertEqual(request.topic_partitions, new_offsets)

    def test_offset_that_the_broker_refuses_is_raised_as_a_kafka_exception(self) -> None:
        # GCN's broker gives this answer while a consumer of the group is connected: result() does
        # not raise, and the partition in the result has the error.
        unknown_member = KafkaError(KafkaError.UNKNOWN_MEMBER_ID, 'Broker: Unknown member')
        changed_offsets_future = Mock()
        changed_offsets_future.result.return_value.topic_partitions = [Mock(error=unknown_member)]
        self.admin_client_mock.alter_consumer_group_offsets.return_value = {GROUP_ID: changed_offsets_future}

        with self.assertRaises(KafkaException) as raised:
            self.consumer_group_offsets.set_offsets([TopicPartition('gcn.heartbeat', 0, 900)])

        self.assertIs(raised.exception.args[0], unknown_member)


@override_settings(ALERT_STREAMS=[GCN_ENTRY_WITH_GROUP_ID])
class ReadstreamsSetOffsetTest(TestCase):
    """``readstreams set-offset`` prints the stored and the new offsets, asks, and changes them."""

    def setUp(self) -> None:
        super().setUp()
        admin_client_class_patcher = patch(f'{KAFKA_MODULE}.AdminClient')
        self.admin_client_class_mock = admin_client_class_patcher.start()
        self.addCleanup(admin_client_class_patcher.stop)
        self.admin_client_mock = self.admin_client_class_mock.return_value

        self.printed_text = io.StringIO()  # what the command prints

    def offsets_given_to_the_broker(self) -> list[tuple[int, int]]:
        """Return (partition number, offset) of each offset that the command asked the broker to store."""
        request = self.admin_client_mock.alter_consumer_group_offsets.call_args.args[0][0]
        return partitions_and_offsets(request.topic_partitions)

    def test_offsets_are_printed_and_then_changed_when_the_answer_is_yes(self) -> None:
        make_admin_client_answer(
            self.admin_client_mock, 'gcn.heartbeat', stored_offsets={0: 500}, offsets_of_position={0: 900}
        )

        with patch('builtins.input', return_value='yes'):
            call_command(
                'readstreams', 'set-offset', GCN_CLASS_PATH, 'gcn.heartbeat', 'latest', stdout=self.printed_text
            )

        self.assertEqual(
            self.printed_text.getvalue(),
            f'The alert stream configuration has no problems.\n'
            f'Topic gcn.heartbeat, consumer group {GROUP_ID}:\n'
            f'    partition 0: stored offset 500, new offset 900 (latest)\n'
            f'The broker has stored the new offsets. The stream starts from them when it next connects.\n',
        )
        self.assertEqual(self.offsets_given_to_the_broker(), [(0, 900)])

    def test_offsets_are_not_changed_when_the_answer_is_not_yes(self) -> None:
        make_admin_client_answer(
            self.admin_client_mock, 'gcn.heartbeat', stored_offsets={0: 500}, offsets_of_position={0: 900}
        )

        with patch('builtins.input', return_value='no'):
            call_command(
                'readstreams', 'set-offset', GCN_CLASS_PATH, 'gcn.heartbeat', 'latest', stdout=self.printed_text
            )

        self.assertIn('The stored offsets are not changed.\n', self.printed_text.getvalue())
        self.admin_client_mock.alter_consumer_group_offsets.assert_not_called()

    def test_no_input_option_changes_the_offsets_and_asks_nothing(self) -> None:
        make_admin_client_answer(
            self.admin_client_mock, 'gcn.heartbeat', stored_offsets={0: 500}, offsets_of_position={0: 900}
        )

        with patch('builtins.input') as input_mock:
            call_command(
                'readstreams', 'set-offset', GCN_CLASS_PATH, 'gcn.heartbeat', 'latest', '--no-input',
                stdout=self.printed_text,
            )

        input_mock.assert_not_called()
        self.assertEqual(self.offsets_given_to_the_broker(), [(0, 900)])

    def test_earliest_prints_how_many_alerts_the_handlers_receive_for_the_second_time(self) -> None:
        # Partition 0: the group has read up to offset 500, and the broker still has the alerts from
        # offset 100. Partition 1: the broker stores no offset for the group (confluent-kafka gives -1001).
        make_admin_client_answer(
            self.admin_client_mock, 'gcn.heartbeat',
            stored_offsets={0: 500, 1: -1001}, offsets_of_position={0: 100, 1: 30},
        )

        call_command(
            'readstreams', 'set-offset', GCN_CLASS_PATH, 'gcn.heartbeat', 'earliest', '--no-input',
            stdout=self.printed_text,
        )

        self.assertIn(
            '    partition 0: stored offset 500, new offset 100 (earliest)\n'
            '    partition 1: stored offset none, new offset 30 (earliest)\n'
            'Alerts that the handlers of the topic then receive for the second time: 400\n',
            self.printed_text.getvalue(),
        )
        self.assertEqual(self.offsets_given_to_the_broker(), [(0, 100), (1, 30)])

    # The three tests below: each type of exception that tom_alertstreams.services.kafka raises
    # ends the command with the message of the exception, and exit status 1 (CommandError).

    def test_stream_that_readstreams_listens_to_is_refused_before_a_connection_is_made(self) -> None:
        create_alert_stream_state(AlertStreamState.ReportedStatus.LISTENING, report_is_valid=True)

        with self.assertRaises(CommandError) as raised:  # from a RuntimeError
            call_command(
                'readstreams', 'set-offset', GCN_CLASS_PATH, 'gcn.heartbeat', 'latest', '--no-input',
                stdout=self.printed_text,
            )

        self.assertIn(f'The status of {GCN_CLASS_PATH} is "listening"', str(raised.exception))
        self.admin_client_class_mock.assert_not_called()

    def test_stream_class_path_with_no_entry_is_refused(self) -> None:
        with self.assertRaises(CommandError) as raised:  # from a ValueError
            call_command(
                'readstreams', 'set-offset', 'my_tom.alertstreams.MyAlertStream', 'gcn.heartbeat', 'latest',
                '--no-input', stdout=self.printed_text,
            )

        self.assertIn('ALERT_STREAMS has no entry with the STREAM_CLASS_PATH', str(raised.exception))

    def test_error_of_the_broker_ends_the_command_with_the_text_of_the_kafka_error(self) -> None:
        self.admin_client_mock.list_topics.side_effect = KafkaException(
            KafkaError(KafkaError._TRANSPORT, 'Failed to get metadata: Local: Broker transport failure')
        )

        with self.assertRaises(CommandError) as raised:  # from a KafkaException
            call_command(
                'readstreams', 'set-offset', GCN_CLASS_PATH, 'gcn.heartbeat', 'latest', '--no-input',
                stdout=self.printed_text,
            )

        self.assertIn('Failed to get metadata: Local: Broker transport failure', str(raised.exception))


@override_settings(ALERT_STREAMS=[GCN_ENTRY_WITH_GROUP_ID, FAKE_ENTRY])
class ReadstreamsListOffsetsTest(TestCase):
    """``readstreams list --offsets`` also prints the offsets of each topic in the mappings of a stream."""

    def setUp(self) -> None:
        super().setUp()
        admin_client_class_patcher = patch(f'{KAFKA_MODULE}.AdminClient')
        self.admin_client_class_mock = admin_client_class_patcher.start()
        self.addCleanup(admin_client_class_patcher.stop)
        self.admin_client_mock = self.admin_client_class_mock.return_value

        self.printed_text = io.StringIO()  # what the command prints

        # readstreams listens to the GCN stream. Its offsets can be read then, although not changed.
        self.gcn_stream_state = create_alert_stream_state(
            AlertStreamState.ReportedStatus.LISTENING, report_is_valid=True
        )

    def create_mapping_to_log_alert(self, alert_stream_state: AlertStreamState, topic: str) -> None:
        TopicHandlerMapping.objects.create(stream_state=alert_stream_state, topic=topic, handler=LOG_ALERT_PATH)

    def test_stored_and_latest_offset_of_each_partition_are_printed_after_the_mappings(self) -> None:
        self.create_mapping_to_log_alert(self.gcn_stream_state, 'gcn.heartbeat')
        make_admin_client_answer(
            self.admin_client_mock, 'gcn.heartbeat',
            stored_offsets={0: 500, 1: -1001},  # -1001: the broker stores no offset for partition 1
            offsets_of_position={0: 900, 1: 30},
        )

        call_command('readstreams', 'list', '--offsets', stdout=self.printed_text)

        self.assertIn(
            f'    gcn.heartbeat -> {LOG_ALERT_PATH}\n'
            f'    offsets of consumer group {GROUP_ID}:\n'
            f'        gcn.heartbeat partition 0: stored offset 500, latest offset 900\n'
            f'        gcn.heartbeat partition 1: stored offset none, latest offset 30\n',
            self.printed_text.getvalue(),
        )
        self.admin_client_class_mock.assert_called_once()  # one connection to the broker

    def test_list_with_no_offsets_option_connects_to_no_broker(self) -> None:
        self.create_mapping_to_log_alert(self.gcn_stream_state, 'gcn.heartbeat')

        call_command('readstreams', 'list', stdout=self.printed_text)

        self.admin_client_class_mock.assert_not_called()
        self.assertNotIn('offsets', self.printed_text.getvalue())

    def test_stream_class_with_no_kafka_configuration_is_printed_with_the_reason(self) -> None:
        fake_stream_state = AlertStreamState.objects.create(stream_class_path=FAKE_CLASS_PATH)
        self.create_mapping_to_log_alert(fake_stream_state, 'fake.topic')

        call_command('readstreams', 'list', '--offsets', stdout=self.printed_text)

        self.assertRegex(
            self.printed_text.getvalue(),
            r'    offsets: not read\. .*FakeAlertStream does not supply a Kafka configuration',
        )
        self.admin_client_class_mock.assert_not_called()  # the GCN stream has no mapping in this test

    def test_topic_that_the_broker_does_not_have_is_printed_with_the_reason_and_the_next_topic_is_asked(self) -> None:
        self.create_mapping_to_log_alert(self.gcn_stream_state, 'gcn.heartbeet')
        self.create_mapping_to_log_alert(self.gcn_stream_state, 'gcn.heartbeat')
        make_admin_client_answer(
            self.admin_client_mock, 'gcn.heartbeat', stored_offsets={0: 500}, offsets_of_position={0: 900}
        )
        # GCN and Hopskotch answer with this error for a topic that does not exist.
        self.admin_client_mock.list_topics.return_value.topics['gcn.heartbeet'] = Mock(
            error=KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED, 'Broker: Topic authorization failed'),
            partitions={},
        )

        call_command('readstreams', 'list', '--offsets', stdout=self.printed_text)

        self.assertIn(
            "        gcn.heartbeet: not read. The broker gives no partitions for topic 'gcn.heartbeet'",
            self.printed_text.getvalue(),
        )
        self.assertIn(
            '        gcn.heartbeat partition 0: stored offset 500, latest offset 900\n', self.printed_text.getvalue()
        )

    def test_broker_that_does_not_answer_is_asked_for_one_topic_only(self) -> None:
        self.create_mapping_to_log_alert(self.gcn_stream_state, 'gcn.heartbeat')
        self.create_mapping_to_log_alert(self.gcn_stream_state, 'gcn.circulars')
        self.admin_client_mock.list_topics.side_effect = KafkaException(
            KafkaError(KafkaError._TRANSPORT, 'Failed to get metadata: Local: Broker transport failure')
        )

        call_command('readstreams', 'list', '--offsets', stdout=self.printed_text)

        self.assertIn('        gcn.heartbeat: not read. ', self.printed_text.getvalue())
        self.assertIn('Failed to get metadata: Local: Broker transport failure', self.printed_text.getvalue())
        self.admin_client_mock.list_topics.assert_called_once()
