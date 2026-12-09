"""Tests for tom_alertstreams/alertstreams/hopskotch.py.

No test connects to Hopskotch: the hop-client names that the module imported (``Stream``,
``Auth``, ``list_topics``) are replaced by mocks. The tests need the hop-client library to be
installed (the ``hopskotch`` extra), because the module imports it.
"""
from __future__ import annotations

import logging
from unittest.mock import Mock, patch

from confluent_kafka import KafkaError, KafkaException
from hop.io import StartPosition
from pydantic import ValidationError

from django.test import SimpleTestCase

from tom_alertstreams.alert_handlers import log_alert
from tom_alertstreams.alertstreams.hopskotch import HopskotchAlertStream

logger = logging.getLogger(__name__)

# The hopskotch module's dotted path: the first part of each patch target.
HOPSKOTCH_MODULE = 'tom_alertstreams.alertstreams.hopskotch'

HOPSKOTCH_OPTIONS = {
    'URL': 'kafka://kafka.scimma.org/',
    'GROUP_ID': 'not-a-real-username-group-for-tests',
    'USERNAME': 'not-a-real-username',
    'PASSWORD': 'not-a-real-password',
}

# The topics that the mock of list_topics() returns as the broker's topics.
TOPICS_ON_BROKER = ['__consumer_offsets', 'sys.heartbeat', 'hermes.test', 'gcn.classic.text.LVC_INITIAL',
                    'gcn.classic.text.SWIFT_POINTDIR']


class HopskotchTestCase(SimpleTestCase):
    """Replaces the hop-client names that the hopskotch module imported, so no test connects."""

    def setUp(self) -> None:
        super().setUp()
        stream_class_patcher = patch(f'{HOPSKOTCH_MODULE}.Stream')
        self.stream_class_mock = stream_class_patcher.start()
        self.addCleanup(stream_class_patcher.stop)

        auth_class_patcher = patch(f'{HOPSKOTCH_MODULE}.Auth')
        self.auth_class_mock = auth_class_patcher.start()
        self.addCleanup(auth_class_patcher.stop)

        list_topics_patcher = patch(f'{HOPSKOTCH_MODULE}.list_topics')
        self.list_topics_mock = list_topics_patcher.start()
        self.addCleanup(list_topics_patcher.stop)

        # hop.io.list_topics() returns a dictionary whose keys are the topic names.
        self.list_topics_mock.return_value = dict.fromkeys(TOPICS_ON_BROKER)
        # Stream(...).open(...) returns the consumer that listen() reads from.
        self.hop_consumer_mock = self.stream_class_mock.return_value.open.return_value


class HopskotchConfigTest(HopskotchTestCase):

    def test_empty_username_is_refused_with_the_option_name(self) -> None:
        options_with_empty_username = {**HOPSKOTCH_OPTIONS, 'USERNAME': ''}

        with self.assertRaises(ValidationError) as raised:
            HopskotchAlertStream(topic_handlers={}, **options_with_empty_username)

        self.assertIn('USERNAME', str(raised.exception))

    def test_start_position_other_than_latest_or_earliest_is_refused(self) -> None:
        with self.assertRaises(ValidationError) as raised:
            HopskotchAlertStream(topic_handlers={}, **HOPSKOTCH_OPTIONS, START_POSITION='earliest')

        self.assertIn('START_POSITION', str(raised.exception))


class HopskotchKafkaConsumerConfigurationTest(HopskotchTestCase):

    def test_configuration_has_the_server_of_the_url_the_group_id_and_the_properties_of_the_auth_object(self) -> None:
        # A hop Auth object, when called, returns its confluent-kafka properties for authentication.
        self.auth_class_mock.return_value.return_value = {
            'sasl.username': 'not-a-real-username', 'sasl.password': 'not-a-real-password',
        }
        alert_stream = HopskotchAlertStream(topic_handlers={}, **HOPSKOTCH_OPTIONS)

        kafka_consumer_configuration = alert_stream.get_kafka_consumer_configuration()

        self.auth_class_mock.assert_called_once_with('not-a-real-username', 'not-a-real-password')
        self.assertEqual(kafka_consumer_configuration, {
            'bootstrap.servers': 'kafka.scimma.org',
            'group.id': 'not-a-real-username-group-for-tests',
            'sasl.username': 'not-a-real-username',
            'sasl.password': 'not-a-real-password',
        })


class HopskotchTopicPatternTest(HopskotchTestCase):
    """Which handlers a topic gets, and which topics are subscribed to, when a topic is a pattern."""

    def setUp(self) -> None:
        super().setUp()
        # Each handler is a different object, so a test can tell which one was chosen.
        self.handlers = Mock()

    def test_exact_name_is_used_before_a_pattern(self) -> None:
        alert_stream = HopskotchAlertStream(topic_handlers={
            'hermes.*': [self.handlers.for_pattern],
            'hermes.test': [self.handlers.for_exact_name],
        }, **HOPSKOTCH_OPTIONS)

        self.assertEqual(alert_stream.get_handlers_for_topic('hermes.test'), [self.handlers.for_exact_name])

    def test_first_pattern_that_matches_is_used(self) -> None:
        alert_stream = HopskotchAlertStream(topic_handlers={
            'gcn.classic.text.LVC*': [self.handlers.for_lvc],
            'gcn.classic.text.*': [self.handlers.for_all_text],
        }, **HOPSKOTCH_OPTIONS)

        self.assertEqual(alert_stream.get_handlers_for_topic('gcn.classic.text.LVC_INITIAL'),
                         [self.handlers.for_lvc])
        self.assertEqual(alert_stream.get_handlers_for_topic('gcn.classic.text.SWIFT_POINTDIR'),
                         [self.handlers.for_all_text])

    def test_asterisk_alone_is_used_when_nothing_else_matches(self) -> None:
        alert_stream = HopskotchAlertStream(topic_handlers={
            '*': [self.handlers.for_asterisk],
            'hermes.*': [self.handlers.for_pattern],
        }, **HOPSKOTCH_OPTIONS)

        self.assertEqual(alert_stream.get_handlers_for_topic('hermes.test'), [self.handlers.for_pattern])
        self.assertEqual(alert_stream.get_handlers_for_topic('sys.heartbeat'), [self.handlers.for_asterisk])

    def test_topic_that_nothing_matches_has_no_handlers(self) -> None:
        alert_stream = HopskotchAlertStream(topic_handlers={'hermes.*': [log_alert]}, **HOPSKOTCH_OPTIONS)

        self.assertEqual(alert_stream.get_handlers_for_topic('sys.heartbeat'), [])

    def test_available_topics_are_requested_with_a_time_limit_and_are_without_kafkas_own_topics(self) -> None:
        alert_stream = HopskotchAlertStream(topic_handlers={}, **HOPSKOTCH_OPTIONS)

        available_topics = alert_stream.get_available_topics()

        self.assertEqual(available_topics, [topic for topic in TOPICS_ON_BROKER if topic != '__consumer_offsets'])
        self.list_topics_mock.assert_called_once_with(
            'kafka://kafka.scimma.org/', self.auth_class_mock.return_value, timeout=10.0  # TOPIC_LIST_TIMEOUT_SECONDS
        )

    def test_without_a_pattern_the_broker_is_not_asked_for_its_topics(self) -> None:
        alert_stream = HopskotchAlertStream(topic_handlers={'sys.heartbeat': [log_alert]}, **HOPSKOTCH_OPTIONS)

        self.assertEqual(alert_stream.get_subscription_topics(), ['sys.heartbeat'])
        self.list_topics_mock.assert_not_called()

    def test_pattern_subscribes_to_each_topic_of_the_broker_that_it_matches(self) -> None:
        alert_stream = HopskotchAlertStream(topic_handlers={
            'sys.heartbeat': [log_alert],
            'gcn.classic.text.*': [log_alert],
        }, **HOPSKOTCH_OPTIONS)

        self.assertEqual(
            alert_stream.get_subscription_topics(),
            ['sys.heartbeat', 'gcn.classic.text.LVC_INITIAL', 'gcn.classic.text.SWIFT_POINTDIR'],
        )

    def test_asterisk_alone_subscribes_to_each_topic_of_the_broker_except_kafkas_own(self) -> None:
        alert_stream = HopskotchAlertStream(topic_handlers={'*': [log_alert]}, **HOPSKOTCH_OPTIONS)

        self.assertEqual(
            alert_stream.get_subscription_topics(),
            ['sys.heartbeat', 'hermes.test', 'gcn.classic.text.LVC_INITIAL', 'gcn.classic.text.SWIFT_POINTDIR'],
        )


class HopskotchListenTest(HopskotchTestCase):
    """listen() connects with the options, dispatches each alert, and closes the consumer."""

    def setUp(self) -> None:
        super().setUp()
        self.alert_stream = HopskotchAlertStream(
            topic_handlers={'sys.heartbeat': [log_alert]}, **HOPSKOTCH_OPTIONS, START_POSITION='EARLIEST'
        )
        # Replace dispatch_alert() on this instance: these tests are about what listen() passes
        # to it. tests.py tests dispatch_alert() itself.
        dispatch_alert_patcher = patch.object(self.alert_stream, 'dispatch_alert')
        self.dispatch_alert_mock = dispatch_alert_patcher.start()
        self.addCleanup(dispatch_alert_patcher.stop)

        # One alert with its metadata, as the consumer's read(metadata=True) yields it.
        self.alert = Mock()
        self.metadata = Mock(topic='sys.heartbeat')
        self.hop_consumer_mock.read.return_value = [(self.alert, self.metadata)]

    def test_connects_with_the_options_and_the_topics_in_the_url(self) -> None:
        self.alert_stream.listen()

        self.auth_class_mock.assert_called_once_with('not-a-real-username', 'not-a-real-password')
        self.stream_class_mock.assert_called_once_with(
            auth=self.auth_class_mock.return_value, start_at=StartPosition.EARLIEST
        )
        self.stream_class_mock.return_value.open.assert_called_once_with(
            'kafka://kafka.scimma.org/sys.heartbeat', 'r', group_id='not-a-real-username-group-for-tests'
        )

    def test_each_alert_is_dispatched_with_its_topic_and_its_metadata(self) -> None:
        self.alert_stream.listen()

        self.dispatch_alert_mock.assert_called_once_with('sys.heartbeat', self.alert, metadata=self.metadata)

    def test_consumer_is_closed_when_read_ends(self) -> None:
        self.alert_stream.listen()

        self.hop_consumer_mock.close.assert_called_once_with()

    def test_consumer_is_closed_when_read_raises(self) -> None:
        self.hop_consumer_mock.read.side_effect = RuntimeError('the connection was lost')

        with self.assertRaises(RuntimeError):
            self.alert_stream.listen()

        self.hop_consumer_mock.close.assert_called_once_with()

    def test_no_topic_to_subscribe_to_raises_an_error_that_says_what_to_do(self) -> None:
        # The broker's topics (TOPICS_ON_BROKER) have none that this pattern matches.
        alert_stream = HopskotchAlertStream(topic_handlers={'microlensing.*': [log_alert]}, **HOPSKOTCH_OPTIONS)

        with self.assertRaises(ValueError) as raised:
            alert_stream.listen()

        self.assertIn('microlensing.*', str(raised.exception))
        self.assertIn('Assign a topic to a handler for this stream in the Django admin', str(raised.exception))
        self.stream_class_mock.return_value.open.assert_not_called()

    def test_request_stop_stops_the_open_consumer(self) -> None:
        def read(metadata: bool) -> list[tuple[Mock, Mock]]:
            # request_stop() is called from another thread while read() waits for an alert.
            self.alert_stream.request_stop()
            return []

        self.hop_consumer_mock.read.side_effect = read

        self.alert_stream.listen()

        self.assertTrue(self.alert_stream.stop_requested)
        self.hop_consumer_mock.stop.assert_called_once_with()

    def test_listen_connects_again_when_the_broker_has_a_new_topic_that_matches_a_pattern(self) -> None:
        alert_stream = HopskotchAlertStream(topic_handlers={'hermes.*': [log_alert]}, **HOPSKOTCH_OPTIONS)
        # The first consumer has two alerts ready. The second alert is not read: after the first,
        # the check interval is over at once, and the broker has a new topic. The second consumer
        # has no alert, as a consumer that request_stop() stopped.
        self.hop_consumer_mock.read.side_effect = [
            iter([(Mock(), Mock(topic='hermes.test')), (Mock(), Mock(topic='hermes.test'))]),
            iter([]),
        ]
        # The broker is asked twice: when listen() starts, and in the check after the first alert.
        self.list_topics_mock.side_effect = [
            dict.fromkeys(['hermes.test']),
            dict.fromkeys(['hermes.test', 'hermes.new_topic']),
        ]

        with patch.object(alert_stream, 'TOPIC_CHECK_INTERVAL_SECONDS', 0.0), \
                patch.object(alert_stream, 'dispatch_alert') as dispatch_alert_mock:
            alert_stream.listen()

        self.assertEqual(dispatch_alert_mock.call_count, 1)
        self.assertEqual(
            [open_call.args[0] for open_call in self.stream_class_mock.return_value.open.call_args_list],
            ['kafka://kafka.scimma.org/hermes.test', 'kafka://kafka.scimma.org/hermes.test,hermes.new_topic'],
        )
        self.assertEqual(self.hop_consumer_mock.close.call_count, 2)  # each of the two consumers was closed

    def test_request_for_the_topics_that_fails_while_listening_is_logged_and_listen_goes_on(self) -> None:
        alert_stream = HopskotchAlertStream(topic_handlers={'hermes.*': [log_alert]}, **HOPSKOTCH_OPTIONS)
        self.hop_consumer_mock.read.return_value = iter(
            [(Mock(), Mock(topic='hermes.test')), (Mock(), Mock(topic='hermes.test'))]
        )
        # The broker is asked when listen() starts and after each of the two alerts. It does not
        # answer the second request.
        self.list_topics_mock.side_effect = [
            dict.fromkeys(['hermes.test']),
            KafkaException(KafkaError(KafkaError._TRANSPORT, 'Failed to get metadata: Broker transport failure')),
            dict.fromkeys(['hermes.test']),
        ]

        with patch.object(alert_stream, 'TOPIC_CHECK_INTERVAL_SECONDS', 0.0), \
                patch.object(alert_stream, 'dispatch_alert') as dispatch_alert_mock, \
                self.assertLogs(HOPSKOTCH_MODULE, level='WARNING') as captured_logs:
            alert_stream.listen()

        self.assertIn('the topics of the broker could not be fetched', captured_logs.output[0])
        self.assertEqual(dispatch_alert_mock.call_count, 2)  # the second alert was read after the failed request
        self.stream_class_mock.return_value.open.assert_called_once()  # with the same consumer
