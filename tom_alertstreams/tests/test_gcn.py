"""Tests for tom_alertstreams/alertstreams/gcn.py.

No test connects to GCN: ``gcn_kafka.Consumer`` is replaced by a mock. The tests need the
gcn-kafka client library to be installed (the ``gcn`` extra), because the module imports it.
"""
from __future__ import annotations

import logging
import threading
from unittest.mock import ANY, Mock, patch

from confluent_kafka import KafkaError, KafkaException
from pydantic import ValidationError

from django.test import SimpleTestCase

from tom_alertstreams.alert_handlers import log_alert
from tom_alertstreams.alertstreams.gcn import GCNKafkaAlertStream

logger = logging.getLogger(__name__)

# The gcn module's dotted path. It is the name of the module's logger (for assertLogs) and the
# first part of the patch target for the Consumer class.
GCN_MODULE = 'tom_alertstreams.alertstreams.gcn'

GCN_OPTIONS = {
    'GCN_KAFKA_CLIENT_ID': 'not-a-real-client-id',
    'GCN_KAFKA_CLIENT_SECRET': 'not-a-real-client-secret',
    'KAFKA_CONFIG': {'group.id': 'group-id-for-tests'},
}


class GCNConfigTest(SimpleTestCase):
    """GCNConfig refuses a client ID or client secret that is an empty string."""

    def test_empty_client_id_is_refused_with_the_option_name(self) -> None:
        options_with_empty_client_id = {**GCN_OPTIONS, 'GCN_KAFKA_CLIENT_ID': ''}

        with self.assertRaises(ValidationError) as raised:
            GCNKafkaAlertStream(topic_handlers={}, **options_with_empty_client_id)

        self.assertIn('GCN_KAFKA_CLIENT_ID', str(raised.exception))


class GCNKafkaConsumerConfigurationTest(SimpleTestCase):
    """get_kafka_consumer_configuration() returns the properties that gcn-kafka makes from the options."""

    def test_configuration_has_the_gcn_server_the_credentials_and_the_group_id_of_the_options(self) -> None:
        alert_stream = GCNKafkaAlertStream(topic_handlers={}, **GCN_OPTIONS)

        kafka_consumer_configuration = alert_stream.get_kafka_consumer_configuration()

        self.assertEqual(kafka_consumer_configuration['bootstrap.servers'], 'kafka.gcn.nasa.gov')
        self.assertEqual(kafka_consumer_configuration['sasl.oauthbearer.client.id'], 'not-a-real-client-id')
        self.assertEqual(kafka_consumer_configuration['sasl.oauthbearer.client.secret'], 'not-a-real-client-secret')
        self.assertEqual(kafka_consumer_configuration['group.id'], 'group-id-for-tests')

    def test_configuration_has_no_group_id_when_the_options_have_none(self) -> None:
        # gcn-kafka generates a group ID for a consumer whose options have none. That generated ID
        # is not in the configuration: no stream connects with it a second time.
        options_with_no_group_id = {**GCN_OPTIONS, 'KAFKA_CONFIG': {}}
        alert_stream = GCNKafkaAlertStream(topic_handlers={}, **options_with_no_group_id)

        self.assertNotIn('group.id', alert_stream.get_kafka_consumer_configuration())


class GCNKafkaAlertStreamListenTest(SimpleTestCase):
    """listen() connects with the options, dispatches each alert, and closes the consumer."""

    def setUp(self) -> None:
        super().setUp()
        # Replace the Consumer class that the gcn module imported, so listen() connects to nothing.
        consumer_class_patcher = patch(f'{GCN_MODULE}.Consumer')
        self.consumer_class_mock = consumer_class_patcher.start()
        self.addCleanup(consumer_class_patcher.stop)
        self.gcn_consumer_mock = self.consumer_class_mock.return_value

        self.alert_stream = GCNKafkaAlertStream(topic_handlers={'gcn.heartbeat': [log_alert]}, **GCN_OPTIONS)

        # Replace dispatch_alert() on this instance: these tests are about what listen() passes
        # to it. tests.py tests dispatch_alert() itself.
        dispatch_alert_patcher = patch.object(self.alert_stream, 'dispatch_alert')
        self.dispatch_alert_mock = dispatch_alert_patcher.start()
        self.addCleanup(dispatch_alert_patcher.stop)

    def make_consume_return_once(self, messages: list[Mock]) -> None:
        """Make the consumer's consume() return the given messages and request a stop.

        listen() then handles the messages and returns, because it checks stop_requested
        before each call of consume().
        """
        def consume(timeout: float) -> list[Mock]:
            self.alert_stream.request_stop()
            return messages

        self.gcn_consumer_mock.consume.side_effect = consume

    def test_connects_with_the_options_and_subscribes_to_the_topics_that_have_handlers(self) -> None:
        self.make_consume_return_once([])

        self.alert_stream.listen()

        self.consumer_class_mock.assert_called_once_with(
            config={'group.id': 'group-id-for-tests', 'error_cb': ANY},  # KAFKA_CONFIG and listen()'s callback
            client_id='not-a-real-client-id',
            client_secret='not-a-real-client-secret',
            domain='gcn.nasa.gov',
        )
        self.gcn_consumer_mock.subscribe.assert_called_once_with(['gcn.heartbeat'])

    def test_available_topics_are_the_sorted_topic_names_of_the_cluster_metadata(self) -> None:
        # Consumer.list_topics() returns the metadata of the cluster, whose ``topics`` is a dict by name.
        self.gcn_consumer_mock.list_topics.return_value.topics = {'gcn.heartbeat': Mock(), 'gcn.circulars': Mock()}

        available_topics = self.alert_stream.get_available_topics()

        self.assertEqual(available_topics, ['gcn.circulars', 'gcn.heartbeat'])
        self.gcn_consumer_mock.list_topics.assert_called_once_with(timeout=10.0)  # TOPIC_LIST_TIMEOUT_SECONDS
        self.gcn_consumer_mock.close.assert_called_once_with()

    def test_alert_bytes_are_dispatched_with_the_topic_and_the_message(self) -> None:
        message = Mock()
        message.error.return_value = None
        message.topic.return_value = 'gcn.heartbeat'
        message.value.return_value = b'{"alert_datetime": "2026-12-03T00:00:00Z"}'
        self.make_consume_return_once([message])

        self.alert_stream.listen()

        self.dispatch_alert_mock.assert_called_once_with(
            'gcn.heartbeat', b'{"alert_datetime": "2026-12-03T00:00:00Z"}', message=message
        )

    def test_message_that_is_a_kafka_error_is_logged_and_not_dispatched(self) -> None:
        error_message = Mock()
        error_message.error.return_value.name.return_value = 'UNKNOWN_TOPIC_OR_PART'
        error_message.error.return_value.str.return_value = 'Subscribed topic not available'
        self.make_consume_return_once([error_message])

        with self.assertLogs(GCN_MODULE, level='ERROR') as captured_logs:
            self.alert_stream.listen()

        self.assertIn('UNKNOWN_TOPIC_OR_PART', captured_logs.records[0].getMessage())
        self.dispatch_alert_mock.assert_not_called()

    def test_authentication_error_of_the_consumer_is_raised_and_another_error_is_not(self) -> None:
        self.make_consume_return_once([])
        self.alert_stream.listen()
        # The function that listen() gave to the consumer. The consumer calls it inside consume().
        error_callback = self.consumer_class_mock.call_args.kwargs['config']['error_cb']

        # The token server refused the credentials; and the token server accepted the connection
        # and then sent no answer, so the request may have arrived.
        texts_of_the_error = [
            'Failed to acquire SASL OAUTHBEARER token: {"error":"invalid_client"}',
            'Failed to acquire SASL OAUTHBEARER token: Operation timed out after 20001 milliseconds with 0 bytes '
            'received',
        ]
        for text_of_the_error in texts_of_the_error:
            with self.subTest(text_of_the_error=text_of_the_error), self.assertRaises(KafkaException) as raised:
                error_callback(KafkaError(KafkaError._AUTHENTICATION, text_of_the_error))
            self.assertIn(text_of_the_error, str(raised.exception))

        # An address of a broker cannot be reached. The consumer tries the next one; nothing is raised.
        error_callback(KafkaError(KafkaError._TRANSPORT, 'Failed to connect to broker'))

    def test_token_request_that_did_not_arrive_at_the_token_server_is_logged_and_not_raised(self) -> None:
        self.make_consume_return_once([])
        self.alert_stream.listen()
        error_callback = self.consumer_class_mock.call_args.kwargs['config']['error_cb']

        # The texts that confluent-kafka 2.16.2 gave for a token server whose port is closed, whose
        # host name does not resolve, and with which the connection was never completed.
        texts_of_the_error = [
            'Failed to acquire SASL OAUTHBEARER token: Failed to connect to auth.gcn.nasa.gov:443 after 0 ms: '
            'Could not connect to server',
            'Failed to acquire SASL OAUTHBEARER token: Could not resolve host: auth.gcn.nasa.gov',
            'Failed to acquire SASL OAUTHBEARER token: Connection timed out after 20001 milliseconds',
        ]
        for text_of_the_error in texts_of_the_error:
            with self.subTest(text_of_the_error=text_of_the_error), \
                    self.assertLogs(GCN_MODULE, level='WARNING') as captured_logs:
                error_callback(KafkaError(KafkaError._AUTHENTICATION, text_of_the_error))  # raises nothing
            self.assertIn(text_of_the_error, captured_logs.output[0])

    def test_consumer_is_closed_when_a_stop_is_requested(self) -> None:
        self.make_consume_return_once([])

        self.alert_stream.listen()

        self.gcn_consumer_mock.close.assert_called_once_with()

    def test_consumer_is_closed_when_consume_raises(self) -> None:
        self.gcn_consumer_mock.consume.side_effect = RuntimeError('the connection was lost')

        with self.assertRaises(RuntimeError):
            self.alert_stream.listen()

        self.gcn_consumer_mock.close.assert_called_once_with()

    def make_close_not_return(self) -> None:
        """Make the consumer's close() wait until the test has ended, and make listen() wait 0.05 s for it."""
        test_has_ended = threading.Event()
        self.addCleanup(test_has_ended.set)  # ends the thread in which listen() called close()

        def close() -> None:
            # The timeout ends a test of a listen() that waits for close() without a limit.
            test_has_ended.wait(timeout=5.0)

        self.gcn_consumer_mock.close.side_effect = close

        close_timeout_patcher = patch.object(GCNKafkaAlertStream, 'CLOSE_TIMEOUT_SECONDS', 0.05)
        close_timeout_patcher.start()
        self.addCleanup(close_timeout_patcher.stop)

    def test_error_of_consume_is_raised_when_close_does_not_return(self) -> None:
        self.make_close_not_return()
        self.gcn_consumer_mock.consume.side_effect = RuntimeError('the connection was lost')

        with self.assertLogs(GCN_MODULE, level='WARNING') as captured_logs, self.assertRaises(RuntimeError):
            self.alert_stream.listen()

        self.assertIn('close() of the consumer has not returned after 0.05 seconds', captured_logs.output[0])

    def test_listen_returns_after_a_stop_request_when_close_does_not_return(self) -> None:
        self.make_close_not_return()
        self.make_consume_return_once([])

        with self.assertLogs(GCN_MODULE, level='WARNING') as captured_logs:
            self.alert_stream.listen()

        self.assertIn('close() of the consumer has not returned after 0.05 seconds', captured_logs.output[0])
