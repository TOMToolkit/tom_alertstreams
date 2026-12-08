"""Tests for tom_alertstreams/services/available_topics.py.

The GCN stream class is the one that lists topics in these tests. ``gcn_kafka.Consumer`` is replaced
by a mock, so no test connects to GCN.
"""
from __future__ import annotations

import logging
from unittest.mock import Mock, patch

from confluent_kafka import KafkaError, KafkaException

from django.test import TestCase, override_settings

from tom_alertstreams.models import AlertStreamState
from tom_alertstreams.services.available_topics import write_available_topics
from tom_alertstreams.tests.tests import FAKE_OPTIONS

logger = logging.getLogger(__name__)

AVAILABLE_TOPICS_MODULE = 'tom_alertstreams.services.available_topics'  # the name of its logger
GCN_MODULE = 'tom_alertstreams.alertstreams.gcn'  # the first part of the patch target for Consumer

GCN_CLASS_PATH = 'tom_alertstreams.alertstreams.gcn.GCNKafkaAlertStream'
FAKE_CLASS_PATH = 'tom_alertstreams.tests.tests.FakeAlertStream'  # it does not override get_available_topics()

GCN_ENTRY = {
    'STREAM_CLASS_PATH': GCN_CLASS_PATH,
    'OPTIONS': {'GCN_KAFKA_CLIENT_ID': 'a client ID', 'GCN_KAFKA_CLIENT_SECRET': 'a client secret'},
}
FAKE_ENTRY = {'STREAM_CLASS_PATH': FAKE_CLASS_PATH, 'OPTIONS': FAKE_OPTIONS}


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

        with self.assertLogs(AVAILABLE_TOPICS_MODULE, level='WARNING') as captured_logs:
            write_available_topics()

        self.assertIn('GCNKafkaAlertStream: the topics of the broker could not be fetched', captured_logs.output[0])
        self.gcn_stream_state.refresh_from_db()
        self.assertIsNone(self.gcn_stream_state.available_topics_time)
