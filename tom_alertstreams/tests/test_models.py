"""Tests for tom_alertstreams/models.py: the two models and create_missing_alert_stream_states()."""
from __future__ import annotations

import logging

from django.db import IntegrityError
from django.test import TestCase, override_settings

from tom_alertstreams.models import AlertStreamState, TopicHandlerMapping, create_missing_alert_stream_states

logger = logging.getLogger(__name__)

GCN_CLASS_PATH = 'tom_alertstreams.alertstreams.gcn.GCNKafkaAlertStream'  # DEFAULT_TOPICS: gcn.heartbeat
HOPSKOTCH_CLASS_PATH = 'tom_alertstreams.alertstreams.hopskotch.HopskotchAlertStream'  # sys.heartbeat
FAKE_CLASS_PATH = 'tom_alertstreams.tests.tests.FakeAlertStream'  # no DEFAULT_TOPICS
LOG_ALERT_PATH = 'tom_alertstreams.alert_handlers.log_alert'


class TopicHandlerMappingTest(TestCase):
    """Which mappings one stream can have."""

    def setUp(self) -> None:
        super().setUp()
        self.alert_stream_state = AlertStreamState.objects.create(stream_class_path=GCN_CLASS_PATH)
        TopicHandlerMapping.objects.create(
            stream_state=self.alert_stream_state, topic='gcn.heartbeat', handler=LOG_ALERT_PATH
        )

    def test_one_topic_can_have_several_handlers(self) -> None:
        # add a second topic-handler mapping
        TopicHandlerMapping.objects.create(
            stream_state=self.alert_stream_state, topic='gcn.heartbeat', handler='my_app.alert_handlers.another_handler'
        )

        self.assertEqual(self.alert_stream_state.topic_handler_mappings.count(), 2)

    def test_same_topic_and_handler_twice_for_one_stream_is_refused(self) -> None:
        with self.assertRaises(IntegrityError):
            # attempt to re-add the same mapping from the setUp()
            TopicHandlerMapping.objects.create(
                stream_state=self.alert_stream_state, topic='gcn.heartbeat', handler=LOG_ALERT_PATH
            )


class CreateMissingAlertStreamStatesTest(TestCase):
    """create_missing_alert_stream_states() creates a record, with default mappings, once for each entry."""

    @override_settings(ALERT_STREAMS=[
        {'STREAM_CLASS_PATH': GCN_CLASS_PATH},
        {'STREAM_CLASS_PATH': HOPSKOTCH_CLASS_PATH},
    ])
    def test_each_entry_gets_an_active_record_with_a_mapping_to_log_alert_for_each_default_topic(self) -> None:
        create_missing_alert_stream_states()

        self.assertEqual(
            list(AlertStreamState.objects.values_list('stream_class_path', 'active')),
            [(GCN_CLASS_PATH, True), (HOPSKOTCH_CLASS_PATH, True)],
        )
        self.assertEqual(
            list(TopicHandlerMapping.objects.values_list('stream_state__stream_class_path', 'topic', 'handler')),
            [
                (GCN_CLASS_PATH, 'gcn.heartbeat', LOG_ALERT_PATH),
                (HOPSKOTCH_CLASS_PATH, 'sys.heartbeat', LOG_ALERT_PATH),
            ],
        )

    @override_settings(ALERT_STREAMS=[{'STREAM_CLASS_PATH': GCN_CLASS_PATH}])
    def test_existing_record_is_not_changed_and_gets_no_default_mapping(self) -> None:
        # A record that an admin user made inactive, and whose default mapping the user deleted.
        AlertStreamState.objects.create(stream_class_path=GCN_CLASS_PATH, active=False)

        create_missing_alert_stream_states()

        alert_stream_state = AlertStreamState.objects.get()
        self.assertFalse(alert_stream_state.active)
        self.assertEqual(alert_stream_state.topic_handler_mappings.count(), 0)

    @override_settings(ALERT_STREAMS=[{'STREAM_CLASS_PATH': FAKE_CLASS_PATH}])
    def test_stream_class_with_no_default_topics_gets_a_record_with_no_mapping(self) -> None:
        create_missing_alert_stream_states()

        alert_stream_state = AlertStreamState.objects.get(stream_class_path=FAKE_CLASS_PATH)
        self.assertEqual(alert_stream_state.topic_handler_mappings.count(), 0)
