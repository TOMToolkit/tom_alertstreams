"""Tests for tom_alertstreams/models.py."""
from __future__ import annotations

import datetime
import logging

from django.db import IntegrityError
from django.test import SimpleTestCase, TestCase
from django.utils import timezone

from tom_alertstreams.models import AlertStreamState, TopicHandlerMapping

logger = logging.getLogger(__name__)

GCN_CLASS_PATH = 'tom_alertstreams.alertstreams.gcn.GCNKafkaAlertStream'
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


class ReportedStatusIsValidTest(SimpleTestCase):
    """AlertStreamState.reported_status_is_valid()."""

    def test_status_is_valid_until_the_time_that_readstreams_wrote_with_it(self) -> None:
        one_minute_from_now = timezone.now() + datetime.timedelta(minutes=1)
        one_minute_ago = timezone.now() - datetime.timedelta(minutes=1)

        self.assertFalse(AlertStreamState(reported_status_valid_until=None).reported_status_is_valid())
        self.assertTrue(AlertStreamState(reported_status_valid_until=one_minute_from_now).reported_status_is_valid())
        self.assertFalse(AlertStreamState(reported_status_valid_until=one_minute_ago).reported_status_is_valid())
