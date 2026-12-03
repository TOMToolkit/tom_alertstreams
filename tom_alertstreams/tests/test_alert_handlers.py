"""Tests for tom_alertstreams/alert_handlers.py: log_alert, the handler that tom_alertstreams supplies.

``test_alert_handler_registry.py`` tests that log_alert is in the registry of alert handlers.
"""
from __future__ import annotations

import logging

from pydantic import BaseModel

from django.test import SimpleTestCase

from tom_alertstreams.alert_handlers import MAXIMUM_LOGGED_ALERT_CHARACTERS, log_alert
from tom_alertstreams.alertstreams.alertstream import AlertStream

logger = logging.getLogger(__name__)

# The name of the logger that log_alert() writes to.
ALERT_HANDLERS_LOGGER_NAME = 'tom_alertstreams.alert_handlers'


class ConfigWithNoOptions(BaseModel):
    """The configuration class of a stream that has no options.

    Pydantic does not allow BaseModel itself to be instantiated, so a stream with no options
    still needs a subclass of it.
    """


class AlertStreamForLogAlertTests(AlertStream):
    """A stream class that connects to nothing.

    log_alert() names the class of the stream that received the alert, so its tests need an
    AlertStream instance to pass to it.
    """
    configuration_class = ConfigWithNoOptions
    STREAM_NAME = 'stream-for-log-alert-tests'

    def listen(self) -> None:
        """Not called by these tests."""


class LogAlertTest(SimpleTestCase):
    """log_alert writes one INFO line that describes the alert."""

    def setUp(self) -> None:
        super().setUp()
        self.alert_stream = AlertStreamForLogAlertTests(topic_handlers={})

    def test_logs_stream_class_topic_alert_type_and_alert_text(self) -> None:
        with self.assertLogs(ALERT_HANDLERS_LOGGER_NAME, level='INFO') as captured_logs:
            log_alert({'alert_id': 42}, alert_stream=self.alert_stream, topic='example.topic')

        self.assertEqual(len(captured_logs.records), 1)
        log_message = captured_logs.records[0].getMessage()
        self.assertIn('AlertStreamForLogAlertTests', log_message)
        self.assertIn('example.topic', log_message)
        self.assertIn('type=dict', log_message)
        self.assertIn("{'alert_id': 42}", log_message)

    def test_names_of_other_keyword_arguments_are_logged(self) -> None:
        with self.assertLogs(ALERT_HANDLERS_LOGGER_NAME, level='INFO') as captured_logs:
            log_alert(b'alert bytes', alert_stream=self.alert_stream, topic='example.topic', metadata=object())

        self.assertIn("other keyword arguments=['metadata']", captured_logs.records[0].getMessage())

    def test_long_alert_text_is_shortened_and_its_full_length_is_stated(self) -> None:
        long_alert = 'x' * (MAXIMUM_LOGGED_ALERT_CHARACTERS * 10)

        with self.assertLogs(ALERT_HANDLERS_LOGGER_NAME, level='INFO') as captured_logs:
            log_alert(long_alert, alert_stream=self.alert_stream, topic='example.topic')

        log_message = captured_logs.records[0].getMessage()
        self.assertIn(f'({len(repr(long_alert))} characters in all)', log_message)
        # No run of the alert's characters in the line is longer than the limit.
        self.assertNotIn('x' * (MAXIMUM_LOGGED_ALERT_CHARACTERS + 1), log_message)

    def test_alert_text_is_not_built_when_info_is_not_logged(self) -> None:
        class AlertWhoseReprRaises:
            """An alert whose repr() fails, to show that log_alert did not call it."""

            def __repr__(self) -> str:
                raise AssertionError('log_alert called repr() although INFO is not logged')

        # Turn INFO off for the handler module's logger, and restore its level afterwards.
        alert_handlers_logger = logging.getLogger(ALERT_HANDLERS_LOGGER_NAME)
        self.addCleanup(alert_handlers_logger.setLevel, alert_handlers_logger.level)
        alert_handlers_logger.setLevel(logging.WARNING)

        log_alert(AlertWhoseReprRaises(), alert_stream=self.alert_stream, topic='example.topic')  # must not raise
