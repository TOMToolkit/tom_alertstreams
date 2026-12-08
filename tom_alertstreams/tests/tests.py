# tests.py
#
# Tests for tom_alertstreams/alertstreams/alertstream.py: Pydantic OPTIONS validation,
# the AlertStream constructor, dispatch of an alert to its handlers, and the stop request.
# No test connects to a broker.
from __future__ import annotations

import logging
from typing import Any
from unittest.mock import Mock, call, patch

from pydantic import BaseModel, ValidationError

from django.test import SimpleTestCase, TestCase, tag

from tom_alertstreams.alert_handlers import log_alert
from tom_alertstreams.alertstreams.alertstream import AlertStream

logger = logging.getLogger(__name__)

# The alertstream module's dotted path. It is the name of the module's logger (for assertLogs)
# and the first part of every patch target in the module.
ALERTSTREAM_MODULE = 'tom_alertstreams.alertstreams.alertstream'


class TestDummy(TestCase):
    """
    This is just a dummy test to make sure the testing infrastructure is working.
    """

    def test_dummy(self):
        assert True


@tag('canary')
class TestDummyCanary(TestCase):
    """
    This is just a dummy test to make sure the testing infrastructure is working.
    """

    def test_dummy_canary(self):
        assert True


# ---------------------------------------------------------------------------
# The stream class used by these tests
#
# Module-level (not nested in a TestCase) so that it is importable by dotted path:
# the STREAM_CLASS_PATH of an ALERT_STREAMS entry is resolved with
# django.utils.module_loading.import_string(), exactly as in production.
# ---------------------------------------------------------------------------

class FakeStreamConfig(BaseModel):
    """Configuration with one required and one defaulted stream-specific field."""
    API_KEY: str
    START_POSITION: str = 'LATEST'


class FakeAlertStream(AlertStream):
    """Minimal concrete AlertStream for framework tests (no broker)."""
    configuration_class = FakeStreamConfig
    STREAM_NAME = 'fake'

    def listen(self) -> None:
        """Receive no alert. Return when a stop is requested."""
        while not self.stop_requested:
            self.wait_for_stop(timeout_seconds=1.0)


# The options of FakeStreamConfig.
FAKE_OPTIONS = {'API_KEY': 'not-a-real-key'}


def handler_that_raises(raw_alert: Any, alert_stream: AlertStream, topic: str, **kwargs: Any) -> None:
    """A handler that cannot process the alert it is given.

    tom_alertstreams supplies no handler that raises, so the tests of what dispatch_alert()
    does after a handler exception use this one.
    """
    raise ValueError('this alert has no object ID')


HANDLER_THAT_RAISES_PATH = 'tom_alertstreams.tests.tests.handler_that_raises'


# ---------------------------------------------------------------------------
# Validation of the options, and the AlertStream constructor
# ---------------------------------------------------------------------------

class AlertStreamConfigValidationTest(SimpleTestCase):
    """Pydantic validation of the options at AlertStream instantiation."""

    def test_valid_options_pass_and_defaults_apply(self):
        """Complete options validate; optional fields get their defaults."""
        fake_alert_stream = FakeAlertStream(topic_handlers={}, **FAKE_OPTIONS)
        self.assertEqual(fake_alert_stream.config.API_KEY, 'not-a-real-key')
        self.assertEqual(fake_alert_stream.config.START_POSITION, 'LATEST')  # the default

    def test_missing_required_field_raises_with_field_name(self):
        """Omitting a required subclass field raises a ValidationError naming the field."""
        with self.assertRaises(ValidationError) as raised:
            FakeAlertStream(topic_handlers={})
        self.assertIn('API_KEY', str(raised.exception))


class AlertStreamConstructorTest(SimpleTestCase):
    """The constructor receives the topic handlers as functions, separately from the options."""

    def test_topic_handlers_argument_is_required(self):
        with self.assertRaises(TypeError) as raised:
            FakeAlertStream(**FAKE_OPTIONS)
        self.assertIn('topic_handlers', str(raised.exception))

    def test_topic_handlers_are_kept_as_alert_handlers(self):
        fake_alert_stream = FakeAlertStream(topic_handlers={'fake.topic': [log_alert]}, **FAKE_OPTIONS)
        self.assertEqual(fake_alert_stream.alert_handlers, {'fake.topic': [log_alert]})

    def test_later_change_to_the_callers_objects_does_not_change_the_instance(self):
        handlers_of_fake_topic = [log_alert]
        topic_handlers = {'fake.topic': handlers_of_fake_topic}
        fake_alert_stream = FakeAlertStream(topic_handlers=topic_handlers, **FAKE_OPTIONS)

        # Change the caller's list and the caller's dict after the instance was created.
        handlers_of_fake_topic.append(Mock())
        topic_handlers['another.topic'] = [log_alert]

        self.assertEqual(fake_alert_stream.alert_handlers, {'fake.topic': [log_alert]})


class AlertStreamDefaultMethodsTest(SimpleTestCase):
    """The methods a stream class may override: what the base class does when it does not."""

    def setUp(self) -> None:
        super().setUp()
        self.fake_alert_stream = FakeAlertStream(
            topic_handlers={'fake.topic': [log_alert], 'another.topic': [log_alert]}, **FAKE_OPTIONS
        )

    def test_subscription_topics_are_the_topics_that_have_handlers(self):
        self.assertEqual(self.fake_alert_stream.get_subscription_topics(), ['fake.topic', 'another.topic'])

    def test_handlers_for_topic_are_found_by_the_exact_topic_name(self):
        self.assertEqual(self.fake_alert_stream.get_handlers_for_topic('fake.topic'), [log_alert])
        self.assertEqual(self.fake_alert_stream.get_handlers_for_topic('fake.topic.other'), [])

    def test_stream_class_that_does_not_override_get_available_topics_raises_not_implemented_error(self):
        with self.assertRaises(NotImplementedError):
            self.fake_alert_stream.get_available_topics()


# ---------------------------------------------------------------------------
# AlertStream.dispatch_alert — one alert to the handlers of its topic
# ---------------------------------------------------------------------------

class DispatchAlertTest(SimpleTestCase):
    """dispatch_alert() calls each handler of the alert's topic, and a handler that raises stops nothing."""

    def setUp(self) -> None:
        super().setUp()
        # Replace Django's close_old_connections() in the alertstream module, so that these
        # tests can see when dispatch_alert() calls it and so that no test changes a real
        # connection.
        patcher = patch(f'{ALERTSTREAM_MODULE}.close_old_connections')
        self.close_old_connections_mock = patcher.start()
        self.addCleanup(patcher.stop)

        # The handlers are attributes of one Mock, which records their calls in one list
        # (self.handlers.mock_calls). The order of the calls can then be asserted.
        # The handler that raises is a function, not a Mock, because dispatch_alert() names
        # it by its dotted path in the log message, and a Mock has no dotted path.
        self.handlers = Mock()
        self.fake_alert_stream = FakeAlertStream(
            topic_handlers={
                'fake.topic': [self.handlers.first, self.handlers.second],
                'another.topic': [self.handlers.of_another_topic],
                'topic.whose.first.handler.raises': [handler_that_raises, self.handlers.after_the_one_that_raises],
            },
            **FAKE_OPTIONS,
        )

    def test_each_handler_of_the_topic_is_called_in_order(self):
        raw_alert = {'alert_id': 1}

        self.fake_alert_stream.dispatch_alert('fake.topic', raw_alert)

        # The handler of another.topic is not in this list: it was not called.
        self.assertEqual(self.handlers.mock_calls, [
            call.first(raw_alert, alert_stream=self.fake_alert_stream, topic='fake.topic'),
            call.second(raw_alert, alert_stream=self.fake_alert_stream, topic='fake.topic'),
        ])

    def test_other_keyword_arguments_are_passed_to_the_handlers(self):
        raw_alert = {'alert_id': 1}
        metadata = object()

        self.fake_alert_stream.dispatch_alert('another.topic', raw_alert, metadata=metadata)

        self.handlers.of_another_topic.assert_called_once_with(
            raw_alert, alert_stream=self.fake_alert_stream, topic='another.topic', metadata=metadata
        )

    def test_handler_that_raises_is_logged_and_the_next_handler_is_called(self):
        with self.assertLogs(ALERTSTREAM_MODULE, level='ERROR') as captured_logs:
            # must not raise
            self.fake_alert_stream.dispatch_alert('topic.whose.first.handler.raises', {'alert_id': 1})

        self.handlers.after_the_one_that_raises.assert_called_once()
        # The message says which stream class, which handler, which topic and which exception;
        # the record carries the traceback.
        self.assertEqual(len(captured_logs.records), 1)
        log_message = captured_logs.records[0].getMessage()
        self.assertIn('FakeAlertStream', log_message)
        self.assertIn(HANDLER_THAT_RAISES_PATH, log_message)
        self.assertIn('topic.whose.first.handler.raises', log_message)
        self.assertIn('ValueError', log_message)
        self.assertIn('this alert has no object ID', log_message)
        self.assertIsNotNone(captured_logs.records[0].exc_info)

    def test_alert_on_a_topic_with_no_handler_is_logged(self):
        with self.assertLogs(ALERTSTREAM_MODULE, level='WARNING') as captured_logs:
            self.fake_alert_stream.dispatch_alert('topic.with.no.handler', {'alert_id': 1})

        self.assertEqual(len(captured_logs.records), 1)
        self.assertIn('topic.with.no.handler', captured_logs.records[0].getMessage())
        self.assertEqual(self.handlers.mock_calls, [])  # no handler was called

    def test_old_database_connections_are_closed_before_and_after_the_handlers(self):
        # Record the calls of close_old_connections() in the same list as the calls of the handlers.
        self.handlers.attach_mock(self.close_old_connections_mock, 'close_old_connections')
        raw_alert = {'alert_id': 1}

        self.fake_alert_stream.dispatch_alert('fake.topic', raw_alert)

        self.assertEqual(self.handlers.mock_calls, [
            call.close_old_connections(),
            call.first(raw_alert, alert_stream=self.fake_alert_stream, topic='fake.topic'),
            call.second(raw_alert, alert_stream=self.fake_alert_stream, topic='fake.topic'),
            call.close_old_connections(),
        ])

    def test_old_database_connections_are_closed_after_a_handler_raised(self):
        with self.assertLogs(ALERTSTREAM_MODULE, level='ERROR'):
            self.fake_alert_stream.dispatch_alert('topic.whose.first.handler.raises', {'alert_id': 1})

        self.assertEqual(self.close_old_connections_mock.call_count, 2)  # before the handlers, and after them


# ---------------------------------------------------------------------------
# The stop request
# ---------------------------------------------------------------------------

class StopRequestTest(SimpleTestCase):
    """request_stop(), stop_requested and wait_for_stop()."""

    def setUp(self) -> None:
        super().setUp()
        self.fake_alert_stream = FakeAlertStream(topic_handlers={}, **FAKE_OPTIONS)

    def test_stop_is_not_requested_when_the_instance_is_created(self):
        self.assertFalse(self.fake_alert_stream.stop_requested)

    def test_stop_is_requested_after_request_stop(self):
        self.fake_alert_stream.request_stop()

        self.assertTrue(self.fake_alert_stream.stop_requested)

    def test_wait_for_stop_returns_whether_a_stop_was_requested(self):
        self.assertFalse(self.fake_alert_stream.wait_for_stop(timeout_seconds=0.0))

        self.fake_alert_stream.request_stop()

        self.assertTrue(self.fake_alert_stream.wait_for_stop(timeout_seconds=0.0))
