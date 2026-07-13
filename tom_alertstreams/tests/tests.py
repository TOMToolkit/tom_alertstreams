# tests.py
#
# Framework tests for tom_alertstreams 2.0. The package's entire public surface is
# exercised here: Pydantic OPTIONS validation (AlertStreamConfig), TOPIC_HANDLERS
# dotted-path resolution, the ALERT_STREAMS getter helpers, and the run() supervisor.
# Broker-specific streams (and their tests) live downstream in tom-lsst-alertstreams.
from __future__ import annotations

import logging
from typing import Any
from unittest.mock import Mock, patch

from django.core.exceptions import ImproperlyConfigured
from django.test import SimpleTestCase, TestCase, override_settings, tag

from pydantic import ValidationError

from tom_alertstreams.alertstreams.alertstream import (
    AlertStream,
    AlertStreamConfig,
    get_alert_stream_classes,
    get_alert_streams,
    get_default_alert_streams,
)

logger = logging.getLogger(__name__)

# The alertstream module's logger name — assertLogs() targets and the time.sleep
# patch path both key off the module, so define it once.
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
# Test doubles
#
# Module-level (not nested in a TestCase) so they are importable by dotted path —
# TOPIC_HANDLERS values and ALERT_STREAMS NAME entries are resolved with
# django.utils.module_loading.import_string(), exactly as in production.
# ---------------------------------------------------------------------------

def fake_handler(raw_alert: Any, alert_stream: AlertStream | None = None, **kwargs: Any) -> None:
    """A no-op alert handler with the unified handler signature.

    Referenced by dotted path in FAKE_OPTIONS['TOPIC_HANDLERS'] to exercise
    AlertStream._process_topic_handlers().
    """


class FakeStreamConfig(AlertStreamConfig):
    """Configuration double: one required and one defaulted stream-specific field."""
    API_KEY: str
    START_POSITION: str = 'LATEST'


class FakeAlertStream(AlertStream):
    """Minimal concrete AlertStream for framework tests (no broker, no consume loop)."""
    configuration_class = FakeStreamConfig
    STREAM_NAME = 'fake'

    def listen(self) -> None:
        pass  # the tests drive run()/handler processing directly


FAKE_STREAM_NAME = 'tom_alertstreams.tests.tests.FakeAlertStream'
FAKE_OPTIONS = {
    'API_KEY': 'not-a-real-key',
    'TOPIC_HANDLERS': {
        'fake.topic': 'tom_alertstreams.tests.tests.fake_handler',
    },
}


# ---------------------------------------------------------------------------
# AlertStreamConfig — Pydantic OPTIONS validation
# ---------------------------------------------------------------------------

class AlertStreamConfigValidationTest(SimpleTestCase):
    """Pydantic validation of the OPTIONS dict at AlertStream instantiation."""

    def test_valid_options_pass_and_defaults_apply(self):
        """A complete OPTIONS dict validates; optional fields get their defaults."""
        fake_alert_stream = FakeAlertStream(**FAKE_OPTIONS)
        self.assertEqual(fake_alert_stream.config.API_KEY, 'not-a-real-key')
        self.assertEqual(fake_alert_stream.config.START_POSITION, 'LATEST')  # the default

    def test_missing_required_field_raises_with_field_name(self):
        """Omitting a required subclass field raises a ValidationError naming the field."""
        options_missing_api_key = {'TOPIC_HANDLERS': FAKE_OPTIONS['TOPIC_HANDLERS']}
        with self.assertRaises(ValidationError) as raised:
            FakeAlertStream(**options_missing_api_key)
        self.assertIn('API_KEY', str(raised.exception))

    def test_missing_topic_handlers_raises(self):
        """TOPIC_HANDLERS is required on every stream via the AlertStreamConfig base."""
        with self.assertRaises(ValidationError) as raised:
            FakeAlertStream(API_KEY='not-a-real-key')
        self.assertIn('TOPIC_HANDLERS', str(raised.exception))

    def test_mistyped_topic_handlers_raises(self):
        """TOPIC_HANDLERS must be a dict of topic -> dotted-path, not a bare string."""
        with self.assertRaises(ValidationError):
            FakeAlertStream(API_KEY='not-a-real-key', TOPIC_HANDLERS='fake.topic')


# ---------------------------------------------------------------------------
# AlertStream._process_topic_handlers — dotted-path resolution
# ---------------------------------------------------------------------------

class TopicHandlerProcessingTest(SimpleTestCase):
    """TOPIC_HANDLERS dotted-path strings become callables at instantiation."""

    def test_handler_dotted_paths_resolve_to_callables(self):
        """Each TOPIC_HANDLERS value is imported and keyed by its topic."""
        fake_alert_stream = FakeAlertStream(**FAKE_OPTIONS)
        self.assertIs(fake_alert_stream.alert_handler['fake.topic'], fake_handler)

    def test_unimportable_handler_raises_improperly_configured(self):
        """A bad dotted path fails fast with the topic and path in the message."""
        options_with_bad_handler = {
            'API_KEY': 'not-a-real-key',
            'TOPIC_HANDLERS': {'fake.topic': 'no.such.module.handler'},
        }
        with self.assertRaises(ImproperlyConfigured) as raised:
            FakeAlertStream(**options_with_bad_handler)
        self.assertIn('no.such.module.handler', str(raised.exception))
        self.assertIn('fake.topic', str(raised.exception))


# ---------------------------------------------------------------------------
# get_alert_streams — instantiation from configuration dicts
# ---------------------------------------------------------------------------

class GetAlertStreamsTest(SimpleTestCase):
    """get_alert_streams() turns ALERT_STREAMS-style config dicts into instances."""

    def test_instantiates_active_streams(self):
        """Active entries are imported by NAME and instantiated with OPTIONS."""
        alert_streams = get_alert_streams([{'NAME': FAKE_STREAM_NAME, 'OPTIONS': FAKE_OPTIONS}])
        self.assertEqual(len(alert_streams), 1)
        self.assertIsInstance(alert_streams[0], FakeAlertStream)

    def test_inactive_streams_are_skipped(self):
        """ACTIVE: False entries are skipped without being imported or validated."""
        alert_streams = get_alert_streams([
            {'NAME': FAKE_STREAM_NAME, 'ACTIVE': False, 'OPTIONS': {}},  # invalid OPTIONS, never touched
        ])
        self.assertEqual(alert_streams, [])

    def test_bad_name_raises_improperly_configured(self):
        """An unimportable NAME is a configuration error, not a silent skip."""
        with self.assertRaises(ImproperlyConfigured) as raised:
            get_alert_streams([{'NAME': 'no.such.module.NoSuchAlertStream', 'OPTIONS': {}}])
        self.assertIn('no.such.module.NoSuchAlertStream', str(raised.exception))

    def test_invalid_options_raise_improperly_configured_with_pydantic_detail(self):
        """Pydantic ValidationErrors are wrapped in ImproperlyConfigured, keeping field detail."""
        with self.assertRaises(ImproperlyConfigured) as raised:
            get_alert_streams([{'NAME': FAKE_STREAM_NAME, 'OPTIONS': {}}])
        self.assertIn('API_KEY', str(raised.exception))  # the pydantic field-level message survives


# ---------------------------------------------------------------------------
# get_alert_stream_classes — class access without instantiation
# ---------------------------------------------------------------------------

class GetAlertStreamClassesTest(SimpleTestCase):
    """get_alert_stream_classes() imports classes without instantiating them."""

    # OPTIONS here are deliberately invalid (empty): if get_alert_stream_classes()
    # instantiated streams, Pydantic would raise — returning the class proves it doesn't.
    @override_settings(ALERT_STREAMS=[{'NAME': FAKE_STREAM_NAME, 'OPTIONS': {}}])
    def test_returns_classes_without_instantiation(self):
        alert_stream_classes = get_alert_stream_classes()
        self.assertEqual(alert_stream_classes, [FakeAlertStream])

    @override_settings(ALERT_STREAMS=[{'NAME': FAKE_STREAM_NAME, 'ACTIVE': False, 'OPTIONS': {}}])
    def test_inactive_streams_are_skipped(self):
        self.assertEqual(get_alert_stream_classes(), [])

    @override_settings(ALERT_STREAMS=[{'NAME': 'no.such.module.NoSuchAlertStream', 'OPTIONS': {}}])
    def test_unimportable_name_is_logged_and_skipped(self):
        """One broken entry must not break the caller (e.g. the dashboard view)."""
        with self.assertLogs(ALERTSTREAM_MODULE, level='WARNING'):
            alert_stream_classes = get_alert_stream_classes()
        self.assertEqual(alert_stream_classes, [])

    def test_missing_setting_returns_empty_list(self):
        """Without ALERT_STREAMS configured, there is nothing to list — not an error."""
        self.assertEqual(get_alert_stream_classes(), [])


# ---------------------------------------------------------------------------
# get_default_alert_streams — the settings.ALERT_STREAMS entry point
# ---------------------------------------------------------------------------

class GetDefaultAlertStreamsTest(SimpleTestCase):
    """get_default_alert_streams() reads settings.ALERT_STREAMS."""

    @override_settings(ALERT_STREAMS=[{'NAME': FAKE_STREAM_NAME, 'OPTIONS': FAKE_OPTIONS}])
    def test_reads_alert_streams_from_settings(self):
        alert_streams = get_default_alert_streams()
        self.assertEqual(len(alert_streams), 1)
        self.assertIsInstance(alert_streams[0], FakeAlertStream)

    def test_missing_setting_raises_improperly_configured(self):
        """readstreams needs a clear error when ALERT_STREAMS was never configured."""
        with self.assertRaises(ImproperlyConfigured):
            get_default_alert_streams()


# ---------------------------------------------------------------------------
# AlertStream.run — the supervisor loop
# ---------------------------------------------------------------------------

class RunSupervisorTest(SimpleTestCase):
    """run() catches listen() failures, logs, backs off, and restarts — forever.

    The loop is infinite by design, so each test breaks out of it by making the
    patched time.sleep raise KeyboardInterrupt — which run() deliberately does NOT
    catch (only Exception is caught, so Ctrl-C still works in readstreams).
    """

    def test_listen_exception_is_caught_logged_and_retried(self):
        """An exception escaping listen() is logged and listen() is restarted."""
        fake_alert_stream = FakeAlertStream(**FAKE_OPTIONS)
        fake_alert_stream.listen = Mock(side_effect=RuntimeError('broker connection lost'))

        # First backoff succeeds (so listen() runs a second time); second breaks the loop.
        with patch(f'{ALERTSTREAM_MODULE}.time.sleep', side_effect=[None, KeyboardInterrupt]):
            with self.assertLogs(ALERTSTREAM_MODULE, level='ERROR') as logged:
                with self.assertRaises(KeyboardInterrupt):
                    fake_alert_stream.run()

        self.assertEqual(fake_alert_stream.listen.call_count, 2)  # restarted after the failure
        self.assertIn('broker connection lost', '\n'.join(logged.output))

    def test_listen_return_triggers_warning_and_restart(self):
        """listen() returning (session ended) is a warning + restart, not a silent death."""
        fake_alert_stream = FakeAlertStream(**FAKE_OPTIONS)
        fake_alert_stream.listen = Mock(return_value=None)

        with patch(f'{ALERTSTREAM_MODULE}.time.sleep', side_effect=KeyboardInterrupt):
            with self.assertLogs(ALERTSTREAM_MODULE, level='WARNING') as logged:
                with self.assertRaises(KeyboardInterrupt):
                    fake_alert_stream.run()

        self.assertEqual(fake_alert_stream.listen.call_count, 1)
        self.assertIn('listen() returned', '\n'.join(logged.output))
