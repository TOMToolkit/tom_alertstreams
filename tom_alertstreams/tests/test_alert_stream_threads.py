"""Tests for tom_alertstreams/services/alert_stream_threads.py and for ``readstreams`` with no sub-command.

The stream class of these tests is FakeAlertStream, whose listen() receives nothing and returns
when a stop is requested. No test connects to a broker.
"""
from __future__ import annotations

import datetime
import io
import logging
import signal
from unittest.mock import Mock, patch

from django.core.management import call_command
from django.core.management.base import CommandError
from django.test import SimpleTestCase, TestCase, override_settings
from django.utils import timezone

from tom_alertstreams.alert_handlers import log_alert
from tom_alertstreams.models import AlertStreamState, TopicHandlerMapping
from tom_alertstreams.services.alert_stream_threads import (
    AlertStreamThread,
    invalidate_reported_statuses,
    start_and_stop_alert_stream_threads,
    stop_alert_stream_threads,
    write_reported_statuses,
)
from tom_alertstreams.tests.tests import FAKE_OPTIONS, FakeAlertStream

logger = logging.getLogger(__name__)

# The dotted paths of the two modules under test: the names of their loggers (for assertLogs)
# and the first part of each patch target.
ALERT_STREAM_THREADS_MODULE = 'tom_alertstreams.services.alert_stream_threads'
READSTREAMS_MODULE = 'tom_alertstreams.management.commands.readstreams'

FAKE_CLASS_PATH = 'tom_alertstreams.tests.tests.FakeAlertStream'
LOG_ALERT_PATH = 'tom_alertstreams.alert_handlers.log_alert'
FAKE_ENTRY = {'STREAM_CLASS_PATH': FAKE_CLASS_PATH, 'OPTIONS': FAKE_OPTIONS}


class AlertStreamThreadTest(SimpleTestCase):
    """AlertStreamThread.run(). Each test calls run() itself, so no thread is started."""

    def setUp(self) -> None:
        super().setUp()
        self.fake_alert_stream = FakeAlertStream(topic_handlers={}, **FAKE_OPTIONS)

    def test_listen_that_raised_is_not_called_again_and_its_error_is_kept(self) -> None:
        self.fake_alert_stream.listen = Mock(side_effect=RuntimeError('broker connection lost'))

        fake_alert_stream_thread = AlertStreamThread(self.fake_alert_stream)
        with self.assertLogs(ALERT_STREAM_THREADS_MODULE, level='ERROR') as captured_logs:
            fake_alert_stream_thread.run()

        self.fake_alert_stream.listen.assert_called_once_with()
        # One log record for the failure. It says what listen() raised and how the stream is started again.
        self.assertEqual(len(captured_logs.output), 1)
        self.assertIn('FakeAlertStream: listen() raised RuntimeError: broker connection lost', captured_logs.output[0])
        self.assertIn('To start it again, set it inactive in the Django admin', captured_logs.output[0])
        self.assertEqual(fake_alert_stream_thread.last_error, 'RuntimeError: broker connection lost')
        self.assertIsNotNone(fake_alert_stream_thread.last_error_time)
        self.assertTrue(fake_alert_stream_thread.listen_failed)

    def test_listen_that_returned_although_no_stop_was_requested_is_kept_as_an_error(self) -> None:
        self.fake_alert_stream.listen = Mock()  # returns at once

        fake_alert_stream_thread = AlertStreamThread(self.fake_alert_stream)
        with self.assertLogs(ALERT_STREAM_THREADS_MODULE, level='ERROR') as captured_logs:
            fake_alert_stream_thread.run()

        self.fake_alert_stream.listen.assert_called_once_with()
        self.assertIn('FakeAlertStream: listen() returned although no stop was requested', captured_logs.output[0])
        self.assertEqual(fake_alert_stream_thread.last_error, 'listen() returned although no stop was requested')
        self.assertIsNotNone(fake_alert_stream_thread.last_error_time)
        self.assertTrue(fake_alert_stream_thread.listen_failed)

    def test_listen_that_returned_after_a_stop_request_is_not_an_error(self) -> None:
        self.fake_alert_stream.request_stop()  # listen() of FakeAlertStream then returns at once

        fake_alert_stream_thread = AlertStreamThread(self.fake_alert_stream)
        with self.assertLogs(ALERT_STREAM_THREADS_MODULE, level='INFO') as captured_logs:
            fake_alert_stream_thread.run()

        self.assertIn('FakeAlertStream: stopped.', captured_logs.output[0])
        self.assertFalse(fake_alert_stream_thread.listen_failed)
        self.assertIsNone(fake_alert_stream_thread.last_error_time)

    def test_listen_that_raised_after_a_stop_request_is_logged_and_is_not_kept_as_an_error(self) -> None:
        self.fake_alert_stream.request_stop()
        self.fake_alert_stream.listen = Mock(side_effect=RuntimeError('the consumer was not closed'))

        fake_alert_stream_thread = AlertStreamThread(self.fake_alert_stream)
        with self.assertLogs(ALERT_STREAM_THREADS_MODULE, level='ERROR') as captured_logs:
            fake_alert_stream_thread.run()

        # One log record, with no instruction for a person: the stream did not end by itself.
        self.assertEqual(len(captured_logs.output), 1)
        self.assertIn(
            'FakeAlertStream: after a stop was requested, listen() raised RuntimeError: the consumer was not closed',
            captured_logs.output[0],
        )
        self.assertNotIn('To start it again', captured_logs.output[0])
        self.assertFalse(fake_alert_stream_thread.listen_failed)
        self.assertIsNone(fake_alert_stream_thread.last_error_time)


@override_settings(ALERT_STREAMS=[FAKE_ENTRY])
class StartAndStopAlertStreamThreadsTest(TestCase):
    """start_and_stop_alert_stream_threads() and stop_alert_stream_threads(), with threads that run."""

    def setUp(self) -> None:
        super().setUp()
        # The dict that readstreams keeps. Each thread that a test starts is stopped after the test.
        self.alert_stream_threads: dict[str, AlertStreamThread] = {}
        self.addCleanup(stop_alert_stream_threads, self.alert_stream_threads)

        # The record of the fake stream: active, with one mapping.
        self.fake_stream_state = AlertStreamState.objects.create(stream_class_path=FAKE_CLASS_PATH)
        self.fake_topic_mapping = TopicHandlerMapping.objects.create(
            stream_state=self.fake_stream_state, topic='fake.topic', handler=LOG_ALERT_PATH
        )

    def test_active_stream_with_a_mapping_is_started_with_its_options_and_topic_handlers(self) -> None:
        start_and_stop_alert_stream_threads(self.alert_stream_threads)

        fake_alert_stream_thread = self.alert_stream_threads[FAKE_CLASS_PATH]
        self.assertTrue(fake_alert_stream_thread.is_alive())
        self.assertIsInstance(fake_alert_stream_thread.alert_stream, FakeAlertStream)
        self.assertEqual(fake_alert_stream_thread.alert_stream.config.API_KEY, FAKE_OPTIONS['API_KEY'])
        self.assertEqual(fake_alert_stream_thread.alert_stream.alert_handlers, {'fake.topic': [log_alert]})

    def test_stream_that_runs_with_the_mappings_of_its_record_is_left_running(self) -> None:
        start_and_stop_alert_stream_threads(self.alert_stream_threads)
        fake_alert_stream_thread = self.alert_stream_threads[FAKE_CLASS_PATH]

        start_and_stop_alert_stream_threads(self.alert_stream_threads)

        self.assertIs(self.alert_stream_threads[FAKE_CLASS_PATH], fake_alert_stream_thread)
        self.assertFalse(fake_alert_stream_thread.alert_stream.stop_requested)

    def test_stream_that_is_not_active_is_not_started(self) -> None:
        self.fake_stream_state.active = False
        self.fake_stream_state.save()

        start_and_stop_alert_stream_threads(self.alert_stream_threads)

        self.assertEqual(self.alert_stream_threads, {})

    def test_stream_whose_only_mapping_has_a_handler_that_is_not_registered_is_not_started(self) -> None:
        self.fake_topic_mapping.handler = 'my_app.alert_handlers.not_registered'
        self.fake_topic_mapping.save()

        start_and_stop_alert_stream_threads(self.alert_stream_threads)

        self.assertEqual(self.alert_stream_threads, {})

    def test_running_stream_that_was_made_inactive_is_stopped(self) -> None:
        start_and_stop_alert_stream_threads(self.alert_stream_threads)
        fake_alert_stream_thread = self.alert_stream_threads[FAKE_CLASS_PATH]

        self.fake_stream_state.active = False
        self.fake_stream_state.save()
        # This call requests the stop. The call after the thread has ended removes the thread.
        start_and_stop_alert_stream_threads(self.alert_stream_threads)
        fake_alert_stream_thread.join(timeout=5.0)
        start_and_stop_alert_stream_threads(self.alert_stream_threads)

        self.assertFalse(fake_alert_stream_thread.is_alive())
        self.assertEqual(self.alert_stream_threads, {})

    def test_running_stream_whose_mappings_changed_is_stopped_and_started_with_the_new_mappings(self) -> None:
        start_and_stop_alert_stream_threads(self.alert_stream_threads)
        first_thread = self.alert_stream_threads[FAKE_CLASS_PATH]

        TopicHandlerMapping.objects.create(
            stream_state=self.fake_stream_state, topic='another.topic', handler=LOG_ALERT_PATH
        )
        # This call requests the stop. The call after the thread has ended starts a new thread.
        start_and_stop_alert_stream_threads(self.alert_stream_threads)
        first_thread.join(timeout=5.0)
        start_and_stop_alert_stream_threads(self.alert_stream_threads)

        second_thread = self.alert_stream_threads[FAKE_CLASS_PATH]
        self.assertFalse(first_thread.is_alive())
        self.assertTrue(second_thread.is_alive())
        self.assertEqual(
            second_thread.alert_stream.alert_handlers, {'fake.topic': [log_alert], 'another.topic': [log_alert]}
        )

    def test_stream_that_was_asked_to_stop_is_started_again_when_its_record_has_the_former_mappings(self) -> None:
        start_and_stop_alert_stream_threads(self.alert_stream_threads)
        first_thread = self.alert_stream_threads[FAKE_CLASS_PATH]

        # An earlier call requested the stop, for a record that was not active then. The record is
        # active again, with the mappings that the stopped stream had.
        first_thread.alert_stream.request_stop()
        first_thread.join(timeout=5.0)
        start_and_stop_alert_stream_threads(self.alert_stream_threads)

        second_thread = self.alert_stream_threads[FAKE_CLASS_PATH]
        self.assertIsNot(second_thread, first_thread)
        self.assertTrue(second_thread.is_alive())

    def test_stream_whose_listen_raised_is_started_again_only_after_its_record_was_not_active(self) -> None:
        # The listen() of the stream raises at once, and its thread ends.
        with patch.object(FakeAlertStream, 'listen', side_effect=RuntimeError('broker connection lost')), \
                self.assertLogs(ALERT_STREAM_THREADS_MODULE, level='ERROR'):
            start_and_stop_alert_stream_threads(self.alert_stream_threads)
            thread_that_ended = self.alert_stream_threads[FAKE_CLASS_PATH]
            thread_that_ended.join(timeout=5.0)

        # 1. The record is as it was: the thread that ended is kept, and no stream is started.
        start_and_stop_alert_stream_threads(self.alert_stream_threads)
        self.assertIs(self.alert_stream_threads[FAKE_CLASS_PATH], thread_that_ended)
        self.assertFalse(thread_that_ended.is_alive())

        # 2. A person sets the stream inactive: the thread is removed.
        self.fake_stream_state.active = False
        self.fake_stream_state.save()
        start_and_stop_alert_stream_threads(self.alert_stream_threads)
        self.assertEqual(self.alert_stream_threads, {})

        # 3. The person sets the stream active: a new stream is started.
        self.fake_stream_state.active = True
        self.fake_stream_state.save()
        start_and_stop_alert_stream_threads(self.alert_stream_threads)
        self.assertTrue(self.alert_stream_threads[FAKE_CLASS_PATH].is_alive())

    def test_stop_alert_stream_threads_returns_when_every_thread_has_ended(self) -> None:
        start_and_stop_alert_stream_threads(self.alert_stream_threads)
        fake_alert_stream_thread = self.alert_stream_threads[FAKE_CLASS_PATH]

        stop_alert_stream_threads(self.alert_stream_threads)

        self.assertFalse(fake_alert_stream_thread.is_alive())


@override_settings(ALERT_STREAMS=[FAKE_ENTRY])
class WriteReportedStatusesTest(TestCase):
    """write_reported_statuses() writes what readstreams does with each stream of ALERT_STREAMS."""

    def setUp(self) -> None:
        super().setUp()
        self.alert_stream_threads: dict[str, AlertStreamThread] = {}
        self.addCleanup(stop_alert_stream_threads, self.alert_stream_threads)

        # The record of the fake stream: active, with one mapping, and with an error of an earlier run.
        self.time_of_earlier_error = timezone.now() - datetime.timedelta(days=1)
        self.fake_stream_state = AlertStreamState.objects.create(
            stream_class_path=FAKE_CLASS_PATH,
            last_error='ValueError: an error of an earlier run',
            last_error_time=self.time_of_earlier_error,
        )
        TopicHandlerMapping.objects.create(
            stream_state=self.fake_stream_state, topic='fake.topic', handler=LOG_ALERT_PATH
        )

    def test_running_stream_is_reported_as_listening_and_the_report_is_valid_for_the_given_time(self) -> None:
        start_and_stop_alert_stream_threads(self.alert_stream_threads)

        write_reported_statuses(self.alert_stream_threads, report_valid_seconds=15)

        self.fake_stream_state.refresh_from_db()
        self.assertEqual(self.fake_stream_state.reported_status, AlertStreamState.ReportedStatus.LISTENING)
        self.assertEqual(
            self.fake_stream_state.reported_status_valid_until - self.fake_stream_state.reported_status_time,
            datetime.timedelta(seconds=15),
        )
        self.assertTrue(self.fake_stream_state.reported_status_is_valid())
        # The thread has had no error, so the error of the earlier run is kept.
        self.assertEqual(self.fake_stream_state.last_error, 'ValueError: an error of an earlier run')
        self.assertEqual(self.fake_stream_state.last_error_time, self.time_of_earlier_error)

    def test_stream_whose_listen_raised_is_reported_as_error_with_the_exception_and_its_time(self) -> None:
        # A thread as it is after its listen() raised. It is not started.
        time_of_error = timezone.now()
        fake_alert_stream_thread = AlertStreamThread(FakeAlertStream(topic_handlers={}, **FAKE_OPTIONS))
        fake_alert_stream_thread.listen_failed = True
        fake_alert_stream_thread.last_error = 'RuntimeError: broker connection lost'
        fake_alert_stream_thread.last_error_time = time_of_error
        self.alert_stream_threads[FAKE_CLASS_PATH] = fake_alert_stream_thread

        write_reported_statuses(self.alert_stream_threads, report_valid_seconds=15)

        self.fake_stream_state.refresh_from_db()
        self.assertEqual(self.fake_stream_state.reported_status, AlertStreamState.ReportedStatus.ERROR)
        self.assertEqual(self.fake_stream_state.last_error, 'RuntimeError: broker connection lost')
        self.assertEqual(self.fake_stream_state.last_error_time, time_of_error)

    def test_stream_that_is_not_active_is_reported_as_stopped(self) -> None:
        self.fake_stream_state.active = False
        self.fake_stream_state.save()
        start_and_stop_alert_stream_threads(self.alert_stream_threads)

        write_reported_statuses(self.alert_stream_threads, report_valid_seconds=15)

        self.fake_stream_state.refresh_from_db()
        self.assertEqual(self.fake_stream_state.reported_status, AlertStreamState.ReportedStatus.STOPPED)

    def test_active_stream_with_no_mapping_is_reported_as_no_topic_handler_mappings(self) -> None:
        self.fake_stream_state.topic_handler_mappings.all().delete()
        start_and_stop_alert_stream_threads(self.alert_stream_threads)

        write_reported_statuses(self.alert_stream_threads, report_valid_seconds=15)

        self.fake_stream_state.refresh_from_db()
        self.assertEqual(
            self.fake_stream_state.reported_status, AlertStreamState.ReportedStatus.NO_TOPIC_HANDLER_MAPPINGS
        )

    def test_record_of_a_stream_that_is_not_in_alert_streams_gets_no_report(self) -> None:
        other_stream_state = AlertStreamState.objects.create(stream_class_path='my_tom.alertstreams.MyAlertStream')

        write_reported_statuses(self.alert_stream_threads, report_valid_seconds=15)

        other_stream_state.refresh_from_db()
        self.assertEqual(other_stream_state.reported_status, '')
        self.assertIsNone(other_stream_state.reported_status_time)

    def test_invalidate_reported_statuses_ends_the_validity_of_the_last_report(self) -> None:
        start_and_stop_alert_stream_threads(self.alert_stream_threads)
        write_reported_statuses(self.alert_stream_threads, report_valid_seconds=15)

        invalidate_reported_statuses()

        self.fake_stream_state.refresh_from_db()
        self.assertFalse(self.fake_stream_state.reported_status_is_valid())
        # The status that was reported last is kept.
        self.assertEqual(self.fake_stream_state.reported_status, AlertStreamState.ReportedStatus.LISTENING)


class ReadstreamsListenTest(TestCase):
    """``readstreams`` with no sub-command.

    The command reads the records every few seconds until Ctrl-C. In these tests the patched
    time.sleep() of the command raises KeyboardInterrupt, as Ctrl-C does, after the first read.
    """

    def setUp(self) -> None:
        super().setUp()
        self.printed_text = io.StringIO()  # what the command prints

        # The command sets a handler for SIGTERM. It is set back after each test.
        self.addCleanup(signal.signal, signal.SIGTERM, signal.getsignal(signal.SIGTERM))

        # The command calls django.db.close_old_connections(), which closes the connection of a
        # TestCase when the test database is in a file or on a server.
        close_old_connections_patcher = patch(f'{READSTREAMS_MODULE}.close_old_connections')
        close_old_connections_patcher.start()
        self.addCleanup(close_old_connections_patcher.stop)

        sleep_patcher = patch(f'{READSTREAMS_MODULE}.time.sleep', side_effect=KeyboardInterrupt)
        sleep_patcher.start()
        self.addCleanup(sleep_patcher.stop)

    @override_settings(ALERT_STREAMS=[FAKE_ENTRY])
    def test_stream_is_started_and_is_stopped_at_keyboard_interrupt(self) -> None:
        # FakeAlertStream has no default topic, so its record is created here, with a mapping.
        fake_stream_state = AlertStreamState.objects.create(stream_class_path=FAKE_CLASS_PATH)
        TopicHandlerMapping.objects.create(stream_state=fake_stream_state, topic='fake.topic', handler=LOG_ALERT_PATH)

        # The logger of the package receives the messages of the command and of the threads.
        with self.assertLogs('tom_alertstreams', level='INFO') as captured_logs:
            call_command('readstreams', stdout=self.printed_text)

        self.assertIn("FakeAlertStream: started, with the topics ['fake.topic'].", captured_logs.output[0])
        self.assertIn('Stopping the alert streams.', captured_logs.output[1])
        self.assertIn('FakeAlertStream: stopped.', captured_logs.output[2])
        # The report that the command wrote after it started the stream. The command ended its
        # validity when it stopped.
        fake_stream_state.refresh_from_db()
        self.assertEqual(fake_stream_state.reported_status, AlertStreamState.ReportedStatus.LISTENING)
        self.assertFalse(fake_stream_state.reported_status_is_valid())

    @override_settings(ALERT_STREAMS=[FAKE_ENTRY])
    def test_record_of_an_entry_that_has_none_is_created(self) -> None:
        call_command('readstreams', stdout=self.printed_text)

        self.assertTrue(AlertStreamState.objects.filter(stream_class_path=FAKE_CLASS_PATH).exists())

    @override_settings(ALERT_STREAMS=[FAKE_ENTRY])
    def test_topics_of_the_brokers_are_fetched_once_when_the_command_starts(self) -> None:
        with patch(f'{READSTREAMS_MODULE}.write_available_topics') as write_available_topics_mock:
            call_command('readstreams', stdout=self.printed_text)

        write_available_topics_mock.assert_called_once_with()

    @override_settings(ALERT_STREAMS=[FAKE_ENTRY, FAKE_ENTRY])
    def test_configuration_error_ends_the_command_before_it_listens(self) -> None:
        with self.assertRaises(CommandError):
            call_command('readstreams', stdout=self.printed_text)

        self.assertIn('ALERT_STREAMS[1]: (tom_alertstreams.E003)', self.printed_text.getvalue())
        self.assertFalse(AlertStreamState.objects.exists())  # the command ended before it created the records
