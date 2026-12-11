"""Tests for the ``list``, ``set-active`` and ``set-inactive`` sub-commands of ``readstreams``.

The tests of ``readstreams check`` are in test_configuration_checks.py, the tests of
``readstreams refresh-topics`` and ``readstreams set-offset`` are in test_kafka.py, and the tests
of ``readstreams`` with no sub-command are in test_alert_stream_threads.py.
"""
from __future__ import annotations

import datetime
import io
import logging

from django.core.management import call_command
from django.core.management.base import CommandError
from django.test import TestCase, override_settings
from django.utils import timezone

from tom_alertstreams.models import AlertStreamState, TopicHandlerMapping

logger = logging.getLogger(__name__)

GCN_CLASS_PATH = 'tom_alertstreams.alertstreams.gcn.GCNKafkaAlertStream'
HOPSKOTCH_CLASS_PATH = 'tom_alertstreams.alertstreams.hopskotch.HopskotchAlertStream'
LOG_ALERT_PATH = 'tom_alertstreams.alert_handlers.log_alert'

# ``readstreams list`` reads the STREAM_CLASS_PATH of an entry only.
GCN_ENTRY = {'STREAM_CLASS_PATH': GCN_CLASS_PATH}
HOPSKOTCH_ENTRY = {'STREAM_CLASS_PATH': HOPSKOTCH_CLASS_PATH}


class ReadstreamsListTest(TestCase):
    """``readstreams list`` prints what the AlertStreamState records say about the streams."""

    def setUp(self) -> None:
        super().setUp()
        self.printed_text = io.StringIO()  # what the command prints

    @override_settings(ALERT_STREAMS=[GCN_ENTRY])
    def test_stream_with_a_valid_report_is_printed_with_its_status_and_its_mappings(self) -> None:
        report_time = timezone.now()
        gcn_stream_state = AlertStreamState.objects.create(
            stream_class_path=GCN_CLASS_PATH,
            reported_status=AlertStreamState.ReportedStatus.LISTENING,
            reported_status_time=report_time,
            reported_status_valid_until=report_time + datetime.timedelta(seconds=15),
        )
        TopicHandlerMapping.objects.create(
            stream_state=gcn_stream_state, topic='gcn.heartbeat', handler=LOG_ALERT_PATH
        )

        call_command('readstreams', 'list', stdout=self.printed_text)

        self.assertEqual(
            self.printed_text.getvalue(),
            f'{GCN_CLASS_PATH}\n'
            f'    active: yes\n'
            f'    status: listening (reported 0 s ago)\n'
            f'    gcn.heartbeat -> {LOG_ALERT_PATH}\n',
        )

    @override_settings(ALERT_STREAMS=[GCN_ENTRY])
    def test_stream_whose_report_is_no_longer_valid_is_printed_with_the_time_of_the_report(self) -> None:
        # readstreams reported an error on 2026-12-07 and has not run since. The stream is not active.
        report_time = datetime.datetime(2026, 12, 7, 10, 0, 5, tzinfo=datetime.timezone.utc)
        AlertStreamState.objects.create(
            stream_class_path=GCN_CLASS_PATH,
            active=False,
            reported_status=AlertStreamState.ReportedStatus.ERROR,
            reported_status_time=report_time,
            reported_status_valid_until=report_time + datetime.timedelta(seconds=15),
            last_error='RuntimeError: broker connection lost',
            last_error_time=datetime.datetime(2026, 12, 7, 10, 0, 0, tzinfo=datetime.timezone.utc),
        )

        call_command('readstreams', 'list', stdout=self.printed_text)

        self.assertEqual(
            self.printed_text.getvalue(),
            f'{GCN_CLASS_PATH}\n'
            f'    active: no\n'
            f'    status: no report (readstreams last reported at 2026-12-07 10:00:05 UTC)\n'
            f'    last error: 2026-12-07 10:00:00 UTC  RuntimeError: broker connection lost\n',
        )

    @override_settings(ALERT_STREAMS=[GCN_ENTRY])
    def test_stream_that_readstreams_has_not_reported_on(self) -> None:
        AlertStreamState.objects.create(stream_class_path=GCN_CLASS_PATH)

        call_command('readstreams', 'list', stdout=self.printed_text)

        self.assertIn('    status: no report (readstreams has not reported)\n', self.printed_text.getvalue())

    @override_settings(ALERT_STREAMS=[{'NAME': GCN_CLASS_PATH}])  # the key that tom_alertstreams 1.x read
    def test_line_names_readstreams_check_when_no_entry_has_a_stream_class_path(self) -> None:
        call_command('readstreams', 'list', stdout=self.printed_text)

        self.assertEqual(
            self.printed_text.getvalue(),
            'The settings have no ALERT_STREAMS entry with a STREAM_CLASS_PATH. '
            '"readstreams check" checks the alert stream configuration.\n',
        )

    @override_settings(ALERT_STREAMS=[GCN_ENTRY, HOPSKOTCH_ENTRY])
    def test_entry_with_no_record_and_record_with_no_entry_are_listed_after_the_streams(self) -> None:
        # GCN has an entry and no record. my_tom...MyAlertStream has a record and no entry.
        AlertStreamState.objects.create(stream_class_path=HOPSKOTCH_CLASS_PATH)
        AlertStreamState.objects.create(stream_class_path='my_tom.alertstreams.MyAlertStream')

        call_command('readstreams', 'list', stdout=self.printed_text)

        self.assertEqual(
            self.printed_text.getvalue(),
            f'{HOPSKOTCH_CLASS_PATH}\n'
            f'    active: yes\n'
            f'    status: no report (readstreams has not reported)\n'
            f'\n'
            f'ALERT_STREAMS entries with no state record (readstreams creates it when it starts):\n'
            f'    {GCN_CLASS_PATH}\n'
            f'\n'
            f'State records with no ALERT_STREAMS entry (readstreams does not read them):\n'
            f'    my_tom.alertstreams.MyAlertStream\n',
        )


class ReadstreamsSetActiveAndSetInactiveTest(TestCase):
    """``readstreams set-active`` and ``readstreams set-inactive`` change ``active`` in the record of one stream."""

    def setUp(self) -> None:
        super().setUp()
        self.printed_text = io.StringIO()  # what the command prints

    def test_set_inactive_and_set_active_change_the_record_of_the_named_stream_only(self) -> None:
        AlertStreamState.objects.create(stream_class_path=GCN_CLASS_PATH)
        AlertStreamState.objects.create(stream_class_path=HOPSKOTCH_CLASS_PATH)

        call_command('readstreams', 'set-inactive', GCN_CLASS_PATH, stdout=self.printed_text)

        self.assertFalse(AlertStreamState.objects.get(stream_class_path=GCN_CLASS_PATH).active)
        self.assertTrue(AlertStreamState.objects.get(stream_class_path=HOPSKOTCH_CLASS_PATH).active)
        self.assertIn(f'{GCN_CLASS_PATH} is set inactive.', self.printed_text.getvalue())

        call_command('readstreams', 'set-active', GCN_CLASS_PATH, stdout=self.printed_text)

        self.assertTrue(AlertStreamState.objects.get(stream_class_path=GCN_CLASS_PATH).active)
        self.assertIn(f'{GCN_CLASS_PATH} is set active.', self.printed_text.getvalue())

    def test_stream_class_path_with_no_record_is_refused(self) -> None:
        with self.assertRaises(CommandError) as raised:  # from the ValueError of set_stream_active()
            call_command('readstreams', 'set-inactive', GCN_CLASS_PATH, stdout=self.printed_text)

        self.assertIn(
            f'No AlertStreamState record has the stream class path {GCN_CLASS_PATH!r}', str(raised.exception)
        )
