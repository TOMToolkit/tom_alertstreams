"""Tests for tom_alertstreams/services/configuration_checks.py and the ``readstreams check`` sub-command."""
from __future__ import annotations

import io
import logging

from django.conf import settings
from django.core.management import call_command
from django.core.management.base import CommandError
from django.test import TestCase, override_settings

from tom_alertstreams.models import AlertStreamState, TopicHandlerMapping
from tom_alertstreams.services.configuration_checks import find_configuration_problems

logger = logging.getLogger(__name__)

GCN_CLASS_PATH = 'tom_alertstreams.alertstreams.gcn.GCNKafkaAlertStream'
HOPSKOTCH_CLASS_PATH = 'tom_alertstreams.alertstreams.hopskotch.HopskotchAlertStream'
LOG_ALERT_PATH = 'tom_alertstreams.alert_handlers.log_alert'

# Two entries that have no problem.
GCN_ENTRY = {
    'STREAM_CLASS_PATH': GCN_CLASS_PATH,
    'OPTIONS': {'GCN_KAFKA_CLIENT_ID': 'a client ID', 'GCN_KAFKA_CLIENT_SECRET': 'a client secret'},
}
HOPSKOTCH_ENTRY = {
    'STREAM_CLASS_PATH': HOPSKOTCH_CLASS_PATH,
    'OPTIONS': {
        'URL': 'kafka://kafka.scimma.org/',
        'GROUP_ID': 'a_username-a_group',
        'USERNAME': 'a_username',
        'PASSWORD': 'a password',
    },
}


class FindConfigurationProblemsTest(TestCase):
    """One test for each problem that find_configuration_problems() reports."""

    def get_problem_ids(self) -> list[str]:
        return [configuration_problem.id for configuration_problem in find_configuration_problems()]

    @override_settings(ALERT_STREAMS=[GCN_ENTRY, HOPSKOTCH_ENTRY])
    def test_entries_with_no_problem(self) -> None:
        self.assertEqual(find_configuration_problems(), [])

    @override_settings()
    def test_missing_alert_streams_setting_is_an_error(self) -> None:
        del settings.ALERT_STREAMS  # inside override_settings(), this makes the setting absent

        self.assertEqual(self.get_problem_ids(), ['tom_alertstreams.E001'])

    @override_settings(ALERT_STREAMS=[{'OPTIONS': GCN_ENTRY['OPTIONS']}])
    def test_entry_with_no_stream_class_path_is_an_error(self) -> None:
        self.assertEqual(self.get_problem_ids(), ['tom_alertstreams.E002'])

    @override_settings(ALERT_STREAMS=[{'STREAM_CLASS_PATH': 'no_such_module.NoSuchAlertStream'}])
    def test_stream_class_that_cannot_be_imported_is_an_error(self) -> None:
        configuration_problem, = find_configuration_problems()

        self.assertEqual(configuration_problem.id, 'tom_alertstreams.E002')
        self.assertIn('no_such_module.NoSuchAlertStream', configuration_problem.msg)

    @override_settings(ALERT_STREAMS=[GCN_ENTRY, GCN_ENTRY])
    def test_same_stream_class_path_in_two_entries_is_an_error_of_the_second_entry(self) -> None:
        configuration_problem, = find_configuration_problems()

        self.assertEqual(configuration_problem.id, 'tom_alertstreams.E003')
        self.assertEqual(configuration_problem.obj, 'ALERT_STREAMS[1]')

    @override_settings(ALERT_STREAMS=[{'NAME': GCN_CLASS_PATH, 'ACTIVE': True, 'OPTIONS': GCN_ENTRY['OPTIONS']}])
    def test_entry_keys_of_1x_are_errors_with_a_hint(self) -> None:
        active_problem, name_problem, no_stream_class_path_problem = find_configuration_problems()

        self.assertEqual(active_problem.id, 'tom_alertstreams.E004')
        self.assertIn('Django admin', active_problem.hint)
        self.assertEqual(name_problem.id, 'tom_alertstreams.E004')
        self.assertIn('STREAM_CLASS_PATH', name_problem.hint)
        self.assertEqual(no_stream_class_path_problem.id, 'tom_alertstreams.E002')

    @override_settings(ALERT_STREAMS=[{
        'STREAM_CLASS_PATH': GCN_CLASS_PATH,
        'OPTIONS': {
            **GCN_ENTRY['OPTIONS'],
            'KAFKA_CONFG': {'group.id': 'my-tom'},  # KAFKA_CONFIG, misspelled
            'TOPIC_HANDLERS': {'gcn.heartbeat': LOG_ALERT_PATH},  # an option of 1.x
        },
    }])
    def test_options_key_that_is_not_an_option_of_the_stream_class_is_an_error(self) -> None:
        misspelled_key_problem, topic_handlers_problem = find_configuration_problems()

        self.assertEqual(misspelled_key_problem.id, 'tom_alertstreams.E004')
        self.assertIn('KAFKA_CONFG', misspelled_key_problem.msg)
        self.assertIsNone(misspelled_key_problem.hint)
        self.assertEqual(topic_handlers_problem.id, 'tom_alertstreams.E004')
        self.assertIn('Django admin', topic_handlers_problem.hint)

    @override_settings(ALERT_STREAMS=[{
        'STREAM_CLASS_PATH': HOPSKOTCH_CLASS_PATH,
        # No GROUP_ID, and a START_POSITION that HopskotchConfig does not accept.
        'OPTIONS': {
            'URL': 'kafka://kafka.scimma.org/',
            'USERNAME': 'a_username',
            'PASSWORD': 'a password',
            'START_POSITION': 'a position',
        },
    }])
    def test_option_value_that_is_not_accepted_is_an_error_that_shows_no_value_of_options(self) -> None:
        group_id_problem, start_position_problem = find_configuration_problems()

        self.assertEqual(group_id_problem.id, 'tom_alertstreams.E005')
        self.assertIn('GROUP_ID', group_id_problem.msg)
        self.assertEqual(start_position_problem.id, 'tom_alertstreams.E005')
        self.assertIn('START_POSITION', start_position_problem.msg)

        # Pydantic's own message for the missing GROUP_ID contains the whole OPTIONS dict.
        text_of_both_problems = f'{group_id_problem} {start_position_problem}'
        self.assertNotIn('a password', text_of_both_problems)
        self.assertNotIn('a position', text_of_both_problems)

    @override_settings(ALERT_STREAMS=[GCN_ENTRY])
    def test_active_stream_with_no_mapping_is_a_warning(self) -> None:
        AlertStreamState.objects.create(stream_class_path=GCN_CLASS_PATH)

        configuration_problem, = find_configuration_problems()

        self.assertEqual(configuration_problem.id, 'tom_alertstreams.W001')
        self.assertEqual(configuration_problem.obj, GCN_CLASS_PATH)
        self.assertFalse(configuration_problem.is_serious())

    @override_settings(ALERT_STREAMS=[GCN_ENTRY])
    def test_no_warning_for_a_stream_that_has_a_mapping_or_is_not_active_or_is_not_in_settings(self) -> None:
        # GCN is in settings: one test record with a mapping, then the same record made inactive.
        gcn_stream_state = AlertStreamState.objects.create(stream_class_path=GCN_CLASS_PATH)
        gcn_mapping = TopicHandlerMapping.objects.create(
            stream_state=gcn_stream_state, topic='gcn.heartbeat', handler=LOG_ALERT_PATH
        )
        # Hopskotch is not in settings: an active record with no mapping.
        AlertStreamState.objects.create(stream_class_path=HOPSKOTCH_CLASS_PATH)

        self.assertEqual(find_configuration_problems(), [])

        gcn_mapping.delete()
        gcn_stream_state.active = False
        gcn_stream_state.save()

        self.assertEqual(find_configuration_problems(), [])

    @override_settings(ALERT_STREAMS=[GCN_ENTRY])
    def test_mapping_whose_handler_is_not_registered_is_a_warning(self) -> None:
        gcn_stream_state = AlertStreamState.objects.create(stream_class_path=GCN_CLASS_PATH)
        TopicHandlerMapping.objects.create(
            stream_state=gcn_stream_state, topic='gcn.heartbeat', handler=LOG_ALERT_PATH
        )
        TopicHandlerMapping.objects.create(
            stream_state=gcn_stream_state, topic='gcn.circulars', handler='my_app.alert_handlers.not_registered'
        )

        configuration_problem, = find_configuration_problems()

        self.assertEqual(configuration_problem.id, 'tom_alertstreams.W002')
        self.assertEqual(configuration_problem.obj, GCN_CLASS_PATH)
        self.assertIn("'gcn.circulars' to my_app.alert_handlers.not_registered", configuration_problem.msg)
        self.assertFalse(configuration_problem.is_serious())


class ReadstreamsCheckTest(TestCase):
    """``readstreams check`` prints the problems and ends with an error when one of them is an error."""

    def setUp(self) -> None:
        super().setUp()
        self.printed_text = io.StringIO()  # what the command prints

    @override_settings(ALERT_STREAMS=[GCN_ENTRY, HOPSKOTCH_ENTRY])
    def test_no_problem(self) -> None:
        call_command('readstreams', 'check', stdout=self.printed_text)

        self.assertEqual(self.printed_text.getvalue(), 'The alert stream configuration has no problems.\n')

    @override_settings(ALERT_STREAMS=[GCN_ENTRY])
    def test_warning_is_printed_and_the_command_does_not_fail(self) -> None:
        AlertStreamState.objects.create(stream_class_path=GCN_CLASS_PATH)

        call_command('readstreams', 'check', stdout=self.printed_text)

        self.assertIn('(tom_alertstreams.W001)', self.printed_text.getvalue())
        self.assertIn(
            'HINT: Assign a topic to a handler for this stream in the Django admin.', self.printed_text.getvalue()
        )

    @override_settings(ALERT_STREAMS=[GCN_ENTRY, GCN_ENTRY])
    def test_error_is_printed_and_the_command_fails(self) -> None:
        with self.assertRaises(CommandError):
            call_command('readstreams', 'check', stdout=self.printed_text)

        self.assertIn('ALERT_STREAMS[1]: (tom_alertstreams.E003)', self.printed_text.getvalue())
