"""Tests for tom_alertstreams/admin.py.

Most tests request a page of the Django admin as a superuser (the URLs are in tests/urls.py).
"""
from __future__ import annotations

import datetime
import logging

from django.conf import settings
from django.contrib import admin
from django.contrib.auth import get_user_model
from django.test import TestCase, override_settings
from django.urls import reverse
from django.utils import timezone

from tom_alertstreams.admin import AlertStreamStateAdmin
from tom_alertstreams.models import AlertStreamState, TopicHandlerMapping

logger = logging.getLogger(__name__)

GCN_CLASS_PATH = 'tom_alertstreams.alertstreams.gcn.GCNKafkaAlertStream'
HOPSKOTCH_CLASS_PATH = 'tom_alertstreams.alertstreams.hopskotch.HopskotchAlertStream'
RENAMED_CLASS_PATH = 'my_tom.alertstreams.RenamedAlertStream'  # a record with no ALERT_STREAMS entry
LOG_ALERT_PATH = 'tom_alertstreams.alert_handlers.log_alert'
NOT_REGISTERED_HANDLER_PATH = 'my_tom.alert_handlers.handler_that_is_not_registered'

# The admin reads the STREAM_CLASS_PATH of an entry only.
GCN_ENTRY = {'STREAM_CLASS_PATH': GCN_CLASS_PATH}
HOPSKOTCH_ENTRY = {'STREAM_CLASS_PATH': HOPSKOTCH_CLASS_PATH}


@override_settings(ALERT_STREAMS=[GCN_ENTRY, HOPSKOTCH_ENTRY])
class AlertStreamStateAdminTest(TestCase):
    """The list of the records, and what a user can add and delete.

    GCN has an entry and a record. Hopskotch has an entry and no record. The renamed stream has
    a record and no entry.
    """

    def setUp(self) -> None:
        super().setUp()
        self.client.force_login(get_user_model().objects.create_superuser(username='an_admin_user'))

        # GCN: readstreams reported "listening" a moment ago. One mapping.
        report_time = timezone.now()
        self.gcn_stream_state = AlertStreamState.objects.create(
            stream_class_path=GCN_CLASS_PATH,
            reported_status=AlertStreamState.ReportedStatus.LISTENING,
            reported_status_time=report_time,
            reported_status_valid_until=report_time + datetime.timedelta(seconds=15),
        )
        TopicHandlerMapping.objects.create(
            stream_state=self.gcn_stream_state, topic='gcn.heartbeat', handler=LOG_ALERT_PATH
        )

        # The renamed stream: readstreams reported "error" a day ago, and not since. No mapping.
        report_time_a_day_ago = report_time - datetime.timedelta(days=1)
        self.renamed_stream_state = AlertStreamState.objects.create(
            stream_class_path=RENAMED_CLASS_PATH,
            reported_status=AlertStreamState.ReportedStatus.ERROR,
            reported_status_time=report_time_a_day_ago,
            reported_status_valid_until=report_time_a_day_ago + datetime.timedelta(seconds=15),
            last_error='RuntimeError: ' + 'a long message ' * 10,
        )

        self.list_url = reverse('admin:tom_alertstreams_alertstreamstate_changelist')

    def test_columns_of_the_list(self) -> None:
        alert_stream_state_admin = AlertStreamStateAdmin(AlertStreamState, admin.site)

        # GCN: a valid report, one mapping, an entry in ALERT_STREAMS, no error.
        self.assertEqual(alert_stream_state_admin.status(self.gcn_stream_state), 'listening')
        self.assertEqual(alert_stream_state_admin.number_of_mappings(self.gcn_stream_state), 1)
        self.assertTrue(alert_stream_state_admin.in_alert_streams(self.gcn_stream_state))
        self.assertEqual(alert_stream_state_admin.shortened_last_error(self.gcn_stream_state), '')

        # The renamed stream: its report is no longer valid, and its error is longer than the column.
        self.assertEqual(alert_stream_state_admin.status(self.renamed_stream_state), 'no report')
        self.assertEqual(alert_stream_state_admin.number_of_mappings(self.renamed_stream_state), 0)
        self.assertFalse(alert_stream_state_admin.in_alert_streams(self.renamed_stream_state))
        shortened_last_error = alert_stream_state_admin.shortened_last_error(self.renamed_stream_state)
        self.assertEqual(len(shortened_last_error), 60)
        self.assertTrue(shortened_last_error.startswith('RuntimeError: a long message'))

    def test_list_has_a_notice_for_an_entry_with_no_record(self) -> None:
        response = self.client.get(self.list_url)

        self.assertContains(response, f'These ALERT_STREAMS entries have no record yet: {HOPSKOTCH_CLASS_PATH}.')
        self.assertContains(response, GCN_CLASS_PATH)
        self.assertContains(response, RENAMED_CLASS_PATH)

    @override_settings()
    def test_list_is_shown_when_the_settings_have_no_alert_streams(self) -> None:
        del settings.ALERT_STREAMS  # inside override_settings(), this makes the setting absent

        response = self.client.get(self.list_url)

        self.assertContains(response, GCN_CLASS_PATH)  # the record of GCN, although no entry is left

    @override_settings(ALERT_STREAMS=[{'NAME': GCN_CLASS_PATH}])  # the key that tom_alertstreams 1.x read
    def test_list_is_shown_when_an_entry_has_no_stream_class_path(self) -> None:
        response = self.client.get(self.list_url)

        self.assertContains(response, GCN_CLASS_PATH)

    def test_record_cannot_be_added(self) -> None:
        response = self.client.get(reverse('admin:tom_alertstreams_alertstreamstate_add'))

        self.assertEqual(response.status_code, 403)

    def test_record_whose_stream_has_an_entry_cannot_be_deleted(self) -> None:
        delete_url = reverse('admin:tom_alertstreams_alertstreamstate_delete', args=[self.gcn_stream_state.pk])

        response = self.client.post(delete_url, {'post': 'yes'})

        self.assertEqual(response.status_code, 403)
        self.assertTrue(AlertStreamState.objects.filter(pk=self.gcn_stream_state.pk).exists())

    def test_record_whose_stream_has_an_entry_is_not_deleted_by_the_action_of_the_list(self) -> None:
        self.client.post(self.list_url, {
            'action': 'delete_selected',
            '_selected_action': [self.gcn_stream_state.pk],
            'post': 'yes',
        })

        self.assertTrue(AlertStreamState.objects.filter(pk=self.gcn_stream_state.pk).exists())

    def test_record_whose_stream_has_no_entry_can_be_deleted(self) -> None:
        delete_url = reverse('admin:tom_alertstreams_alertstreamstate_delete', args=[self.renamed_stream_state.pk])

        self.client.post(delete_url, {'post': 'yes'})

        self.assertFalse(AlertStreamState.objects.filter(pk=self.renamed_stream_state.pk).exists())


@override_settings(ALERT_STREAMS=[GCN_ENTRY])
class TopicHandlerMappingInlineTest(TestCase):
    """The topic-handler mappings on the page of one stream."""

    def setUp(self) -> None:
        super().setUp()
        self.client.force_login(get_user_model().objects.create_superuser(username='an_admin_user'))

        self.gcn_stream_state = AlertStreamState.objects.create(stream_class_path=GCN_CLASS_PATH)
        self.heartbeat_mapping = TopicHandlerMapping.objects.create(
            stream_state=self.gcn_stream_state, topic='gcn.heartbeat', handler=LOG_ALERT_PATH
        )
        self.stream_page_url = reverse(
            'admin:tom_alertstreams_alertstreamstate_change', args=[self.gcn_stream_state.pk]
        )

    def get_mapping_formset(self):
        """Request the stream's page and return the formset of its mappings.

        The last form of the formset is the empty row for a new mapping.
        """
        response = self.client.get(self.stream_page_url)
        return response.context['inline_admin_formsets'][0].formset

    def get_post_data_of_stream_page(self) -> dict[str, str]:
        """Return what a browser posts when a user saves the stream's page and has changed nothing."""
        post_data = {'active': 'on'}  # the one field of the record that a user can change
        mapping_formset = self.get_mapping_formset()
        for bound_field in mapping_formset.management_form:
            post_data[bound_field.html_name] = bound_field.value()
        for mapping_form in mapping_formset.forms:
            for bound_field in mapping_form:
                if bound_field.name != 'DELETE':  # a checkbox that is not ticked is not posted
                    post_data[bound_field.html_name] = '' if bound_field.value() is None else bound_field.value()
        return post_data

    def test_handler_of_a_new_mapping_is_chosen_from_the_registered_handlers_and_log_alert_is_preselected(self) -> None:
        handler_field = self.get_mapping_formset().forms[-1].fields['handler']

        self.assertEqual(handler_field.initial, LOG_ALERT_PATH)
        # The choice shows the first line of the handler's docstring.
        self.assertIn(
            (LOG_ALERT_PATH,
             f'{LOG_ALERT_PATH} (The demonstration AlertHandler: Write one INFO log line for the given alert.)'),
            handler_field.choices,
        )

    def test_topic_field_offers_the_topics_that_readstreams_fetched(self) -> None:
        self.gcn_stream_state.available_topics = ['gcn.circulars', 'gcn.heartbeat']
        self.gcn_stream_state.available_topics_time = datetime.datetime(
            2026, 12, 7, 10, 0, tzinfo=datetime.timezone.utc
        )
        self.gcn_stream_state.save()

        response = self.client.get(self.stream_page_url)

        # The page has one datalist with the topics, and the topic field of a mapping names it.
        self.assertContains(
            response,
            '2 (fetched 2026-12-07 10:00 UTC). Type in the topic field of a mapping to choose one.'
            '<datalist id="available-topics-of-broker">'
            '<option value="gcn.circulars"><option value="gcn.heartbeat"></datalist>',
        )
        self.assertContains(response, 'list="available-topics-of-broker"')

    def test_stream_page_says_when_readstreams_has_not_fetched_the_topics(self) -> None:
        response = self.client.get(self.stream_page_url)

        self.assertContains(response, 'none: readstreams has not fetched them')

    def test_new_mapping_is_saved(self) -> None:
        post_data = self.get_post_data_of_stream_page()
        post_data['topic_handler_mappings-1-topic'] = 'gcn.circulars'  # the empty row; its handler is log_alert

        response = self.client.post(self.stream_page_url, post_data)

        self.assertEqual(response.status_code, 302)  # saved, and redirected to the list
        self.assertEqual(
            list(self.gcn_stream_state.topic_handler_mappings.values_list('topic', 'handler')),
            [('gcn.heartbeat', LOG_ALERT_PATH), ('gcn.circulars', LOG_ALERT_PATH)],
        )

    def test_page_that_follows_a_save_tells_the_user_to_reload_it_for_the_new_status(self) -> None:
        response = self.client.post(self.stream_page_url, self.get_post_data_of_stream_page(), follow=True)

        self.assertContains(
            response,
            f'A running readstreams applies the change to {GCN_CLASS_PATH} within a few seconds. '
            f'Reload this page to see the new status.',
        )

    def test_new_mapping_to_a_handler_that_is_not_registered_is_refused(self) -> None:
        post_data = self.get_post_data_of_stream_page()
        post_data['topic_handler_mappings-1-topic'] = 'gcn.circulars'
        post_data['topic_handler_mappings-1-handler'] = NOT_REGISTERED_HANDLER_PATH

        response = self.client.post(self.stream_page_url, post_data)

        self.assertContains(response, 'Select a valid choice.')  # the page is shown again, with the error
        self.assertEqual(self.gcn_stream_state.topic_handler_mappings.count(), 1)

    def test_mapping_whose_handler_is_not_registered_keeps_its_handler_when_the_page_is_saved(self) -> None:
        self.heartbeat_mapping.handler = NOT_REGISTERED_HANDLER_PATH
        self.heartbeat_mapping.save()

        # The handler of the mapping is one of the choices, marked as not registered.
        handler_field = self.get_mapping_formset().forms[0].fields['handler']
        self.assertIn(
            (NOT_REGISTERED_HANDLER_PATH, f'{NOT_REGISTERED_HANDLER_PATH} (not registered)'), handler_field.choices
        )

        response = self.client.post(self.stream_page_url, self.get_post_data_of_stream_page())

        self.assertEqual(response.status_code, 302)
        self.heartbeat_mapping.refresh_from_db()
        self.assertEqual(self.heartbeat_mapping.handler, NOT_REGISTERED_HANDLER_PATH)
