"""The Django admin page for the dynamic configuration of the streams.

The page lists the AlertStreamState records. On the page of one record, a user changes whether the
stream is active, and adds, changes and deletes its topic-handler mappings. A ``readstreams`` that
is running applies a change within a few seconds.
"""
from __future__ import annotations

import inspect
import logging
from typing import Any

from django import forms
from django.contrib import admin, messages
from django.http import HttpRequest, HttpResponse
from django.utils import timezone
from django.utils.html import format_html, format_html_join
from django.utils.text import Truncator

from tom_alertstreams.alert_handler_registry import get_alert_handler_path, registered_alert_handlers
from tom_alertstreams.alert_handlers import log_alert
from tom_alertstreams.models import AlertStreamState, TopicHandlerMapping
from tom_alertstreams.services.alert_stream_states import get_stream_class_paths

logger = logging.getLogger(__name__)

# The id of the HTML datalist with the topics of the stream's broker. The topic field of each
# mapping names this id, and AlertStreamStateAdmin.available_topics_of_broker() writes the datalist.
AVAILABLE_TOPICS_DATALIST_ID = 'available-topics-of-broker'


class TopicHandlerMappingForm(forms.ModelForm):
    """The form of one topic-handler mapping. Its handler is chosen from the registered alert handlers."""
    handler = forms.ChoiceField()

    class Meta:
        model = TopicHandlerMapping
        fields = ['topic', 'handler']
        # A text box: a browser offers the names of the datalist, and any other text can be typed.
        widgets = {'topic': forms.TextInput(attrs={'list': AVAILABLE_TOPICS_DATALIST_ID, 'class': 'vTextField'})}

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)

        # One choice for each registered handler: its dotted path and the first line of its docstring.
        handler_choices = []
        for handler_path, handler in registered_alert_handlers.items():
            first_docstring_line = (inspect.getdoc(handler) or '').partition('\n')[0]
            handler_choices.append((handler_path, f'{handler_path} ({first_docstring_line})'))

        # A mapping whose handler is not registered keeps that handler as a choice. Without this
        # choice, the browser would show the first handler for it, and saving the page would
        # change the mapping to that handler.
        handler_path_of_mapping = self.instance.handler
        if handler_path_of_mapping and handler_path_of_mapping not in registered_alert_handlers:
            handler_choices.append((handler_path_of_mapping, f'{handler_path_of_mapping} (not registered)'))

        self.fields['handler'].choices = handler_choices
        self.fields['handler'].initial = get_alert_handler_path(log_alert)  # for a new mapping


class TopicHandlerMappingInline(admin.TabularInline):
    """The topic-handler mappings of one stream, on the page of its AlertStreamState record."""
    model = TopicHandlerMapping
    form = TopicHandlerMappingForm
    extra = 1  # one empty row for a new mapping


@admin.register(AlertStreamState)
class AlertStreamStateAdmin(admin.ModelAdmin):
    list_display = [
        'stream_class_path', 'active', 'status', 'shortened_last_error', 'number_of_mappings', 'in_alert_streams',
    ]
    list_editable = ['active']
    ordering = ['stream_class_path']
    fields = [
        'stream_class_path', 'active', 'status', 'reported_status_time', 'last_error', 'last_error_time',
        'available_topics_of_broker',
    ]
    # Only ``active`` can be changed. readstreams writes the others.
    readonly_fields = [
        'stream_class_path', 'status', 'reported_status_time', 'last_error', 'last_error_time',
        'available_topics_of_broker',
    ]
    inlines = [TopicHandlerMappingInline]

    # ----- columns of the list -----

    @admin.display(description='Status')
    def status(self, alert_stream_state: AlertStreamState) -> str:
        """Return the status that readstreams reported, or 'no report' when the report is no longer valid."""
        if alert_stream_state.reported_status_is_valid():
            return alert_stream_state.get_reported_status_display()
        return 'no report'

    @admin.display(description='Last error')
    def shortened_last_error(self, alert_stream_state: AlertStreamState) -> str:
        return Truncator(alert_stream_state.last_error).chars(60)

    @admin.display(description='Mappings')
    def number_of_mappings(self, alert_stream_state: AlertStreamState) -> int:
        return alert_stream_state.topic_handler_mappings.count()

    @admin.display(description='In ALERT_STREAMS', boolean=True)
    def in_alert_streams(self, alert_stream_state: AlertStreamState) -> bool:
        return alert_stream_state.stream_class_path in get_stream_class_paths()

    # ----- the suggestions for the topic of a mapping -----

    @admin.display(description='Topics of the broker')
    def available_topics_of_broker(self, alert_stream_state: AlertStreamState) -> str:
        """Return how many topics readstreams found, with the HTML datalist of their names.

        The topic field of each mapping on the page offers the names of this datalist.
        """
        if alert_stream_state.available_topics_time is None:
            return 'none: readstreams has not fetched them'

        fetch_time = timezone.localtime(alert_stream_state.available_topics_time)
        return format_html(
            '{} (fetched {}). Type in the topic field of a mapping to choose one.<datalist id="{}">{}</datalist>',
            len(alert_stream_state.available_topics),
            f'{fetch_time:%Y-%m-%d %H:%M %Z}',
            AVAILABLE_TOPICS_DATALIST_ID,
            format_html_join('', '<option value="{}">', ((topic,) for topic in alert_stream_state.available_topics)),
        )

    # ----- what a user can add and delete -----

    def has_add_permission(self, request: HttpRequest) -> bool:
        """No record can be added: readstreams creates the record of each ALERT_STREAMS entry."""
        return False

    def has_delete_permission(self, request: HttpRequest, obj: AlertStreamState | None = None) -> bool:
        """A record can be deleted only when its stream has no ALERT_STREAMS entry.

        readstreams does not read such a record. It is left, for example, when a stream class
        gets another name or module.
        """
        if obj is not None and obj.stream_class_path in get_stream_class_paths():
            return False
        return super().has_delete_permission(request, obj)

    # ----- the message after a save -----

    def save_model(self, request: HttpRequest, obj: AlertStreamState, form: forms.ModelForm, change: bool) -> None:
        """Save the record, and tell the user that the page does not show the new status yet.

        The admin calls this for each record that a save of the list changed, and for a save of
        the page of one record (also when only the mappings on that page were changed).
        """
        super().save_model(request, obj, form, change)
        self.message_user(
            request,
            f'A running readstreams applies the change to {obj.stream_class_path} within a few seconds. '
            f'Reload this page to see the new status.',
            level=messages.INFO,
        )

    # ----- the notice above the list -----

    def changelist_view(self, request: HttpRequest, extra_context: dict[str, Any] | None = None) -> HttpResponse:
        """Show the list, with a notice when an ALERT_STREAMS entry has no record yet."""
        if request.method == 'GET':
            stream_class_paths_with_record = AlertStreamState.objects.values_list('stream_class_path', flat=True)
            stream_class_paths_with_no_record = [
                stream_class_path for stream_class_path in get_stream_class_paths()
                if stream_class_path not in stream_class_paths_with_record
            ]
            if stream_class_paths_with_no_record:
                self.message_user(
                    request,
                    f'These ALERT_STREAMS entries have no record yet: {", ".join(stream_class_paths_with_no_record)}. '
                    f'readstreams creates the record of an entry when it starts.',
                    level=messages.WARNING,
                )
        return super().changelist_view(request, extra_context)
