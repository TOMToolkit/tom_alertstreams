"""The relation of the AlertStreamState records (tom_alertstreams/models.py) to the ALERT_STREAMS setting."""
from __future__ import annotations

import logging

from django.conf import settings
from django.db import transaction
from django.utils.module_loading import import_string

from tom_alertstreams.alert_handler_registry import get_alert_handler_path
from tom_alertstreams.alert_handlers import log_alert
from tom_alertstreams.models import AlertStreamState, TopicHandlerMapping

logger = logging.getLogger(__name__)


def get_stream_class_paths() -> list[str]:
    """Return the STREAM_CLASS_PATH of each ALERT_STREAMS entry, in the order of the setting."""
    return [alert_streams_entry['STREAM_CLASS_PATH'] for alert_streams_entry in settings.ALERT_STREAMS]


def create_missing_alert_stream_states() -> None:
    """Create the AlertStreamState record of each ALERT_STREAMS entry that has none.

    A new record is active. It gets one mapping to the ``log_alert`` handler for each topic in
    the ``DEFAULT_TOPICS`` of its stream class, so a new stream logs alerts before anyone has
    given it a mapping. An existing record is not changed, so a default mapping that was deleted
    is not created again.
    """
    log_alert_path = get_alert_handler_path(log_alert)

    for alert_streams_entry in settings.ALERT_STREAMS:
        stream_class_path = alert_streams_entry['STREAM_CLASS_PATH']

        # The record and its default mappings are created together or not at all.
        with transaction.atomic():
            alert_stream_state, was_created = AlertStreamState.objects.get_or_create(
                stream_class_path=stream_class_path
            )
            if not was_created:
                continue

            default_topics = import_string(stream_class_path).DEFAULT_TOPICS
            TopicHandlerMapping.objects.bulk_create([
                TopicHandlerMapping(stream_state=alert_stream_state, topic=topic, handler=log_alert_path)
                for topic in default_topics
            ])

        logger.info(
            f'Created the AlertStreamState record of {stream_class_path}, with a mapping to log_alert '
            f'for each of its default topics: {list(default_topics)}.'
        )
