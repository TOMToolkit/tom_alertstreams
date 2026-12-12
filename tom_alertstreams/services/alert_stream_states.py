"""Functions that read the ALERT_STREAMS setting, and that create and change the AlertStreamState records."""
from __future__ import annotations

import logging
from typing import Any

from django.conf import settings
from django.db import transaction
from django.utils.module_loading import import_string

from tom_alertstreams.alert_handler_registry import get_alert_handler_path, registered_alert_handlers
from tom_alertstreams.alert_handlers import log_alert
from tom_alertstreams.models import AlertStreamState, TopicHandlerMapping

logger = logging.getLogger(__name__)


def get_stream_class_paths() -> list[str]:
    """Return the STREAM_CLASS_PATH of each ALERT_STREAMS entry that has one, in the order of the setting."""
    # The Django admin calls this function also when the settings have no ALERT_STREAMS, and when
    # an entry has no STREAM_CLASS_PATH (an entry of tom_alertstreams 1.x has the key NAME).
    # "readstreams check" reports both as errors; the admin shows its page.
    return [
        alert_streams_entry['STREAM_CLASS_PATH']
        for alert_streams_entry in getattr(settings, 'ALERT_STREAMS', [])
        if 'STREAM_CLASS_PATH' in alert_streams_entry
    ]


def get_options_of_stream(stream_class_path: str) -> dict[str, Any]:
    """Return the OPTIONS of the ALERT_STREAMS entry with the given STREAM_CLASS_PATH.

    Raises:
        ValueError: If ALERT_STREAMS has no entry with that STREAM_CLASS_PATH.
    """
    for alert_streams_entry in settings.ALERT_STREAMS:
        if alert_streams_entry['STREAM_CLASS_PATH'] == stream_class_path:
            return alert_streams_entry.get('OPTIONS', {})

    raise ValueError(
        f'ALERT_STREAMS has no entry with the STREAM_CLASS_PATH {stream_class_path!r}. '
        f'"readstreams list" prints the STREAM_CLASS_PATH of each stream.'
    )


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


def get_alert_stream_state(stream_class_path: str) -> AlertStreamState:
    """Return the AlertStreamState record with the given stream_class_path.

    Raises:
        ValueError: If no record has it.
    """
    try:
        return AlertStreamState.objects.get(stream_class_path=stream_class_path)
    except AlertStreamState.DoesNotExist:
        raise ValueError(
            f'No AlertStreamState record has the stream class path {stream_class_path!r}. "readstreams list" prints '
            f'the stream class path of each record. readstreams creates the record of an ALERT_STREAMS entry when '
            f'it starts.'
        ) from None


def set_stream_active(stream_class_path: str, active: bool) -> None:
    """Set whether readstreams listens to the stream of one AlertStreamState record.

    A readstreams that is running applies the change within a few seconds.

    Raises:
        ValueError: If no record has the given stream_class_path.
    """
    alert_stream_state = get_alert_stream_state(stream_class_path)
    alert_stream_state.active = active
    # update_fields: a readstreams that is running writes the other fields of the record every few seconds.
    alert_stream_state.save(update_fields=['active'])


def add_topic_handler_mapping(stream_class_path: str, topic: str, handler_path: str) -> bool:
    """Give the stream of one AlertStreamState record a mapping of a topic to a registered alert handler.

    A readstreams that is running applies the change within a few seconds.

    Returns:
        True when the mapping was created, False when the stream already had it.

    Raises:
        ValueError: If no record has the given stream_class_path, or the handler is not registered.
    """
    alert_stream_state = get_alert_stream_state(stream_class_path)
    if handler_path not in registered_alert_handlers:
        raise ValueError(
            f'{handler_path!r} is not a registered alert handler. The registered alert handlers: '
            f'{", ".join(sorted(registered_alert_handlers))}.'
        )

    _, was_created = TopicHandlerMapping.objects.get_or_create(
        stream_state=alert_stream_state, topic=topic, handler=handler_path
    )
    return was_created


def delete_topic_handler_mappings(stream_class_path: str, topic: str, handler_path: str | None = None) -> int:
    """Delete mappings of one topic from the stream of one AlertStreamState record.

    With ``handler_path``, only the mapping of the topic to that handler is deleted. Without it,
    every mapping of the topic is deleted. A readstreams that is running applies the change
    within a few seconds; a stream that has no mapping left does not listen.

    Returns:
        The number of mappings deleted.

    Raises:
        ValueError: If no record has the given stream_class_path.
    """
    topic_handler_mappings = get_alert_stream_state(stream_class_path).topic_handler_mappings.filter(topic=topic)
    if handler_path is not None:
        topic_handler_mappings = topic_handler_mappings.filter(handler=handler_path)

    number_of_deleted_mappings, _ = topic_handler_mappings.delete()
    return number_of_deleted_mappings
