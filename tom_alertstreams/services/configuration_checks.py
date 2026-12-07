"""Checks of the alert stream configuration: the ALERT_STREAMS setting and the AlertStreamState records.

``python manage.py readstreams check`` prints the problems that find_configuration_problems() returns.

The problems are messages of Django's system check framework (``django.core.checks.Error`` and
``django.core.checks.Warning``), but these checks are not registered with that framework. Registered
checks also run for ``runserver`` and ``migrate``, and an error stops those commands. The web process
does not read streams, and its environment does not have to contain a stream's credentials.
"""
from __future__ import annotations

import logging

from pydantic import ValidationError

from django.conf import settings
from django.core import checks
from django.utils.module_loading import import_string

from tom_alertstreams.alert_handler_registry import registered_alert_handlers
from tom_alertstreams.models import AlertStreamState, TopicHandlerMapping

logger = logging.getLogger(__name__)


def find_configuration_problems() -> list[checks.CheckMessage]:
    """Return the problems in the ALERT_STREAMS setting and in the AlertStreamState records.

    A problem that is an ``Error`` has to be corrected before the streams are read. A ``Warning``
    does not. The ``obj`` of a problem is the entry (``'ALERT_STREAMS[0]'``) or the stream class path
    that it is about. The ``id`` is one of:

    - ``tom_alertstreams.E001``: ALERT_STREAMS is not in settings.
    - ``tom_alertstreams.E002``: an entry has no STREAM_CLASS_PATH, or its stream class cannot
      be imported.
    - ``tom_alertstreams.E003``: two entries have the same STREAM_CLASS_PATH.
    - ``tom_alertstreams.E004``: an entry, or its OPTIONS, has a key that is not read.
    - ``tom_alertstreams.E005``: the configuration class of the stream class does not accept
      the value of an option.
    - ``tom_alertstreams.W001``: an active stream has no topic-handler mapping.
    - ``tom_alertstreams.W002``: the handler of a topic-handler mapping is not registered.
    """
    alert_streams_entries = getattr(settings, 'ALERT_STREAMS', None)
    if alert_streams_entries is None:
        return [checks.Error(
            'The ALERT_STREAMS setting is missing.',
            hint='ALERT_STREAMS is a list with one entry (a dict with STREAM_CLASS_PATH and OPTIONS) for each stream.',
            obj='settings',
            id='tom_alertstreams.E001',
        )]

    configuration_problems: list[checks.CheckMessage] = []
    stream_class_paths: list[str] = []  # of the entries checked so far

    for entry_index, alert_streams_entry in enumerate(alert_streams_entries):
        entry_description = f'ALERT_STREAMS[{entry_index}]'

        # E004: a key of the entry that is not read. For a key that tom_alertstreams 1.x read,
        # the hint says what replaced it.
        hints_for_1x_entry_keys = {
            'NAME': 'In tom_alertstreams 2.0 this key is STREAM_CLASS_PATH.',
            'ACTIVE': 'Whether a stream is active is set in the Django admin.',
        }
        for unread_key in sorted(alert_streams_entry.keys() - {'STREAM_CLASS_PATH', 'OPTIONS'}):
            configuration_problems.append(checks.Error(
                f'The key {unread_key!r} is not read.',
                hint=hints_for_1x_entry_keys.get(unread_key),
                obj=entry_description,
                id='tom_alertstreams.E004',
            ))

        # E002: no STREAM_CLASS_PATH. Nothing else in this entry can be checked without it.
        stream_class_path = alert_streams_entry.get('STREAM_CLASS_PATH')
        if stream_class_path is None:
            configuration_problems.append(checks.Error(
                'The entry has no STREAM_CLASS_PATH (the dotted path of its stream class).',
                obj=entry_description,
                id='tom_alertstreams.E002',
            ))
            continue

        # E003: an earlier entry has the same STREAM_CLASS_PATH.
        if stream_class_path in stream_class_paths:
            configuration_problems.append(checks.Error(
                f'{stream_class_path} is the STREAM_CLASS_PATH of an earlier entry too.',
                hint='Two entries with one STREAM_CLASS_PATH would have one AlertStreamState record. Give the '
                     'second connection a stream class of its own; a subclass with no body is enough.',
                obj=entry_description,
                id='tom_alertstreams.E003',
            ))
        stream_class_paths.append(stream_class_path)

        # E002: the stream class cannot be imported. Its OPTIONS cannot be checked without the class.
        try:
            stream_class = import_string(stream_class_path)
        except ImportError as import_error:
            configuration_problems.append(checks.Error(
                f'The stream class {stream_class_path} cannot be imported: {import_error}',
                obj=entry_description,
                id='tom_alertstreams.E002',
            ))
            continue

        options = alert_streams_entry.get('OPTIONS', {})
        configuration_class = stream_class.configuration_class

        # E004: a key of OPTIONS that the configuration class does not declare. Pydantic ignores
        # such a key without a message, so a misspelled option would otherwise have its default value.
        # For a key that tom_alertstreams 1.x read, the hint says what replaced it.
        hints_for_1x_options_keys = {
            'TOPIC_HANDLERS': 'The topic-handler mappings of a stream are set in the Django admin.',
        }
        for undeclared_key in sorted(options.keys() - configuration_class.model_fields.keys()):
            configuration_problems.append(checks.Error(
                f'The OPTIONS key {undeclared_key!r} is not an option of {stream_class.__name__} and is not read.',
                hint=hints_for_1x_options_keys.get(undeclared_key),
                obj=entry_description,
                id='tom_alertstreams.E004',
            ))

        # E005: the configuration class does not accept the value of an option.
        try:
            configuration_class(**options)
        except ValidationError as validation_error:
            # NB: the message is made from the location and the text of each Pydantic error, and
            # not from str(validation_error). That string contains the values that were given
            # (for a missing option, the whole OPTIONS dict), and OPTIONS holds credentials.
            for pydantic_error in validation_error.errors():
                # The location is the option's name. It is empty when a validator of the whole
                # configuration class reported the error.
                option_name = '.'.join(str(location_part) for location_part in pydantic_error['loc']) or 'OPTIONS'
                configuration_problems.append(checks.Error(
                    f'{stream_class.__name__} does not accept the value of {option_name}: {pydantic_error["msg"]}',
                    obj=entry_description,
                    id='tom_alertstreams.E005',
                ))

    # W001: a stream of these settings whose AlertStreamState record is active and has no
    # topic-handler mapping.
    alert_stream_states_with_no_mapping = AlertStreamState.objects.filter(
        stream_class_path__in=stream_class_paths,
        active=True,
        topic_handler_mappings__isnull=True,
    )
    for alert_stream_state in alert_stream_states_with_no_mapping:
        configuration_problems.append(checks.Warning(
            'The stream is active and has no topic-handler mapping, so it has no topic to subscribe to.',
            hint='Assign a topic to a handler for this stream in the Django admin.',
            obj=alert_stream_state.stream_class_path,
            id='tom_alertstreams.W001',
        ))

    # W002: a topic-handler mapping, of a stream of these settings, whose handler is not registered.
    # readstreams does not use such a mapping.
    mappings_with_unregistered_handler = TopicHandlerMapping.objects.filter(
        stream_state__stream_class_path__in=stream_class_paths,
    ).exclude(
        handler__in=registered_alert_handlers.keys(),
    ).select_related('stream_state')
    for topic_handler_mapping in mappings_with_unregistered_handler:
        configuration_problems.append(checks.Warning(
            f'The mapping of topic {topic_handler_mapping.topic!r} to {topic_handler_mapping.handler} is not used: '
            f'that handler is not registered.',
            hint='Register the handler with @alerthandler, or delete the mapping in the Django admin.',
            obj=topic_handler_mapping.stream_state.stream_class_path,
            id='tom_alertstreams.W002',
        ))

    return configuration_problems
