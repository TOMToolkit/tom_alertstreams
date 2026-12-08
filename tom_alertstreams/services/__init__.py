"""The operations of tom_alertstreams that a management command or another app calls:

- ``alert_stream_states`` -- creates the AlertStreamState record of each ALERT_STREAMS entry.
- ``alert_stream_threads`` -- starts and stops the thread in which each stream listens, and writes
  the status of each stream to its AlertStreamState record.
- ``available_topics`` -- writes the topics of each stream's broker to its AlertStreamState record.
- ``configuration_checks`` -- finds the problems in ALERT_STREAMS and in the AlertStreamState records.

Import a module by its name, for example
``from tom_alertstreams.services.configuration_checks import find_configuration_problems``.
(This ``__init__`` imports none of the modules).
"""
