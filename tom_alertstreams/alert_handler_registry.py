"""The AlertHandler registry implementation: the @alerthandler decorator and its validators.

An alert handler is a function that is called once for each alert that arrives on a topic. Every
handler is called in the same way::

    handler(raw_alert, alert_stream=<the AlertStream>, topic=<the topic name>, **<other keyword arguments>)

so the signature that works with every stream class is::

    def my_handler(raw_alert, alert_stream, topic, **kwargs) -> None:

* ``raw_alert`` is the alert as the stream's client library delivered it. Its type depends on the
  stream class.
* ``alert_stream`` is the ``AlertStream`` instance that received the alert.
* ``topic`` is the name of the topic the alert arrived on.
* ``**kwargs`` receives anything else that a stream class passes (Hopskotch passes ``metadata``).
  A handler has to accept it, so that one handler can be used with more than one stream class.

The registry in this module is how tom_alertstreams knows which alert handlers exist. A function
is registered when it has been decorated like so::

    from tom_alertstreams.alert_handler_registry import alerthandler

    @alerthandler
    def save_alert(raw_alert, alert_stream, topic, **kwargs) -> None:
        ...

Registered alert handlers are autodiscovered when they are in a module named ``alert_handlers.py``
in any installed apps (i.e. define or import them there). (See ``TomAlertstreamsConfig.ready()``
for the discovery mechanism).
"""
from __future__ import annotations

import inspect
import logging
from collections.abc import Callable
from typing import Any

from django.core.exceptions import ImproperlyConfigured

logger = logging.getLogger(__name__)

AlertHandler = Callable[..., Any]  # define the type

# The registry: the dotted path of each alert handler -> the handler function.
# Other modules read this dict. Only alerthandler() adds to it.
registered_alert_handlers: dict[str, AlertHandler] = {}

# The keyword arguments that every stream class passes to a handler, after the alert.
KEYWORD_ARGUMENTS_PASSED_TO_EVERY_HANDLER = ('alert_stream', 'topic')


def get_alert_handler_path(handler: AlertHandler) -> str:
    """Return the dotted path for the given AlertHandler.

    The dotted path is the dictionary key for the AlertHandler in the registry.

    Args:
        handler: A handler function.

    Returns:
        The dotted path of the handler. (The dictionary key in the registry).
    """
    return f'{handler.__module__}.{handler.__qualname__}'


def validate_alert_handler_signature(handler: AlertHandler) -> list[str]:
    """Check whether the given handler has the signature of an AlertHandler.

    Every handler is called as
    ``handler(raw_alert, alert_stream=..., topic=..., **kwargs)``. This function
    compares the parameters of ``handler`` with that call. It does not call ``handler``.

    Args:
        handler: The function to check.

    Returns:
        One message for each reason a function cannot be called as an alert handler.
        Empty list when the function signature is valid.
    """
    try:
        signature = inspect.signature(handler)
    except (TypeError, ValueError) as error:
        # inspect.signature() raises these for an object that is not callable
        return [f'Its parameters cannot be read ({error}). Write the handler as a function defined with "def".']

    parameters = list(signature.parameters.values())
    problems: list[str] = []

    # 1. Validate that the alert is passed as the first positional argument, so the first parameter receives it.
    # The kinds of parameter that can receive an argument passed by position:
    parameter_kinds_that_receive_a_positional_argument = (
        inspect.Parameter.POSITIONAL_ONLY,
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
        inspect.Parameter.VAR_POSITIONAL,  # *args
    )
    first_parameter = parameters[0] if parameters else None
    first_parameter_receives_the_alert = False
    if first_parameter is None or first_parameter.kind not in parameter_kinds_that_receive_a_positional_argument:
        problems.append(
            'It has no parameter that can receive the alert. The alert is passed as the first positional '
            'argument. Make the alert the first parameter, for example "raw_alert".'
        )
    elif first_parameter.name in KEYWORD_ARGUMENTS_PASSED_TO_EVERY_HANDLER:
        problems.append(
            f'Its first parameter is "{first_parameter.name}". The alert is passed first and '
            f'"{first_parameter.name}" is passed by keyword, so "{first_parameter.name}" would receive two '
            f'values. Make the alert the first parameter and put "{first_parameter.name}" after it.'
        )
    else:
        first_parameter_receives_the_alert = True

    # 2. Validate the keyword arguments are received (**kwargs, under any name).
    has_keyword_arguments_parameter = any(
        parameter.kind is inspect.Parameter.VAR_KEYWORD for parameter in parameters
    )
    if not has_keyword_arguments_parameter:
        problems.append(
            'It has no "**kwargs" parameter. A stream class can pass keyword arguments besides "alert_stream" '
            'and "topic" (Hopskotch passes "metadata"), and the call fails when the function does not accept '
            'them. Add "**kwargs" as the last parameter.'
        )

    # 3. Each parameter after the alert has to be one that the call can leave out or one that the
    #    call always supplies. Only alert_stream and topic are supplied by every stream class, and
    #    they are passed by keyword.

    # skip this check if problem 1 was found
    parameters_after_the_alert = parameters[1:] if first_parameter_receives_the_alert else []
    for parameter in parameters_after_the_alert:
        is_args_or_kwargs = parameter.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
        has_default_value = parameter.default is not inspect.Parameter.empty
        if is_args_or_kwargs or has_default_value:
            continue  # the call can leave this parameter out

        if parameter.kind is inspect.Parameter.POSITIONAL_ONLY:
            # A parameter before a "/" in the signature. Nothing but the alert is passed by position.
            problems.append(
                f'Its parameter "{parameter.name}" can be passed only by position (it is before the "/"), and '
                f'the alert is the only argument passed by position. Move "{parameter.name}" after the "/", or '
                f'remove the "/".'
            )
        elif parameter.name not in KEYWORD_ARGUMENTS_PASSED_TO_EVERY_HANDLER:
            problems.append(
                f'Its parameter "{parameter.name}" has no default value. Only the alert, "alert_stream" and '
                f'"topic" are passed by every stream class, so the call fails for a stream class that does not '
                f'pass "{parameter.name}". Give it a default value: "{parameter.name}=None".'
            )

    return problems


def alerthandler(handler: AlertHandler) -> AlertHandler:
    """Register a function as an alert handler.

    This function is used as a decorator: ``@alerthandler``.

    The decorated function is added to the registry as the value of its dotted path key.

    Args:
        handler: The function to register as an alert handler.

    Returns:
        The unchanged function.

    Raises:
        ImproperlyConfigured: If the alert handler function signature doesn't pass validation
            or we have a collision in the registry (same dotted path).
    """
    handler_path = get_alert_handler_path(handler)  # construct dotted path

    # validate the signature of the alert handler
    signature_problems = validate_alert_handler_signature(handler)
    if signature_problems:
        list_of_problems = '\n'.join(f'  - {problem}' for problem in signature_problems)
        raise ImproperlyConfigured(
            f'"{handler_path}" is marked with @alerthandler, but it cannot be called as an alert handler.\n'
            f'Every alert handler is called as:\n'
            f'    handler(raw_alert, alert_stream=<the AlertStream>, topic=<the topic name>, '
            f'**<other keyword arguments>)\n'
            f'What to change:\n'
            f'{list_of_problems}\n'
            f'A signature that works with every stream class:\n'
            f'    def {handler.__name__}(raw_alert, alert_stream, topic, **kwargs) -> None:'
        )

    # don't allow key (dotted path) collisions in the registry (dict).
    previously_registered_handler = registered_alert_handlers.get(handler_path)
    if previously_registered_handler is not None and previously_registered_handler is not handler:
        raise ImproperlyConfigured(
            f'Two different alert handlers have the dotted path "{handler_path}". '
            f'Give each handler function in a module its own name.'
        )

    # finally, add it to the registry!
    registered_alert_handlers[handler_path] = handler
    return handler
