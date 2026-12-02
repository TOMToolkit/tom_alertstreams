"""Tests for tom_alertstreams/alert_handler_registry.py and for the filling of the registry.

Three things are tested:

* the ``@alerthandler`` decorator and the registry it fills;
* the check that ``@alerthandler`` makes of a function's signature;
* ``TomAlertstreamsConfig.ready()``, which imports the ``alert_handlers`` module of every
  installed app so that the handlers in it are registered.

The tests use ``log_alert`` as their alert handler. It is the handler that tom_alertstreams
supplies, and it is marked with ``@alerthandler`` where it is defined.
"""
from __future__ import annotations

import logging
from typing import Any
from unittest import mock

from django.apps import apps
from django.core.exceptions import ImproperlyConfigured
from django.test import SimpleTestCase

from tom_alertstreams.alert_handler_registry import (
    alerthandler,
    get_alert_handler_path,
    registered_alert_handlers,
    validate_alert_handler_signature,
)
from tom_alertstreams.alert_handlers import log_alert
from tom_alertstreams.alertstreams.alertstream import AlertStream

logger = logging.getLogger(__name__)

LOG_ALERT_PATH = 'tom_alertstreams.alert_handlers.log_alert'


class AlertHandlerDecoratorTest(SimpleTestCase):
    """Test that the @alerthandler decorator adds a function to the registry under its dotted path.

    Use the `tom_alertstreams.alert_handlers.log_alert` alert handler as the test subject.
    """

    def test_dotted_path_is_the_module_then_the_function_name(self) -> None:
        self.assertEqual(get_alert_handler_path(log_alert), LOG_ALERT_PATH)

    def test_decorated_function_is_in_the_registry_under_its_dotted_path(self) -> None:
        self.assertIs(registered_alert_handlers[LOG_ALERT_PATH], log_alert)

    def test_decorator_returns_the_function_unchanged(self) -> None:
        """Test that the alerthandler function (which is called with the decorated
        function as its argument), doesn't modify the function while it adds it to
        the alert handler registry. Similarly, check the function that gets put in the
        registry.
        """
        self.assertIs(alerthandler(log_alert), log_alert)  # alerthandler() returns same function object
        self.assertIs(registered_alert_handlers[LOG_ALERT_PATH], log_alert)  # registry, also

    def test_different_function_with_the_same_dotted_path_raises(self) -> None:
        # create a collision in the registry with this contrived function
        def function_with_the_path_of_log_alert(
                raw_alert: Any, alert_stream: AlertStream, topic: str, **kwargs: Any) -> None:
            """Do nothing."""
        # make it look like the existing log_alert function
        function_with_the_path_of_log_alert.__module__ = log_alert.__module__
        function_with_the_path_of_log_alert.__qualname__ = log_alert.__qualname__

        # add it to the registry to raise the exception
        with self.assertRaises(ImproperlyConfigured) as raised:
            alerthandler(function_with_the_path_of_log_alert)

        # assert that the exception content is helpful (i.e. names offending path)
        self.assertIn(LOG_ALERT_PATH, str(raised.exception))
        # make sure the registry still has log_alert (i.e. it was not replaced by the attempted collision)
        self.assertIs(registered_alert_handlers[LOG_ALERT_PATH], log_alert)


class AlertHandlerSignatureCheckTest(SimpleTestCase):
    """Test that @alerthandler refuses a function that cannot be called as an alert handler.

    The expected alert handler function signature is:
      ``handler(raw_alert, alert_stream=..., topic=..., **kwargs)``.
    """

    def test_signatures_that_fit_the_call_have_no_problems(self) -> None:
        """The method under test here is `validate_alert_handler_signature`
        """
        def names_only_the_alert(raw_alert, **kwargs):
            """In this case, alert_stream and topic are not named but rather are received by **kwargs."""

        def names_an_argument_of_one_stream_class(raw_alert, alert_stream, topic, metadata=None, **kwargs):
            """metadata has a default value, so a stream class that does not pass it can call this."""

        for function in (log_alert, names_only_the_alert, names_an_argument_of_one_stream_class):
            with self.subTest(function=function.__name__):
                self.assertEqual(validate_alert_handler_signature(function), [])

    def test_each_problem_is_reported_with_what_to_change(self) -> None:
        def has_no_kwargs(raw_alert, alert_stream, topic):
            """Fails when a stream class passes another keyword argument."""

        def has_a_parameter_without_a_default(raw_alert, alert_stream, topic, metadata, **kwargs):
            """Fails when a stream class does not pass metadata."""

        def has_no_parameter_for_the_alert(**kwargs):
            """Fails because the alert is passed by position."""

        def has_alert_stream_first(alert_stream, raw_alert, topic, **kwargs):
            """Fails because alert_stream would receive the alert and the keyword argument."""

        def has_the_1x_hopskotch_signature(alert, metadata):
            """The signature of a tom_alertstreams 1.x handler for Hopskotch."""

        def has_a_positional_only_alert_stream(raw_alert, alert_stream, /, topic, **kwargs):
            """Fails because alert_stream is passed by keyword, and this parameter cannot receive a keyword."""

        # Each function, and the parts of its messages that tell the developer what to change.
        functions_and_expected_text = [
            (has_no_kwargs, ['It has no "**kwargs" parameter', 'Add "**kwargs" as the last parameter.']),
            (has_a_parameter_without_a_default,
             ['Its parameter "metadata" has no default value', 'Give it a default value: "metadata=None".']),
            (has_no_parameter_for_the_alert,
             ['It has no parameter that can receive the alert', 'Make the alert the first parameter']),
            (has_alert_stream_first,
             ['Its first parameter is "alert_stream"', 'put "alert_stream" after it']),
            (has_the_1x_hopskotch_signature,
             ['Add "**kwargs" as the last parameter.', 'Give it a default value: "metadata=None".']),
            (has_a_positional_only_alert_stream,
             ['Its parameter "alert_stream" can be passed only by position', 'remove the "/"']),
        ]
        for function, expected_text in functions_and_expected_text:
            with self.subTest(function=function.__name__):
                problems = '\n'.join(validate_alert_handler_signature(function))
                for text in expected_text:
                    self.assertIn(text, problems)

    def test_first_parameter_problem_is_the_only_one_reported_for_the_parameters_after_it(self) -> None:
        def has_alert_stream_first(alert_stream, raw_alert, topic, **kwargs):
            """raw_alert has no default value, but the remedy is to move it, not to give it one."""

        problems = validate_alert_handler_signature(has_alert_stream_first)

        self.assertEqual(len(problems), 1)
        self.assertNotIn('has no default value', problems[0])

    def test_refused_function_is_not_registered_and_the_error_says_what_to_change(self) -> None:
        def handler_with_the_1x_hopskotch_signature(alert, metadata):
            """The signature of a tom_alertstreams 1.x handler for Hopskotch."""

        handler_path = get_alert_handler_path(handler_with_the_1x_hopskotch_signature)

        with self.assertRaises(ImproperlyConfigured) as raised:
            alerthandler(handler_with_the_1x_hopskotch_signature)

        error_message = str(raised.exception)
        # The message names the function, shows how a handler is called, lists each change,
        # and ends with a signature that works.
        self.assertIn(handler_path, error_message)
        self.assertIn('handler(raw_alert, alert_stream=<the AlertStream>, topic=<the topic name>', error_message)
        self.assertIn('Add "**kwargs" as the last parameter.', error_message)
        self.assertIn('Give it a default value: "metadata=None".', error_message)
        self.assertIn(
            'def handler_with_the_1x_hopskotch_signature(raw_alert, alert_stream, topic, **kwargs) -> None:',
            error_message,
        )
        self.assertNotIn(handler_path, registered_alert_handlers)


class HandlerModuleDiscoveryTest(SimpleTestCase):
    """TomAlertstreamsConfig.ready() imports the alert_handlers module of every installed app."""

    def test_ready_asks_django_to_import_every_alert_handlers_module(self) -> None:
        # autodiscover_modules() is Django's function for importing one named module from every
        # installed app;

        with mock.patch('tom_alertstreams.apps.autodiscover_modules') as autodiscover_modules_mock:
            # call the ready() method...
            apps.get_app_config('tom_alertstreams').ready()
        # ...and assert that autodiscover_modules() got called.
        autodiscover_modules_mock.assert_called_once_with('alert_handlers')
