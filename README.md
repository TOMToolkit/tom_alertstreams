# tom-alertstreams

`tom-alertstreams` is a reusable TOM Toolkit app for listening to kafka streams.

`tom-alertstreams` provides a management command, `readstreams`. There are no `urlpatterns`,
no Views, and no templates. The `readstreams` management command reads the `settings.py` `ALERT_STREAMS`
configuration and starts listening to each configured Kafka stream. It is not expected
to return, and is intended to run along side your TOM's server component. The `ALERT_STREAMS`
configuration (see below) tells `readstreams` what streams to access, how to access them,
what topics to listen to, and what to do with messages that arrive on a given topic.

Example `AlertStream` subclasses for the LSST Community brokers (ALeRCE, AMPEL, ANTARES, Babamul,
Fink, Lasair, Pitt-Google, plus GCN and SCiMMA Hopskotch) are available in the
[tom-lsst-alertstreams](https://github.com/TOMToolkit/tom_lsst_alertstreams)
package, which is also the reference implementation of the subclassing contract described below.

## Installation

1. Install the package into your TOM environment:
    ```bash
    pip install tom-alertstreams
    ```

2. In your project `settings.py`, add `tom_alertstreams` to your `INSTALLED_APPS` setting:

    ```python
    INSTALLED_APPS = [
        ...
        'tom_alertstreams',
    ]
    ```

At this point you can verify the installation by running `./manage.py` to list the available
management commands and see

   ```bash
   [tom_alertstreams]
       readstreams
   ```
in the output.

## Configuration

Each Kafka stream that your TOM listens to (via `readstreams`) will have a configuration dictionary
in your `settings.py` `ALERT_STREAMS`. `ALERT_STREAMS` is a list of configuration dictionaries, one
dictionary for each Kafka stream. Here's an example `ALERT_STREAMS` configuration for the
[ANTARES](https://nsf-noirlab.gitlab.io/csdc/antares/client/) stream, using the `AlertStream`
subclass provided by `tom-lsst-alertstreams`:

```python
ALERT_STREAMS = [
    {
        'ACTIVE': True,
        'NAME': 'tom_lsst_alertstreams.alertstreams.antares.AntaresAlertStream',
        'OPTIONS': {
            'API_KEY': os.getenv('ANTARES_API_KEY', ''),
            'API_SECRET': os.getenv('ANTARES_API_SECRET', ''),
            'TOPIC_HANDLERS': {
                'extragalactic_staging':
                    'tom_lsst_alertstreams.alertstreams.alertstream.save_alert_to_database',
            },
        },
    },
]
```

The configuration dictionary for each `AlertStream` subclass will contain these key-value pairs:
* `ACTIVE`: Boolean which tells `readstreams` to access this stream. Should be `True`, unless you want to
keep a configuration dictionary, but ignore the stream.
* `NAME`: The name of the `AlertStream` subclass that implements the interface to this Kafka stream.
See below for instructions on Subclassing the `AlertStream` base class.
* `OPTIONS`: A dictionary of key-value pairs specific to the `AlertStream` subclass given by `NAME`.
The `OPTIONS` dictionary is validated by the subclass's Pydantic configuration model
(its `configuration_class`), which documents and enforces the required and optional keys. Missing or
mistyped keys fail at startup with a field-level error message. Typically, authentication information
and a `TOPIC_HANDLERS` dictionary will be required.

## Alert Handling

The keys of the `TOPIC_HANDLERS` dictionary are the topics that will be subscribed to. The values
of the `TOPIC_HANDLERS` dictionary specify alert handling functions that will be imported and called
for each alert received on that topic.

Alert handling functions use a unified signature:

```python
def my_handler(raw_alert, alert_stream=None, **kwargs):
    ...
```

When the `AlertStream` subclass is instantiated, the `OPTIONS` dictionary is read and an `alert_handler`
dictionary is created. It is keyed by topic name and its values are the imported callable functions
specified by the dot-path strings. The stream's `listen()` method calls the alert handler for each alert
that comes in on the topic, injecting itself as `alert_stream` (so one generic handler can serve every
stream) and passing stream-specific extras (e.g. `topic`, `metadata`) as keyword arguments, which
handlers absorb via `**kwargs` if unneeded.

## Subclassing `AlertStream`

Ideally, as a TOM developer, there is already an `AlertStream`-subclass for the alert stream that you
want your TOM to listen to (check `tom-lsst-alertstreams` first). If so, you need only to configure
your TOM to use it in `settings.py` `ALERT_STREAMS`. If you must implement your own `AlertStream`
subclass, please get in touch. In the meantime, here's a brief outline:

1. Create a subclass of `AlertStream`.

2. Define a Pydantic configuration model — a subclass of `AlertStreamConfig` — declaring the
   required and optional keys of your `OPTIONS` dictionary, and point your class's
   `configuration_class` at it. (This replaces the `required_keys`/`allowed_keys` class
   variables of tom-alertstreams 1.x.) Pydantic validates your users' `ALERT_STREAMS`
   configuration at startup and produces field-level error messages.

3. Set the `STREAM_NAME` class variable — a short canonical name, unique per stream. Set
   `IS_MOCK = True` if your stream generates simulated alerts rather than connecting to a broker.

4. Implement the `listen()` method.

   This method is called (via the `run()` supervisor) by the `readstreams` management command and
   is not expected to return. It should instantiate your consumer, subscribe to the topics
   configured in `TOPIC_HANDLERS`, and start consuming. Do not add your own reconnect/restart
   loop: `run()` supervises `listen()` and restarts it after a backoff whenever it raises or
   returns, so connection resilience lives once, in the base class.

   The loop which consumes messages in your `listen()` method should extract the topic from each
   message and dispatch with the unified calling convention:

   ```python
   self.alert_handler[topic](raw_alert, alert_stream=self, topic=topic)
   ```

   See the stream modules in `tom-lsst-alertstreams` for examples to follow.


## Local Development

### Getting Started

1. Clone the repository:
   ```bash
   git clone https://github.com/TOMToolkit/tom_alertstreams.git
   cd tom_alertstreams
   ```

2. Create and activate your virtual environment:
   ```bash
   /path/to/your/python -m venv .venv
   source .venv/bin/activate
   ```

3. Install dependencies:
   ```bash
   pip install -e .[test]
   ```

4. Run the tests:
   ```bash
   python tom_alertstreams/tests/run_tests.py
   ```
