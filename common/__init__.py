"""Code shared by every AegisScale service.

Each service ships as a flat script in its own container, so this package is
copied into each image next to the entrypoint (see the Dockerfiles) and
imported as ``common``. Keep it dependency-light: ``constants``, ``logs`` and
``retry`` use only the standard library; ``influx`` needs ``influxdb-client``
and is imported only by the services that already depend on it.
"""
