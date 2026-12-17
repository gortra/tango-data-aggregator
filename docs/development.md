# Development

## Unit tests

```bash
pip install '.[tests,server,gui,analysis,hdf5]'
pytest
```

The unit tests in `tests/unit` start the devices without a Tango database and record from a small test device. They also run on GitHub Actions on every push. On networks with slow reverse DNS lookups (for example Docker networks behind a home router), each test server can take about 20 seconds to start instead of under one.

## Integration test (Docker)

The integration test starts a complete small Tango system in Docker: a database, a TangoTest device, a configurator, and two aggregators. It records a few seconds of data and checks the result. It then checks what happens when the configurator is killed during a run, when an aggregator stops on its own, and when an aggregator is still recording as a new run begins.

```bash
cd tests/integration
./run.sh
```

More details, including how to keep the system running and look at it in Jive, are in `tests/integration/README.md`.

## Synthetic demo runs

```bash
python -m tangods_data_aggregator ./scratch
```

This writes `scratch/laser.json` and two mock runs under `scratch/laser/`. See [Reading a recording](reading.md#synthetic-demo-runs).

## Documentation

```bash
pip install -e '.[docs]'
mkdocs serve
```

The documentation sources live in `docs/`. Read the Docs builds from `.readthedocs.yaml` and publishes at [tango-data-aggregator.readthedocs.io](https://tango-data-aggregator.readthedocs.io/).
