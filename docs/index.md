# Tango Data Aggregator

Tango Data Aggregator records values from a Tango control system during an experiment. You choose which values to record, start a run, and every sample is saved together with its time stamp. After the run, the recorded series can be lined up by time and analysed.

```
operator ──> RunConfigurator ──> DataAggregator(s) ──> one folder of data files per run
```

## Tango Controls

[Tango Controls](https://tango-controls.readthedocs.io/) is an open-source control system for scientific instruments and facilities. Every piece of equipment or software service appears as a **device** with a name such as `sys/aggregator/1`. Programs talk to a device by reading and writing its **attributes** (values such as a temperature or a camera image) and by calling its **commands**.

A **device class** defines what a kind of device can do. A **device server** is the program that runs one or more devices. Each device has its own settings, called **properties**, so the same class can, for example, record one experiment on one device and a different experiment on another.

A central Tango database keeps track of all servers, devices, and properties. Programs find it through the `TANGO_HOST` environment variable (usually `host:10000`). The database is part of a Tango installation and is not included in this package.

## What this package provides

The package contains two device classes:

- **`RunConfigurator`** is the device the operator works with. It reads a configuration file that lists what to record, numbers the runs, and starts and stops recording.
- **`DataAggregator`** does the actual recording. It collects the chosen attributes and writes them to disk.

Each aggregator belongs to one configurator, but a configurator can drive several aggregators, for example one per computer that has its own storage. Each aggregator only records the attributes assigned to it. Several configurators, each with its own aggregators, can run side by side for different experiments. The configurator and the aggregators can run on different machines.

Tango offers two ways to get a value, and the aggregator supports both:

- **polling**: the aggregator reads the attribute at a fixed interval;
- **push events**: the device sends a new value whenever it changes.

There is also an optional **config page**, a small web page for building the configuration file by clicking through the devices in the control system, and a **reader** that opens a recorded run in Python.

## Where to go next

1. [Installation](installation.md) — install the package and its extras
2. [Recording a run](recording.md) — register devices, configure, and start recording
3. [Reading a recording](reading.md) — open a run in Python

## License

Copyright 2024-2026 Rafael Gort. This project is released under the GNU General Public License, version 3 or any later version. The license text is in the `LICENSE` file of the repository.
