# Recording a run

## 1. Register and configure the devices

Register a `RunConfigurator` device and one or more `DataAggregator` devices in the Tango database (for example with Jive), and set their properties (see [Device properties](reference.md#device-properties)). In particular:

- On the configurator, list the experiments it may record (`allowed_experiments`) and the aggregators it may use (`allowed_aggregators`).
- On each aggregator, set the folder it writes into (`root_directory`).
- Create a folder for each experiment inside each aggregator's `root_directory`. The software does not create these folders itself.

## 2. Start the servers

With `TANGO_HOST` set, start each server with the instance name you registered it under:

```bash
python -m tangods_data_aggregator.DataAggregator <instance>
python -m tangods_data_aggregator.RunConfigurator <instance>
```

## 3. Choose the experiment and the configuration

Set three attributes on the configurator. They are remembered across restarts.

- `name_experiment`: one of the `allowed_experiments`
- `config_file`: the path to the configuration file (see [Choosing what to record](#choosing-what-to-record))
- `polling_period`: the time in seconds between two readings of the polled attributes

## 4. Run

1. `InitializeNewRun()` reads the configuration file, gives the run the next number, and tells each aggregator what to record.
2. `StartRecording()` starts all aggregators.
3. `StopRecording()` stops them and closes the files.

While recording, the configurator's state is `RUNNING`. If it turns to `ALARM`, an aggregator is not recording as it should, and the status says which one and why.

You can stop and start again within the same run; the new data is added to the same files. To begin a new run, call `InitializeNewRun()` again.

If something goes wrong while loading, applying, starting, or stopping, see [Step by step, and when something goes wrong](reference.md#step-by-step-and-when-something-goes-wrong).

## Choosing what to record

### The configuration file

The configuration file is a JSON file with three lists. Each entry has four parts: an **alias** (the name the series gets in the recording), the **device**, the **attribute**, and the **aggregator** that records it.

```json
{
  "attributes_run": [
    ["string_scalar", "sys/tg_test/1", "string_scalar", "sys/aggregator/1"]
  ],
  "attributes_poll": [
    ["double_scalar", "sys/tg_test/1", "double_scalar", "sys/aggregator/1"]
  ],
  "attributes_push": [
    ["short_scalar_ro", "sys/tg_test/1", "short_scalar_ro", "sys/aggregator/1"]
  ]
}
```

- `attributes_run` are read once, when recording starts. Use them for settings that do not change during the run.
- `attributes_poll` are read every polling period, directly from the device.
- `attributes_push` are recorded whenever the device sends a change event. The attribute must be set up to send those events, either through change thresholds in its configuration or by the device itself. An attribute that cannot be subscribed to is skipped, and the aggregator's status names it.

Each alias may appear only once in the whole file, because it is how you find a series after the run. Every aggregator named in the file must be listed in the configurator's `allowed_aggregators`.

### The config page

Instead of writing the file by hand, you can build it in your browser (requires the `gui` extra):

```bash
python -m tangods_data_aggregator.configui
```

Run this on a machine that can reach the control system, with `TANGO_HOST` set, and open <http://127.0.0.1:8765/>.

- Browse the device tree, tick the attributes you want, adjust their aliases and aggregator, and add them to the file.
- The page checks that aliases are unique, and that push attributes really send change events, before it lets you save.
- It marks unsaved changes and asks before overwriting a file or discarding your edits.
- File paths refer to the machine running the page. Use the same path as the configurator's `config_file`.
- `--config-dir <directory>` restricts loading and saving to the JSON files in one folder. Use it whenever other people can reach the page over the network.
- `--host` and `--port` change the address the page listens on (by default only the local machine, `127.0.0.1`).

The page only edits files. It does not talk to the configurator or start a run.
