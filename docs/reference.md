# Reference

## Device properties

Set these in the Tango database before starting the servers.

### `RunConfigurator`

| Property | Default | Meaning |
|---|---|---|
| `allowed_experiments` | – | Experiments the operator may choose. Each needs an existing folder in every aggregator's `root_directory`. |
| `allowed_aggregators` | – | Aggregators this configurator may use. A configuration file naming any other aggregator is rejected. |
| `last_run_number` | 0 | The last run number given out. The device updates it itself, so numbering continues after a restart. The first run is 1. |

### `DataAggregator`

| Property | Default | Meaning |
|---|---|---|
| `root_directory` | – | Folder on this machine that contains the experiment folders. |
| `buffer_size` | 1000 | How many push events per attribute can wait to be recorded. Further events are dropped. This counts events, not bytes: 1000 events of a 1 MB image use 1 GB of memory. |
| `chunk_size` | 16 | Size in MB of each data file, before compression. |
| `flush_interval` | 10 | Seconds between saves of the data still in memory. If the server crashes, at most this much data is lost. |

## Status attributes

### `DataAggregator`

- `file_path`: the run folder. `file_name`: the store's folder name, built from the full device name so that two aggregators ending in `/1` don't collide.
- `file_size`: size of the store on disk in MB, updated after each save.
- `pending_size`: recorded data in MB still waiting in memory. It is measured before compression, so it can be larger than what the next save adds to `file_size`.
- `cycle_duration`: average time in ms to collect one round of values (writing to disk is not included).
- `buffer_load`: how full the fullest push-event queue was in the last round.
- `polling_period`: the polling period of the current run.
- `recording`: whether values are being collected. After `Start()` it takes a moment to connect to all the attributes.
- `run_error`: why the recording failed or lost samples while writing. Empty if it did not. The next `Start()` clears it.

### `RunConfigurator`

- `aggregator_states`: one line per allowed aggregator with its state and status, updated every 2 seconds.
- `run_size`: the sum of the aggregators' file and pending sizes. Aggregators that don't respond are left out.
- `run_duration`: seconds since `StartRecording()` while recording. If the configurator was restarted during the run, it counts from the restart.
- `run_number`: the last run number given out.
- `configuration`: the accepted configuration, as JSON, one entry per aggregator.

## Step by step, and when something goes wrong

`InitializeNewRun()` is a shortcut for two commands, which you can also call yourself:

- `LoadConfiguration()` checks the file. If it is valid, the status lists each aggregator with how many run, poll, and push attributes it got, and `configuration` shows the result. If not, the status explains why, and nothing changes. Fix the file and load it again.
- `ApplyConfiguration()` gives the run a new number and sends each aggregator its part. Each aggregator then creates its `run_<N>` folder. A new number is used every time, even if the previous run recorded nothing.

Before using up a number, `ApplyConfiguration()` checks that every aggregator in the file can be reached and is not still recording. If one is, call `StopRecording()` first. If applying still fails for some aggregators after that, the run number is used up, since the others have already created their folders. Fix the problem and apply again. `StartRecording()` is only possible after a successful apply.

`StartRecording()` waits up to 2 seconds for the aggregators to really record. If one fails, those just started are stopped again and the configurator goes into `FAULT`. An aggregator that needs longer, for example because a device does not answer, is named in the status until it records.

While a run is being recorded, the configurator's state is one of:

- `RUNNING`: every aggregator of the run is recording.
- `ALARM`: at least one is not recording, cannot be reached, is still starting, or lost samples while writing. The status names it and the reason. The others keep recording. The state returns to `RUNNING` when the problem is gone, except after lost samples, because that run stays incomplete.

The configurator never restarts or stops an aggregator by itself. A single failed reading does not raise the alarm; neither does an attribute that could not be connected. Both are named in the aggregator's status, and so in `aggregator_states`.

`StopRecording()` waits until the aggregators have stopped, and names in its status any that had problems during the run. It also stops an allowed aggregator that is still recording an earlier run of this configurator, but not one recording for another configurator. If an aggregator does not stop or cannot be reached, the configurator goes into `FAULT`. Once the aggregator can be reached again, call `StopRecording()` to return to `ON`. If it will not come back, the configurator's `Init` command clears the fault.

If the configurator is restarted while a run is being recorded, it asks its `allowed_aggregators` whether they are still recording the current run number. If so, it goes back to `RUNNING`, and `StopRecording()` works as usual. Aggregators that don't answer are named in the status. Starting the configurator can take a few seconds longer when an aggregator's computer does not respond.

Runs are never deleted by the software, and run numbers only go up.
