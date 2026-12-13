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

### `RunConfigurator`

- `run_size`: the sum of the aggregators' file and pending sizes. Aggregators that don't respond are left out.
- `run_duration`: seconds since `StartRecording()` while recording.
- `run_number`: the last run number given out.
- `configuration`: the accepted configuration, as JSON, one entry per aggregator.

## Step by step, and when something goes wrong

`InitializeNewRun()` is a shortcut for two commands, which you can also call yourself:

- `LoadConfiguration()` checks the file. If it is valid, the status lists each aggregator with how many run, poll, and push attributes it got, and `configuration` shows the result. If not, the status explains why, and nothing changes. Fix the file and load it again.
- `ApplyConfiguration()` gives the run a new number and sends each aggregator its part. Each aggregator then creates its `run_<N>` folder. A new number is used every time, even if the previous run recorded nothing.

If applying fails for some aggregators, the run number is still used up, since the others have already created their folders. Fix the problem and apply again. `StartRecording()` is only possible after a successful apply.

If starting or stopping fails, the configurator goes into the `FAULT` state and reports the error. Once the aggregators can be reached again, call `StopRecording()` to return to `ON`.

Runs are never deleted by the software, and run numbers only go up.
