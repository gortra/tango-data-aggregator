# Integration test

A small Tango system that runs `RunConfigurator` and `DataAggregator` against a real database and one `TangoTest` device, then checks the Zarr stores those devices wrote. Two aggregators share the work, each in its own server.

The Compose project and the bridge are both named `tango-da-test`. Nothing is published on the host. Inside the bridge, `TANGO_HOST` is `tango-db:12000`. A shell on the desktop is not on that bridge, so a `TANGO_HOST` set in the shell does not reach this database.

Every command below is run from this directory. `docker compose` reads `compose.yaml` here. The image build context is the repository root, which the compose file points at, so the working directory does not have to be the root.

Unit tests stay outside this stack. `pytest` collects `tests/unit` only and needs no Docker.

## What is running

| Service | Image | Name on the bridge | Device |
| --- | --- | --- | --- |
| `mariadb` | `ska-tango-images-tango-db:11.8.10` | `mariadb` | MariaDB, database `tango` |
| `tango-db` | `ska-tango-images-tango-databaseds:5.31.0` | `tango-db` | DataBaseds instance `2`, port 12000 |
| `tangotest` | `ska-tango-images-tango-test:3.14.3` | `tangotest` | `sys/tg_test/1` |
| `aggregator` | built here, tag `tango-da-test:latest` | `aggregator` | `sys/aggregator/1` |
| `aggregator2` | same image | `aggregator2` | `sys/aggregator/2` |
| `configurator` | same image | `configurator` | `sys/configurator/1` |
| `client` | same image, profile `check` | short-lived | the check script |

`load-config` and `prepare-data` run once and exit. `load-config` writes `tango.json` into the database with `json2tango`. `prepare-data` creates `/data/demo` on the data volume. The experiment directory has to exist before a run is opened. The configurator is not allowed to create it, and in this stack it cannot see the volume at all.

The database user is `tango` / `tango`, and the MariaDB root password is `root`. Those are the catalogue defaults. MariaDB data is the volume `mariadb-data`. Recorded runs are the volume `rundata`, mounted at `/data` on both aggregators and, read-only, on the check client.

Each device server publishes its own host name:

```
giop:tcp:tangotest:45450
giop:tcp:aggregator:45450
giop:tcp:aggregator2:45450
giop:tcp:configurator:45450
```

A client opens a device, then connects to the host and port stored for it. Those names resolve through Docker's DNS on `tango-da-test`. Jive and the check client have to be on that bridge. The device ports stay on `tangotest`, `aggregator`, `aggregator2`, and `configurator`.

The database, TangoTest, and configuration images are pinned to `linux/x86_64`, which is what the SKAO images are built for. The account that runs Compose needs access to the Docker socket. It pulls the Python image from Docker Hub and the Tango images from `artefact.skao.int`.

## The device image

`Dockerfile` starts from the official `python:3.14.11-slim` image. That is the newest Python for which PyTango, NumPy, and numcodecs all publish wheels. `pip install` of this repository brings in PyTango, NumPy, and Zarr. `DataAggregator`, `RunConfigurator`, `check_run.py`, and the config page all use that image, tagged `tango-da-test:latest`. Compose treats an aggregator or a configurator as healthy once `DeviceProxy.ping()` succeeds. The database and TangoTest containers keep `tango_admin` from their own SKAO images.

## When to pass `--build`

`--build` rebuilds `tango-da-test:latest` before the containers start. The database, TangoTest, and dsconfig images are pulled by tag, so `--build` does not refresh them.

The first `docker compose up` builds the device image because the tag is not there yet. `--build` is optional that once. After the tag exists, Compose reuses it. Pass `--build` when something that was copied into the image has changed: `Dockerfile`, `pyproject.toml`, `README.md`, or anything under `tangods_data_aggregator/`. That includes the device classes and the config page. Without `--build`, a container started from the old tag keeps running the old code.

These files are mounted into the containers, so a change is visible without a rebuild: `tango.json`, `load-config.sh`, `run.json`, and `check_run.py`. A service that is already running still has to be recreated before it reads the new file. `./run.sh` always passes `--build`, so the check picks up source changes on its own.

## What the database is given

`tango.json` is applied before the device servers start.

`sys/tg_test/1` is the device the TangoTest image already registers for the instance `test`. The file turns its generator thread on (`Mthreaded_impl` = 1, `Sleep_period` = 15 ms), polls `short_scalar_ro` every 100 ms, and sets `abs_change` to 1. The polling thread then emits change events, which is what the push attribute in the run file subscribes to. The other attributes of `TangoTest` are left as the image ships them. `double_scalar` is read by the aggregator itself, on the run's poll period, so it does not need a Tango polling entry.

`sys/aggregator/1` is a `DataAggregator` in the server `DataAggregator/aggregator`, and `sys/aggregator/2` one in `DataAggregator/aggregator2`. Both have `root_directory` = `/data`, so their stores end up in the same run directory and the reader opens them as one run. `sys/configurator/1` is a `RunConfigurator` in the server `RunConfigurator/configurator`, with `allowed_experiments` = `demo` and `allowed_aggregators` = `sys/aggregator/1`, `sys/aggregator/2`. `last_run_number` is left unset, so the first run is 1.

`json2tango` exits 0 when the database already matched the file and 2 when it wrote. `load-config.sh` treats both as success.

A server that is already running does not pick up property changes. After editing `tango.json`:

```sh
docker compose up -d --force-recreate load-config
docker compose up -d --force-recreate tangotest aggregator aggregator2 configurator
```

## The run file

`run.json` is mounted into the configurator at `/config/run.json`. It is the operator file, not a Tango database file. Each row is an alias, a device, an attribute, and the aggregator that records it.

| Section | Alias | Source | Aggregator | What the check expects |
| --- | --- | --- | --- | --- |
| `attributes_run` | `string_scalar` | `sys/tg_test/1/string_scalar` | `sys/aggregator/1` | one sample, read when recording starts |
| `attributes_poll` | `double_scalar` | `sys/tg_test/1/double_scalar` | `sys/aggregator/1` | at least two samples |
| `attributes_poll` | `double_spectrum_ro` | `sys/tg_test/1/double_spectrum_ro` | `sys/aggregator/2` | at least two spectra |
| `attributes_push` | `short_scalar_ro` | `sys/tg_test/1/short_scalar_ro` | `sys/aggregator/2` | at least one change event |

The alias is the group name in the store. Poll and push both live under `data_recorded/<alias>`. Which of the two a group is, is the group attribute `attribute_type`.

## The check

```sh
./run.sh
```

The script drops the Compose project and its volumes, builds the image, and waits until every health check is green. It then checks two things the devices themselves do not report: the configurator process cannot see `/data`, and both aggregators can see `/data/demo`. After that it runs the `client` service, which is behind the Compose profile `check` and does not start with a plain `up`.

`check_run.py` talks to the devices as a Tango client. The experiment is `demo`, the file is `/config/run.json`, and the poll period is `POLL_PERIOD` (default 1 second). All three devices have to be `ON` at the start and after every stop. Each new run has to move `run_number` up by one.

1. **A normal run.** `InitializeNewRun()` creates `/data/demo/run_<N>` without a store in it. `StartRecording()` brings the configurator to `RUNNING`, and `aggregator_states` shows both aggregators. After `RECORD_SECONDS` (default 3) and `StopRecording()`, both stores exist, the reader opens them as one run, and the series have the sample counts in the table.
2. **The configurator is killed during a run.** Docker starts it again. It has to return to `RUNNING` with the same run number and its remembered settings, while the aggregators carry on, and `StopRecording()` has to stop them.
3. **An aggregator stops on its own.** `sys/aggregator/2` is stopped by hand. The configurator has to go to `ALARM` and name it, and only it, while `sys/aggregator/1` carries on. The status after the stop still names it.
4. **A stop did not arrive.** `sys/aggregator/1` is left recording. `InitializeNewRun()` has to refuse without using up a number. `StopRecording()` stops the aggregator, and then a new run is accepted.

On success the script removes the stack and the volumes, so the next run starts from an empty database and an empty data volume. On failure it leaves the stack up and prints the `docker compose logs` command.

`POLL_PERIOD` and `RECORD_SECONDS` belong to the client container. A longer recording:

```sh
POLL_PERIOD=0.5 RECORD_SECONDS=10 docker compose --profile check run --rm client
```

The stack has to be up already. `run.sh` does not take those variables, because it builds the `up` itself and then removes everything.

## Leave the stack up

`run.sh` is the automated pass. To look at the devices, start the stack and stop before the check:

```sh
docker compose up -d --build --wait
```

`docker compose down` keeps both volumes. The next `up` keeps `last_run_number` and the run directories. `docker compose down -v` drops the database and the recorded runs.

The run directory is inside the `rundata` volume:

```sh
docker compose exec aggregator ls /data/demo
```

To drive a run from Jive, set these on `sys/configurator/1` and run the commands in order. `config_file` is the path inside the configurator container.

| Attribute or command | Value |
| --- | --- |
| `name_experiment` | `demo` |
| `config_file` | `/config/run.json` |
| `polling_period` | seconds, greater than zero |
| `InitializeNewRun()` | allocates the next number and creates `run_<N>` |
| `StartRecording()` | opens the store and records |
| `StopRecording()` | closes the store |

`run_number` on the configurator is the last allocated number. `file_path` and `file_name` on the aggregator name the directory and the store. `run_size` is the store size in MB.

## Jive

Jive has to be on `tango-da-test`, with the stack already up. From this directory:

```sh
./jive.sh
```

`./jive.sh` without `sudo` works when the current user can use the Docker socket and already owns the desktop session. With `sudo`, the script still runs the container as the desktop user, so the X authority file is the one Jive can read.

The script runs `ska-tango-images-tango-jive:8.1.0` on `tango-da-test` with `TANGO_HOST=tango-db:12000`, and uses this desktop's display. `DISPLAY=:0` goes through XWayland.

The devices to open are `sys/tg_test/1`, `sys/aggregator/1`, `sys/aggregator/2`, and `sys/configurator/1`.

## Config builder

`pytest` checks the page with a fake database. `run.sh` does not open it. On this stack the page runs in a container on `tango-da-test`, the same place Jive runs. Compose still publishes nothing. A `TANGO_HOST` set in a desktop shell does not reach `tango-db:12000`, and the devices answer on `tangotest`, `aggregator`, `aggregator2`, and `configurator`. Those names resolve through Docker's DNS on the bridge.

The device image installs this repository with the `gui` extra, which is what provides the page. An image built before that extra was added has no page. Build and leave the stack up:

```sh
docker compose up -d --build --wait
```

Then start the page:

```sh
./configui.sh
```

The script runs `tango-da-test:latest` on `tango-da-test` with `TANGO_HOST=tango-db:12000`. It publishes the page on the host at <http://127.0.0.1:8765/>. `PORT` chooses another host port. Inside the container the process listens on `0.0.0.0` port 8765. `127.0.0.1` there is the container, so the browser on the desktop cannot open that address. The script mounts this directory at `/config` and starts the page with `--config-dir /config`, so the page lists the JSON files here and saves only here.

A triangle opens a domain, a family, or a device. Attributes are leaves with a checkbox. Tick the ones you want, edit aliases and the aggregator in the selection table, and add every ticked row to the file in one step. Each alias is used once. `sys/tg_test/1` and both aggregators are exported. The aggregator list is `sys/aggregator/1` and `sys/aggregator/2`, both marked exported. `short_scalar_ro` has `abs_change` set to 1 and is polled, so a change-event subscription succeeds and the page accepts it as push. Attributes left as the TangoTest image ships them have no threshold. Choosing push for one of those is refused, and the row stays on its previous list. Save runs the same subscription check for every push row that has not passed it yet.

Load and Save take a file name in this directory. `run.json` is the file the configurator mounts at `/config/run.json`. Saving it replaces the host file; the page asks first unless `run.json` is the file you loaded. Copy `run.json` first when the check should keep its original rows. The configurator holds the inode from when it started, so it keeps the previous text until it is recreated:

```sh
docker compose up -d --force-recreate configurator
```

A different name under `/config` is written into this directory on the host. The configurator does not have that path. The only file it mounts is `/config/run.json`.
