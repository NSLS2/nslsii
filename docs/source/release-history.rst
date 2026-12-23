***************
Release History
***************

v0.14.0 (2026-12-23)
====================
What's Changed
..............
* Add ``nslsii.ophyd_async.devices.SR570``, an ophyd-async device for the SRS SR570 current preamplifier IOC deployed by the ``nsls2.ioc_deploy`` ``sr570`` role.
* ``Eurotherm3k`` supports Eurotherm 3000-series temperature controllers. A paused temperature move holds at the current readback and restores the target on resume (https://github.com/NSLS2/nslsii/pull/264).
* ``MotorizedStage`` now supports read-only ``Encoder`` axes: reading the stage includes their positions, but moving the stage does not command them (https://github.com/NSLS2/nslsii/pull/341).
* ``QuadEM`` reads selected electrometer statistics on each trigger; ``ContAcqQuadEM`` reports per-channel means for one block per trigger without interrupting continuous acquisition (https://github.com/NSLS2/nslsii/pull/268).
* ``BeckhoffGPIO`` supports EK9000 couplers with digital, analog, relay, and temperature terminals on the NSLS-II ``elio`` IOC (https://github.com/NSLS2/nslsii/pull/329).
* ``sync-experiment`` authenticates with Tiled (``https://tiled.nsls2.bnl.gov``) instead of LDAP, can authorize several proposals at once and activate one of them, switch the active proposal (``--switch``) and unsync the experiment (``--unsync``). Each sync creates a Tiled API key scoped to the authorized proposals and valid for 7 days, and revokes the previous one. Sync, switch and unsync are logged by the ``nslsii.sync_experiment.sync_experiment`` logger.

**Breaking Changes**

* RunEngine metadata in Redis is stored under a prefix derived from ``BEAMLINE_ACRONYM`` and ``ENDSTATION_ACRONYM`` (``<beamline>-md-`` or ``<beamline>-<endstation>-md-``, e.g. ``smi-opls-md-``), which ``sync-experiment`` writes and ``configure_base`` reads. ``configure_base`` no longer accepts ``redis_prefix`` and requires ``BEAMLINE_ACRONYM`` when using Redis metadata. See "Migrating existing metadata" below.
* ``sync-experiment`` options: ``-p``/``--proposals`` takes one or more proposal IDs; ``-a``/``--activate`` selects the one to activate; ``-s`` is now ``--switch`` (previously ``--enable-ssl``); ``-d``/``--database`` and ``--enable-ssl`` are removed. Sync, switch and unsync read Redis services from ``/etc/bluesky/bluesky_redis_config.toml`` (override with ``BLUESKY_REDIS_CONFIG_PATH``). An unlisted endstation uses the default endpoint but keeps its own keys.
* Profiles can opt into the same metadata service with ``configure_base(user_ns, use_redis=True)``. Passing ``redis_url`` selects a direct host instead. Use ``open_redis_service()`` for managed metadata; ``open_redis_client`` now requires a host; ``redis_location`` and hostname guessing are removed. Pass a host to specify a port, TLS or database directly.
* ``nslsii.sync_experiment``: ``switch_redis_proposal`` is replaced by ``switch_proposal``, ``unsync_experiment`` is added, ``validate_proposal`` is removed, and ``sync_experiment`` takes ``proposal_ids`` and ``activate_id`` instead of one proposal and no longer takes ``redis_db`` or ``redis_ssl``.
* Unsync clears ``data_session`` and ``cycle`` before revoking the Tiled key, so path providers refuse acquisition even if revocation fails. If it fails, resolve the error and rerun ``sync-experiment --unsync`` for the same endstation.
* The Tiled API key is stored under ``<beamline>-tiled-apikey`` or ``<beamline>-<endstation>-tiled-apikey`` in the configured ``apikey`` database. The deployment defaults are 0 for ``metadata`` and 14 for ``apikey``. An installed TOML specifying 15 still selects 15; the client does not migrate keys or reinterpret database numbers.
* Requires ``tiled[minimal-client]>=0.2.21`` and ``httpx2`` instead of ``httpx``; no longer requires ``ldap3``. Beamline environments that pin an older ``tiled-client`` must raise the pin.
* Importing ``nslsii.ophyd_async.devices`` requires ``ophyd-async>=0.22``. Profiles that do not import these devices can keep an older ``ophyd-async`` pin when upgrading ``nslsii`` (https://github.com/NSLS2/nslsii/pull/342).

**Migrating existing metadata**

Metadata written by earlier versions is under no prefix, or under ``<endstation>-`` if ``redis_prefix`` or ``sync-experiment --endstation`` was used, and is not read by this version. To keep it, copy it to the new prefix once, before the first sync, connecting to the same Redis server and database as ``configure_base``:

.. code-block:: python

    from redis_json_dict import RedisJSONDict
    from nslsii.utils import md_redis_prefix, open_redis_service

    endstation = "opls"
    redis_client = open_redis_service(service="metadata", endstation=endstation)
    old = RedisJSONDict(redis_client=redis_client, prefix="")  # or "<endstation>-"
    new = RedisJSONDict(redis_client=redis_client, prefix=md_redis_prefix("smi", endstation))
    new.update(dict(old))

Check ``dict(old)`` first: with no prefix it holds every key in the database. Then run ``sync-experiment`` to set the experiment keys (``data_session``, ``proposal``, ``cycle`` and so on).

**Full Changelog**: https://github.com/NSLS2/nslsii/compare/v0.13.1...v0.14.0


v0.13.1 (2026-11-25)
====================
What's Changed
..............
* ``configure_bluesky_tracing`` labels spans with the service name ``bluesky`` when neither ``OTEL_SERVICE_NAME`` nor ``service.name`` in ``OTEL_RESOURCE_ATTRIBUTES`` is set (previously ``unknown_service:<executable>``, such as ``unknown_service:python``; update trace queries and dashboards that filter on it) by `@thopkins32 <https://github.com/thopkins32>`_ in https://github.com/NSLS2/nslsii/pull/336

**Full Changelog**: https://github.com/NSLS2/nslsii/compare/v0.13.0...v0.13.1


v0.13.0 (2026-11-24)
====================
What's Changed
..............
* Trim the document log of ``configure_bluesky_json_logging``: datum, datum page, and stream datum documents are no longer summarized; events are summarized only with the new ``log_events=True`` keyword, and only their ``descriptor`` and ``seq_num``; each stop summary adds the run's ``num_events`` by `@thopkins32 <https://github.com/thopkins32>`_ in https://github.com/NSLS2/nslsii/pull/328
* Ophyd-async multi-axis motor stages in ``nslsii.ophyd_async.devices``: ``MotorizedStage``, a base class that creates an EPICS ``Motor`` for each annotated axis following the NSLS-II PV naming convention and moves any subset of axes together, and ``XYStage``, ``XYZStage``, ``XZStage``, and ``YZStage`` by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS2/nslsii/pull/330
* Write the ``bluesky_tiled_plugins`` logger, which includes the ``TiledWriter`` messages, to the JSON log of ``configure_bluesky_json_logging`` by `@thopkins32 <https://github.com/thopkins32>`_ in https://github.com/NSLS2/nslsii/pull/332
* Ophyd-async devices in ``nslsii.ophyd_async.devices``: ``Slits``, whose horizontal and vertical gaps and centers are movable ``SlitGap`` and ``SlitCenter`` devices that finish an interrupted move when the RunEngine resumes, and the ``move_slits`` plan; ``Shutter`` and ``PPSShutter`` for two-button shutters and gate valves, with ``InterlockAcknowledge``; and ``NSLS2StorageRing``. Add ``nslsii.suspenders.BeamCurrentSuspender``, which suspends on low storage ring beam current except while the ring is in shutdown or maintenance, by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS2/nslsii/pull/331
* More motor stages: ``XYThetaStage``, ``XYZThetaStage``, ``XYPitchStage``, ``XYPitchRollYawStage``, ``XYZPitchRollYawStage`` (e.g. hexapods), and ``KBMirror``; ``AxisSuffix`` in an axis's ``Annotated`` metadata sets its default PV axis component. ``Slits`` accepts a PV prefix for each blade pair (``horizontal_prefix``, ``vertical_prefix``) or blade, for slits split across controllers, by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS2/nslsii/pull/333
* Add ``nslsii.configure_bluesky_tracing()``, which exports the OpenTelemetry spans of the process, such as those of RunEngine runs and messages and of ophyd ``Status`` objects, to an OTLP/HTTP collector configured by the standard ``OTEL_*`` environment variables. Adds the dependencies ``opentelemetry-sdk`` and ``opentelemetry-exporter-otlp-proto-http`` by `@thopkins32 <https://github.com/thopkins32>`_ in https://github.com/NSLS2/nslsii/pull/334

**Breaking Changes**

* The document log of ``configure_bluesky_json_logging`` no longer has datum, datum page, or stream datum lines, has event lines only with ``log_events=True``, and its event lines no longer include ``uid``. Update log queries and dashboards that use them (https://github.com/NSLS2/nslsii/pull/328)
* Requires ``bluesky>=1.16``; v0.12.1 required ``bluesky>=1.8.1`` (https://github.com/NSLS2/nslsii/pull/331)

**Full Changelog**: https://github.com/NSLS2/nslsii/compare/v0.12.1...v0.13.0


v0.12.1 (2026-11-13)
====================
What's Changed
..............
* Add an "Active Proposal Information" heading to ``nslsii.utils.print_proposal_info`` output by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS2/nslsii/pull/320
* Fix ``NSLS2PathProvider`` with a Windows ``base_write_dir`` and no ``separator``: the date directories of the read path (``directory_uri``) now use ``/`` instead of ``\``, and only the write path uses ``\`` by `@sligara7 <https://github.com/sligara7>`_ in https://github.com/NSLS2/nslsii/pull/321
* Bluesky JSON-lines logs (``configure_bluesky_json_logging``) are no longer rotated by Python. Each file is reopened at its path when it is renamed or deleted, so external tools such as ``logrotate`` can rotate it by `@thopkins32 <https://github.com/thopkins32>`_ in https://github.com/NSLS2/nslsii/pull/323
* Require ``ophyd-async[ca]>=0.21.4``, which fixes the data key ``dtype`` and ``shape`` of one-dimensional and batched scalar Xspress3 streams by `@thopkins32 <https://github.com/thopkins32>`_ in https://github.com/NSLS2/nslsii/pull/324
* Xspress3 ophyd-async device fixes: externally edge-triggered acquisition uses the ``TTL Veto Only`` trigger mode instead of ``TTL + Internal``; connects to IOCs whose ROI time-series control record has fewer choices; removes the unused ``driver.soft_trigger`` signal, which older IOCs do not have by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS2/nslsii/pull/317

**Upgrade Notes**

* If you use ``configure_bluesky_json_logging``, rotate ``$BLUESKY_JSON_LOG_DIR/*.jsonl`` outside Python (for example with ``logrotate``), or the files grow without bound. Rotating by renaming or deleting the file is supported; the next record is written to a new file at the original path (https://github.com/NSLS2/nslsii/pull/323)
* ``Xspress3DriverIO.soft_trigger`` is removed (https://github.com/NSLS2/nslsii/pull/317)

**Full Changelog**: https://github.com/NSLS2/nslsii/compare/v0.12.0...v0.12.1


v0.12.0 (2026-11-05)
====================
What's Changed
..............
* Optionally store startup-code git metadata in ``RE.md["startup_git_metadata"]`` (``ref``, ``branch``, ``dirty``) via the new ``configure_base(startup_dir=...)`` argument by `@josephhanrahan <https://github.com/josephhanrahan>`_ in https://github.com/NSLS2/nslsii/pull/266
* Allow for passing through a Windows drive letter to ``NSLS2PathProvider``: new ``base_data_dir`` and ``base_write_dir`` arguments, ``directory_uri`` in the returned ``PathInfo``, string ``granularity`` names, and new ``TimestampFilenameProvider`` and ``REMetadataFilenameProvider`` by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS2/nslsii/pull/231
* Add ``scan_id_padding`` parameter (default 6) to ``NSLS2PathProvider`` by `@sligara7 <https://github.com/sligara7>`_ in https://github.com/NSLS2/nslsii/pull/308
* Remove old, now unused files (``.travis.yml``, ``.flake8``, deploy key) by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS2/nslsii/pull/310
* Split ``nslsii.utils`` into a package; add ``ProposalIDPrompt``, an IPython prompt showing the current ``data_session`` by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS2/nslsii/pull/312
* Pin the supported Python versions; remove the unused ``shortuuid`` dependency by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS2/nslsii/pull/311
* ``NSLS2PathProvider`` passes the data key name to its filename provider by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS2/nslsii/pull/313
* Make ``dev`` the default environment for the pixi dev tasks by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS2/nslsii/pull/314
* Ophyd-async device for the Xspress3 detector (community IOC): ``Xspress3Detector``, ``Xspress3HDFWriterFactory``, and related classes in ``nslsii.ophyd_async.devices``. Also fixes ``import nslsii.ophyd_async.devices``, which failed in v0.11.10 with ``ModuleNotFoundError: No module named 'rbd9103'``, by `@thopkins32 <https://github.com/thopkins32>`_ in https://github.com/NSLS2/nslsii/pull/269
* Add profile helpers ``nslsii.utils.print_proposal_info`` and ``nslsii.utils.print_version_info``; move ``RBD9103`` to ``ophyd_async.epics.core`` imports by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS2/nslsii/pull/316
* Add opt-in JSON-lines logging for Bluesky sessions: ``nslsii.configure_bluesky_json_logging(RE=RE)`` writes log records and Bluesky document summaries to ``$BLUESKY_JSON_LOG_DIR`` (default ``/var/log/bluesky``) for log collectors such as Grafana Alloy/Loki by `@thopkins32 <https://github.com/thopkins32>`_ in https://github.com/NSLS2/nslsii/pull/315

**Breaking Changes**

* ``nslsii.ophyd_async.AcqModeFilenameProvider`` is removed; use ``REMetadataFilenameProvider`` or ``TimestampFilenameProvider`` instead (https://github.com/NSLS2/nslsii/pull/231)
* ``NSLS2PathProvider`` constructor changes (https://github.com/NSLS2/nslsii/pull/231):

  * ``beamline_tla`` and ``beamline_tla_suffix`` are removed; pass ``base_data_dir=PurePosixPath("/nsls2/data/<tla>/proposals")`` instead
  * Positional parameter order is now ``metadata_dict, base_data_dir, base_write_dir, filename_provider, granularity, separator, include_scan_id_dir, scan_id_padding``. Pass everything after ``metadata_dict`` by keyword: a v0.11.10-style ``NSLS2PathProvider(RE.md, UUIDFilenameProvider())`` now raises ``TypeError`` when a path is generated
  * Raises ``ValueError`` at construction if ``base_data_dir`` is not given and neither ``ENDSTATION_ACRONYM`` nor ``BEAMLINE_ACRONYM`` is set (previously it silently produced ``/nsls2/data/proposals/...``)
  * ``generate_directory_path()`` is no longer public

* ``NSLS2PathProvider`` now calls ``filename_provider(datakey_name)``, so custom filename providers must accept the ophyd-async ``FilenameProvider`` signature ``__call__(self, datakey_name: str | None = None)``. ``TimestampFilenameProvider`` and ``REMetadataFilenameProvider`` prefix filenames with the data key name; ``UUIDFilenameProvider`` output is unchanged (https://github.com/NSLS2/nslsii/pull/313)
* Requires ``ophyd-async[ca]>=0.21.3`` (https://github.com/NSLS2/nslsii/pull/269)
* Requires Python ``>=3.11,<3.14``; v0.11.10 had no upper bound. Python 3.14 is excluded because of a Tiled dependency conflict (https://github.com/NSLS2/nslsii/pull/311, https://github.com/NSLS2/nslsii/pull/269)
* ``nslsii.utils`` is now a package. ``from nslsii.utils import open_redis_client`` still works; ``redis_hosts`` moved to ``nslsii.utils.redis`` (https://github.com/NSLS2/nslsii/pull/312)

**New Contributors**

* `@josephhanrahan <https://github.com/josephhanrahan>`_ made their first contribution in https://github.com/NSLS2/nslsii/pull/266
* `@sligara7 <https://github.com/sligara7>`_ made their first contribution in https://github.com/NSLS2/nslsii/pull/308

**Full Changelog**: https://github.com/NSLS2/nslsii/compare/0.11.10...v0.12.0


v0.11.10 (2026-08-24)
=====================
What's Changed
..............
* ENH: Add ``--version``/``-V`` argument to ``sync-experiment`` CLI by `@mrakitin <https://github.com/mrakitin>`_ in https://github.com/NSLS2/nslsii/pull/256
* FIX: Use the correct way of specifying numpy dtypes by `@tacaswell <https://github.com/tacaswell>`_ in https://github.com/NSLS2/nslsii/pull/254
* Added function that searches for proposals by PI name by `@jmaruland <https://github.com/jmaruland>`_ in https://github.com/NSLS2/nslsii/pull/249
* Update packaging to pyproject.toml + hatchling; Fix ophyd-async errors in tests by `@thopkins32 <https://github.com/thopkins32>`_ in https://github.com/NSLS2/nslsii/pull/263

**New Contributors**

* `@jmaruland <https://github.com/jmaruland>`_ made their first contribution in https://github.com/NSLS2/nslsii/pull/249

**Full Changelog**: https://github.com/NSLS2/nslsii/compare/v0.11.9...0.11.10


v0.11.9 (2026-05-04)
====================
What's Changed
..............
* Thread through a tla suffix by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS2/nslsii/pull/246
* Remove Redis backed RE metadata dict, superseded by external package ``redis_json_dict`` by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS2/nslsii/pull/248
* Greatly simplify the ophyd-async providers by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS2/nslsii/pull/247
* DOC: update urls due to moving repo by `@tacaswell <https://github.com/tacaswell>`_ in https://github.com/NSLS2/nslsii/pull/251
* Disambiguate dual use of Redis prefix; Add ``redis_db`` option by `@thopkins32 <https://github.com/thopkins32>`_ in https://github.com/NSLS2/nslsii/pull/253

**Breaking Changes**

* ``sync_experiment()`` function argument changed from ``prefix`` to ``endstation`` in https://github.com/NSLS2/nslsii/pull/253 (CLI version is unchanged and always used ``--endstation``)

**Full Changelog**: https://github.com/NSLS2/nslsii/compare/v0.11.8...v0.11.9


v0.11.8 (2026-02-11)
====================
What's Changed
..............
* Fix issues with ``sync-experiment`` where the beamline name needed to be normalized (Redis) and denormalized (PASS) in different places for beamlines with multiple endstations (SST1, SST2, OPLS) by `@Kezzsim <https://github.com/Kezzsim>`_ in https://github.com/NSLS2/nslsii/pull/244

**Full Changelog**: https://github.com/NSLS2/nslsii/compare/v0.11.7...v0.11.8


v0.11.7 (2026-01-30)
====================
What's Changed
..............
* Added Redis connection info on verbose by `@RobertSchaffer1 <https://github.com/RobertSchaffer1>`_ in https://github.com/NSLS-II/nslsii/pull/240
* Fixes bug at opls by `@RobertSchaffer1 <https://github.com/RobertSchaffer1>`_ in https://github.com/NSLS-II/nslsii/pull/241
* Add bitnami kafka legacy to fix CI by `@jennmald <https://github.com/jennmald>`_ in https://github.com/NSLS-II/nslsii/pull/242

**Full Changelog**: https://github.com/NSLS-II/nslsii/compare/v0.11.6...v0.11.7


v0.11.6 (2026-01-26)
====================
What's Changed
..............
* Handling passwords through file, and location to new redis locations by `@RobertSchaffer1 <https://github.com/RobertSchaffer1>`_ in https://github.com/NSLS-II/nslsii/pull/239

**Full Changelog**: https://github.com/NSLS-II/nslsii/compare/v0.11.5...v0.11.6


v0.11.5 (2026-01-13)
====================
What's Changed
..............
* FIX: Ensure ``tiled_access_tags`` is list by `@genematx <https://github.com/genematx>`_ in https://github.com/NSLS-II/nslsii/pull/232
* Update Redis by `@thopkins32 <https://github.com/thopkins32>`_ in https://github.com/NSLS-II/nslsii/pull/236
* Configure Redis without SSL by default; Better selection for SSL and password usage by `@thopkins32 <https://github.com/thopkins32>`_ in https://github.com/NSLS-II/nslsii/pull/237
* Fix ``verbose`` mode in ``sync_experiment`` by `@Kezzsim <https://github.com/Kezzsim>`_ in https://github.com/NSLS-II/nslsii/pull/238

**New Contributors**

* `@thopkins32 <https://github.com/thopkins32>`_ made their first contribution in https://github.com/NSLS-II/nslsii/pull/236

**Full Changelog**: https://github.com/NSLS-II/nslsii/compare/v0.11.4...v0.11.5


v0.11.4 (2025-09-04)
====================
What's Changed
..............
* Replace dispatch method with ``generate_datum`` by `@RobertSchaffer1 <https://github.com/RobertSchaffer1>`_ in https://github.com/NSLS2/nslsii/pull/229
* MNT: remove OSX files by `@tacaswell <https://github.com/tacaswell>`_ in https://github.com/NSLS2/nslsii/pull/230

**Full Changelog**: https://github.com/NSLS2/nslsii/compare/v0.11.2...v0.11.4


v0.11.2 (2025-05-27)
====================
What's Changed
..............
* Add support for the new Tiled Data Access controls to Sync Experiment by `@Kezzsim <https://github.com/Kezzsim>`_ in https://github.com/NSLS-II/nslsii/pull/225
* Always update the cycle information in Redis when running Sync Experiment by `@Kezzsim <https://github.com/Kezzsim>`_ in https://github.com/NSLS-II/nslsii/pull/225
* Add RBD9103 to Ophyd Async devices by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS-II/nslsii/pull/224
* Update pre-commit configuration by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS-II/nslsii/pull/221
* Add helpful RunEngine debug subscriptions by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS-II/nslsii/pull/218
* Remove broken import in conftest by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS-II/nslsii/pull/217

**Full Changelog**: https://github.com/NSLS-II/nslsii/compare/v0.11.1...v0.11.2


v0.11.1 (2025-03-27)
====================
What's Changed
..............
* Move redis parameters to the kwarg-only section by `@jennmald <https://github.com/jennmald>`_ in https://github.com/NSLS2/nslsii/pull/214


**Full Changelog**: https://github.com/NSLS2/nslsii/compare/v0.11.0...v0.11.1


v0.11.0 (2025-03-25)
====================
What's Changed
..............
* Fix: default broker to None by `@maffettone <https://github.com/maffettone>`_ in https://github.com/NSLS2/nslsii/pull/205
* Refactor auth mechanism in sync-experiment by `@genematx <https://github.com/genematx>`_ in https://github.com/NSLS2/nslsii/pull/198
* Fix: configure_kafka_publisher assumed a string by `@maffettone <https://github.com/maffettone>`_ in https://github.com/NSLS2/nslsii/pull/209
* Remove persistent dict and add redis_json_dict support by `@jennmald <https://github.com/jennmald>`_ in https://github.com/NSLS2/nslsii/pull/212
* Adds if_touch_beamline function to common by `@jennmald <https://github.com/jennmald>`_ in https://github.com/NSLS2/nslsii/pull/211

**New Contributors**

* `@jennmald <https://github.com/jennmald>`_ made their first contribution in https://github.com/NSLS2/nslsii/pull/212

**Full Changelog**: https://github.com/NSLS2/nslsii/compare/v0.10.7...v0.11.0

v0.10.7 (2024-10-30)
====================
What's Changed
..............
* CI: only use the `published` event for PyPI releases by `@mrakitin <https://github.com/mrakitin>`_ in https://github.com/NSLS2/nslsii/pull/203
* Remove 'finally' that is eating exceptions by `@nmaytan <https://github.com/nmaytan>`_ in https://github.com/NSLS2/nslsii/pull/200
* Use a configuration file from `n2sn_user_tools` for `sync-experiment` by `@mrakitin <https://github.com/mrakitin>`_ in https://github.com/NSLS2/nslsii/pull/202
* Deprecate the webcam class by `@mrakitin <https://github.com/mrakitin>`_ in https://github.com/NSLS2/nslsii/pull/204


**Full Changelog**: https://github.com/NSLS2/nslsii/compare/v0.10.6...v0.10.7

v0.10.6 (2024-10-29)
====================
What's Changed
..............
* Adding pre-commit config setup from ophyd async by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS2/nslsii/pull/191
* Update PyPI when release is created or published by `@padraic-shafer <https://github.com/padraic-shafer>`_ in https://github.com/NSLS2/nslsii/pull/197
* Adding standard ophyd async path and filename providers by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS2/nslsii/pull/192
* Update authentication method for sync experiment to be more robust in… by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS2/nslsii/pull/199

## New Contributors
* `@padraic-shafer <https://github.com/padraic-shafer>`_ made their first contribution in https://github.com/NSLS2/nslsii/pull/197

**Full Changelog**: https://github.com/NSLS2/nslsii/compare/v0.10.5...v0.10.6

v0.10.5 (2024-09-27)
====================
What's Changed
..............
* Move srx caproto iocs by `@jwlodek <https://github.com/jwlodek>`_ in https://github.com/NSLS2/nslsii/pull/195
* Make sync-experiment work for commissioning proposals by `@nmaytan <https://github.com/nmaytan>`_ in https://github.com/NSLS2/nslsii/pull/196


**Full Changelog**: https://github.com/NSLS2/nslsii/compare/v0.10.4...v0.10.5

v0.10.4 (2024-09-18)
====================
* Add SRX MAIA code
* Remove distutils
* Fix sync_experiment for SST 
* Fix docker compose usage

v0.10.3 (2024-06-28)
====================
* Add additional property 'type' to sync-experiment, requested by SRX.
* Add pmac kill device signal to delta tau motor controls.

v0.10.2 (2024-05-31)
====================
* Add a CLI tool to get IOC hostname for a given PV
* Add more proposal info to sync-experiment tool
* Support running nslsii.start_experiment as CLI

v0.10.1 (2024-05-30)
====================
* rename sync-redis to sync-experiment

v0.10.0 (2024-05-29)
====================
* add a utility to start/switch beamline experiment

v0.9.1 (2023-06-08)
====================
* add optional call_returns_result parameter to be propagated to the RunEngine
* add an ophyd class for a webcam streaming to a URL (Axis cameras)
* update data handling for flyscaning with Xspress3

v0.9.0 (2023-01-20)
===================
* fix incorrect usage of ``prefix=`` keyword argument in tests 
* add ``nslsii.areadetector.xspress3.Xspress3ExternalFileReference.dtype_str``

v0.8.0 (2022-12-19)
===================
* add ophyd classes for QEPro spectrometer IOC
* rationalize global key names for ``nslsii.md_dict.RunEngineRedisDict``
* add time series and units PVs to ``nslsii.areadetector.xspress3``
* add external file reference class to ``nslsii.areadetector.xspress3``
* add hdf5 plugin class to ``nslsii.areadetector.xspress3``

v0.7.0 (2022-08-05)
===================
* support for new sections in the Kafka configuration file
* simplified Kafka docker-compose script

v0.6.0 (2022-07-22)
===================
* improvements to ``nslsii.md_dict.RunEngineRedisDict``

v0.5.0 (2022-06-28)
===================
* add ``nslsii.md_dict.RunEngineRedisDict``

v0.4.0 (2022-04-05)
===================
* simplify ``nslsii.areadetector.xspress3`` component hierarchy (API change)
* replace deprecated IPython ``magic()`` calls with ``run_line_magic()``
* correction to documentation for ``nslsii.configure_base``

v0.3.2 (2022-01-20)
===================
* add a srx resource transform

v0.3.1 (2022-01-13)
===================
* fix a Kafka configuration bug in ``nslsii.configure_base``

v0.3.0 (2021-12-20)
===================
* add Kafka configuration parameters and support to ``nslsii.configure_base``

v0.2.2 (2021-12-08)
===================
* add the ``bec_derivative`` kwarg to ``nslsii.configure.base``
* add GitHub Action workflow to publish to PyPI automatically

v0.2.1 (2021-08-27)
===================
* reinstate ``bluesky_kafka`` conditional import with tests
* add GitHub Action for CI

v0.2.0 (2021-08-24)
===================
* updated documentation for beamline RunEngine Kafka topic names
* import ``bluesky_kafka`` only when needed in ``nslsii.configure_base``
* resolved an issue with importing ``nslsii.iocs``
* improved exception handling when bluesky documents are published as Kafka messages
* send beamline log output to syslog
* added ``nslsii.areadetector.xspress3`` to support APS Xspress3 IOC

v0.1.3 (2021-03-29)
===================
* added environment variable for kafka bootstrap servers
* change bluesky kafka topic naming scheme

v0.1.2 (2021-01-26)
===================
* fix the ``TwoButtonShutter`` class to be compatible with ophyd 1.6.0+
* added log propagation configuration to reduce log noise

v0.1.1 (2020-10-26)
===================
* update manifest and license files
* make minimal traceback reporting optional
* changes to allow 'nslsii' to load without IPython
* update the status of the xspress3 detector on unstaging

v0.1.0 (2020-09-04)
===================
* synchronize xspress3 code with hxntools
* new TwoButtonShutter configuration
* change Signal.value to Signal.get()
* handle Kafka exceptions

v0.0.17 (2020-08-06)
====================
* update the function that subscribes a Kafka producer to the RunEngine

v0.0.16 (2020-06-26)
====================
* create the default logging directory if it does not exist

v0.0.15 (2020-06-16)
====================
* use appdirs to determine default logging directory
* add a function to subscribe a Kafka producer to the RunEngine

v0.0.10 (2019-06-06)
====================

Features
--------
* Add EPSTwoStateIOC class for simulation
