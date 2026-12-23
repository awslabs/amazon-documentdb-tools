# Index tool tests

Unit tests for `migrationtools/documentdb_index_tool.py`. They run offline: no MongoDB or Amazon DocumentDB server, network access, or credentials are needed. Restores are checked with a fake connection that records every `createIndexes` command it receives.

## Requirements

- Python 3.7 or later, the same as the tool. The tests have been run on Python 3.8, 3.10, 3.12 and 3.13.
- `pymongo` (`pip install -r requirements.txt` from the `index-tool` folder). The tests have been run with pymongo 3.12.1 (the oldest version `requirements.txt` allows), 4.6, 4.10 and 4.20.

No other packages are needed. The tests use only the standard library `unittest`.

## Running the tests

Run every command from the `index-tool` folder, not from `test`. The tests are a Python package (`test`) and use relative imports.

```
cd index-tool
python3 -m unittest
```

To list each test as it runs:

```
python3 -m unittest -v
```

To run one file, class or test:

```
python3 -m unittest test.test_compatible_metadata
python3 -m unittest test.test_restore_indexes.TestRestoreFailures
python3 -m unittest test.test_run.TestRestoreCommand.test_skip_incompatible_restores_only_compatible_indexes_issue_244
```

`pytest` also works if you have it installed (`python3 -m pytest test`), but it isn't required.

## What to look for

A passing run ends like this:

```
Ran 84 tests in 0.030s

OK
```

- **`OK`** means every test passed. The count goes up as tests are added.
- **`FAILED (failures=N)`** or **`FAILED (errors=N)`** means something is broken. A *failure* is an assertion that didn't hold; an *error* is an unexpected exception. Each one is printed with the test name and a traceback. The test's docstring explains what it protects.
- **`expected failures=N`** or **`unexpected successes=N`** only appear if a test is marked `@unittest.expectedFailure`, which is how to record a known bug before it's fixed. None are marked today. An *unexpected success* means the bug now behaves correctly: remove the decorator so the test guards the fix.
- **`ImportError: attempted relative import with no known parent package`** or **`ModuleNotFoundError: No module named 'migrationtools'`** means you ran from the wrong folder. `cd` to `index-tool` and try again.

The run should print nothing apart from the progress dots and summary. The tool attaches a log handler to the root logger every time it's constructed; the test base class removes it, so log lines in the output usually mean a test built a tool without `make_tool()`.

## What's covered

| File | Covers |
|---|---|
| `test_compatibility.py` | `find_compatibility_issues`: every check the tool makes. Unsupported index types (`2d`, `2dsphere`, `geoHaystack`, `hashed`) and options (`storageEngine`, `dropDuplicates`); sort values other than 1 and -1, including non-integers and extended JSON; capped collections; the 32-key compound index limit; text indexes with non-text keys; database, collection, namespace and index-name length limits at and just over each limit; `--shorten-index-name`; wildcard indexes not being flagged. |
| `test_compatible_metadata.py` | `_get_compatible_metadata`, the filter behind `--skip-incompatible` and `--show-compatible`. Excluding incompatible databases, collections and indexes, keeping everything else, and leaving the caller's metadata untouched. Includes the reproduction from [issue #244](https://github.com/awslabs/amazon-documentdb-tools/issues/244). |
| `test_metadata_loading.py` | Reading dump folders: finding `*.metadata.json` files recursively and skipping system collections; getting the namespace from the `ns` field or, for MongoDB 4.4 and later, from the folder and file name (including dotted collection names); keeping index and key order; decoding the canonical extended JSON written by `mongodump` and reading back `--dump-indexes` output; skipping views in both the current and older `mongodump` formats; malformed and missing files. |
| `test_restore_indexes.py` | `_restore_indexes`: the keys and options sent in each `createIndexes` command. Compound key order; float and extended JSON directions converted to integers; extended JSON options (TTL, partial filters including dates, text weights) decoded; options passed through and internal fields dropped; text indexes; `dotproduct` corrected to `dotProduct` for vector indexes; the source's collator `version` removed from collations; long index names shortened; `--skip-id-indexes`; `--dry-run` never touching the connection; handling of `createIndexes` failures with and without `--skip-incompatible`, and the hard stop at the collection limit. |
| `test_run.py` | `run()` from start to finish for `--show-issues`, `--show-compatible`, `--dump-indexes` and `--restore-indexes`, with and without `--skip-incompatible` and `--dry-run`, plus exit codes: `1` for each error and `0` for normal completion, including when `--skip-incompatible` skips indexes. The connection is patched with the fake one. Includes issue #244 through both of its callers, a full run over real `mongodump` output, and issue #263: collection names that start or end with a dot, dumped and restored through a real pymongo `Database` whose commands are answered by `ServerStub`; a collection dropped during the dump (`listIndexes` code 26) gets no indexes, and the restore sends the write concern of the URI and raises a `writeConcernError` reply as `WriteConcernError` (`WTimeoutError` for a timeout), as pymongo's `create_index` does. The dump, also with `--dry-run`, stops with exit code `1` and writes nothing outside the dump folder for two checks. The name check runs first and refuses a database or collection name that holds a path separator of the running OS or a drive part: `/` (`x/../../escape`, `a/b`, `x/../y`, which would overwrite `y.metadata.json`, and an absolute path), the alternate separator (`a\b` on Windows) and a drive (`C:x` on Windows). The folder check then refuses a name whose file would not be directly inside its folder: the database names `.` and `..`. Names such as `x..y` are kept. |
| `helpers.py` | Shared test code, not tests. See [Writing tests](#writing-tests). |

Fixtures:

- `fixtures/metadata/*`: small dumps used by `test_compatibility.py` and others.
- `fixtures/metadata/mongodump_100/`: unmodified output of `mongodump` 100.20.1 against MongoDB 8.0. It has a collection with TTL, partial, unique, compound, text and unsupported (`{z: 2}`) indexes, a collection with only `_id_`, and a view, which the tool skips. Don't hand-edit it; regenerate it from a real server if the format needs updating.
- `test1/`: the compound key order fixture used by `test_restore_indexes.py`.

Most tests build their own dump folder in a temporary directory, which is deleted when the test finishes.

## Writing tests

- Subclass `IndexToolTestCase` from `helpers.py` and create the tool with `self.make_tool(...)`. It accepts the same options as the command line, using the attribute names (`skip_incompatible=True`, `dry_run=True`, ...). Anything you don't pass gets the command-line default. An option name the tool doesn't have raises `TypeError` rather than being ignored.
- Build test data with `write_metadata(root, db, collection, indexes, options=None, include_ns=True)` in a folder from `self.make_temp_dir()`. Set `include_ns=False` to write the MongoDB 4.4+ format with no `ns` field. `ID_INDEX` is the standard `_id_` index.
- For restores, pass a `FakeConnection()`. Afterwards, `connection.create_index_calls` holds `(db, collection, keys, options)` for each index in a `createIndexes` command, and `connection.created()` returns the set of `(db, collection, index name)`. To make one index fail, use `FakeConnection(failures={'index_name': OperationFailure(...)})`.
- To check log output, use `self.assertLogs(...)`, and **create the tool before entering the `with` block**, because `make_tool()` replaces the root logger's handlers.
- Commands that end in `sys.exit()` (most of `run()`, and fatal errors) raise `SystemExit`. Use `self.assertRaises(SystemExit) as exit_` and check `exit_.exception.code`: `1` for errors, `None` (exit status 0) for normal completion. `test_run.py`'s `run_tool()` returns the status for you.
- Indexing a missing key on the tool's metadata or issues dictionaries silently creates it (they're `AutovivifyDict`s). Use `assertIn` / `assertNotIn` to check for keys.
