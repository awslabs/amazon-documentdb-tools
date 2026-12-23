"""
  Copyright 2026 Amazon.com, Inc. or its affiliates. All Rights Reserved.

  Licensed under the Apache License, Version 2.0 (the "License").
  You may not use this file except in compliance with the License.
  A copy of the License is located at

      http://www.apache.org/licenses/LICENSE-2.0

  or in the "license" file accompanying this file. This file is distributed
  on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
  express or implied. See the License for the specific language governing
  permissions and limitations under the License.

Shared helpers for the index-tool unit tests. Nothing here talks to a server.
"""

import contextlib
import copy
import json
import logging
import os
import shutil
import tempfile
import unittest
from argparse import Namespace
from collections import OrderedDict
from unittest import mock

from pymongo import MongoClient
from pymongo.database import Database
from pymongo.errors import OperationFailure
from pymongo.write_concern import WriteConcern

from migrationtools import DocumentDbIndexTool

FIXTURES_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'fixtures', 'metadata')


def fixture_path(name):
    """Absolute path to a directory under test/fixtures/metadata."""
    return os.path.join(FIXTURES_DIR, name)


def make_args(**overrides):
    """
    Build an argparse Namespace with the same attributes and defaults that main() produces,
    so code paths that read any flag do not fail with AttributeError.
    """
    defaults = dict(
        debug=False,
        dry_run=False,
        uri=None,
        dir=None,
        show_compatible=False,
        show_issues=False,
        dump_indexes=False,
        restore_indexes=False,
        skip_incompatible=False,
        support_2dsphere=False,
        skip_python_version_check=False,
        shorten_index_name=False,
        skip_id_indexes=False,
    )
    unknown = set(overrides) - set(defaults)
    if unknown:
        raise TypeError("unknown argument(s): {}".format(sorted(unknown)))
    defaults.update(overrides)
    return Namespace(**defaults)


def write_metadata(root, db_name, collection_name, indexes, options=None, include_ns=True):
    """
    Write a mongodump-style <root>/<db>/<collection>.metadata.json file and return its path.

    indexes is a list of index documents; each must have "name" and "key". When include_ns is
    True an "ns" field is added (as MongoDB < 4.4 and --dump-indexes do); when False the tool
    has to derive the namespace from the directory and file names.
    """
    db_dir = os.path.join(root, db_name)
    os.makedirs(db_dir, exist_ok=True)
    documents = []
    for index in indexes:
        document = {'v': 2}
        document.update(index)
        if include_ns:
            document.setdefault('ns', '{}.{}'.format(db_name, collection_name))
        documents.append(document)
    path = os.path.join(db_dir, '{}.metadata.json'.format(collection_name))
    with open(path, 'wt') as metadata_file:
        json.dump({'options': options or {}, 'indexes': documents}, metadata_file)
    return path


ID_INDEX = {'key': {'_id': 1}, 'name': '_id_'}


class FakeDatabase(object):
    def __init__(self, connection, db_name):
        self._connection = connection
        self._db_name = db_name
        self.write_concern = WriteConcern()

    def command(self, command, value=1, **kwargs):
        if command != 'createIndexes':
            raise NotImplementedError(command)
        for index in kwargs['indexes']:
            options = OrderedDict(index)
            keys = list(options.pop('key').items())
            self._connection.create_index_calls.append((self._db_name, value, keys, dict(options)))
            failure = self._connection.failures.get(options.get('name'))
            if failure is not None:
                raise failure
        return {'ok': 1}


class ServerStub(object):

    def __init__(self, collections, batch_size=None, list_indexes_failures=None):
        self.collections = collections
        self.batch_size = batch_size
        self.list_indexes_failures = list_indexes_failures or {}
        self.commands = []
        self._cursors = {}

    def command(self, database, command, value=1, **kwargs):
        self.commands.append((database.name, command, value, kwargs))
        if command == {'listDatabases': 1}:
            return {'databases': [{'name': name} for name in self.collections], 'ok': 1}
        if command == 'listIndexes':
            if value in self.list_indexes_failures:
                raise OperationFailure('listIndexes failed', self.list_indexes_failures[value])
            return self._batch(len(self.commands), copy.deepcopy(self.collections[database.name][value]),
                               'firstBatch')
        if command == 'getMore':
            return self._batch(value, self._cursors.pop(value), 'nextBatch')
        if command == 'createIndexes':
            return {'ok': 1}
        raise NotImplementedError(command)

    def _batch(self, cursor_id, indexes, field):
        size = self.batch_size or len(indexes)
        if indexes[size:]:
            self._cursors[cursor_id] = indexes[size:]
        else:
            cursor_id = 0
        return {'cursor': {'id': cursor_id, field: indexes[:size]}, 'ok': 1}

    def list_collections(self, database, **kwargs):
        return iter([{'name': name, 'type': 'collection', 'options': {}}
                     for name in self.collections[database.name]])

    def list_collection_names(self, database, **kwargs):
        return [info['name'] for info in self.list_collections(database)]

    def created(self):
        return sorted((db, collection, index['name'])
                      for (db, command, collection, kwargs) in self.commands if command == 'createIndexes'
                      for index in kwargs['indexes'])

    @contextlib.contextmanager
    def patched(self, uri='mongodb://localhost:1'):
        client = MongoClient(uri, connect=False, serverSelectionTimeoutMS=100)
        try:
            with mock.patch.object(Database, 'command', autospec=True, side_effect=self.command), \
                    mock.patch.object(Database, 'list_collections', autospec=True,
                                      side_effect=self.list_collections), \
                    mock.patch.object(Database, 'list_collection_names', autospec=True,
                                      side_effect=self.list_collection_names):
                yield client
        finally:
            client.close()


class FakeConnection(object):
    """
    Stand-in for a MongoClient that records every createIndexes command as
    (db_name, collection_name, keys, options). Map an index name to an exception in
    `failures` to make createIndexes raise it for that index.
    """

    def __init__(self, failures=None):
        self.create_index_calls = []
        self.failures = failures or {}

    def __getitem__(self, db_name):
        return FakeDatabase(self, db_name)

    def created(self):
        """Set of (db, collection, index name) tuples that create_index was called for."""
        return {(db, coll, opts['name']) for (db, coll, _keys, opts) in self.create_index_calls}


class IndexToolTestCase(unittest.TestCase):
    """
    Base class. DocumentDbIndexTool.__init__ attaches a new stdout handler to the root logger on
    every construction; make_tool() swaps it for a NullHandler and the original handlers are
    restored after each test, so the suite runs quietly. Use assertLogs() to inspect anything
    the tool logs.
    """

    def setUp(self):
        root_logger = logging.getLogger()
        self._saved_handlers = list(root_logger.handlers)
        self._saved_level = root_logger.level
        self.addCleanup(self._restore_logging)

    def _restore_logging(self):
        root_logger = logging.getLogger()
        root_logger.handlers[:] = self._saved_handlers
        root_logger.setLevel(self._saved_level)

    def make_tool(self, **arg_overrides):
        tool = DocumentDbIndexTool(make_args(**arg_overrides))
        # Replace the stdout handler the constructor just added with a NullHandler. Having *a*
        # handler stops logging.info() & co. from calling basicConfig() and printing to stderr;
        # tests that care about log output use assertLogs(), which captures independently.
        logging.getLogger().handlers[:] = [logging.NullHandler()]
        return tool

    def make_temp_dir(self):
        path = tempfile.mkdtemp(prefix='index-tool-test-')
        self.addCleanup(shutil.rmtree, path, True)
        return path
