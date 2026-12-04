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

import json
import logging
import os
import shutil
import tempfile
import unittest
from argparse import Namespace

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


class FakeCollection(object):
    def __init__(self, connection, db_name, collection_name):
        self._connection = connection
        self._db_name = db_name
        self._collection_name = collection_name

    def create_index(self, keys, **options):
        self._connection.create_index_calls.append(
            (self._db_name, self._collection_name, list(keys), dict(options)))
        failure = self._connection.failures.get(options.get('name'))
        if failure is not None:
            raise failure
        return options.get('name')


class FakeDatabase(object):
    def __init__(self, connection, db_name):
        self._connection = connection
        self._db_name = db_name

    def __getitem__(self, collection_name):
        return FakeCollection(self._connection, self._db_name, collection_name)


class FakeConnection(object):
    """
    Stand-in for a MongoClient that records every create_index call as
    (db_name, collection_name, keys, options). Map an index name to an exception in
    `failures` to make create_index raise it for that index.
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
