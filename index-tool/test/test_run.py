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

End-to-end tests of DocumentDbIndexTool.run() for --show-issues, --show-compatible and
--restore-indexes. _get_db_connection is patched to return a FakeConnection, so no server is used.
"""

import json
import ntpath
import os
import unittest
from unittest import mock

from pymongo.errors import ConnectionFailure, OperationFailure, WriteConcernError, WTimeoutError

from .helpers import FakeConnection, ID_INDEX, IndexToolTestCase, ServerStub, fixture_path, write_metadata

TOO_LONG_DB = 'd' * 64
DOTTED_NAMES = ['events.', '.lead', 'ok']


class RunTestCase(IndexToolTestCase):

    def setUp(self):
        super(RunTestCase, self).setUp()
        self.dump_dir = self.make_temp_dir()
        # one problem at every level, plus things that should survive filtering
        write_metadata(self.dump_dir, TOO_LONG_DB, 'coll', [ID_INDEX, {'key': {'a': 1}, 'name': 'a_1'}])
        write_metadata(self.dump_dir, 'app', 'capped_log', [ID_INDEX], options={'capped': True, 'size': 4096})
        write_metadata(self.dump_dir, 'app', 'users', [
            ID_INDEX,
            {'key': {'email': 1}, 'name': 'email_1', 'unique': True},
            {'key': {'loc': '2d'}, 'name': 'loc_2d'},
        ])

    def run_tool(self, connection=None, **arg_overrides):
        """
        Run the tool against self.dump_dir. Returns (exit_code, log records). exit_code is None
        when run() returned normally, otherwise the process exit status sys.exit() would give
        (sys.exit() with no argument is 0).
        """
        tool = self.make_tool(dir=self.dump_dir, **arg_overrides)
        exit_code = None
        with mock.patch.object(tool, '_get_db_connection', return_value=connection), \
                self.assertLogs(level='INFO') as logs:
            try:
                tool.run()
            except SystemExit as exit_:
                exit_code = 0 if exit_.code is None else exit_.code
        return exit_code, logs.records

    @staticmethod
    def last_json(records):
        return json.loads(records[-1].getMessage())


class TestShowCommands(RunTestCase):

    def test_show_issues_reports_every_level(self):
        exit_code, records = self.run_tool(show_issues=True)

        self.assertEqual(exit_code, 0)
        issues = self.last_json(records)
        self.assertEqual(sorted(issues), ['app', TOO_LONG_DB])
        self.assertIn('exceeded_limits', issues[TOO_LONG_DB])
        self.assertIn('unsupported_collection_options', issues['app']['capped_log'])
        self.assertEqual(list(issues['app']['users']), ['loc_2d'])

    def test_show_issues_with_no_issues(self):
        self.dump_dir = self.make_temp_dir()
        write_metadata(self.dump_dir, 'app', 'users', [ID_INDEX])

        exit_code, records = self.run_tool(show_issues=True)

        self.assertEqual(exit_code, 0)
        self.assertEqual(records[-1].getMessage(), 'No incompatibilities found.')

    def test_show_compatible_excludes_incompatible_database_issue_244(self):
        exit_code, records = self.run_tool(show_compatible=True)

        self.assertIsNone(exit_code)
        compatible = self.last_json(records)
        self.assertNotIn(TOO_LONG_DB, compatible)
        self.assertEqual(sorted(compatible), ['app'])
        self.assertEqual(sorted(compatible['app']), ['users'])
        self.assertEqual(sorted(compatible['app']['users']['indexes']), ['_id_', 'email_1'])


    def test_show_compatible_with_dates_in_partial_filter(self):
        """Decoded extended JSON can hold datetimes, which plain json.dumps can't print."""
        self.dump_dir = self.make_temp_dir()
        write_metadata(self.dump_dir, 'app', 'events', [ID_INDEX, {
            'key': {'at': 1}, 'name': 'recent',
            'partialFilterExpression': {'at': {'$gt': {'$date': '2024-01-01T00:00:00Z'}}}}])

        exit_code, records = self.run_tool(show_compatible=True)

        self.assertIsNone(exit_code)
        compatible = self.last_json(records)
        self.assertIn('$date', compatible['app']['events']['indexes']['recent']['partialFilterExpression']['at']['$gt'])


class TestErrorExitCodes(RunTestCase):
    """Errors must exit non-zero so scripts can detect them; normal completion exits 0."""

    def test_unreadable_metadata_exits_1(self):
        self.dump_dir = self.make_temp_dir()
        write_metadata(self.dump_dir, 'app', 'users', [ID_INDEX])
        with open(os.path.join(self.dump_dir, 'app', 'broken.metadata.json'), 'wt') as metadata_file:
            metadata_file.write('{not json')

        for flags in [dict(show_issues=True), dict(show_compatible=True), dict(restore_indexes=True)]:
            with self.subTest(**flags):
                exit_code, _records = self.run_tool(FakeConnection(), **flags)
                self.assertEqual(exit_code, 1)

    def test_empty_directory_exits_1(self):
        self.dump_dir = self.make_temp_dir()
        exit_code, records = self.run_tool(show_issues=True)
        self.assertEqual(exit_code, 1)
        self.assertIn('No metadata files found', records[-1].getMessage())

    def test_only_views_exits_1(self):
        self.dump_dir = self.make_temp_dir()
        os.makedirs(os.path.join(self.dump_dir, 'app'))
        with open(os.path.join(self.dump_dir, 'app', 'v.metadata.json'), 'wt') as metadata_file:
            json.dump({'options': {'viewOn': 'users', 'pipeline': []}, 'indexes': [], 'type': 'view'}, metadata_file)

        exit_code, records = self.run_tool(show_issues=True)

        self.assertEqual(exit_code, 1)
        self.assertIn('views are skipped', records[-1].getMessage())

    def test_dump_failure_exits_1(self):
        class BrokenAdmin(object):
            def command(self, *_args, **_kwargs):
                raise OperationFailure('not authorized', code=13)

        class BrokenConnection(object):
            admin = BrokenAdmin()

        exit_code, records = self.run_tool(BrokenConnection(), dump_indexes=True, uri='mongodb://unused')

        self.assertEqual(exit_code, 1)
        self.assertIn('Failed to dump indexes from server', '\n'.join(r.getMessage() for r in records))

    def test_collection_limit_exits_1(self):
        self.dump_dir = self.make_temp_dir()
        write_metadata(self.dump_dir, 'app', 'users', [{'key': {'a': 1}, 'name': 'a_1'}])
        message = 'Too many collections, maximum allowed 100000'
        connection = FakeConnection(failures={'a_1': OperationFailure(message, code=100005, details={'errmsg': message})})

        exit_code, _records = self.run_tool(connection, restore_indexes=True, skip_incompatible=True)

        self.assertEqual(exit_code, 1)

    def test_skipped_indexes_still_exit_0(self):
        """With --skip-incompatible, an index the target rejects is a warning, not an error."""
        self.dump_dir = self.make_temp_dir()
        write_metadata(self.dump_dir, 'app', 'users', [ID_INDEX, {'key': {'a': 1}, 'name': 'a_1'}])
        connection = FakeConnection(failures={'a_1': OperationFailure('nope', code=67, details={'errmsg': 'nope'})})

        exit_code, _records = self.run_tool(connection, restore_indexes=True, skip_incompatible=True)

        self.assertEqual(exit_code, 0)
        self.assertEqual(connection.created(), {('app', 'users', '_id_'), ('app', 'users', 'a_1')})


class TestRealMongodump(RunTestCase):
    """Unmodified mongodump 100.20.1 output from MongoDB 8.0, including a view."""

    def setUp(self):
        super(TestRealMongodump, self).setUp()
        self.dump_dir = fixture_path('mongodump_100')

    def test_show_issues(self):
        exit_code, records = self.run_tool(show_issues=True)

        self.assertEqual(exit_code, 0)
        self.assertEqual(self.last_json(records),
                         {'app': {'users': {'z_2': {'unsupported_index_sort_value': ['z:2']}}}})

    def test_restore_with_skip_incompatible(self):
        connection = FakeConnection()

        exit_code, _records = self.run_tool(connection, restore_indexes=True, skip_incompatible=True)

        self.assertEqual(exit_code, 0)
        calls = {(coll, opts['name']): (keys, opts) for (_db, coll, keys, opts) in connection.create_index_calls}
        self.assertEqual(sorted(calls), [
            ('empty', '_id_'), ('users', '_id_'), ('users', 'a_1_b_-1'), ('users', 'created_1'),
            ('users', 'email_1'), ('users', 'n_1'), ('users', 'title_text_body_text')])
        self.assertEqual(calls[('users', 'a_1_b_-1')][0], [('a', 1), ('b', -1)])
        self.assertEqual(calls[('users', 'email_1')][1], {'name': 'email_1', 'unique': True})
        self.assertEqual(calls[('users', 'created_1')][1], {'name': 'created_1', 'expireAfterSeconds': 3600})
        self.assertEqual(calls[('users', 'n_1')][1],
                         {'name': 'n_1', 'partialFilterExpression': {'n': {'$gt': 5}}})
        self.assertEqual(calls[('users', 'title_text_body_text')],
                         ([('body', 'text'), ('title', 'text')],
                          {'name': 'title_text_body_text', 'weights': {'body': 1, 'title': 10}}))


class TestRestoreCommand(RunTestCase):

    def test_skip_incompatible_restores_only_compatible_indexes_issue_244(self):
        connection = FakeConnection()

        exit_code, _records = self.run_tool(connection, restore_indexes=True, skip_incompatible=True)

        self.assertEqual(exit_code, 0)
        self.assertEqual(connection.created(), {('app', 'users', '_id_'), ('app', 'users', 'email_1')})

    def test_incompatibilities_without_skip_incompatible_stop_before_restoring(self):
        connection = FakeConnection()

        exit_code, records = self.run_tool(connection, restore_indexes=True)

        self.assertEqual(exit_code, 1)
        self.assertEqual(connection.create_index_calls, [])
        self.assertIn('--skip-incompatible not specified', '\n'.join(r.getMessage() for r in records))

    def test_restore_everything_when_compatible(self):
        self.dump_dir = self.make_temp_dir()
        write_metadata(self.dump_dir, 'app', 'users', [ID_INDEX, {'key': {'email': 1}, 'name': 'email_1'}])
        write_metadata(self.dump_dir, 'app', 'orders', [ID_INDEX])
        connection = FakeConnection()

        exit_code, _records = self.run_tool(connection, restore_indexes=True)

        self.assertEqual(exit_code, 0)
        self.assertEqual(connection.created(), {
            ('app', 'users', '_id_'), ('app', 'users', 'email_1'), ('app', 'orders', '_id_')})

    def test_dry_run_creates_nothing(self):
        connection = FakeConnection()

        exit_code, records = self.run_tool(connection, restore_indexes=True, skip_incompatible=True, dry_run=True)

        self.assertEqual(exit_code, 0)
        self.assertEqual(connection.create_index_calls, [])
        attempted = [r.getMessage() for r in records if 'would attempt to add index' in r.getMessage()]
        self.assertEqual(sorted(attempted), [
            '(dry run) app.users: would attempt to add index: _id_',
            '(dry run) app.users: would attempt to add index: email_1',
        ])

    def test_connection_failure_exits(self):
        tool = self.make_tool(dir=self.dump_dir, restore_indexes=True)
        with mock.patch.object(tool, '_get_db_connection', side_effect=ConnectionFailure('refused')), \
                self.assertLogs(level='ERROR') as logs, self.assertRaises(SystemExit) as exit_:
            tool.run()
        self.assertEqual(exit_.exception.code, 1)
        self.assertIn('Connection to instance failed', '\n'.join(logs.output))


class TestDottedCollectionNamesIssue263(RunTestCase):

    def server(self, batch_size=None):
        indexes = [{'v': 2, 'key': {'_id': 1}, 'name': '_id_'}, {'v': 2, 'key': {'a': 1}, 'name': 'a_1'}]
        return ServerStub({'app': {name: indexes for name in DOTTED_NAMES}}, batch_size)

    def dump(self, stub):
        self.dump_dir = self.make_temp_dir()
        with stub.patched() as client:
            exit_code, _records = self.run_tool(client, dump_indexes=True)
        return exit_code

    def test_dump_writes_every_collection_with_exact_names(self):
        stub = self.server()

        self.assertEqual(self.dump(stub), 0)

        self.assertEqual(sorted(os.listdir(os.path.join(self.dump_dir, 'app'))),
                         ['.lead.metadata.json', 'events..metadata.json', 'ok.metadata.json'])
        for name in DOTTED_NAMES:
            with open(os.path.join(self.dump_dir, 'app', name + '.metadata.json')) as metadata_file:
                indexes = json.load(metadata_file)['indexes']
            self.assertEqual([(index['name'], index['ns']) for index in indexes],
                             [('_id_', 'app.' + name), ('a_1', 'app.' + name)])
        self.assertEqual([value for (_db, command, value, _kwargs) in stub.commands if command == 'listIndexes'],
                         DOTTED_NAMES)

    def test_dump_reads_every_index_batch(self):
        stub = self.server(batch_size=1)

        self.assertEqual(self.dump(stub), 0)

        metadata = self.make_tool().get_metadata(self.dump_dir)
        for name in DOTTED_NAMES:
            self.assertEqual(list(metadata['app'][name]['indexes']), ['_id_', 'a_1'])
        self.assertEqual([kwargs['collection'] for (_db, command, _value, kwargs) in stub.commands
                          if command == 'getMore'], DOTTED_NAMES)

    def test_dumped_metadata_loads_with_exact_names(self):
        self.assertEqual(self.dump(self.server()), 0)

        metadata = self.make_tool().get_metadata(self.dump_dir)

        self.assertEqual(list(metadata), ['app'])
        self.assertEqual(sorted(metadata['app']), sorted(DOTTED_NAMES))
        for name in DOTTED_NAMES:
            self.assertEqual(list(metadata['app'][name]['indexes']), ['_id_', 'a_1'])

    def test_restore_sends_create_indexes_with_exact_names(self):
        self.dump_dir = self.make_temp_dir()
        for name in DOTTED_NAMES:
            write_metadata(self.dump_dir, 'app', name, [ID_INDEX, {'key': {'a': 1}, 'name': 'a_1', 'unique': True}])
        stub = self.server()

        with stub.patched() as client:
            exit_code, _records = self.run_tool(client, restore_indexes=True)

        self.assertEqual(exit_code, 0)
        self.assertEqual(stub.created(), [('app', name, index) for name in sorted(DOTTED_NAMES)
                                          for index in ['_id_', 'a_1']])
        create_commands = [(value, kwargs['indexes']) for (_db, command, value, kwargs) in stub.commands
                           if command == 'createIndexes']
        self.assertIn(('events.', [{'key': {'a': 1}, 'name': 'a_1', 'unique': True, 'ns': 'app.events.'}]),
                      create_commands)

    def test_dump_records_no_indexes_for_a_dropped_collection(self):
        stub = ServerStub(self.server().collections, list_indexes_failures={'.lead': 26})

        self.assertEqual(self.dump(stub), 0)

        indexes = {}
        for name in DOTTED_NAMES:
            with open(os.path.join(self.dump_dir, 'app', name + '.metadata.json')) as metadata_file:
                indexes[name] = [index['name'] for index in json.load(metadata_file)['indexes']]
        self.assertEqual(indexes, {'events.': ['_id_', 'a_1'], '.lead': [], 'ok': ['_id_', 'a_1']})
        self.assertEqual([value for (_db, command, value, _kwargs) in stub.commands if command == 'listIndexes'],
                         DOTTED_NAMES)

    def test_dump_exits_on_any_other_list_indexes_failure(self):
        stub = ServerStub(self.server().collections, list_indexes_failures={'.lead': 13})

        self.assertEqual(self.dump(stub), 1)

        self.assertEqual(os.listdir(os.path.join(self.dump_dir, 'app')), ['events..metadata.json'])

    def restore_write_concerns(self, uri):
        self.dump_dir = self.make_temp_dir()
        for name in DOTTED_NAMES:
            write_metadata(self.dump_dir, 'app', name, [ID_INDEX, {'key': {'a': 1}, 'name': 'a_1'}])
        stub = self.server()
        with stub.patched(uri) as client:
            exit_code, _records = self.run_tool(client, restore_indexes=True)
            client_write_concern = client['app'].write_concern.document
        self.assertEqual(exit_code, 0)
        create_kwargs = [kwargs for (_db, command, _value, kwargs) in stub.commands if command == 'createIndexes']
        self.assertEqual(len(create_kwargs), 2 * len(DOTTED_NAMES))
        return client_write_concern, [kwargs.get('writeConcern') for kwargs in create_kwargs]

    def test_restore_sends_the_uri_write_concern(self):
        client_write_concern, sent = self.restore_write_concerns('mongodb://localhost:1/?w=majority&wtimeoutMS=5000')

        self.assertEqual(client_write_concern, {'w': 'majority', 'wtimeout': 5000})
        self.assertEqual(sent, [client_write_concern] * 2 * len(DOTTED_NAMES))

    def test_restore_sends_no_write_concern_by_default(self):
        client_write_concern, sent = self.restore_write_concerns('mongodb://localhost:1')

        self.assertEqual(client_write_concern, {})
        self.assertEqual(sent, [None] * 2 * len(DOTTED_NAMES))

    def restore_with_reply(self, reply, **arg_overrides):
        self.dump_dir = self.make_temp_dir()
        for name in DOTTED_NAMES:
            write_metadata(self.dump_dir, 'app', name, [ID_INDEX, {'key': {'a': 1}, 'name': 'a_1'}])
        stub = ServerStub(self.server().collections, create_indexes_reply=reply)
        with stub.patched('mongodb://localhost:1/?w=majority&wtimeoutMS=5000') as client:
            return stub, self.run_tool(client, restore_indexes=True, **arg_overrides)

    def test_restore_raises_a_write_concern_error(self):
        reply = {'ok': 1, 'errorLabels': ['RetryableWriteError'],
                 'writeConcernError': {'code': 64, 'codeName': 'WriteConcernFailed', 'errmsg': 'not enough nodes'}}

        with self.assertRaises(WriteConcernError) as raised:
            self.restore_with_reply(reply)

        self.assertIs(type(raised.exception), WriteConcernError)
        self.assertEqual(raised.exception.code, 64)
        self.assertEqual(raised.exception.details['errorLabels'], ['RetryableWriteError'])

    def test_restore_raises_a_write_concern_timeout(self):
        reply = {'ok': 1, 'writeConcernError': {'code': 64, 'codeName': 'WriteConcernFailed',
                                                'errmsg': 'waiting for replication timed out',
                                                'errInfo': {'wtimeout': True}}}

        with self.assertRaises(WTimeoutError) as raised:
            self.restore_with_reply(reply)

        self.assertEqual(raised.exception.code, 64)

    def test_restore_skips_an_index_with_a_write_concern_error(self):
        reply = {'ok': 1, 'writeConcernError': {'code': 64, 'codeName': 'WriteConcernFailed', 'errmsg': 'not enough nodes'}}

        stub, (exit_code, records) = self.restore_with_reply(reply, skip_incompatible=True)

        self.assertEqual(exit_code, 0)
        self.assertEqual(len(stub.created()), 2 * len(DOTTED_NAMES))
        messages = [record.getMessage() for record in records]
        self.assertEqual([message for message in messages if 'added index' in message], [])
        self.assertEqual(len([record for record in records if record.levelname == 'WARNING'
                              and 'not enough nodes' in record.getMessage()]), 2 * len(DOTTED_NAMES))


class TestDumpPathSafetyIssue263(RunTestCase):

    INDEXES = [{'v': 2, 'key': {'_id': 1}, 'name': '_id_'}]

    def setUp(self):
        super(TestDumpPathSafetyIssue263, self).setUp()
        self.root = self.make_temp_dir()
        self.dump_dir = os.path.join(self.root, 'dump')
        os.mkdir(self.dump_dir)

    def dump(self, collections, folders=(), **arg_overrides):
        for folder in folders:
            os.makedirs(os.path.join(self.dump_dir, folder))
        stub = ServerStub({db: {name: self.INDEXES for name in names} for db, names in collections.items()})
        with stub.patched() as client:
            return self.run_tool(client, dump_indexes=True, **arg_overrides)

    def entries(self):
        return sorted(os.path.relpath(os.path.join(dirpath, name), self.root)
                      for dirpath, dirnames, filenames in os.walk(self.root)
                      for name in dirnames + filenames)

    @staticmethod
    def errors(records):
        return [record.getMessage() for record in records if record.levelname == 'ERROR']

    def test_dump_refuses_a_collection_name_that_leaves_the_database_folder(self):
        exit_code, records = self.dump({'app': ['ok', 'x/../../escape']}, folders=['app/x'])

        self.assertEqual(exit_code, 1)
        self.assertEqual(self.entries(), ['dump', 'dump/app', 'dump/app/ok.metadata.json', 'dump/app/x'])
        self.assertEqual(len(self.errors(records)), 1)
        self.assertIn("collection 'x/../../escape' in database 'app'", self.errors(records)[0])

    def test_dump_refuses_an_absolute_collection_name(self):
        exit_code, records = self.dump({'app': ['ok', os.path.join(self.root, 'escape')]})

        self.assertEqual(exit_code, 1)
        self.assertEqual(self.entries(), ['dump', 'dump/app', 'dump/app/ok.metadata.json'])
        self.assertEqual(len(self.errors(records)), 1)

    def test_dump_refuses_a_collection_name_with_a_folder(self):
        exit_code, records = self.dump({'app': ['a/b']})

        self.assertEqual(exit_code, 1)
        self.assertEqual(self.entries(), ['dump', 'dump/app'])
        self.assertEqual(len(self.errors(records)), 1)
        self.assertIn("collection 'a/b' in database 'app'", self.errors(records)[0])

    def test_dump_refuses_a_database_name_that_leaves_the_output_folder(self):
        exit_code, records = self.dump({'x/../../escape': ['ok']})

        self.assertEqual(exit_code, 1)
        self.assertEqual(self.entries(), ['dump'])
        self.assertEqual(len(self.errors(records)), 1)
        self.assertIn("database 'x/../../escape'", self.errors(records)[0])

    def test_dry_run_refuses_before_printing(self):
        exit_code, records = self.dump({'app': ['x/../../escape']}, dry_run=True)

        self.assertEqual(exit_code, 1)
        self.assertEqual(self.entries(), ['dump'])
        self.assertEqual([record.getMessage() for record in records
                          if 'escape' in record.getMessage() and record.levelname != 'ERROR'], [])
        self.assertEqual(len(self.errors(records)), 1)
        self.assertIn("collection 'x/../../escape' in database 'app'", self.errors(records)[0])

    def test_dump_refuses_a_collection_name_with_a_separator_that_stays_inside(self):
        os.makedirs(os.path.join(self.dump_dir, 'app', 'x'))
        existing = os.path.join(self.dump_dir, 'app', 'y.metadata.json')
        with open(existing, 'w') as handle:
            handle.write('{"indexes": [], "options": {}}')

        exit_code, records = self.dump({'app': ['x/../y']})

        self.assertEqual(exit_code, 1)
        with open(existing) as handle:
            self.assertEqual(handle.read(), '{"indexes": [], "options": {}}')
        self.assertEqual(self.entries(), ['dump', 'dump/app', 'dump/app/x', 'dump/app/y.metadata.json'])
        self.assertEqual(len(self.errors(records)), 1)
        self.assertIn("collection 'x/../y' in database 'app'", self.errors(records)[0])
        self.assertIn("path part '/'", self.errors(records)[0])

    def test_dump_refuses_a_database_name_with_a_separator_that_stays_inside(self):
        exit_code, records = self.dump({'x/../app': ['ok']}, folders=['x'])

        self.assertEqual(exit_code, 1)
        self.assertEqual(self.entries(), ['dump', 'dump/x'])
        self.assertEqual(len(self.errors(records)), 1)
        self.assertIn("database 'x/../app'", self.errors(records)[0])
        self.assertIn("path part '/'", self.errors(records)[0])

    def test_dump_refuses_the_alternate_separator(self):
        with mock.patch.object(os, 'altsep', '\\'):
            exit_code, records = self.dump({'app': ['ok', 'a\\b']})

        self.assertEqual(exit_code, 1)
        self.assertEqual(self.entries(), ['dump', 'dump/app', 'dump/app/ok.metadata.json'])
        self.assertEqual(len(self.errors(records)), 1)
        self.assertIn("collection 'a\\\\b' in database 'app'", self.errors(records)[0])

    def test_dump_refuses_a_collection_name_with_a_drive(self):
        with mock.patch.object(os.path, 'splitdrive', ntpath.splitdrive):
            exit_code, records = self.dump({'app': ['ok', 'C:x']})

        self.assertEqual(exit_code, 1)
        self.assertEqual(self.entries(), ['dump', 'dump/app', 'dump/app/ok.metadata.json'])
        self.assertEqual(len(self.errors(records)), 1)
        self.assertIn("collection 'C:x' in database 'app'", self.errors(records)[0])
        self.assertIn("path part 'C:'", self.errors(records)[0])

    def test_dump_refuses_a_database_name_with_a_drive(self):
        with mock.patch.object(os.path, 'splitdrive', ntpath.splitdrive):
            exit_code, records = self.dump({'C:app': ['ok']})

        self.assertEqual(exit_code, 1)
        self.assertEqual(self.entries(), ['dump'])
        self.assertEqual(len(self.errors(records)), 1)
        self.assertIn("database 'C:app'", self.errors(records)[0])
        self.assertIn("path part 'C:'", self.errors(records)[0])

    def test_dump_refuses_a_database_name_that_is_the_output_folder(self):
        exit_code, records = self.dump({'.': ['ok']})

        self.assertEqual(exit_code, 1)
        self.assertEqual(self.entries(), ['dump'])
        self.assertEqual(len(self.errors(records)), 1)
        self.assertIn("database '.'", self.errors(records)[0])
        self.assertIn('is not directly inside the output folder', self.errors(records)[0])

    def test_dump_refuses_a_database_name_that_is_the_parent_folder(self):
        exit_code, records = self.dump({'..': ['ok']})

        self.assertEqual(exit_code, 1)
        self.assertEqual(self.entries(), ['dump'])
        self.assertEqual(len(self.errors(records)), 1)
        self.assertIn("database '..'", self.errors(records)[0])
        self.assertIn('is not directly inside the output folder', self.errors(records)[0])

    def test_dump_keeps_names_that_stay_in_the_database_folder(self):
        exit_code, records = self.dump({'app': ['events.', '.lead', 'ok', 'x..y']})

        self.assertEqual(exit_code, 0)
        self.assertEqual(self.errors(records), [])
        self.assertEqual(self.entries(), ['dump', 'dump/app', 'dump/app/.lead.metadata.json',
                                          'dump/app/events..metadata.json',
                                          'dump/app/ok.metadata.json', 'dump/app/x..y.metadata.json'])
        metadata = self.make_tool().get_metadata(self.dump_dir)
        self.assertEqual(sorted(metadata['app']), ['.lead', 'events.', 'ok', 'x..y'])


if __name__ == '__main__':
    unittest.main()
