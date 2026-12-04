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

Tests for DocumentDbIndexTool._restore_indexes: how index metadata is turned into
create_index(keys, **options) calls. A FakeConnection records the calls; no server is used.
"""

import datetime
import os
import unittest

from pymongo.errors import OperationFailure

from .helpers import FakeConnection, ID_INDEX, IndexToolTestCase, write_metadata

TEST_DIR = os.path.dirname(os.path.abspath(__file__))


class RestoreTestCase(IndexToolTestCase):

    def prepare(self, indexes, **arg_overrides):
        """
        Write db.coll metadata with the given indexes and load it. Returns (tool, metadata).
        Build the tool before entering assertLogs(): make_tool() replaces the root handlers.
        """
        tool = self.make_tool(**arg_overrides)
        root = self.make_temp_dir()
        write_metadata(root, 'db', 'coll', indexes, include_ns=False)
        return tool, tool.get_metadata(root)

    def restore(self, indexes, **arg_overrides):
        """prepare() then restore to a new FakeConnection, which is returned."""
        tool, metadata = self.prepare(indexes, **arg_overrides)
        connection = FakeConnection()
        tool._restore_indexes(connection, metadata)
        return connection

    def calls_by_name(self, connection):
        return {opts['name']: (keys, opts) for (_db, _coll, keys, opts) in connection.create_index_calls}


class TestRestoreKeysAndOptions(RestoreTestCase):

    def test_compound_key_order_is_preserved(self):
        """
        Compound index fields must be created in their original order, not sorted. (This
        replaces the old test1.bash / test1.expects script.)
        """
        tool = self.make_tool()
        connection = FakeConnection()
        tool._restore_indexes(connection, tool.get_metadata(os.path.join(TEST_DIR, 'test1')))

        self.assertEqual([(db, coll, keys) for (db, coll, keys, _opts) in connection.create_index_calls], [
            ('idxtest', 'tmc', [('_id', 1)]),
            ('idxtest', 'tmc', [('one', 1), ('two', 1)]),
            ('idxtest', 'tmc', [('five', 1), ('three', -1), ('four', 1)]),
            ('idxtest', 'tmc', [('five', 1), ('four', 1)]),
            ('idxtest', 'tmc', [('two', -1), ('one', 1), ('four', 1)]),
            ('idxtest', 'tmc', [('five', 1), ('three', -1), ('four', 1), ('one', 1), ('two', 1)]),
        ])

    def assert_int_directions(self, keys, expected):
        self.assertEqual(keys, expected)
        for _field, direction in keys:
            self.assertIs(type(direction), int)

    def test_float_directions_are_converted_to_int(self):
        connection = self.restore([{'key': {'a': 1.0, 'b': -1.0}, 'name': 'floats'}])
        self.assert_int_directions(self.calls_by_name(connection)['floats'][0], [('a', 1), ('b', -1)])

    def test_extended_json_directions_converted_when_loaded_from_file(self):
        """
        Canonical extended JSON (as written by mongodump 100.x) is decoded when the metadata file
        is loaded. This used to reach create_index unconverted because the old
        `type(...) is dict` checks never matched the OrderedDicts the loader produced.
        """
        connection = self.restore([
            {'key': {'c': {'$numberInt': '1'}, 'd': {'$numberInt': '-1'}}, 'name': 'number_int'},
            {'key': {'e': {'$numberDouble': '1.0'}, 'f': {'$numberDouble': '-1.0'}}, 'name': 'number_double'},
            {'key': {'g': {'$numberLong': '1'}}, 'name': 'number_long'},
        ])
        calls = self.calls_by_name(connection)

        self.assert_int_directions(calls['number_int'][0], [('c', 1), ('d', -1)])
        self.assert_int_directions(calls['number_double'][0], [('e', 1), ('f', -1)])
        self.assertEqual(calls['number_long'][0], [('g', 1)])

    def test_extended_json_options_are_decoded(self):
        """Options are decoded too: TTL, partial and text indexes from mongodump used to fail."""
        connection = self.restore([
            {'key': {'t': {'$numberInt': '1'}}, 'name': 'ttl', 'expireAfterSeconds': {'$numberInt': '3600'}},
            {'key': {'p': {'$numberInt': '1'}}, 'name': 'partial',
             'partialFilterExpression': {'p': {'$gt': {'$numberInt': '5'}}, 's': {'$type': 'string'},
                                         'd': {'$gte': {'$date': {'$numberLong': '0'}}}}},
            {'key': {'_fts': 'text', '_ftsx': {'$numberInt': '1'}}, 'name': 'title_text',
             'weights': {'title': {'$numberInt': '10'}}, 'textIndexVersion': {'$numberInt': '3'}},
        ])
        calls = self.calls_by_name(connection)

        self.assertEqual(calls['ttl'][1], {'name': 'ttl', 'expireAfterSeconds': 3600})
        partial = calls['partial'][1]['partialFilterExpression']
        self.assertEqual(partial['p'], {'$gt': 5})
        self.assertEqual(partial['s'], {'$type': 'string'}, "query operators must not be decoded")
        self.assertIsInstance(partial['d']['$gte'], datetime.datetime)
        self.assertEqual(partial['d']['$gte'].year, 1970)
        self.assertEqual(calls['title_text'], ([('title', 'text')], {'name': 'title_text', 'weights': {'title': 10}}))

    def test_index_options_are_passed_and_internal_fields_dropped(self):
        connection = self.restore([
            {'key': {'a': 1}, 'name': 'a_1', 'unique': True, 'sparse': True},
            {'key': {'t': 1}, 'name': 'ttl', 'expireAfterSeconds': 60},
            {'key': {'p': 1}, 'name': 'partial', 'partialFilterExpression': {'p': {'$exists': True}}},
            {'key': {'g': '2dsphere'}, 'name': 'geo', '2dsphereIndexVersion': 3},
        ])
        calls = self.calls_by_name(connection)

        self.assertEqual(calls['a_1'][1], {'name': 'a_1', 'unique': True, 'sparse': True})
        self.assertEqual(calls['ttl'][1], {'name': 'ttl', 'expireAfterSeconds': 60})
        self.assertEqual(calls['partial'][1],
                         {'name': 'partial', 'partialFilterExpression': {'p': {'$exists': True}}})
        self.assertEqual(calls['geo'], ([('g', '2dsphere')], {'name': 'geo'}))

    def test_text_index_keys_come_from_weights(self):
        connection = self.restore([{
            'key': {'_fts': 'text', '_ftsx': 1}, 'name': 'title_body_text',
            'weights': {'title': 10, 'body': 1}, 'default_language': 'english',
            'language_override': 'language', 'textIndexVersion': 3,
        }])
        keys, options = self.calls_by_name(connection)['title_body_text']

        self.assertEqual(keys, [('title', 'text'), ('body', 'text')])
        self.assertEqual(options, {'name': 'title_body_text', 'weights': {'title': 10, 'body': 1}})

    def test_vector_dotproduct_similarity_is_camel_cased(self):
        connection = self.restore([{
            'key': {'emb': 'vector'}, 'name': 'emb_vector',
            'vectorOptions': {'type': 'hnsw', 'dimensions': 3, 'similarity': 'dotproduct'},
        }])
        _keys, options = self.calls_by_name(connection)['emb_vector']

        self.assertEqual(options['vectorOptions'],
                         {'type': 'hnsw', 'dimensions': 3, 'similarity': 'dotProduct'})

    def test_vector_other_similarity_is_unchanged(self):
        connection = self.restore([{
            'key': {'emb': 'vector'}, 'name': 'emb_vector',
            'vectorOptions': {'type': 'hnsw', 'dimensions': 3, 'similarity': 'cosine'},
        }])
        _keys, options = self.calls_by_name(connection)['emb_vector']

        self.assertEqual(options['vectorOptions']['similarity'], 'cosine')

    def test_collation_version_is_dropped(self):
        """
        listIndexes reports the source's ICU collator version (e.g. "57.1"); DocumentDB 8.0 rejects a
        version it doesn't have, so the tool drops it and the target uses its own. Everything else in
        the collation is kept, in order. The caller's metadata is not changed.
        """
        collation = {'locale': 'en', 'caseLevel': False, 'strength': 2, 'version': '57.1'}
        tool, metadata = self.prepare([{'key': {'k': 1}, 'name': 'k_collation', 'collation': collation}])
        connection = FakeConnection()

        tool._restore_indexes(connection, metadata)

        options = self.calls_by_name(connection)['k_collation'][1]
        self.assertEqual(list(options['collation'].items()),
                         [('locale', 'en'), ('caseLevel', False), ('strength', 2)])
        self.assertEqual(metadata['db']['coll']['indexes']['k_collation']['collation']['version'], '57.1')

    def test_collation_without_version_is_unchanged(self):
        connection = self.restore([{'key': {'k': 1}, 'name': 'k_collation', 'collation': {'locale': 'fr', 'strength': 1}}])
        self.assertEqual(self.calls_by_name(connection)['k_collation'][1]['collation'], {'locale': 'fr', 'strength': 1})

    def test_long_index_name_is_shortened(self):
        long_name = 'i' * 300
        connection = self.restore([ID_INDEX, {'key': {'a': 1}, 'name': long_name}])
        names = [opts['name'] for (_db, _coll, _keys, opts) in connection.create_index_calls]

        self.assertEqual(names[0], '_id_')
        short_name = names[1]
        self.assertNotEqual(short_name, long_name)
        self.assertEqual(len('coll$' + short_name), 255)
        self.assertTrue(short_name.startswith('i' * 245))

    def test_index_name_at_limit_is_not_shortened(self):
        name = 'i' * 250  # "coll$" + 250 = 255
        connection = self.restore([{'key': {'a': 1}, 'name': name}])
        self.assertEqual([opts['name'] for (_d, _c, _k, opts) in connection.create_index_calls], [name])


class TestRestoreFlags(RestoreTestCase):

    def test_skip_id_indexes(self):
        tool, metadata = self.prepare([ID_INDEX, {'key': {'a': 1}, 'name': 'a_1'}], skip_id_indexes=True)
        connection = FakeConnection()
        with self.assertLogs(level='INFO') as logs:
            tool._restore_indexes(connection, metadata)

        self.assertEqual(connection.created(), {('db', 'coll', 'a_1')})
        self.assertIn('Skipping _id index creation on db.coll', '\n'.join(logs.output))

    def test_dry_run_does_not_use_the_connection(self):
        tool, metadata = self.prepare([ID_INDEX, {'key': {'a': 1, 'b': -1}, 'name': 'a_b'}], dry_run=True)

        with self.assertLogs(level='INFO') as logs:
            tool._restore_indexes(None, metadata)  # None: any use of the connection would raise

        messages = [record.getMessage() for record in logs.records]
        self.assertIn('(dry run) db.coll: would attempt to add index: _id_', messages)
        self.assertIn('(dry run) db.coll: would attempt to add index: a_b', messages)
        self.assertIn("  (dry run) index keys: [('a', 1), ('b', -1)]", messages)

    def test_dry_run_with_skip_id_indexes(self):
        tool, metadata = self.prepare([ID_INDEX], dry_run=True, skip_id_indexes=True)

        with self.assertLogs(level='INFO') as logs:
            tool._restore_indexes(None, metadata)

        messages = [record.getMessage() for record in logs.records]
        self.assertIn('(dry run) skipping _id index creation on db.coll', messages)
        self.assertFalse(any('would attempt to add index' in m for m in messages))


class TestRestoreFailures(RestoreTestCase):

    def failing_connection(self, failure):
        return FakeConnection(failures={'bad': failure})

    def test_failure_is_skipped_with_skip_incompatible(self):
        failure = OperationFailure('index not supported', code=67, details={'errmsg': 'index not supported'})
        connection = self.failing_connection(failure)

        tool, metadata = self.prepare([{'key': {'a': 1}, 'name': 'first'},
                                       {'key': {'b': 1}, 'name': 'bad'},
                                       {'key': {'c': 1}, 'name': 'after'}], skip_incompatible=True)

        with self.assertLogs(level='WARNING') as logs:
            tool._restore_indexes(connection, metadata)

        attempted = [opts['name'] for (_d, _c, _k, opts) in connection.create_index_calls]
        self.assertEqual(attempted, ['first', 'bad', 'after'], "restore continues after the failure")
        self.assertIn('skipping index bad because create_index failed', '\n'.join(logs.output))

    def test_failure_is_raised_without_skip_incompatible(self):
        failure = OperationFailure('index not supported', code=67, details={'errmsg': 'index not supported'})
        connection = self.failing_connection(failure)

        tool, metadata = self.prepare([{'key': {'a': 1}, 'name': 'bad'}, {'key': {'c': 1}, 'name': 'after'}])

        with self.assertRaises(OperationFailure):
            tool._restore_indexes(connection, metadata)

        attempted = [opts['name'] for (_d, _c, _k, opts) in connection.create_index_calls]
        self.assertEqual(attempted, ['bad'])

    def test_collection_limit_stops_even_with_skip_incompatible(self):
        message = 'Too many collections, maximum allowed 100000'
        failure = OperationFailure(message, code=100005, details={'errmsg': message})
        connection = self.failing_connection(failure)

        tool, metadata = self.prepare([{'key': {'a': 1}, 'name': 'bad'}, {'key': {'c': 1}, 'name': 'after'}],
                                      skip_incompatible=True)

        with self.assertLogs(level='ERROR') as logs, self.assertRaises(SystemExit) as exit_:
            tool._restore_indexes(connection, metadata)

        self.assertEqual(exit_.exception.code, 1)
        attempted = [opts['name'] for (_d, _c, _k, opts) in connection.create_index_calls]
        self.assertEqual(attempted, ['bad'])
        self.assertIn('exceeded the collection limit', '\n'.join(logs.output))


if __name__ == '__main__':
    unittest.main()
