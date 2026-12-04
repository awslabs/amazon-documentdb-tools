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

Tests for reading mongodump-style metadata: _find_metadata_files, _get_metadata_from_file
and get_metadata.
"""

import datetime
import json
import os
import unittest
from collections import OrderedDict

from bson import json_util

from .helpers import ID_INDEX, IndexToolTestCase, fixture_path, write_metadata


class TestFindMetadataFiles(IndexToolTestCase):

    def setUp(self):
        super(TestFindMetadataFiles, self).setUp()
        self.tool = self.make_tool()

    def test_recurses_and_skips_system_and_non_metadata_files(self):
        root = self.make_temp_dir()
        wanted = [
            write_metadata(root, 'db1', 'coll', [ID_INDEX]),
            write_metadata(os.path.join(root, 'nested', 'deeper'), 'db2', 'coll', [ID_INDEX]),
        ]
        for skipped in ['system.indexes', 'system.profile', 'system.users', 'system.views']:
            write_metadata(root, 'db1', skipped, [ID_INDEX])
        for name in ['coll.bson', 'notes.txt', 'coll.metadata.json.bak']:
            open(os.path.join(root, 'db1', name), 'w').close()

        found = self.tool._find_metadata_files(root)

        self.assertEqual(sorted(found), sorted(wanted))


class TestGetMetadataFromFile(IndexToolTestCase):

    def setUp(self):
        super(TestGetMetadataFromFile, self).setUp()
        self.tool = self.make_tool()

    def test_namespace_taken_from_ns_field(self):
        root = self.make_temp_dir()
        path = write_metadata(root, 'some_dir', 'file_name', [
            {'key': {'_id': 1}, 'name': '_id_', 'ns': 'real_db.real_coll'},
        ])

        db_name, collection_name, _ = self.tool._get_metadata_from_file(path)

        self.assertEqual((db_name, collection_name), ('real_db', 'real_coll'))

    def test_dotted_collection_name_from_ns_field(self):
        root = self.make_temp_dir()
        path = write_metadata(root, 'db', 'a.b.c', [ID_INDEX])

        db_name, collection_name, _ = self.tool._get_metadata_from_file(path)

        self.assertEqual((db_name, collection_name), ('db', 'a.b.c'))

    def test_namespace_from_path_when_ns_missing(self):
        """MongoDB 4.4+ no longer includes "ns" in index definitions."""
        root = self.make_temp_dir()
        path = write_metadata(root, 'path_db', 'my.dotted.coll', [ID_INDEX], include_ns=False)

        db_name, collection_name, _ = self.tool._get_metadata_from_file(path)

        self.assertEqual((db_name, collection_name), ('path_db', 'my.dotted.coll'))

    def test_collection_metadata_shape(self):
        root = self.make_temp_dir()
        path = write_metadata(root, 'db', 'coll', [
            ID_INDEX,
            {'key': {'z': 1, 'a': -1}, 'name': 'z_1_a_-1', 'unique': True},
            {'key': {'b': 1}, 'name': 'b_1'},
        ], options={'validationLevel': 'strict'})

        _, _, collection_metadata = self.tool._get_metadata_from_file(path)

        self.assertEqual(collection_metadata['filepath'], path)
        self.assertEqual(collection_metadata['options'], {'validationLevel': 'strict'})
        indexes = collection_metadata['indexes']
        self.assertEqual(list(indexes), ['_id_', 'z_1_a_-1', 'b_1'])
        self.assertNotIn('name', indexes['z_1_a_-1'], "name becomes the dict key and is removed")
        self.assertEqual(list(indexes['z_1_a_-1']['key']), ['z', 'a'], "key order must be preserved")
        self.assertTrue(indexes['z_1_a_-1']['unique'])

    def test_canonical_extended_json_from_mongodump(self):
        """mongodump 100.x writes canonical extended JSON and extra top-level fields."""
        root = self.make_temp_dir()
        os.makedirs(os.path.join(root, 'db'))
        path = os.path.join(root, 'db', 'coll.metadata.json')
        with open(path, 'wt') as metadata_file:
            json.dump({
                'indexes': [
                    {'v': {'$numberInt': '2'}, 'key': {'_id': {'$numberInt': '1'}}, 'name': '_id_'},
                    {'v': {'$numberInt': '2'}, 'key': {'a': {'$numberInt': '-1'}}, 'name': 'a_-1'},
                ],
                'uuid': '0123456789abcdef0123456789abcdef',
                'collectionName': 'coll',
                'type': 'collection',
            }, metadata_file)

        db_name, collection_name, collection_metadata = self.tool._get_metadata_from_file(path)

        self.assertEqual((db_name, collection_name), ('db', 'coll'))
        self.assertEqual(list(collection_metadata['indexes']), ['_id_', 'a_-1'])
        self.assertNotIn('options', collection_metadata)
        index = collection_metadata['indexes']['a_-1']
        self.assertEqual(index['key'], {'a': -1})
        self.assertIs(type(index['key']['a']), int, "extended JSON is decoded to native types")
        self.assertIs(type(index['v']), int)

    def test_dump_indexes_output_round_trips(self):
        """--dump-indexes writes with bson.json_util.dumps; loading must give the values back."""
        root = self.make_temp_dir()
        os.makedirs(os.path.join(root, 'db'))
        path = os.path.join(root, 'db', 'coll.metadata.json')
        index = OrderedDict([('v', 2), ('key', OrderedDict([('z', 1), ('a', -1)])), ('name', 'z_a'),
                             ('ns', 'db.coll'), ('expireAfterSeconds', 60),
                             ('partialFilterExpression', {'d': {'$gt': datetime.datetime(2020, 1, 2)}})])
        with open(path, 'wt') as metadata_file:
            metadata_file.write(json_util.dumps({'options': {}, 'indexes': [index]}, separators=(',', ':')))

        _, _, collection_metadata = self.tool._get_metadata_from_file(path)

        loaded = collection_metadata['indexes']['z_a']
        self.assertEqual(list(loaded['key'].items()), [('z', 1), ('a', -1)])
        self.assertEqual(loaded['expireAfterSeconds'], 60)
        self.assertEqual(loaded['partialFilterExpression']['d']['$gt'].replace(tzinfo=None),
                         datetime.datetime(2020, 1, 2))

    def write_raw(self, document):
        root = self.make_temp_dir()
        os.makedirs(os.path.join(root, 'db'))
        path = os.path.join(root, 'db', 'v.metadata.json')
        with open(path, 'wt') as metadata_file:
            json.dump(document, metadata_file)
        return path

    def test_views_are_skipped(self):
        """
        Views have no indexes. mongodump 100.x marks them with "type": "view"; older versions only
        have options.viewOn. Either way the file is skipped (None) rather than loaded.
        """
        for label, document in [
                ('mongodump 100.x', {'options': {'viewOn': 'coll', 'pipeline': []}, 'indexes': [],
                                     'collectionName': 'v', 'type': 'view'}),
                ('older mongodump', {'options': {'viewOn': 'coll', 'pipeline': []}, 'indexes': []}),
                ('type only', {'indexes': [], 'type': 'view'}),
        ]:
            with self.subTest(label):
                self.assertIsNone(self.tool._get_metadata_from_file(self.write_raw(document)))

    def test_collection_without_indexes_is_not_a_view(self):
        """A non-view with an empty index list still loads, with an empty index dict."""
        path = self.write_raw({'options': {}, 'indexes': [], 'type': 'collection'})

        db_name, collection_name, collection_metadata = self.tool._get_metadata_from_file(path)

        self.assertEqual((db_name, collection_name), ('db', 'v'))
        self.assertEqual(collection_metadata['indexes'], {})


class TestGetMetadata(IndexToolTestCase):

    def setUp(self):
        super(TestGetMetadata, self).setUp()
        self.tool = self.make_tool()

    def test_multiple_databases_and_collections(self):
        root = self.make_temp_dir()
        write_metadata(root, 'db1', 'a', [ID_INDEX])
        write_metadata(root, 'db1', 'b', [ID_INDEX])
        write_metadata(root, 'db2', 'c', [ID_INDEX], include_ns=False)

        metadata = self.tool.get_metadata(root)

        self.assertEqual({db: sorted(metadata[db]) for db in metadata},
                         {'db1': ['a', 'b'], 'db2': ['c']})

    def test_real_mongodump_output(self):
        """
        fixtures/metadata/mongodump_100 is unmodified mongodump 100.20.1 output from MongoDB 8.0:
        canonical extended JSON throughout, plus a view (skipped) and a collection with only _id_.
        """
        metadata = self.tool.get_metadata(fixture_path('mongodump_100'))

        self.assertEqual(sorted(metadata['app']), ['empty', 'users'])
        self.assertEqual(list(metadata['app']['empty']['indexes']), ['_id_'])
        users = metadata['app']['users']['indexes']
        self.assertEqual(list(users), ['_id_', 'email_1', 'created_1', 'n_1', 'a_1_b_-1',
                                       'title_text_body_text', 'z_2'])
        self.assertEqual(users['a_1_b_-1']['key'], {'a': 1, 'b': -1})
        self.assertEqual(users['created_1']['expireAfterSeconds'], 3600)
        self.assertEqual(users['n_1']['partialFilterExpression'], {'n': {'$gt': 5}})

    def test_existing_fixtures_load(self):
        for name in ['capped_collection', 'geo_index', 'storage_engine', 'wildcard_index']:
            with self.subTest(fixture=name):
                metadata = self.tool.get_metadata(fixture_path(name))
                self.assertEqual(list(metadata), ['foo_db'])
                self.assertEqual(list(metadata['foo_db']), ['foo_col'])
                self.assertIn('_id_', metadata['foo_db']['foo_col']['indexes'])

    def test_no_metadata_files_exits(self):
        root = self.make_temp_dir()
        with self.assertLogs(level='ERROR') as logs, self.assertRaises(SystemExit) as exit_:
            self.tool.get_metadata(root)
        self.assertEqual(exit_.exception.code, 1)
        self.assertIn('No metadata files found', '\n'.join(logs.output))

    def test_malformed_file_exits(self):
        root = self.make_temp_dir()
        os.makedirs(os.path.join(root, 'db'))
        with open(os.path.join(root, 'db', 'coll.metadata.json'), 'wt') as metadata_file:
            metadata_file.write('{not json')
        with self.assertLogs(level='ERROR') as logs, self.assertRaises(SystemExit) as exit_:
            self.tool.get_metadata(root)
        self.assertEqual(exit_.exception.code, 1)
        self.assertIn('Failed to discover dump indexes', '\n'.join(logs.output))


if __name__ == '__main__':
    unittest.main()
