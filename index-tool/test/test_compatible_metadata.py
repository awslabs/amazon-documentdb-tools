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

Tests for DocumentDbIndexTool._get_compatible_metadata, the filter used by
--restore-indexes --skip-incompatible and by --show-compatible.

Regression coverage for https://github.com/awslabs/amazon-documentdb-tools/issues/244:
the function used to return its (shallow-copied) input, so database-level exclusions were
lost and collection/index exclusions mutated the caller's metadata.
"""

import copy
import unittest

from .helpers import ID_INDEX, IndexToolTestCase, fixture_path, write_metadata

EXCEEDED_LIMITS = 'exceeded_limits'
INDEXES = 'indexes'
TOO_LONG_DB = 'd' * 64  # DocumentDbLimits.DATABASE_NAME_MAX_LENGTH is 63


class TestGetCompatibleMetadata(IndexToolTestCase):

    def setUp(self):
        super(TestGetCompatibleMetadata, self).setUp()
        self.tool = self.make_tool()

    def filter(self, metadata):
        """Run find_compatibility_issues + _get_compatible_metadata the way run() does."""
        issues = self.tool.find_compatibility_issues(metadata)
        return issues, self.tool._get_compatible_metadata(metadata, issues)

    # --- issue #244: database-level exclusion --------------------------------------------

    def test_database_level_exclusion_issue_244_reproduction(self):
        """The exact reproduction from issue #244."""
        metadata = {
            TOO_LONG_DB: {'coll': {INDEXES: {'idx_a': {}}}},
            'fine_db': {'coll': {INDEXES: {'idx_b': {}, 'idx_c': {}}}},
        }
        issues = {
            TOO_LONG_DB: {EXCEEDED_LIMITS: {'Database name greater than 63 characters': TOO_LONG_DB}},
            'fine_db': {'coll': {'idx_c': {EXCEEDED_LIMITS: {'too many keys': 33}}}},
        }

        result = self.tool._get_compatible_metadata(metadata, issues)

        self.assertNotIn(TOO_LONG_DB, result)
        self.assertNotIn('idx_c', result['fine_db']['coll'][INDEXES])
        self.assertIn('idx_b', result['fine_db']['coll'][INDEXES])
        self.assertIsNot(result, metadata)

    def test_database_name_over_limit_is_excluded_from_loaded_metadata(self):
        root = self.make_temp_dir()
        write_metadata(root, TOO_LONG_DB, 'coll', [ID_INDEX, {'key': {'a': 1}, 'name': 'a_1'}])
        write_metadata(root, 'fine_db', 'coll', [ID_INDEX, {'key': {'b': 1}, 'name': 'b_1'}])
        metadata = self.tool.get_metadata(root)

        issues, result = self.filter(metadata)

        self.assertIn(EXCEEDED_LIMITS, issues[TOO_LONG_DB])
        self.assertEqual(sorted(result), ['fine_db'])
        self.assertEqual(list(result['fine_db']['coll'][INDEXES]), ['_id_', 'b_1'])

    def test_database_name_at_limit_is_kept(self):
        """63 characters is allowed; only names longer than the limit are excluded."""
        root = self.make_temp_dir()
        at_limit = 'd' * 63
        write_metadata(root, at_limit, 'coll', [ID_INDEX])
        metadata = self.tool.get_metadata(root)

        issues, result = self.filter(metadata)

        self.assertEqual(issues, {})
        self.assertIn(at_limit, result)

    # --- collection-level exclusion --------------------------------------------------------

    def test_collection_with_unsupported_options_is_excluded(self):
        root = self.make_temp_dir()
        write_metadata(root, 'db', 'capped_coll', [ID_INDEX], options={'capped': True, 'size': 1024})
        write_metadata(root, 'db', 'normal_coll', [ID_INDEX])
        metadata = self.tool.get_metadata(root)

        _issues, result = self.filter(metadata)

        self.assertEqual(sorted(result['db']), ['normal_coll'])

    def test_collection_with_capped_false_is_kept(self):
        root = self.make_temp_dir()
        write_metadata(root, 'db', 'coll', [ID_INDEX], options={'capped': False})
        metadata = self.tool.get_metadata(root)

        issues, result = self.filter(metadata)

        self.assertEqual(issues, {})
        self.assertIn('coll', result['db'])

    def test_collection_exceeding_namespace_limit_is_excluded(self):
        root = self.make_temp_dir()
        long_collection = 'c' * 120  # "db." + 120 = 123 > NAMESPACE_MAX_LENGTH (120)
        write_metadata(root, 'db', long_collection, [ID_INDEX])
        write_metadata(root, 'db', 'short', [ID_INDEX])
        metadata = self.tool.get_metadata(root)

        issues, result = self.filter(metadata)

        self.assertIn(EXCEEDED_LIMITS, issues['db'][long_collection])
        self.assertEqual(sorted(result['db']), ['short'])

    def test_collection_name_over_limit_is_excluded(self):
        """
        Built in memory: a 256-character collection file name would exceed the file system's
        255-byte file name limit.
        """
        long_collection = 'c' * 256
        metadata = {'db': {
            long_collection: {INDEXES: {'_id_': {'key': {'_id': 1}}}},
            'short': {INDEXES: {'_id_': {'key': {'_id': 1}}}},
        }}

        issues, result = self.filter(metadata)

        self.assertIn('Collection name greater than 255 characters',
                      issues['db'][long_collection][EXCEEDED_LIMITS])
        self.assertEqual(sorted(result['db']), ['short'])

    # --- index-level exclusion -------------------------------------------------------------

    def test_incompatible_indexes_are_excluded_and_siblings_kept(self):
        root = self.make_temp_dir()
        write_metadata(root, 'db', 'coll', [
            ID_INDEX,
            {'key': {'loc': '2d'}, 'name': 'loc_2d'},
            {'key': {'h': 'hashed'}, 'name': 'h_hashed'},
            {'key': {'a': 1}, 'name': 'a_1', 'storageEngine': {'wiredTiger': {}}},
            {'key': {'b': 1, 'c': -1}, 'name': 'b_1_c_-1'},
        ])
        metadata = self.tool.get_metadata(root)

        _issues, result = self.filter(metadata)

        self.assertEqual(list(result['db']['coll'][INDEXES]), ['_id_', 'b_1_c_-1'])

    def test_fixture_geo_index(self):
        metadata = self.tool.get_metadata(fixture_path('geo_index'))
        _issues, result = self.filter(metadata)
        self.assertEqual(list(result['foo_db']['foo_col'][INDEXES]), ['_id_'])

    def test_fixture_storage_engine(self):
        metadata = self.tool.get_metadata(fixture_path('storage_engine'))
        _issues, result = self.filter(metadata)
        self.assertEqual(list(result['foo_db']['foo_col'][INDEXES]), ['_id_'])

    def test_fixture_capped_collection(self):
        metadata = self.tool.get_metadata(fixture_path('capped_collection'))
        _issues, result = self.filter(metadata)
        self.assertNotIn('foo_col', result['foo_db'])

    # --- the caller's metadata must not be modified ------------------------------------------

    def test_caller_metadata_is_not_modified(self):
        """
        Before the fix, collection and index exclusions worked only because a shallow copy
        shared nested dicts with the caller, so they deleted entries from the caller's metadata.
        """
        root = self.make_temp_dir()
        write_metadata(root, TOO_LONG_DB, 'coll', [ID_INDEX])
        write_metadata(root, 'db', 'capped_coll', [ID_INDEX], options={'capped': True})
        write_metadata(root, 'db', 'coll', [ID_INDEX, {'key': {'loc': '2d'}, 'name': 'loc_2d'}])
        metadata = self.tool.get_metadata(root)
        snapshot = copy.deepcopy(metadata)

        _issues, result = self.filter(metadata)

        self.assertEqual(metadata, snapshot)
        self.assertIsNot(result, metadata)
        self.assertIsNot(result['db'], metadata['db'])
        self.assertIsNot(result['db']['coll'][INDEXES], metadata['db']['coll'][INDEXES])

    def test_repeated_calls_give_the_same_result(self):
        root = self.make_temp_dir()
        write_metadata(root, 'db', 'coll', [ID_INDEX, {'key': {'loc': '2d'}, 'name': 'loc_2d'}])
        metadata = self.tool.get_metadata(root)
        issues = self.tool.find_compatibility_issues(metadata)

        first = self.tool._get_compatible_metadata(metadata, issues)
        second = self.tool._get_compatible_metadata(metadata, issues)

        self.assertEqual(first, second)
        self.assertEqual(list(first['db']['coll'][INDEXES]), ['_id_'])

    def test_no_issues_returns_equal_copy(self):
        metadata = self.tool.get_metadata(fixture_path('wildcard_index'))
        issues = self.tool.find_compatibility_issues(metadata)

        result = self.tool._get_compatible_metadata(metadata, issues)

        self.assertEqual(issues, {})
        self.assertEqual(result, metadata)
        self.assertIsNot(result, metadata)

    def test_result_preserves_index_and_key_order(self):
        """Compound key order matters; the deep copy must keep OrderedDict ordering."""
        root = self.make_temp_dir()
        write_metadata(root, 'db', 'coll', [
            ID_INDEX,
            {'key': {'z': 1, 'a': -1, 'm': 1}, 'name': 'z_a_m'},
            {'key': {'b': 1}, 'name': 'b_1'},
        ])
        metadata = self.tool.get_metadata(root)

        _issues, result = self.filter(metadata)

        self.assertEqual(list(result['db']['coll'][INDEXES]), ['_id_', 'z_a_m', 'b_1'])
        self.assertEqual(list(result['db']['coll'][INDEXES]['z_a_m']['key']), ['z', 'a', 'm'])


if __name__ == '__main__':
    unittest.main()
