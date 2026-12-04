"""
Copyright <YEAR> Amazon.com, Inc. or its affiliates. All Rights Reserved.

  Licensed under the Apache License, Version 2.0 (the "License").
  You may not use this file except in compliance with the License.
  A copy of the License is located at

      http://www.apache.org/licenses/LICENSE-2.0

  or in the "license" file accompanying this file. This file is distributed
  on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
  express or implied. See the License for the specific language governing
  permissions and limitations under the License.
"""

import unittest

from .helpers import ID_INDEX, IndexToolTestCase, fixture_path, write_metadata

EXCEEDED_LIMITS = 'exceeded_limits'


class BaseTestCase(IndexToolTestCase):
    """
    base test case class that enables debug logs
    """

    def setUp(self):
        super(BaseTestCase, self).setUp()
        self.index_tool = self.make_tool(debug=True)


class TestCompatibilityIssues(BaseTestCase):
    """
    test case to check incompatible issues
    """

    def test_incompatible_collection(self):
        """
        tests unsupported collection types
        """
        metadata = self.index_tool.get_metadata(
            fixture_path('capped_collection'))
        compatibility_issues = self.index_tool.find_compatibility_issues(
            metadata)
        expected_compatibility_issues = {
            'foo_db': {
                'foo_col': {
                    'unsupported_collection_options': ['capped']
                }
            }
        }
        self.assertDictEqual(compatibility_issues, \
                            expected_compatibility_issues, \
                             "Compatibility issues should've matched")

    def test_incompatible_index_type(self):
        """
        tests unsupported index types
        """
        metadata = self.index_tool.get_metadata(
            fixture_path('geo_index'))
        compatibility_issues = self.index_tool.find_compatibility_issues(
            metadata)
        expected_compatibility_issues = {
            'foo_db': {
                'foo_col': {
                    'loc2_2d': {
                        'unsupported_index_types': '2d'
                    },
                    'myloc_2dsphere_category_-1_name_1': {
                        'unsupported_index_types': '2dsphere'
                    }
                }
            }
        }
        self.assertDictEqual(compatibility_issues, \
                             expected_compatibility_issues, \
                             "Compatibility issues should've matched")

    def test_incompatible_index_options(self):
        """
        tests unsupported index options
        """
        metadata = self.index_tool.get_metadata(
            fixture_path('storage_engine'))
        compatibility_issues = self.index_tool.find_compatibility_issues(
            metadata)
        expected_compatibility_issues = {
            'foo_db': {
                'foo_col': {
                    'engine_field_1': {
                        'unsupported_index_options': ['storageEngine']
                    }
                }
            }
        }
        self.assertDictEqual(compatibility_issues, \
                             expected_compatibility_issues, \
                             "Compatibility issues should've matched")

    def test_wildcard_indexes_compatible(self):
        """
        tests wildcard indexes ($**, path.$**, wildcardProjection) are not flagged
        """
        metadata = self.index_tool.get_metadata(
            fixture_path('wildcard_index'))
        compatibility_issues = self.index_tool.find_compatibility_issues(
            metadata)
        self.assertDictEqual(compatibility_issues, {},
                             "Wildcard indexes should be compatible")


class TestIndexChecks(IndexToolTestCase):
    """
    one index at a time through find_compatibility_issues, loaded from a metadata file
    """

    def setUp(self):
        super(TestIndexChecks, self).setUp()
        self.index_tool = self.make_tool()

    def issues_for(self, index, **arg_overrides):
        """Return the compatibility issues reported for a single index in db.coll."""
        tool = self.make_tool(**arg_overrides) if arg_overrides else self.index_tool
        root = self.make_temp_dir()
        write_metadata(root, 'db', 'coll', [ID_INDEX, index])
        issues = tool.find_compatibility_issues(tool.get_metadata(root))
        if not issues:
            return {}
        self.assertEqual(list(issues), ['db'])
        self.assertEqual(list(issues['db']), ['coll'])
        self.assertNotIn('_id_', issues['db']['coll'], "_id_ index should never be flagged")
        return issues['db']['coll'].get(index['name'], {})

    def test_plain_indexes_are_compatible(self):
        for index in [
                {'key': {'a': 1}, 'name': 'a_1'},
                {'key': {'a': -1}, 'name': 'a_-1'},
                {'key': {'a': 1.0}, 'name': 'a_float'},
                {'key': {'a': 1, 'b': -1}, 'name': 'compound', 'unique': True, 'sparse': True},
                {'key': {'a': 1}, 'name': 'ttl', 'expireAfterSeconds': 3600},
                {'key': {'a': 1}, 'name': 'partial', 'partialFilterExpression': {'a': {'$gt': 5}}},
        ]:
            with self.subTest(index=index['name']):
                self.assertEqual(self.issues_for(index), {})

    def test_unsupported_index_types(self):
        for index_type in ['2d', '2dsphere', 'geoHaystack', 'hashed']:
            with self.subTest(index_type=index_type):
                issues = self.issues_for({'key': {'f': index_type}, 'name': 'f_' + index_type})
                self.assertEqual(issues, {'unsupported_index_types': index_type})

    def test_unsupported_index_options(self):
        for option in ['storageEngine', 'dropDuplicates']:
            with self.subTest(option=option):
                issues = self.issues_for({'key': {'a': 1}, 'name': 'a_1', option: {}})
                self.assertEqual(issues, {'unsupported_index_options': [option]})

    def test_unsupported_sort_value(self):
        issues = self.issues_for({'key': {'a': 1, 'b': 2, 'c': -5}, 'name': 'abc'})
        self.assertEqual(issues, {'unsupported_index_sort_value': ['b:2', 'c:-5']})

    def test_unsupported_sort_value_in_extended_json(self):
        """mongodump writes {"$numberInt": "2"}; this used to slip past the check."""
        issues = self.issues_for({'key': {'a': {'$numberInt': '1'}, 'b': {'$numberInt': '2'}}, 'name': 'ab'})
        self.assertEqual(issues, {'unsupported_index_sort_value': ['b:2']})

    def test_unsupported_non_integer_sort_values(self):
        issues = self.issues_for({'key': {'a': 2.5, 'b': {'$numberDouble': '-3.0'}, 'c': -1.0}, 'name': 'abc'})
        self.assertEqual(issues, {'unsupported_index_sort_value': ['a:2.5', 'b:-3.0']})

    def test_compound_index_key_limit(self):
        at_limit = {'key': {'k{}'.format(i): 1 for i in range(32)}, 'name': 'at_limit'}
        self.assertEqual(self.issues_for(at_limit), {})

        over_limit = {'key': {'k{}'.format(i): 1 for i in range(33)}, 'name': 'over_limit'}
        self.assertEqual(self.issues_for(over_limit),
                         {EXCEEDED_LIMITS: {'Index contains more than 32 keys': 33}})

    def test_text_index_without_scalar_keys_is_compatible(self):
        index = {
            'key': {'_fts': 'text', '_ftsx': 1}, 'name': 'title_text', 'weights': {'title': 1},
            'default_language': 'english', 'language_override': 'language', 'textIndexVersion': 3,
        }
        self.assertEqual(self.issues_for(index), {})

    def test_text_index_with_scalar_keys_is_flagged(self):
        index = {
            'key': {'category': 1, '_fts': 'text', '_ftsx': 1}, 'name': 'category_1_title_text',
            'weights': {'title': 1}, 'textIndexVersion': 3,
        }
        self.assertEqual(self.issues_for(index),
                         {EXCEEDED_LIMITS: {'Text index contains non text keys': ['category']}})

    def test_collection_qualified_index_name_limit(self):
        # "coll$" + 250 = 255 characters, at the limit
        self.assertEqual(self.issues_for({'key': {'a': 1}, 'name': 'i' * 250}), {})

        long_name = 'i' * 251
        self.assertEqual(
            self.issues_for({'key': {'a': 1}, 'name': long_name}),
            {EXCEEDED_LIMITS: {'<collection>$<index> greater than 255 characters': 'coll$' + long_name}})

    def test_long_index_name_not_flagged_with_shorten_index_name(self):
        index = {'key': {'a': 1}, 'name': 'i' * 251}
        self.assertEqual(self.issues_for(index, shorten_index_name=True), {})

    def test_multiple_problems_on_one_index_are_all_reported(self):
        issues = self.issues_for({'key': {'loc': '2d', 'n': 3}, 'name': 'multi', 'storageEngine': {}})
        self.assertEqual(issues, {
            'unsupported_index_types': '2d',
            'unsupported_index_sort_value': ['n:3'],
            'unsupported_index_options': ['storageEngine'],
        })


class TestNamespaceChecks(IndexToolTestCase):
    """
    database, collection and namespace length limits
    """

    def setUp(self):
        super(TestNamespaceChecks, self).setUp()
        self.index_tool = self.make_tool()

    def test_database_name_limit(self):
        root = self.make_temp_dir()
        write_metadata(root, 'd' * 63, 'coll', [ID_INDEX])
        write_metadata(root, 'e' * 64, 'coll', [ID_INDEX])

        issues = self.index_tool.find_compatibility_issues(self.index_tool.get_metadata(root))

        self.assertEqual(issues, {
            'e' * 64: {EXCEEDED_LIMITS: {'Database name greater than 63 characters': 'e' * 64}}
        })

    def test_namespace_limit(self):
        root = self.make_temp_dir()
        write_metadata(root, 'db', 'c' * 117, [ID_INDEX])  # "db." + 117 = 120, at the limit
        write_metadata(root, 'db', 'x' * 118, [ID_INDEX])  # 121

        issues = self.index_tool.find_compatibility_issues(self.index_tool.get_metadata(root))

        self.assertEqual(issues, {'db': {'x' * 118: {EXCEEDED_LIMITS: {
            'Namespace greater than 120 characters': 'db.' + 'x' * 118}}}})

    def test_collection_name_limit(self):
        # in memory: a 256-character collection file name exceeds the file system's limit
        metadata = {'db': {'c' * 256: {'indexes': {'_id_': {'key': {'_id': 1}}}}}}

        issues = self.index_tool.find_compatibility_issues(metadata)

        self.assertEqual(issues['db']['c' * 256][EXCEEDED_LIMITS]['Collection name greater than 255 characters'],
                         'c' * 256)

    def test_fully_qualified_index_name_limit(self):
        # in memory: only reachable with a database name over its own limit
        db_name = 'd' * 130
        index_name = 'i' * 250
        metadata = {db_name: {'c': {'indexes': {index_name: {'key': {'a': 1}}}}}}

        issues = self.index_tool.find_compatibility_issues(metadata)

        self.assertIn('Database name greater than 63 characters', issues[db_name][EXCEEDED_LIMITS])
        self.assertEqual(
            issues[db_name]['c'][index_name][EXCEEDED_LIMITS],
            {'<db>.<collection>$<index> greater than 377 characters': '{}.c${}'.format(db_name, index_name)})


if __name__ == '__main__':
    unittest.main()
