import bz2
import contextlib
import csv
import glob
import importlib.util
import io
import json
import os
import sys
import tempfile
import unittest
from unittest import mock

import lz4.block
import zstandard as zstd

SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'compression-review.py')
spec = importlib.util.spec_from_file_location('compression_review', SCRIPT)
compression_review = importlib.util.module_from_spec(spec)
spec.loader.exec_module(compression_review)

BASE_COLUMNS = ['dbName', 'collName', 'numDocs', 'avgDocSize', 'sizeGB', 'storageGB', 'existingCompRatio',
                'compEnabled', 'minSample', 'maxSample', 'avgSample', 'minComp', 'maxComp', 'avgComp',
                'projectedCompRatio', 'exceptions', 'compTime(ms)']


def make_docs(count, payload_len, start=0):
    return [{'_id': start + i, 'payload': 'a' * payload_len} for i in range(count)]


def json_len(doc):
    return len(json.dumps(doc, default=str))


class FakeCollection:
    def __init__(self, docs):
        self.docs = docs

    def aggregate(self, pipeline, allowDiskUse=False):
        return iter(list(self.docs[:pipeline[0]['$sample']['size']]))


class FakeDatabase:
    def __init__(self, collections):
        self.collections = collections

    def list_collections(self):
        return [{'name': name, 'type': 'collection'} for name in self.collections]

    def command(self, name, collName):
        docs = self.collections[collName]
        total = sum(json_len(d) for d in docs)
        return {'count': len(docs), 'size': total, 'storageSize': total, 'avgObjSize': total // len(docs)}

    def __getitem__(self, collName):
        return FakeCollection(self.collections[collName])


class FakeAdmin:
    def command(self, name, **kwargs):
        return {'databases': [{'name': 'testdb'}]}


class FakeClient:
    def __init__(self, collections):
        self.admin = FakeAdmin()
        self.database = FakeDatabase(collections)

    def __getitem__(self, name):
        return self.database

    def close(self):
        pass


def run_review(collections, compressor, threshold=None):
    appConfig = {'uri': 'mongodb://fake', 'serverAlias': 'test', 'sampleSize': 1000, 'compressor': compressor,
                 'dictionarySampleSize': 100, 'dictionarySize': 4096, 'threshold': threshold}
    cwd = os.getcwd()
    with tempfile.TemporaryDirectory() as tmp:
        os.chdir(tmp)
        try:
            with mock.patch.object(compression_review.pymongo, 'MongoClient', lambda *a, **k: FakeClient(collections)):
                with contextlib.redirect_stdout(io.StringIO()):
                    compression_review.getData(appConfig)
            with open(glob.glob('*-compression-review.csv')[0]) as f:
                lines = f.readlines()
        finally:
            os.chdir(cwd)
    header_idx = next(i for i, line in enumerate(lines) if line.startswith('dbName'))
    params = next(csv.DictReader(lines[:2]))
    rows = {row['collName']: row for row in csv.DictReader(lines[header_idx:])}
    return params, rows


class TestThreshold(unittest.TestCase):
    def test_lz4_documents_at_or_below_threshold_give_no_gain(self):
        docs = make_docs(10, 500)
        size = json_len(docs[0])
        self.assertLessEqual(size, 2032)
        _, rows = run_review({'small': docs}, 'lz4-fast')
        row = rows['small']
        self.assertEqual(row['exceptions'], '0')
        self.assertEqual(int(row['avgComp']), size)
        self.assertEqual(int(row['minComp']), size)
        self.assertEqual(int(row['maxComp']), size)
        self.assertEqual(float(row['projectedCompRatio']), 1.0)
        self.assertEqual(float(row['pctAboveThreshold']), 0.0)

    def test_lz4_document_exactly_at_threshold_stays_uncompressed(self):
        docs = make_docs(1, 2032 - json_len(make_docs(1, 0)[0]))
        self.assertEqual(json_len(docs[0]), 2032)
        _, rows = run_review({'edge': docs}, 'lz4-fast')
        self.assertEqual(int(rows['edge']['avgComp']), 2032)
        self.assertEqual(float(rows['edge']['pctAboveThreshold']), 0.0)

    def test_lz4_documents_above_threshold_count_compressed(self):
        docs = make_docs(10, 5000)
        size = json_len(docs[0])
        self.assertGreater(size, 2032)
        compressed = len(lz4.block.compress(json.dumps(docs[0]).encode(), mode='fast', acceleration=1))
        _, rows = run_review({'large': docs}, 'lz4-fast')
        row = rows['large']
        self.assertEqual(int(row['avgComp']), compressed)
        self.assertLess(int(row['avgComp']), size)
        self.assertGreater(float(row['projectedCompRatio']), 1.0)
        self.assertEqual(float(row['pctAboveThreshold']), 100.0)

    def test_lz4_mixed_collection(self):
        small = make_docs(3, 500)
        large = make_docs(1, 5000, start=3)
        small_size = json_len(small[0])
        large_comp = len(lz4.block.compress(json.dumps(large[0]).encode(), mode='fast', acceleration=1))
        _, rows = run_review({'mixed': small + large}, 'lz4-fast')
        row = rows['mixed']
        self.assertEqual(int(row['minComp']), large_comp)
        self.assertEqual(int(row['maxComp']), small_size)
        self.assertEqual(int(row['avgComp']), int((3 * small_size + large_comp) / 4))
        self.assertEqual(float(row['pctAboveThreshold']), 25.0)

    def test_zstd_default_threshold_128(self):
        small = make_docs(4, 50)
        large = make_docs(4, 400, start=4)
        self.assertLessEqual(json_len(small[0]), 128)
        self.assertGreater(json_len(large[0]), 128)
        large_comp = len(zstd.ZstdCompressor(level=3).compress(json.dumps(large[0]).encode()))
        params, rows = run_review({'z': small + large}, 'zstd-3-dict')
        row = rows['z']
        self.assertEqual(params['threshold'], '128')
        self.assertEqual(int(row['avgComp']), int((4 * json_len(small[0]) + 4 * large_comp) / 8))
        self.assertEqual(float(row['pctAboveThreshold']), 50.0)

    def test_bz2_keeps_base_behavior(self):
        docs = make_docs(10, 500)
        compressed = len(bz2.compress(json.dumps(docs[0]).encode(), compresslevel=1))
        _, rows = run_review({'b': docs}, 'bz2-1')
        row = rows['b']
        self.assertEqual(int(row['avgComp']), compressed)
        self.assertEqual(int(row['minComp']), compressed)
        self.assertEqual(int(row['maxComp']), compressed)
        self.assertAlmostEqual(float(row['projectedCompRatio']), json_len(docs[0]) / compressed, places=3)

    def test_bz2_has_no_threshold(self):
        params, rows = run_review({'b': make_docs(10, 500)}, 'bz2-1')
        self.assertEqual(params['threshold'], 'none')
        self.assertEqual(float(rows['b']['pctAboveThreshold']), 100.0)

    def test_default_threshold_per_compressor(self):
        expected = {'lz4-fast': '2032', 'lz4-high': '2032', 'lz4-fast-dict': '2032', 'lz4-high-dict': '2032',
                    'zstd-1': '128', 'zstd-3': '128', 'zstd-5': '128', 'zstd-1-dict': '128', 'zstd-3-dict': '128',
                    'zstd-5-dict': '128', 'bz2-1': 'none', 'lzma-0': 'none', 'zlib-1': 'none'}
        for compressor, value in expected.items():
            with self.subTest(compressor=compressor):
                params, rows = run_review({'c': make_docs(5, 500)}, compressor)
                self.assertEqual(params['compressor'], compressor)
                self.assertEqual(params['threshold'], value)
                self.assertEqual(rows['c']['exceptions'], '0')

    def test_explicit_threshold_applies_to_compressor_in_use(self):
        docs = make_docs(10, 500)
        lz4_comp = len(lz4.block.compress(json.dumps(docs[0]).encode(), mode='fast', acceleration=1))
        params, rows = run_review({'s': docs}, 'lz4-fast', threshold=0)
        self.assertEqual(params['threshold'], '0')
        self.assertEqual(int(rows['s']['avgComp']), lz4_comp)
        self.assertEqual(float(rows['s']['pctAboveThreshold']), 100.0)
        params, rows = run_review({'s': docs}, 'bz2-1', threshold=10000)
        self.assertEqual(params['threshold'], '10000')
        self.assertEqual(int(rows['s']['avgComp']), json_len(docs[0]))
        self.assertEqual(float(rows['s']['pctAboveThreshold']), 0.0)

    def test_csv_keeps_every_base_column(self):
        params, rows = run_review({'s': make_docs(3, 500)}, 'zstd-3-dict')
        columns = list(rows['s'].keys())
        self.assertEqual(columns[:len(BASE_COLUMNS)], BASE_COLUMNS)
        self.assertIn('pctAboveThreshold', columns)
        self.assertEqual(list(params.keys())[:4], ['compressor', 'docsSampled', 'dictDocsSampled', 'dictBytes'])

    def test_threshold_option_parsing(self):
        calls = []
        base_argv = ['compression-review.py', '--uri', 'mongodb://fake', '--server-alias', 'test', '--compressor', 'lz4-fast']
        with mock.patch.object(compression_review, 'getData', lambda appConfig: calls.append(dict(appConfig))):
            with mock.patch.object(sys, 'argv', base_argv + ['--threshold', '500']):
                compression_review.main()
            with mock.patch.object(sys, 'argv', base_argv):
                compression_review.main()
            with mock.patch.object(sys, 'argv', base_argv + ['--threshold', '-1']):
                with contextlib.redirect_stderr(io.StringIO()) as err:
                    with self.assertRaises(SystemExit) as raised:
                        compression_review.main()
        self.assertEqual(raised.exception.code, 2)
        self.assertIn('--threshold must be 0 or greater', err.getvalue())
        self.assertEqual([c['threshold'] for c in calls], [500, None])


if __name__ == '__main__':
    unittest.main()
