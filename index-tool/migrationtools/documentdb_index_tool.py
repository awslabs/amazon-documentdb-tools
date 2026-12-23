#!/bin/env python
"""
  Copyright 2019 Amazon.com, Inc. or its affiliates. All Rights Reserved.
  
  Licensed under the Apache License, Version 2.0 (the "License").
  You may not use this file except in compliance with the License.
  A copy of the License is located at
  
      http://www.apache.org/licenses/LICENSE-2.0
  
  or in the "license" file accompanying this file. This file is distributed 
  on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either 
  express or implied. See the License for the specific language governing 
  permissions and limitations under the License.
"""

import argparse
import copy
import errno
import json
import logging
import os
import sys
import string
import random

from bson.json_util import JSONOptions, dumps, loads
from pymongo import MongoClient
from pymongo.errors import (ConnectionFailure, OperationFailure, ServerSelectionTimeoutError, WriteConcernError,
                            WTimeoutError)
from collections import OrderedDict

alphabet = string.ascii_lowercase + string.digits 

class AutovivifyDict(dict):
    """N depth defaultdict."""

    def __getitem__(self, item):
        try:
            return dict.__getitem__(self, item)
        except KeyError:
            value = self[item] = type(self)()
            return value


class DocumentDbLimits(object):
    """
    DocumentDB limits
    """

    def __init__(self):
        pass

    COLLECTION_QUALIFIED_INDEX_NAME_MAX_LENGTH = 255
    COLLECTION_NAME_MAX_LENGTH = 255
    COMPOUND_INDEX_MAX_KEYS = 32
    DATABASE_NAME_MAX_LENGTH = 63
    FULLY_QUALIFIED_INDEX_NAME_MAX_LENGTH = 377
    NAMESPACE_MAX_LENGTH = 120


class DocumentDbUnsupportedFeatures(object):
    """
    List of unsupported features in DocumentDB
    """

    def __init__(self):
        pass

    UNSUPPORTED_INDEX_TYPES = ['2d', '2dsphere', 'geoHaystack', 'hashed']
    UNSUPPORTED_INDEX_OPTIONS = ['storageEngine', 'dropDuplicates']
    UNSUPPORTED_COLLECTION_OPTIONS = ['capped']
    IGNORED_INDEX_OPTIONS = ['2dsphereIndexVersion','default_language','language_override','textIndexVersion']


class IndexToolConstants(object):
    """
    constants used in this tool
    """

    def __init__(self):
        pass

    DATABASES_TO_SKIP = ['admin', 'config', 'local', 'system']
    SYSTEM_OBJECTS_TO_SKIP = ['system.buckets','system.namespaces','system.indexes','system.profile','system.js','system.views']
    METADATA_FILES_TO_SKIP = ['system.indexes.metadata.json', 'system.profile.metadata.json', 'system.users.metadata.json', 'system.views.metadata.json']
    METADATA_FILE_SUFFIX_PATTERN = 'metadata.json'
    EXCEEDED_LIMITS = 'exceeded_limits'
    FILE_PATH = 'filepath'
    ID = '_id_'
    INDEXES = 'indexes'
    INDEX_DEFINITION = 'definition'
    INDEX_NAME = 'name'
    INDEX_VERSION = 'v'
    INDEX_KEY = 'key'
    INDEX_NAMESPACE = 'ns'
    NAMESPACE = 'ns'
    OPTIONS = 'options'
    UNSUPPORTED_INDEX_OPTIONS_KEY = 'unsupported_index_options'
    UNSUPPORTED_COLLECTION_OPTIONS_KEY = 'unsupported_collection_options'
    UNSUPPORTED_INDEX_TYPES_KEY = 'unsupported_index_types'
    UNSUPPORTED_INDEX_SORT_VALUE = 'unsupported_index_sort_value'


class DocumentDbIndexTool(IndexToolConstants):
    """
    Traverses a mongodump directory structure performs discovery and index restore functions.
    """

    def __init__(self, args):
        super(DocumentDbIndexTool, self).__init__()
        self.args = args

        log_level = logging.INFO

        if self.args.debug is True:
            log_level = logging.DEBUG

        root_logger = logging.getLogger()
        root_logger.setLevel(log_level)

        root_handler = logging.StreamHandler(sys.stdout)
        root_handler.setLevel(log_level)
        formatter = logging.Formatter('%(asctime)s: %(message)s')
        root_handler.setFormatter(formatter)
        root_logger.addHandler(root_handler)

    def _mkdir_p(self, filepath):
        try:
            os.makedirs(filepath)
        except OSError as ose:
            if ose.errno == errno.EEXIST and os.path.isdir(filepath):
                pass
            else:
                raise

    def _exit_if_path_part(self, name, message, *args):
        for part in (os.sep, os.altsep, os.path.splitdrive(name)[0]):
            if part and part in name:
                logging.error(message, *args, part)
                sys.exit(1)

    def _exit_unless_directly_inside(self, path, folder, message, *args):
        if os.path.dirname(os.path.abspath(path)) != os.path.abspath(folder):
            logging.error(message, *args)
            sys.exit(1)

    def _get_db_connection(self, uri):
        """Connect to instance, returning a connection"""
        logging.info("Connecting to instance using provided URI")

        mongodb_client = MongoClient(host=uri,appname='indxtool')

        # force the client to actually connect
        mongodb_client.admin.command('ismaster')

        logging.info("  .. successfully connected")

        return mongodb_client

    def _get_compatible_metadata(self, metadata, compatibility_issues):
        """
        Return a filtered deep copy of metadata with every database, collection and index
        named in compatibility_issues removed. The caller's metadata is not modified.
        """
        compatible_metadata = copy.deepcopy(metadata)
        for db_name in compatibility_issues:
            if self.EXCEEDED_LIMITS in compatibility_issues[db_name]:
                del compatible_metadata[db_name]
                continue

            for collection_name in compatibility_issues[db_name]:
                if self.UNSUPPORTED_COLLECTION_OPTIONS_KEY in compatibility_issues[
                        db_name][collection_name]:
                    del compatible_metadata[db_name][collection_name]
                    continue
                if self.EXCEEDED_LIMITS in compatibility_issues[db_name][
                        collection_name]:
                    del compatible_metadata[db_name][collection_name]
                    continue
                for index_name in compatibility_issues[db_name][
                        collection_name]:
                    del compatible_metadata[db_name][collection_name][
                        self.INDEXES][index_name]

        return compatible_metadata

    def _get_metadata_from_file(self, filepath):
        """
        Given a path to a metadata file, return (db_name, collection_name, collection_metadata),
        or None if the file describes a view. Views have no indexes of their own and are
        skipped, the same as --dump-indexes skips them.

        Extended JSON is decoded to native types, so canonical mongodump output
        ({"$numberInt": "1"}, {"$date": ...}) and --dump-indexes output load the same way.
        OrderedDict keeps compound index key order.
        """
        with open(filepath, 'rt') as metadata_file:
            logging.debug("Getting metadata from file: %s", filepath)

            file_metadata = loads(metadata_file.read(),
                                  json_options=JSONOptions(document_class=OrderedDict))

            # mongodump 100.x writes "type": "view"; older versions only have options.viewOn
            if (file_metadata.get('type') == 'view' or
                    'viewOn' in (file_metadata.get(self.OPTIONS) or {})):
                logging.debug("Skipping view: %s", filepath)
                return None

            collection_metadata = OrderedDict()
            indexes = file_metadata.get(self.INDEXES, None)

            # every collection should have at least the _id_ index. If no indexes are listed, the
            # metadata document is malformed and we should error out
            if indexes is None:
                raise Exception(
                    "Malformed metadata document {} has no indexes.".format(
                        filepath))

            if (len(indexes) == 0):
                # no indexes for this collection
                db_name = os.path.basename(os.path.dirname(filepath))
                thisFileName = os.path.basename(filepath)
                collection_name = thisFileName[0:(len(thisFileName)-len(self.METADATA_FILE_SUFFIX_PATTERN)-1)]
            else:
                first_index = indexes[0]
                if self.NAMESPACE in first_index:
                    first_index_namespace = first_index[self.NAMESPACE]
                    (db_name, collection_name) = first_index_namespace.split('.', 1)
                else:
                    db_name = os.path.basename(os.path.dirname(filepath))
                    thisFileName = os.path.basename(filepath)
                    collection_name = thisFileName[0:(len(thisFileName)-len(self.METADATA_FILE_SUFFIX_PATTERN)-1)]

            collection_metadata[self.FILE_PATH] = filepath
            collection_metadata[self.INDEXES] = OrderedDict()

            if self.OPTIONS in file_metadata:
                collection_metadata[self.OPTIONS] = file_metadata[self.OPTIONS]

            for index in indexes:
                index_name = index.pop(self.INDEX_NAME)
                collection_metadata[self.INDEXES][index_name] = index

            return db_name, collection_name, collection_metadata

    def _find_metadata_files(self, start_dir):
        """Recurse through subdirectories looking for metadata files"""
        metadata_files = []

        for (dirpath, dirnames, files) in os.walk(start_dir):
            for filename in files:
                if (filename.endswith(self.METADATA_FILE_SUFFIX_PATTERN) and filename not in self.METADATA_FILES_TO_SKIP):
                    metadata_files.append(os.path.join(dirpath, filename))

        return metadata_files

    def _dump_indexes_from_server(self, connection, output_dir, dry_run=False):
        """
        Discover all indexes in a mongodb server and dump them
        to files using the mongodump format
        """

        logging.info("Retrieving indexes from server...")
        try:
            database_info = connection.admin.command({'listDatabases': 1})

            for database_doc in database_info['databases']:
                database_name = database_doc['name']
                logging.debug("Database: %s", database_name)

                if database_name in self.DATABASES_TO_SKIP:
                    continue

                self._exit_if_path_part(
                    database_name,
                    "Cannot dump indexes of database %r: its name holds the path part %r",
                    database_name)
                database_path = os.path.join(output_dir, database_name)
                self._exit_unless_directly_inside(
                    database_path, output_dir,
                    "Cannot dump indexes of database %r: its folder %s is not directly inside the output folder %s",
                    database_name, database_path, output_dir)

                if dry_run is not True:
                    self._mkdir_p(database_path)

                database = connection[database_name]

                # Write out each collection's stats in this database
                for collection_info in database.list_collections():
                    collection_name = collection_info['name']
                    logging.debug("Collection: %s", collection_name)
                    collection_metadata = {}
                    collection_metadata[self.OPTIONS] = collection_info.get(self.OPTIONS, {})
                    if 'viewOn' in collection_metadata[self.OPTIONS]:
                        # views cannot have indexes, skip to next collection
                        logging.debug("  skipping, view not collection")
                        continue
                    if collection_name in self.SYSTEM_OBJECTS_TO_SKIP:
                        # system objects, skip to next collection
                        logging.debug("  skipping, system object")
                        continue
                    self._exit_if_path_part(
                        collection_name,
                        "Cannot dump indexes of collection %r in database %r: its name holds the path part %r",
                        collection_name, database_name)
                    collection_metadata_filename = "{}.{}".format(
                        collection_name, self.METADATA_FILE_SUFFIX_PATTERN)
                    collection_metadata_filepath = os.path.join(
                        database_path, collection_metadata_filename)
                    self._exit_unless_directly_inside(
                        collection_metadata_filepath, database_path,
                        "Cannot dump indexes of collection %r in database %r: its metadata file %s is not "
                        "directly inside the database folder %s",
                        collection_name, database_name, collection_metadata_filepath, database_path)
                    try:
                        index_reply = database.command('listIndexes', collection_name)
                    except OperationFailure as ofe:
                        if ofe.code != 26:
                            raise
                        index_reply = {'cursor': {'id': 0, 'firstBatch': []}}
                    collection_indexes = index_reply['cursor']['firstBatch']
                    while index_reply['cursor']['id']:
                        index_reply = database.command('getMore', index_reply['cursor']['id'],
                                                       collection=collection_name)
                        collection_indexes.extend(index_reply['cursor']['nextBatch'])
                    thisIndexes = []
                    for thisIndex in collection_indexes:
                        if "ns" not in thisIndex:
                            # mdb44+ eliminated the "ns" attribute
                            thisIndex["ns"] = "{}.{}".format(database_name,collection_name)
                        thisIndexes.append(thisIndex)
                    collection_metadata[self.INDEXES] = thisIndexes

                    if dry_run is True:
                        logging.info("\n%s.%s\n%s",
                                     database_name, collection_name,
                                     dumps(collection_metadata))

                    else:
                        logging.debug(
                            "Writing collection metadata for collection: %s",
                            collection_name)
                        with open(collection_metadata_filepath,
                                  'wt') as collection_metadata_file:
                            collection_metadata_file.write(
                                dumps(collection_metadata,
                                      separators=(',', ':')))

            logging.info(
                "Completed writing index metadata to local folder: %s",
                output_dir)

        except Exception:
            logging.exception("Failed to dump indexes from server")
            sys.exit(1)

    def get_metadata(self, start_path):
        """
        Recursively search the supplied start_path, discovering all JSON metadata files and adding the
        information to our metadata data structure.
        """
        try:
            logging.debug(
                "Beginning recursive discovery of metadata files, starting at %s",
                start_path)
            metadata_files = self._find_metadata_files(start_path)

            if metadata_files == []:
                logging.error("No metadata files found beneath directory: %s",
                              start_path)
                sys.exit(1)

            logging.debug("Metadata files found: {}%s", metadata_files)

            metadata = AutovivifyDict()

            for filepath in metadata_files:
                file_result = self._get_metadata_from_file(filepath)
                if file_result is None:
                    continue
                (db_name, collection_name, collection_metadata) = file_result
                metadata[db_name][collection_name] = collection_metadata

            if not metadata:
                logging.error("No collection metadata found beneath directory (views are skipped): %s",
                              start_path)
                sys.exit(1)

            return metadata

        except Exception:
            logging.exception("Failed to discover dump indexes")
            sys.exit(1)

    def find_compatibility_issues(self, metadata):
        """Check db, collection and index data in metadata files for compatibility with DocumentDB"""
        compatibility_issues = AutovivifyDict()

        for db_name in metadata:
            db_metadata = metadata[db_name]

            if len(db_name) > DocumentDbLimits.DATABASE_NAME_MAX_LENGTH:
                message = 'Database name greater than {} characters'.format(
                    DocumentDbLimits.DATABASE_NAME_MAX_LENGTH)
                compatibility_issues[db_name][
                    self.EXCEEDED_LIMITS][message] = db_name

            for collection_name in metadata[db_name]:
                collection_metadata = db_metadata[collection_name]

                if len(collection_name
                       ) > DocumentDbLimits.COLLECTION_NAME_MAX_LENGTH:
                    message = 'Collection name greater than {} characters'.format(
                        DocumentDbLimits.COLLECTION_NAME_MAX_LENGTH)
                    compatibility_issues[db_name][collection_name][
                        self.EXCEEDED_LIMITS][message] = collection_name

                collection_namespace = '{}.{}'.format(db_name, collection_name)
                # <db>.<collection>
                if len(collection_namespace
                       ) > DocumentDbLimits.NAMESPACE_MAX_LENGTH:
                    message = 'Namespace greater than {} characters'.format(
                        DocumentDbLimits.NAMESPACE_MAX_LENGTH)
                    compatibility_issues[db_name][collection_name][
                        self.EXCEEDED_LIMITS][message] = collection_namespace

                if self.OPTIONS in collection_metadata:
                    for option_key in collection_metadata[self.OPTIONS]:
                        if option_key in DocumentDbUnsupportedFeatures.UNSUPPORTED_COLLECTION_OPTIONS and collection_metadata[self.OPTIONS][option_key] is True:
                            if self.UNSUPPORTED_COLLECTION_OPTIONS_KEY not in compatibility_issues[
                                    db_name][collection_name]:
                                compatibility_issues[db_name][collection_name][
                                    self.
                                    UNSUPPORTED_COLLECTION_OPTIONS_KEY] = []

                            compatibility_issues[db_name][collection_name][
                                self.
                                UNSUPPORTED_COLLECTION_OPTIONS_KEY].append(
                                    option_key)

                for index_name in collection_metadata[self.INDEXES]:
                    index = collection_metadata[self.INDEXES][index_name]

                    # <collection>$<index>
                    collection_qualified_index_name = '{}${}'.format(
                        collection_name, index_name)
                    if len(
                            collection_qualified_index_name
                    ) > DocumentDbLimits.COLLECTION_QUALIFIED_INDEX_NAME_MAX_LENGTH and self.args.shorten_index_name is False:
                        message = '<collection>$<index> greater than {} characters'.format(
                            DocumentDbLimits.
                            COLLECTION_QUALIFIED_INDEX_NAME_MAX_LENGTH)
                        compatibility_issues[db_name][collection_name][
                            index_name][self.EXCEEDED_LIMITS][
                                message] = collection_qualified_index_name

                    # <db>.<collection>$<index>
                    fully_qualified_index_name = '{}${}'.format(
                        collection_namespace, index_name)
                    if len(
                            fully_qualified_index_name
                    ) > DocumentDbLimits.FULLY_QUALIFIED_INDEX_NAME_MAX_LENGTH and self.args.shorten_index_name is False:
                        message = '<db>.<collection>$<index> greater than {} characters'.format(
                            DocumentDbLimits.
                            FULLY_QUALIFIED_INDEX_NAME_MAX_LENGTH)
                        compatibility_issues[db_name][collection_name][
                            index_name][self.EXCEEDED_LIMITS][
                                message] = fully_qualified_index_name

                    # Check for indexes with too many keys
                    if len(index['key']) > DocumentDbLimits.COMPOUND_INDEX_MAX_KEYS:
                        message = 'Index contains more than {} keys'.format(DocumentDbLimits.COMPOUND_INDEX_MAX_KEYS)
                        compatibility_issues[db_name][collection_name][index_name][self.EXCEEDED_LIMITS][message] = len(index['key'])

                    # Check for unsupported text index feature - must be text only (no scalars)
                    if ('textIndexVersion' in index) and (len(index['key']) > 2):
                        nonTextKeys = []
                        for fieldName in index['key']:
                            if fieldName not in ['_fts','_ftsx']:
                                nonTextKeys.append(fieldName)
                        message = 'Text index contains non text keys'
                        compatibility_issues[db_name][collection_name][index_name][self.EXCEEDED_LIMITS][message] = nonTextKeys

                    for key_name in index:
                        # Check for unsupported index options
                        if key_name in DocumentDbUnsupportedFeatures.UNSUPPORTED_INDEX_OPTIONS:
                            if self.UNSUPPORTED_INDEX_OPTIONS_KEY not in compatibility_issues[
                                    db_name][collection_name][index_name]:
                                compatibility_issues[db_name][collection_name][
                                    index_name][
                                        self.
                                        UNSUPPORTED_INDEX_OPTIONS_KEY] = []

                            compatibility_issues[db_name][collection_name][
                                index_name][
                                    self.UNSUPPORTED_INDEX_OPTIONS_KEY].append(
                                        key_name)

                        # Check for unsupported index types
                        if key_name == self.INDEX_KEY:
                            for index_key_name in index[key_name]:
                                key_value = index[key_name][index_key_name]

                                if key_value in DocumentDbUnsupportedFeatures.UNSUPPORTED_INDEX_TYPES:
                                    compatibility_issues[db_name][
                                        collection_name][index_name][
                                            self.
                                            UNSUPPORTED_INDEX_TYPES_KEY] = key_value

                                # Check for unsupported sort orders
                                if (isinstance(key_value, (int, float)) and not isinstance(key_value, bool)
                                        and key_value not in [1, -1]):
                                    if self.UNSUPPORTED_INDEX_SORT_VALUE not in compatibility_issues[db_name][collection_name][index_name]:
                                        compatibility_issues[db_name][collection_name][index_name][self.UNSUPPORTED_INDEX_SORT_VALUE] = []
                                    compatibility_issues[db_name][collection_name][index_name][self.UNSUPPORTED_INDEX_SORT_VALUE].append("{}:{}".format(index_key_name,key_value))

        return compatibility_issues

    def _restore_indexes(self, connection, metadata):
        """Restore compatible indexes to a DocumentDB instance"""
        for db_name in metadata:
            for collection_name in metadata[db_name]:
                for index_name in metadata[db_name][collection_name][self.INDEXES]:
                    # convert the keys dict to a list of tuples as pymongo requires
                    index_keys = metadata[db_name][collection_name][self.INDEXES][index_name][self.INDEX_KEY]
                    keys_to_create = []
                    index_options = OrderedDict()
                    
                    # <collection>$<index>
                    collection_qualified_index_name = '{}${}'.format(collection_name, index_name)
                    # <db>.<collection>.$<index><db>
                    fully_qualified_index_name = '{}.{}.${}'.format(db_name, collection_name, index_name)
                    
                    if (len(collection_qualified_index_name) > DocumentDbLimits.COLLECTION_QUALIFIED_INDEX_NAME_MAX_LENGTH  or 
                        len(fully_qualified_index_name) > DocumentDbLimits.FULLY_QUALIFIED_INDEX_NAME_MAX_LENGTH):
                        short_index_name = index_name[:(DocumentDbLimits.COLLECTION_QUALIFIED_INDEX_NAME_MAX_LENGTH - 
                            (len(collection_name)+6))] +''.join(random.choices(alphabet, k=5))
                        index_options[self.INDEX_NAME] = short_index_name
                    else:   
                        index_options[self.INDEX_NAME] = index_name

                    if 'textIndexVersion' in metadata[db_name][collection_name][self.INDEXES][index_name]:
                        # special case text indexes
                        for key in metadata[db_name][collection_name][self.INDEXES][index_name]['weights']:
                            keys_to_create.append((key, 'text'))

                        for k in metadata[db_name][collection_name][self.INDEXES][index_name]:
                            if k != self.INDEX_KEY and k != self.INDEX_VERSION and k not in DocumentDbUnsupportedFeatures.IGNORED_INDEX_OPTIONS:
                                # this key is an additional index option
                                index_options[k] = metadata[db_name][collection_name][self.INDEXES][index_name][k]
                    else:
                        for key in index_keys:
                            index_direction = index_keys[key]

                            if type(index_direction) is float:
                                index_direction = int(index_direction)

                            keys_to_create.append((key, index_direction))

                        for k in metadata[db_name][collection_name][self.INDEXES][index_name]:
                            if k != self.INDEX_KEY and k != self.INDEX_VERSION and k not in DocumentDbUnsupportedFeatures.IGNORED_INDEX_OPTIONS:
                                # this key is an additional index option
                                index_options[k] = metadata[db_name][collection_name][self.INDEXES][index_name][k]
                                # fix for current lack of camelCase of dotProduct
                                if k == 'vectorOptions' and index_options[k].get('similarity','**missing**') == 'dotproduct':
                                    index_options[k]['similarity'] = 'dotProduct'

                    # collation.version is the source server's ICU collator version. A target with a
                    # different collator rejects it, so let the target use its own.
                    if isinstance(index_options.get('collation'), dict) and 'version' in index_options['collation']:
                        index_options['collation'] = OrderedDict(
                            (k, v) for k, v in index_options['collation'].items() if k != 'version')

                    if self.args.dry_run is True:
                        if self.args.skip_id_indexes and index_options[self.INDEX_NAME] == '_id_':
                            logging.info("(dry run) skipping _id index creation on %s.%s",db_name,collection_name)
                        else:
                            logging.info("(dry run) %s.%s: would attempt to add index: %s",db_name, collection_name, index_options[self.INDEX_NAME] )
                            logging.info("  (dry run) index options: %s", index_options)
                            logging.info("  (dry run) index keys: %s", keys_to_create)
                    else:
                        if self.args.skip_id_indexes and index_options[self.INDEX_NAME] == '_id_':
                            logging.info("Skipping _id index creation on %s.%s",db_name,collection_name)
                        else:
                            logging.debug("Adding index %s -> %s", keys_to_create,index_options)
                            database = connection[db_name]
                            index_document = OrderedDict([(self.INDEX_KEY, OrderedDict(keys_to_create))])
                            index_document.update(index_options)
                            command_options = {}
                            if not database.write_concern.is_server_default:
                                command_options['writeConcern'] = database.write_concern.document
                            try:
                                reply = database.command('createIndexes', collection_name, indexes=[index_document],
                                                         **command_options)
                                if 'writeConcernError' in reply:
                                    error = reply['writeConcernError']
                                    if reply.get('errorLabels'):
                                        error.update({'errorLabels': reply['errorLabels']})
                                    if error.get('code') == 50 or ('errInfo' in error and error['errInfo'].get('wtimeout')):
                                        raise WTimeoutError(error.get('errmsg'), error.get('code'), error)
                                    raise WriteConcernError(error.get('errmsg'), error.get('code'), error)
                                logging.info("%s.%s: added index: %s", db_name, collection_name, index_options[self.INDEX_NAME] )
                            except OperationFailure as ofe:
                                if ofe.code == 100005 and ofe.details['errmsg'] == 'Too many collections, maximum allowed 100000':
                                    # over the collection limit - hard stop
                                    logging.error(
                                        "%s.%s: attempting to create collection exceeded the collection limit, stopping.",
                                        db_name,
                                        collection_name,
                                    )
                                    logging.error(
                                        "%s.%s: exact error: %s",
                                        db_name,
                                        collection_name,
                                        ofe,
                                    )
                                    sys.exit(1)

                                if self.args.skip_incompatible is True:
                                    logging.warning(
                                        "%s.%s: skipping index %s because create_index failed: %s",
                                        db_name,
                                        collection_name,
                                        index_options[self.INDEX_NAME],
                                        ofe,
                                    )
                                    continue

                                raise

    def run(self):
        """Entry point
        """
        metadata = None
        compatibility_issues = None
        connection = None

        # get a connection to our source mongodb or destination DocumentDb
        if self.args.dump_indexes is True or self.args.restore_indexes is True:
            try:
                connection = self._get_db_connection(self.args.uri)
            except (ConnectionFailure, ServerSelectionTimeoutError,
                    OperationFailure) as cex:
                logging.error("Connection to instance failed: %s", cex)
                sys.exit(1)

        # dump indexes from a MongoDB server
        if self.args.dump_indexes is True:
            self._dump_indexes_from_server(connection, self.args.dir,
                                           self.args.dry_run)
            sys.exit()

        # all non-dump operations require valid source metadata
        try:
            metadata = self.get_metadata(self.args.dir)
            compatibility_issues = self.find_compatibility_issues(metadata)
        except Exception as ex:
            logging.error("Failed to load collection metadata: %s", ex)
            sys.exit(1)

        # Apply indexes to a DocumentDB instance
        if self.args.restore_indexes is True:
            metadata_to_restore = metadata

            if self.args.skip_incompatible is not True:
                if compatibility_issues:
                    logging.error(
                        "incompatible indexes exist and --skip-incompatible not specified."
                    )
                    logging.error(
                        "force support of 2dsphere indexes by including --support-2dsphere"
                    )
                    sys.exit(1)
            else:
                metadata_to_restore = self._get_compatible_metadata(
                    metadata, compatibility_issues)

            self._restore_indexes(connection, metadata_to_restore)
            sys.exit()

        # find and print a summary or detail or compatibility issues
        if self.args.show_issues is True:
            if not compatibility_issues:
                logging.info("No incompatibilities found.")
            else:
                logging.info(
                    json.dumps(compatibility_issues,
                               sort_keys=True,
                               indent=4,
                               separators=(',', ': ')))
            sys.exit()

        # print all compatible (restorable) collections and indexes
        if self.args.show_compatible is True:
            compatible_metadata = self._get_compatible_metadata(
                metadata, compatibility_issues)
            logging.info(
                dumps(compatible_metadata,
                      sort_keys=True,
                      indent=4,
                      separators=(',', ': ')))


def main():
    parser = argparse.ArgumentParser(description='Dump and restore indexes from MongoDB to DocumentDB.')

    parser.add_argument('--debug',required=False,action='store_true',help='Output debugging information')
    parser.add_argument('--dry-run',required=False,action='store_true',help='Perform processing, but do not actually export or restore indexes')
    parser.add_argument('--uri',required=False,type=str,help='URI to connect to MongoDB or Amazon DocumentDB')
    parser.add_argument('--dir',required=True,type=str,help='Specify the folder to export to or restore from (required)')
    parser.add_argument('--show-compatible',required=False,action='store_true',dest='show_compatible',help='Output all compatible indexes with Amazon DocumentDB (no change is applied)')
    parser.add_argument('--show-issues',required=False,action='store_true',dest='show_issues',help='Output a report of compatibility issues found')
    parser.add_argument('--dump-indexes',required=False,action='store_true',help='Perform index export from the specified server')
    parser.add_argument('--restore-indexes',required=False,action='store_true',help='Restore indexes found in metadata to the specified server')
    parser.add_argument('--skip-incompatible',required=False,action='store_true',help='Skip incompatible indexes when restoring metadata')
    parser.add_argument('--support-2dsphere',required=False,action='store_true',help='Support 2dsphere indexes creation (collections data must use GeoJSON Point type for indexing)')
    parser.add_argument('--skip-python-version-check',required=False,action='store_true',help='Permit execution on Python 3.6 and prior')
    parser.add_argument('--shorten-index-name',required=False,action='store_true',help='Shorten long index name to compatible length')
    parser.add_argument('--skip-id-indexes',required=False,action='store_true',help='Do not create _id indexes')

    args = parser.parse_args()

    MIN_PYTHON = (3, 7)
    if (not args.skip_python_version_check) and (sys.version_info < MIN_PYTHON):
        sys.exit("\nPython %s.%s or later is required.\n" % MIN_PYTHON)

    if (args.dump_indexes or args.restore_indexes) and (args.uri is None):
        message = "Must specify --uri when dumping or restoring indexes"
        parser.error(message)

    if not (args.dump_indexes or args.restore_indexes or args.show_issues or args.show_compatible):
        message = "Must specify one of [--dump-indexes | --restore-indexes | --show-issues | --show-compatible]"
        parser.error(message)

    if args.dir is not None:
        if not os.path.isdir(args.dir):
            parser.error("--dir must specify a directory")

    if args.dump_indexes is True:
        if args.restore_indexes is True:
            parser.error("Cannot dump and restore indexes simultaneously")

    if args.support_2dsphere:
        # 2dsphere supported, remove from unsupported
        DocumentDbUnsupportedFeatures.UNSUPPORTED_INDEX_TYPES.remove('2dsphere')

    indextool = DocumentDbIndexTool(args)
    indextool.run()


if __name__ == "__main__":
    main()
