"""
jkg_import.py
Sabjkgimport class that adds new nodes and rels objects to an existing
JKG JSON.

The source of new nodes and rels objects is a set of files in
JKG Edge/Node (JKGEN) format.

"""

from typing import Any
import os
import ast
import gc
import pandas as pd
import numpy as np
from pandas.core.computation.ops import isnumeric
from tqdm import tqdm
from decimal import Decimal, InvalidOperation

# logging object
from .ubkg_logging import ubkgLogging
# configuration
from .ubkg_config import ubkgConfigParser
# JKG JSON handling
from .jkg_json import Jkgjson
# JKG edge and node file handling
from .jkg_edgenode import Jkgedgenode
# JKG JSON writer
from .json_writer import JsonWriter
# UBKG code and relationship standardizer
from .ubkg_standardizer import ubkgStandardizer
# spinner timer
from .ubkg_timer import UbkgTimer
# sources.json handling
from .ubkg_sources import ubkgSources

class Sabjkgimport:

    def __init__(self, sab:str, ulog:ubkgLogging, cfg: ubkgConfigParser, repo_root: str):

        # Transfer properties.
        # SAB
        self.sab = sab
        # Logging object
        self.ulog = ulog
        # Config object
        self.cfg = cfg
        # Absolute file reference
        self.repo_root = repo_root

        # Instantiate UBKG code and relationship standardizer object
        self.ustand = ubkgStandardizer(ulog=ulog, repo_root=repo_root)
        # Instantiate UBKG-JKG sources manager object
        self.usource = ubkgSources(ulog=ulog, cfg=cfg, repo_root=repo_root)

        # Whether to overwrite the JKG JSON as part of ingestion.
        self.ingest_overwrite = cfg.get_value(section='jkg_json', key='ingest_overwrite').lower() == 'true'

        # Initialize lists of output objects.
        #self._initialize_lists()

        # Load the JKGEN edge and node files for the new SAB.
        self._load_jkgen()

        """
        Read nodes and rels arrays from the JKG JSON and export to temporary files.
        """
        self.jkgjson = Jkgjson(log=ulog, cfg=cfg)

        """
        Verify that the SAB does not already exist in the JKG JSON.
        """
        self.jkgjson.source_nodes = self.jkgjson.load_dataframe(filename='source_nodes')
        if not self.jkgjson.source_nodes.empty:
            if self.sab.upper() in self.jkgjson.source_nodes['properties_sab'].values:
                self.ulog.print_and_logger_error(f"The SAB '{self.sab.upper()}' already exists in the JKG JSON.")
                exit(1)
        # Source node DataFrame no longer needed.
        self._unload_item(item_to_unload=self.jkgjson.source_nodes,item_name='JKG JSON: source_nodes')

        # Input/Output directory for JKG JSON.
        self.jkgjson_dir = os.path.join(self.repo_root,
                                        self.cfg.get_value(section='jkg_json',
                                                           key='jkg_json_dir'))

        # Ordered list of tuples that stores counts of nodes before and after ingestion
        self.node_counts = []

        # Initialize the output file.
        # The output file has the same name as the input JKG JSON,
        # so this will overwrite the input file.
        self._start_new_jkgjson()

        # BUILD AND WRITE THE NODES ARRAY.

        # Start the array.
        self.jkgjson_writer.start_list(keyname='nodes')

        # Add new node objects from JKGEN to the existing
        # nodes array from the JKG JSON.
        self._build_and_write_nodes_array()

        # End the array.
        self.jkgjson_writer.end_list()

        # Add delimiters between the nodes and rels arrays.
        self.jkgjson_writer.write_comma()
        self.jkgjson_writer.write_line_feed()

        # BUILD AND WRITE THE RELS ARRAY.

        # Start the array.
        self.jkgjson_writer.start_list(keyname='rels')

        # Add new rel objects from JKGEN to the existing
        # rel array from the JKG JSON.
        self._build_and_write_rels_array()

        # End the array.
        self.jkgjson_writer.end_list()

        # End the JKG JSON.
        self.jkgjson_writer.end_json()

        # Print out comparisons of node counts.
        self._report_node_counts()
        self._report_node_counts(to_file=True)

    def _update_node_counts(self, node_type: str, state: str, count: int):
        """
        Updates the list of node count tuples
        :param node_type: type of node
        :param state: "before", "after", or "updated"
        :param count: number of nodes of type node_type at state
        """
        if state not in ['before', 'after', 'updated']:
            raise ValueError(f'Invalid state for node count: {state}')


        self.node_counts.append((node_type, state, count))

    def _report_node_counts(self, to_file: bool=False):
        """
        Prints out before and after counts of nodes.
        :param to_file: whether to print the report to file

        Assumes that the list of tuples in self.node_counts is ordered
        to match the workflow--e.g.,
        [('Source', 'before', 107), ('Source', 'after', 108)...]
        """

        if not to_file:
            print('')

        if to_file:
            outfilepath = os.path.join(self.sab_jkg_dir,'node_counts.tsv')

        self.ulog.print_and_logger_info("*** COMPARISONS OF NODE COUNTS ***")
        self.ulog.print_and_logger_info(f'SAB: {self.sab.upper()}')
        # Group the list of tuples into a dict.
        data = {}
        for node_type, state, count in self.node_counts:
            data.setdefault(node_type, {})[state] = count

        # Print out the dict in a table.
        w_type = 20
        w_before = 20
        w_after = 20
        w_difference = 20
        w_border = 90

        if to_file:
            with open(outfilepath, 'w') as outfile:
                outfile.write(f'type\tbefore\tafter\tdifference\n')
        else:
            self.ulog.print_and_logger_info(f"{'type':<{w_type}} {'before':>{w_before}} {'after':>{w_after}} {'difference':>{w_difference}}")
            self.ulog.print_and_logger_info("-" * w_border)

        for k, v in data.items():
            before = v.get("before", 0)
            after = v.get("after", 0)
            difference = int(after - before)

            if to_file:
                with open(outfilepath, 'a') as outfile:
                    outfile.write(f'{k}\t{before}\t{after}\t{difference}\n')
            else:
                self.ulog.print_and_logger_info(
                    f"{k:<{w_type}} {before:>{w_before},} {after:>{w_after},} {difference:>{w_difference},}")

                self.ulog.print_and_logger_info("-" * w_border)

        # JKG JSON file size before and after
        file_size_before = self.jkgjson.file_size
        file_size_after = os.path.getsize(os.path.join(self.jkgjson.jkg_json_dir, self.jkgjson.jkg_json_filename))
        file_size_difference = int(file_size_after - file_size_before)
        header = 'JKG JSON file'
        if to_file:
            with open(outfilepath, 'a') as outfile:
                outfile.write(f'{header}\t{file_size_before}\t{file_size_after}\t{file_size_difference}\n')
        else:
            self.ulog.print_and_logger_info(
                f"{header:<{w_type}} {file_size_before:>{w_before},} {file_size_after:>{w_after},} {file_size_difference:>{w_difference},}")

    def _unload_item(self, item_to_unload:Any, item_name: str):
        """
        Explicitly unloads an object from memory and performs garbage collection.
        :param item_to_unload: object to be unloaded
        :param item_name: name of the object to be unloaded

        """

        self.ulog.print_and_logger_info(f"Unloading {item_name}")
        if type(item_to_unload) is list:
            item_to_unload.clear()
        if type(item_to_unload) is pd.DataFrame:
            item_to_unload = None

        gc.collect()

    def _load_jkgen(self):

        """
        Loads the JKG edge and node files for a SAB.

        """
        self.sab_jkg_dir = os.path.join(self.repo_root,
                                        self.cfg.get_value(section="directories",
                                                           key="sab_jkg_dir"),
                                        self.sab)
        self.jkgen = Jkgedgenode(log=self.ulog,
                                 cfg=self.cfg,
                                 sab=self.sab,
                                 filedir=self.sab_jkg_dir)

        # Standardize the values in the "node_synonyms" column per
        # the codeid regex pattern in JKG Schema.

        self.jkgen.nodes['node_synonyms'] = self.ustand.standardize_synonyms(x=self.jkgen.nodes['node_synonyms'])

    def _start_new_jkgjson(self):

        """
        Initializes the new JKG JSON file by means of a
        JsonWriter object.

        """
        self.ulog.print_and_logger_info("*** REBUILDING JKG JSON FILE ***")
        if self.ingest_overwrite:
            outpath = os.path.join(self.jkgjson.jkg_json_dir, self.jkgjson.jkg_json_filename)
        else:
            outpath = os.path.join(self.jkgjson.jkg_json_dir, 'new_jkg.json')

        # Use a JsonWriter object to build the new JKGJSON.
        self.jkgjson_writer = JsonWriter(outpath=outpath)
        # Start the JSON.
        self.jkgjson_writer.start_json()

    def _build_and_write_nodes_array(self):
        """
        Does the following:
        1. Converts information from the JKGEN nodes file
           into lists of new node objects of types:
           a. Source
           b. Concept
           c. Term
        2. Combines the lists of new node objects with
           corresponding lists of original node objects from
           the JKGJSON
        3. Writes lists in order to the nodes array of the
           new JKGJSON file.

        """

        # Build and write the updated list of Source nodes.
        self.ulog.print_and_logger_info('* SOURCE NODES')
        self._build_and_write_source_nodes()

        # Node_Labels
        self.ulog.print_and_logger_info('* NODE_LABEL NODES')
        self._build_and_write_node_label_nodes()

        # Rel_Labels
        self.ulog.print_and_logger_info('* REL_LABEL NODES')
        self._build_and_write_rel_label_nodes()

        """
        GET CUIS FOR JKGEN NODES.
        
        Apply the equivalence class algorithm to
        identify the CUIs to which to assign new nodes.
        The algorithm uses the DataFrame of existing coderel nodes from the JKG JSON.
        Load the DataFrame from temporary storage for the algorithm, then unload it.
        
        """
        self.jkgjson.coderels = self.jkgjson.load_dataframe(filename='coderels')
        self.jkgen.nodes['cuis'] = self._get_cuis_for_nodes()
        self._unload_item(item_to_unload=self.jkgjson.coderels, item_name='JKG JSON: coderels')

        """
        A blank list for self.jkgen['cuis'] means that the equivalence class
        algorithm made no CUI assignment. This can occur when 
        the node file has cross-references, but the SABs for the 
        node is not the SAB of the ingestion. 
        """
        self.jkgen.nodes = self.jkgen.nodes[self.jkgen.nodes['cuis'].apply(lambda v: isinstance(v, list) and len(v) > 0)]

        """
        Identify the "preferred CUI" for each concept. 
        """
        self._get_preferred_cui()

        """
    
        
        """

        # Write the results of the algorithm in the JKGEN directory.
        cuifile = os.path.join(self.sab_jkg_dir, 'node_concept_assignments.tsv')
        self.jkgen.nodes.to_csv(cuifile, sep='\t',index=False)

        self.ulog.print_and_logger_info('* CONCEPT NODES')
        self._build_and_write_concept_nodes()

        self.ulog.print_and_logger_info('* TERM NODES')
        self._build_and_write_term_nodes()

    def _unflatten_dataframe_and_write_list_generator(self, df_flat: pd.DataFrame,
                                                      progress_display: str = "",
                                                      unload_frame: bool = False,
                                                      total: int = 0):
        """
        Does the following, lazily:
        1. Converts a DataFrame of "flattened" information in JKG JSON format to
           an iterator of "unflattened" (nested) objects.
        2. Writes the unflattened items to output as they are produced.
        3. Unloads the input DataFrame from memory once row iteration is set up.

        Note: df_flat.itertuples() inside _convert_flat_dataframe_to_unflat_list
        keeps a reference to df_flat until exhausted, so the DataFrame can't be
        fully freed until writing completes. If that's a problem, materialize
        needed row data (e.g., via df_flat.values / df_flat.to_records()) before
        unloading -- otherwise rely on write_list consuming the generator fully,
        which releases df_flat's rows as they're iterated.
        """
        gen_unflat = self._convert_flat_dataframe_to_unflat_list_generator(
            df_flat=df_flat, progress_display=progress_display
        )

        self.jkgjson_writer.write_list_generator(list_name=progress_display,
                                                 list_content=gen_unflat,
                                                 total=total)

        # Unload only after the generator (and thus df_flat) has been fully consumed.
        self._unload_item(item_to_unload=df_flat, item_name=progress_display)

    def _unflatten_dataframe_and_write_list(self, df_flat: pd.DataFrame,
                                            progress_display: str="",
                                            unload_frame:bool=False):

        """
        Does the following:
        1. Converts a DataFrame of "flattened" information in JKG JSON format to
           a list of "unflattened" (nested) objects.
        2. Unloads the input DataFrame from memory.
        3. Writes the unflattened list to output.


        :param df_flat: DataFrame of "flattened" information in JKG JSON format
        :param progress_display: name used for the tqdm progress bar
        :param unload_frame: whether to unload the DataFrame.

        """
        list_unflat = self._convert_flat_dataframe_to_unflat_list(df_flat=df_flat,
                                                                  progress_display=progress_display)

        self.jkgjson_writer.write_list_generator(list_name=progress_display, list_content=list_unflat)

    def _convert_flat_dataframe_to_unflat_list(self, df_flat: pd.DataFrame,
                                               progress_display: str="",
                                               unload_frame:bool=False) -> list:
        """
        For purposes of analysis, the nested JSON objects from
        the JKG JSON are converted to DataFrames in which
        nested key/value pairs are "flattened" to fields by means
        of prefixes.

        This function converts a flattened DataFrame into a list
        of "unflattened" dicts, reconstituting to the nested
        structure.

        Unloads the input DataFrame from memory.

        :param df_flat: DataFrame to convert
        :param progress_display: display for progress bar
        :param unload_frame: whether to unload the DataFrame.
        :return: converted list

        """

        # Convert DataFrame to list.
        list_flat = df_flat.to_dict(orient='records')
        if len(list_flat) == 0:
            list_flat = []

        # Unload the DataFrame.
        self._unload_item(item_to_unload=df_flat, item_name=progress_display)

        # Convert list of flattened objects to list of "unflattened" (nested) objects.
        return self._unflatten_objects(list_flat_objects=list_flat,
                                       progress_display=progress_display)

    def _convert_flat_dataframe_to_unflat_list_generator(self, df_flat: pd.DataFrame,
                                                         progress_display: str = ""):
        """
        Lazily converts a flattened DataFrame into an iterator of
        "unflattened" (nested) dicts, reconstituting the nested structure.

        Returns a generator instead of a list, so rows are unflattened
        one at a time as they are consumed (e.g., by json_writer.write_list),
        rather than all at once.
        """
        # itertuples(name=None) yields plain tuples -- cheaper than dict rows,
        # and avoids building df_flat.to_dict(orient='records') up front.
        columns = df_flat.columns

        def _row_generator():
            for row in df_flat.itertuples(index=False, name=None):
                flat = dict(zip(columns, row))
                yield self._unflatten_object(flat_object=flat)

        return _row_generator()

    def _build_and_write_source_nodes(self):
        """
        Does the following:
        1. Builds a source node object for the JKGEN SAB.
        2. Appends it to the list of source node objects
           from the JKG JSON.
        3. Writes the combined list to output.

        """

        """
        Load the Source nodes from a temporary file.
        """
        self.jkgjson.source_nodes = self.jkgjson.load_dataframe(filename='source_nodes')
        source_before_count = len(self.jkgjson.source_nodes)
        print(f'Number of existing source nodes: {source_before_count}')

        """
        Convert the DataFrame of flattened original source nodes
        to a list of unflattened (nested) objects.
        """
        list_unflat_sources = self._convert_flat_dataframe_to_unflat_list(df_flat=self.jkgjson.source_nodes,
                                                                          progress_display='existing Source nodes (JKG JSON)')

        # Update node counts.
        self._update_node_counts(node_type="Source", state="before", count=source_before_count)

        """
        Build the new source node for the SAB.
        (Although there is only one source, treat as a
        list with one element for purposes of combination.)
        """
        new_source = self._build_sab_source_node()

        # Add the new source node to the list of nested source nodes.
        list_unflat_sources.extend(new_source)

        # Write the complete nested list to output.
        source_after_count = source_before_count + 1
        self._update_node_counts(node_type="Source", state="after", count=source_after_count)
        self.jkgjson_writer.write_list_generator(list_name='all Source nodes (JKGJSON + JKGEN)',
                                                 list_content=list_unflat_sources, total=source_after_count)
        # After writing the list to output, unload it.
        self._unload_item(item_to_unload=list_unflat_sources, item_name="list_unflat_sources")

    def _build_sab_source_node(self) -> list[dict]:

        """
        Builds an unflattened (nested) JKG JSON Source node for a non-UMLS SAB.
        Source information for a non-UMLS SAB resides in the
        sources.json file at the root of the repository.

        :return: a list with a single dict that will be combined with
                 the JKG JSON list of source node dicts.

        """
        # Source manager
        usource = ubkgSources(ulog=self.ulog, cfg=self.cfg, repo_root=self.repo_root)

        source_type = usource.get(sab=self.sab, key='source_type')
        source_name = usource.get(sab=self.sab, key='name')
        source_description = self.usource.get(sab=self.sab, key='description')
        source_version = self.usource.get(sab=self.sab, key='version')

        # The "properties_" prefix flattens key/values that are to be
        # nested into a "properties" object.

        dictsource = {
            "labels": ["Source"],
            "properties": {
                "id": f"{self.sab.upper()}:{self.sab.upper()}",
                "name": source_name,
                "description": source_description,
                "sab": f"{self.sab.upper()}",
                "source_version": source_version,
                "ttyl": ["PT","SY"] # always only PT or SY
                }
            }

        # Sources from SABs will have a URL.
        if source_type == "owl":
            dictsource["properties"]["source"] = usource.get(sab=self.sab, key='owl_url')

        return [dictsource]

    def _build_and_write_node_label_nodes(self):

        """
        Does the following:
        1. Unflattens the list of exiting Node_Label node objects from the JKG JSON.
           from the JKG JSON.
        2. Writes the list to output.

        The types of Node_Label types are defined by the JKG Schema.
        New ingestions will not define new Node_Label types.

        """

        """
        Load the Node_Label nodes from a temporary file.
        """
        self.jkgjson.node_label_nodes = self.jkgjson.load_dataframe(filename='node_label_nodes')

        write_delimiters = len(self.jkgjson.node_label_nodes) > 0
        if write_delimiters:
            self.jkgjson_writer.write_comma()
            self.jkgjson_writer.write_line_feed()

        """
        Convert the Node_Label DataFrame to an unflattened list and write to output,
        """
        self._unflatten_dataframe_and_write_list_generator(df_flat=self.jkgjson.node_label_nodes,
                                                 progress_display='existing Node_Label nodes (JKG JSON)',
                                                           total=len(self.jkgjson.node_label_nodes))

        """
        Update node counts. 
        Node labels come from the UMLS, so the count of nodes is constant.
        """
        self._update_node_counts(node_type='Node_Labels', state="before", count=len(self.jkgjson.node_label_nodes))
        self._update_node_counts(node_type='Node_Labels', state="after", count=len(self.jkgjson.node_label_nodes))

    def _build_and_write_rel_label_nodes(self):
        """
        Does the following:
        1. Builds a list of unflattened (nested) Rel_Label nodes for Rel_Labels linked
           to predicate labels from the JKGEN edge file that are not already
           in the array of Rel_Label nodes in JKG JSON.
        2. Unflattens the list of exiting Rel_Label node objects from the JKG JSON.
           from the JKG JSON.
        3. Combines the list of new Rel_Label nodes and original Rel_Label nodes.
        3. Writes the combined list to output.

        """

        """
        Load the Rel_Label nodes from a temporary file.
        """
        self.jkgjson.rel_label_nodes = self.jkgjson.load_dataframe(filename='rel_label_nodes')

        """
        EXISTING Rel_Labal NODES
        Convert the DataFrame of flattened existing Rel_Label nodes
        to a list of unflattened (nested) objects.
        """
        node_count = len(self.jkgjson.rel_label_nodes)
        list_unflat_rel_labels = (
            self._convert_flat_dataframe_to_unflat_list_generator(df_flat=self.jkgjson.rel_label_nodes,
                                                        progress_display='existing Rel_Label nodes (JKG JSON)'))

        # Add necessary delimiters to the JKG JSON.
        write_delimiters = node_count > 0
        if write_delimiters:
            self.jkgjson_writer.write_comma()
            self.jkgjson_writer.write_line_feed()

        self.jkgjson_writer.write_list_generator(list_name='existing Rel_Label nodes (JKG JSON)',
                                       list_content=list_unflat_rel_labels, total=node_count)

        #node_count = len(list_unflat_rel_labels)
        # Update "before" count of Rel_Label nodes.
        self._update_node_counts(node_type="Rel_Label", state="before", count=node_count)

        # Unload the list of existing unflattened Rel_Label nodes.
        self._unload_item(item_to_unload=list_unflat_rel_labels,
                          item_name="_build_and_write_rel_label_nodes: list_unflat_rel_labels")

        """
        NEW Rel_Labal NODES
        """
        # Build list of unflattened objects for new Rel_Label nodes.
        list_new_unflat_rel_labels = self._build_new_rel_label_nodes()

        # Add necessary delimiters to the JKG JSON.
        write_delimiters = len(list_new_unflat_rel_labels) > 0
        if write_delimiters:
            self.jkgjson_writer.write_comma()
            self.jkgjson_writer.write_line_feed()

        self.jkgjson_writer.write_list_generator(list_name='new Rel_Label nodes (JKGEN)',
                                       list_content=list_new_unflat_rel_labels,
                                                 total=len(list_new_unflat_rel_labels))

        # Update "after" count of Rel_Label nodes.
        node_count = node_count + len(list_new_unflat_rel_labels)
        self._update_node_counts(node_type="Rel_Label", state="after", count=node_count)

        # Unload the list of new unflattened Rel_Label nodes.
        self._unload_item(item_to_unload=list_new_unflat_rel_labels,
                          item_name="_build_and_write_rel_label_nodes: list_new_unflat_rel_labels")


    def _build_new_rel_label_nodes(self) -> list[dict]:
        """
        Builds a list of unflattened Rel_Label objects for predicates
        in the JKGEN edge file that are not in the existing set of
        Rel_Label nodes in JKG JSON.

        To identify new Rel_Label objects, the function compares the
        predicate string from the JKGEN edg against the rel_label
        property of JKG JSON Rel_Label objects. This means that if
        a predicate string from an JKGEN import matches an
        existing Rel_Label object, the predicate will be treated as
        already existing in JKG JSON.

        In other words, there is a risk of lost information for a SAB
        that has an edge that has a meaning different from a similar
        edge that is already in JKG JSON. For example, if "part_of" is
        already in JKG JSON when a SAB is ingested, "part_of" will mean what
        it means in JKG JSON--not necessarily what "part_of" means in the SAB.

        The JKG framework makes a reasonable attempt to use standardized
        relation labels from either UMLS or Relations Ontology. The risk
        of a semantic conflict seems low--e.g., "part_of" is likely to
        mean the same thing across SABs. The risk of semantic conflict
        is outweighed by the benefit of avoiding unncessarily different
        versions of the same relationship--e.g.,
        a "ABC:part_of" from SAB ABC that really means the same as
        the standard "part_of".

        """

        # Compute existing Rel_Label node values once as a set — O(1) lookups
        if self.jkgjson.rel_label_nodes.empty:
            existing_rel_labels = set()
        else:
            existing_rel_labels = set(self.jkgjson.rel_label_nodes['properties_rel_label'])

        # Filter to only new relation labels in a single pass
        df_new = self.jkgen.edges[~self.jkgen.edges['predicate'].isin(existing_rel_labels)].drop_duplicates(subset='predicate')

        # Build the result. Wrap in tqdm.
        sab_upper = self.sab.upper()
        return [
            {
                "labels": ["Rel_Label"],
                "properties": {
                    "id": f"{sab_upper}:{row.predicate}",
                    "def": row.predicate,
                    "rel_label": row.predicate,
                    "sab": sab_upper
                }
            }
            for row in
            tqdm(df_new.itertuples(index=False), total=len(df_new), desc="Building new Rel_Label nodes (JKGEN)")
        ]

    def _build_and_write_concept_nodes(self):
        """
        Does the following:
        1. Builds a list of unflattened Concept nodes for new concepts linked
           to node codes from the JKGEN.
        2. Unflattens the list of Concept node objects from the JKG JSON.
           from the JKG JSON.
        3. Combines the list of new Concept nodes and original Concept nodes.
        3. Writes the combined list to output.
        """

        ##############
        # EXISTING Concept NODES
        ##############

        #Load the DataFrame of existing concepts from the JKG JSON.
        self.jkgjson.concept_nodes = self.jkgjson.load_dataframe(filename='concept_nodes')
        count_existing_concepts = len(self.jkgjson.concept_nodes)

        """
        Update the pref_term for an existing concept that was minted in a previous import, if the 
        SAB of the import is not the same as the SAB of the node_id.
        """

        columns_to_keep = self.jkgjson.concept_nodes.columns.tolist()
        self.jkgjson.concept_nodes = self.jkgjson.concept_nodes.merge(self.jkgen.nodes,
                                                                      how='left',
                                                                      left_on='properties_id',
                                                                      right_on='node_id')

        mask = self.jkgjson.concept_nodes["properties_id"].str.split(":", n=1).str[0] == self.jkgjson.concept_nodes["node_id"].str.split(":", n=1).str[0]
        self.jkgjson.concept_nodes.loc[mask, "properties_pref_term"] = self.jkgjson.concept_nodes.loc[mask, "node_label"]
        debug = os.path.join(self.sab_jkg_dir, 'debug.csv')
        self.jkgjson.concept_nodes.to_csv(debug, index=False)
        self.jkgjson.concept_nodes = self.jkgjson.concept_nodes.loc[:, columns_to_keep]


        # Convert the DataFrame of flattened original concept nodes to a list of unflattened (nested) objects.
        list_unflat_concepts = self._convert_flat_dataframe_to_unflat_list_generator(df_flat=self.jkgjson.concept_nodes,
                                                                           progress_display='existing Concept nodes (JKG JSON)')

        # Write necessary delimiters to the JKG JSON.
        write_delimiters = count_existing_concepts > 0
        if write_delimiters:
            self.jkgjson_writer.write_comma()
            self.jkgjson_writer.write_line_feed()

        # Update "before" count of Concept nodes.
        #node_count = len(list_unflat_concepts)
        self._update_node_counts(node_type="Concept", state="before", count=count_existing_concepts)

        # Write the existing nested list to output.
        self.jkgjson_writer.write_list_generator(list_name='existing Concept nodes (JKG JSON)',
                                       list_content=list_unflat_concepts, total=count_existing_concepts)

        # Unload the list of existing unflattened Concept node objects.
        self._unload_item(item_to_unload=list_unflat_concepts,
                          item_name='_build_and_write_concept_nodes: list_unflat_concepts')

        ##############
        # NEW Concept NODES
        ##############

        # Build list of unflattened objects for new concept nodes.
        list_new_unflat_concepts = self._build_new_concept_nodes()

        # Write necessary delimiters to the JKG JSON.
        write_delimiters = len(list_new_unflat_concepts) > 0
        if write_delimiters:
            self.jkgjson_writer.write_comma()
            self.jkgjson_writer.write_line_feed()

        # Write the complete nested list to output.
        self.jkgjson_writer.write_list_generator(list_name='new Concept nodes (JKGEN)',
                                       list_content=list_new_unflat_concepts,
                                                 total=len(list_new_unflat_concepts))

        # Update the "after" count of Concept nodes.
        node_count = count_existing_concepts + len(list_new_unflat_concepts)
        self._update_node_counts(node_type="Concept", state="after", count=node_count)

        # Unload the list of new unflattened Concept node objects.
        self._unload_item(item_to_unload=list_new_unflat_concepts, item_name='_build_and_write_concept_nodes: list_new_unflat_concepts')

    def _build_new_concept_nodes(self) -> list[dict]:
        """
        Builds a list of unflattened concept objects for all
        new CUIs to which a node's code links, if not already
        present in coderels.
        """

        """
        1. Explode so each linked CUI gets its own row, keeping node_label aligned.
           
           The equivalence algorithm (get_cuis_for_nodes) will not assign a CUI for 
           a node that was added to the nodes list from the edge file and that already
           has a CUI defined in JKG. Drop references to these nodes.
        """
        df_exploded = (
            self.jkgen.nodes[['cuis', 'node_label']]
            .explode('cuis')
            .rename(columns={'cuis': 'cui'})
        ).dropna() # from edge nodes added to nodes list

        """
        Load the existing coderels from the JKG JSON.
        """
        self.jkgjson.coderels = self.jkgjson.load_dataframe(filename='coderels')

        # 2. Compute existing CUIs once as a set — O(1) lookups
        if self.jkgjson.coderels.empty:
            existing_cuis = set()
        else:
            existing_cuis = set(self.jkgjson.coderels['start_id'])

        # Unload coderels
        self._unload_item(item_to_unload=self.jkgjson.coderels, item_name='JKG JSON: coderels')

        # 3. Filter to only new CUIs in a single pass
        df_new = df_exploded[~df_exploded['cui'].isin(existing_cuis)]

        # 4. Any UMLS CUIs will be for problematic concepts--e.g., obsolete.
        df_new = df_new[~df_new['cui'].str.startswith('UMLS:')]


        #5. Drop duplicate pref_terms.
        df_new = df_new.drop_duplicates(subset='cui', keep='first')

        # Unload exploded DataFrame.
        self._unload_item(item_to_unload=df_exploded, item_name='_build_new_concept_nodes: df_exploded')

        # 4. Build the result. Wrap in tqdm.
        sab_upper = self.sab.upper()
        return [
            {
                "labels": ["Concept"],
                "properties": {
                    "id": row.cui,
                    "pref_term": row.node_label,
                    "sab": sab_upper
                }
            }
            for row in tqdm(df_new.itertuples(index=False), total=len(df_new), desc="Building new concept nodes (JKG JSON)")
        ]

    def _build_and_write_term_nodes(self):
        """
        Does the following:
        1. Builds a list of unflattened Term nodes for new terms for nodes
           from the JKGEN.
        2. Appends the list to the list of flattened Term node objects
           from the JKG JSON.
        3. Unflattens the combined list.
        3. Writes the combined list to output.

        """

        ##############
        # EXISTING Term NODES
        ##############

        # Load a DataFrame of existing Term nodes from the JKG JSON.
        self.jkgjson.term_nodes = self.jkgjson.load_dataframe(filename='term_nodes')

        # Convert the DataFrame of flattened original term nodes to a list of unflattened (nested) objects.
        list_unflat_terms = self._convert_flat_dataframe_to_unflat_list(df_flat=self.jkgjson.term_nodes,
                                                                        progress_display='existing Term nodes (JKG JSON)')
        # Write necessary delimiters to the JKG JSON.
        write_delimiters = len(list_unflat_terms) > 0
        if write_delimiters:
            self.jkgjson_writer.write_comma()
            self.jkgjson_writer.write_line_feed()

        # Update "before" count of Term nodes.
        node_count = len(list_unflat_terms)
        self._update_node_counts(node_type="Term", state="before", count=node_count)

        # Write the complete nested list to output.
        self.jkgjson_writer.write_list_generator(list_name='existing Term nodes (JKG JSON)',
                                                 list_content=list_unflat_terms,
                                                 total=node_count)

        # Unload the list of new term nodes.
        self._unload_item(item_to_unload=list_unflat_terms,
                          item_name='_build_and_write_term_nodes: list_unflat_terms')

        ##############
        # NEW Term NODES
        ##############

        # Build list of unflattened objects for new term nodes.
        list_new_unflat_terms = self._build_new_term_nodes()

        # Write necessary delimiters to the JKG JSON.
        write_delimiters = len(list_new_unflat_terms) > 0
        if write_delimiters:
            self.jkgjson_writer.write_comma()
            self.jkgjson_writer.write_line_feed()

        # Write the new nested list to output.
        self.jkgjson_writer.write_list_generator(list_name='new Term nodes (JKGEN)',
                                                 list_content=list_new_unflat_terms,
                                                 total=len(list_new_unflat_terms))

        # Update "after" count of Term nodes.
        node_count = node_count + len(list_new_unflat_terms)
        self._update_node_counts(node_type="Term", state="after", count=node_count)
        
        # Unload the list of new term nodes.
        self._unload_item(item_to_unload=list_new_unflat_terms,
                          item_name='_build_and_write_term_nodes: list_new_unflat_terms')


    def _build_new_term_nodes(self) -> list[dict]:
        """
        Builds Term objects for the JKG JSON nodes array from a JKGEN node.
        :return: list of Term objects (dicts) for:
                 - the node
                 - the node's synonyms
        """
        listret = []

        """
            Keys with the "properties_" index will eventually
            be "unflattened" and moved to a nested dict.
            
            First, build Terms for the node's preferred term, corresponding to the 
            node_label field.
        """

        # Drop duplicates.
        df_nodes= self.jkgen.nodes.drop_duplicates(subset='node_label')

        # Filter to terms that are not already in JKGJSON.
        if not self.jkgjson.term_nodes.empty:
            df_nodes = df_nodes.merge(self.jkgjson.term_nodes,
                                                   how='left',
                                                   left_on='node_label',
                                                   right_on='properties_id')

            df_nodes = df_nodes[df_nodes['properties_id'].isnull()]

        listret.extend(
            [
                {
                    "labels": ["Term"],
                    "properties": {
                        "id": row.node_label
                    }
                }
                for row in tqdm(df_nodes.itertuples(), total=len(df_nodes), desc="Building new Term nodes for node preferred terms (JKGEN)")
            ]
        )

        # Build Terms for the node's synonyms.
        # Explode on synonyms list.
        df_exploded_syn = (
            self.jkgen.nodes[['node_id', 'node_synonyms']]
            .explode('node_synonyms')
            .rename(columns={'node_synonyms': 'node_synonym'})
            .reset_index(drop=True)
        ).dropna(subset=['node_synonym'])

        # Only add terms if there are synonyms.
        df_exploded_syn = df_exploded_syn[df_exploded_syn['node_synonym'] != '']

        # Drop duplicates.
        df_exploded_syn = df_exploded_syn.drop_duplicates(subset='node_synonym')

        # Only add terms for synonyms that are not already in either
        # new preferred terms or existing terms.
        if not self.jkgen.nodes.empty:
            df_exploded_syn = df_exploded_syn.merge(self.jkgen.nodes,
                                            how='left',
                                            left_on='node_synonym',
                                            right_on='node_label')
            df_exploded_syn = df_exploded_syn[df_exploded_syn['node_label'].isnull()]

        if not df_exploded_syn.empty:
            df_exploded_syn = df_exploded_syn.drop_duplicates(subset='node_synonym')

            if not self.jkgjson.term_nodes.empty:
                df_exploded_syn = (df_exploded_syn.merge(self.jkgjson.term_nodes,
                               how='left',
                               left_on='node_synonym',
                               right_on='properties_id')
                                   .rename(columns={'properties_id_y': 'properties_id_'}))

                if not df_exploded_syn.empty:
                    df_exploded_syn = df_exploded_syn[df_exploded_syn['properties_id'].isnull()]

        listret.extend(
            [
                {
                    "labels": ["Term"],
                    "properties": {
                        "id": row.node_synonym
                    }
                }
                for row in
                tqdm(df_exploded_syn.itertuples(), total=len(df_exploded_syn), desc="Building new Term nodes for node synonyms (JKGEN)")
            ]
        )

        return listret

    def _build_and_write_rels_array(self):
        """
        Does the following:
        1. Converts information from the JKGEN edges file
           into lists of new rels objects of types:
           a. "coderels"--concept to term (node)
           b. rels--concept-to-concept
        2. Combines the lists of new rel objects with
           corresponding lists of original rel objects from
           the JKGJSON
        3. Writes lists in order to the rels array of the
           new JKGJSON file:
           a. existing non-CODE rels
           b. new non-CODE rels
           c. existing CODE rels
           d. new CODE rels

        """

        ##############
        # EXISTING non-CODE RELS
        ##############

        # Load DataFrame of existing rels from the temporary file.
        self.jkgjson.rels = self.jkgjson.load_dataframe(filename='rels')

        # Update "before" count of non-CODE rels.
        count_existing_rels = len(self.jkgjson.rels)
        self._update_node_counts(node_type="non-CODE rels", state="before", count=count_existing_rels)

        progress_display = 'existing non-CODE rels (JKGJSON)'

        # Unflatten DataFrame of existing non-CODE rels and write to the JKG JSON.
        self._unflatten_dataframe_and_write_list_generator(df_flat=self.jkgjson.rels,
                                                           progress_display=progress_display,
                                                           total=count_existing_rels)

        # Unload list of existing non-CODE rels.
        self._unload_item(item_to_unload=self.jkgjson.rels, item_name=progress_display)

        ##############
        # NEW non-CODE RELS
        ##############

        list_new_rels = self._build_new_non_coderels()
        count_new_rels = len(list_new_rels)

        # Write necessary delimiters to the JKG JSON
        if count_existing_rels > 0 and count_new_rels > 0:
            self.jkgjson_writer.write_comma()
            self.jkgjson_writer.write_line_feed()

        # Update "after" count of non-CODE rels.
        count_rels = count_existing_rels + count_new_rels
        self._update_node_counts(node_type="non-CODE rels", state="after", count=count_rels)

        progress_display = 'new non-CODE rels (JKGEN)'

        # Convert list of flattened new rels objects to a list of "unflattened" (nested) new rels objects.
        list_unflat_new_rels = self._unflatten_objects(list_flat_objects=list_new_rels, progress_display=progress_display)

        # Unload list of flattened new rels objects.
        self._unload_item(item_to_unload=list_new_rels,item_name=progress_display)

        # Write list of unflattened new rels objects.
        self.jkgjson_writer.write_list_generator(list_name=progress_display,
                                                 list_content=list_unflat_new_rels,
                                                 total=count_rels)

        # Unload list of unflattened new rels objects.
        self._unload_item(item_to_unload=list_unflat_new_rels, item_name='_build_and_write_rels_array: list_unflat_new_rels')

        ##############
        # EXISTING CODE RELS
        ##############

        # Load the DataFrame of existing CODE rels from the temporary file.
        self.jkgjson.coderels = self.jkgjson.load_dataframe(filename='coderels')

        # Update "before" count of CODE rels.
        count_existing_coderels= len(self.jkgjson.coderels)
        self._update_node_counts(node_type="CODE rels", state="before", count=count_existing_coderels)

        # Write necessary delimiters to the JKG JSON.
        if count_existing_coderels > 0 and count_new_rels > 0:
            self.jkgjson_writer.write_comma()
            self.jkgjson_writer.write_line_feed()

        # Convert DataFrame of existing CODE rels to an unflattened (nested) list and write to output.
        self._unflatten_dataframe_and_write_list_generator(df_flat=self.jkgjson.coderels,
                                                 progress_display='existing CODE rels (JKGJSON)',
                                                           total=len(self.jkgjson.coderels))

        # Unload DataFrame of existing CODE rels.
        self._unload_item(item_to_unload=self.jkgjson.coderels,
                          item_name='_build_and_write_rels_array: self.jkgjson.coderels')

        ##############
        # NEW CODE RELS
        ##############

        # Build list of new coderels for the nodes and their synonyms.

        list_new_coderels = self._build_new_coderels()

        # Update "after" count of CODE rels.
        count_new_coderels = len(list_new_coderels)
        count_coderels = count_new_coderels + count_existing_coderels
        self._update_node_counts(node_type="CODE rels", state="after", count=count_coderels)

        # Write necessary delimiters to the JKG JSON.
        if count_new_coderels > 0 and count_existing_coderels > 0:
            self.jkgjson_writer.write_comma()
            self.jkgjson_writer.write_line_feed()

        progress_display = 'new CODE rels'

        # Convert list of flattened new coderel objects to a list of "unflattened" (nested) new coderel objects.
        list_unflat_new_coderels=self._unflatten_objects(list_flat_objects=list_new_coderels,
                                                         progress_display=progress_display)

        # Unload list of unflattened new  coderels.
        self._unload_item(item_to_unload=list_new_coderels, item_name=progress_display)

        # Write unflattened list of new coderels.
        self.jkgjson_writer.write_list_generator(list_name=progress_display,
                                                 list_content=list_unflat_new_coderels,
                                                 total=count_new_coderels)

        # Unload unflattened list of new coderels.
        self._unload_item(item_to_unload=list_unflat_new_coderels,
                          item_name='_build_and_write_rels_array: list_unflat_new_coderels')

    def _add_assigned_cui(self,cuis, assigned_cui)->list[str]:
        """
        Used in vectorized function _add_assigned_cuis_to_nodes.

        :param cuis: the value of the cuis field in the nodes dataframe
        :param assigned_cui: the assigned_cui field in the node
        :return: concatenated list
        """

        if pd.notna(assigned_cui) and assigned_cui not in cuis:
            return cuis + [assigned_cui]
        return cuis

    def _add_assigned_cuis_to_nodes(self):

        """
        The equivalence logic assigns to a node a set of concepts
        that corresponds to cross-references.
        By default, the assigned cui is the first cui in the list.

        The preferred concept logic may override this assignment
        with a minted concept for the case of nodes that share concepts.

        Add any minted concepts to the list of assigned concepts
        so that concepts and coderels will be built for the minted concepts.

        """
        self.jkgen.nodes['cuis'] = [
            self._add_assigned_cui(cuis, assigned_cui)
            for cuis, assigned_cui in zip(self.jkgen.nodes['cuis'], self.jkgen.nodes['assigned_cui'])
        ]

    import pandas as pd

    def _missing(self,value):
        """
        Boolean check: is the value missing (None or NaN)?
        :param value:
        :return:
        """
        return value is None or pd.isna(value) or value == ""

    def _optional_string(self,value):
        """
        Formats optional string values with a default.
        :param value:
        :return:
        """
        return "" if self._missing(value) else str(value)

    def _optional_float(self,value):
        """
        Formats optional float values with a default.
        :param value:
        :return:
        """
        return None if self._missing(value) else float(value)

    def _nullable_float(self,value):
        """
        Formats optional float values with a default.
        :param value:
        :return:
        """

        #return None if self._missing(value) else float(value)
        if self._missing(value):
            return None
        else:
            return float(value)

    def _is_a_number_or_numeric_string(self,value):

        if isinstance(value, bool):
            return False

        if isinstance(value, (int, float, Decimal)):
            return True

        if isinstance(value, str):
            try:
                return Decimal(value).is_finite()
            except InvalidOperation:
                return False

        return False

    def _build_coderel_row(self,tty:str, row:tuple[Any, ...]):
        """
        Builds a single CODE rel dict from an itertuples() row (namedtuple),
        handling optional fields safely.

        :param tty: the tty (term type) for the coderel--PT or SY
        :param row: a namedtuple yielded by df_new_coderels.itertuples()
        :raises Exception: if the row contains a field not in EXPECTED_COLUMNS_*
        """

        """
        Define the set of columns expected in df_new_coderels, including optional ones.
        PT rows are not exploded, so the node_synonyms field is a list.
        """
        EXPECTED_COLUMNS_PT = {
            "cuis", "node_label", "node_definition", "node_id",
            "evidence_class", "value", "lowerbound", "upperbound", "unit",
            "node_synonyms", "node_dbxrefs","assigned_cui","assignment_comment"
        }
        """
        SY rows are from a DataFrame exploded on the node_synonyms field, with the corresponding
        field named node_synonym.
        """
        EXPECTED_COLUMNS_SY = {
            "cuis", "node_label", "node_definition", "node_id",
            "evidence_class", "value", "lowerbound", "upperbound", "unit",
            "node_synonym", "node_dbxrefs", "assigned_cui", "assignment_comment"
        }

        """
        Check for unexpected row columns.
        itertuples() namedtuples expose fields via _fields. 
        "Index" is added automatically by pandas and is not a data column, so exclude it.
        """
        row_fields = set(row._fields) - {"Index"}

        #if tty == "PT":
            #unexpected = row_fields - EXPECTED_COLUMNS_PT
        #else:
            #unexpected = row_fields - EXPECTED_COLUMNS_SY

        #if unexpected:
           # raise Exception(f"Unexpected field(s) in row for tty={tty}: {sorted(unexpected)}")

        # Optional attribute-related fields
        has_evidence_class = self._optional_string(getattr(row, "evidence_class", None)) != ""
        has_value = self._optional_string(getattr(row, "value", None)) != ""
        has_valuestr = self._optional_string(getattr(row, "valuestr", None)) != ""
        has_lowerbound = self._optional_string(getattr(row, "lowerbound", None)) != ""
        has_upperbound = self._optional_string(getattr(row, "upperbound", None)) != ""
        has_unit = self._optional_string(getattr(row, "unit", None)) != '"'

        if tty == "PT":
            """
            Get value and  valuestr.
            Based on the current set of SABs,
            1. evidence_class can be a numeric value.
            2. evidence_class can be a string value.
            3. There is no column named "evidence_class" in the row, but there is a "value" column, anc the value 
               can be
               a. numeric 
               b. string
               c. None
            """

            if has_evidence_class:
                # Map the value of evidence_class to either value or valuestr based on type.
                evidence_class = row.get("evidence_class")

                if self._is_a_number_or_numeric_string(value=evidence_class):
                    value = evidence_class
                    valuestr = str(value)
                    has_valuestr = True
                else:
                    valuestr = evidence_class
                    has_valuestr = True
                    value = None
                    has_value = False
            else:
                # If there is no evidence_class, check for a value.
                # Use case: STRING - empty value column
                value = self._optional_string(getattr(row, "value", None))
                #valuestr = self._optional_string(getattr(row, "valuestr", None))
                if has_value:
                    if self._is_a_number_or_numeric_string(value=value):
                        valuestr = str(value)
                        has_valuestr = True
                        if isinstance(value, int):
                            value = int(value)
                            has_value=True
                        else:
                            value = float(value)
                            has_value = True

                    else:
                        valuestr = value
                        has_valuestr = True
                        value = None
                        has_value = False
                else:
                    valuestr = None
                    has_valuestr = False

            return {
                "label": "CODE",
                #"start_id": row.cui,
                "start_id": row.assigned_cui,
                "end_id": row.node_label,
                "properties_sab": self.sab,
                "properties_def": row.node_definition,
                "properties_codeid": row.node_id,
                "properties_tty": tty,
                # Optional keys: null/None when not present, rather than empty string,
                # so downstream Parquet/Arrow typing is consistent (nullable column).
                "properties_attribute": "evidence_class" if has_evidence_class else "",
                "properties_valuestr": valuestr if has_valuestr else "",
                "properties_value": value if has_value else None,
                #"properties_valuestr": self._optional_string(getattr(row, "value", None)) if has_value else "",
                #"properties_value": self._nullable_float(getattr(row, "value", None)) if has_value else None,
                "properties_lowerbound": self._nullable_float(getattr(row, "lowerbound", None) if has_lowerbound else None),
                "properties_upperbound": self._nullable_float(getattr(row, "upperbound", None) if has_upperbound else None),
                "properties_unit": self._optional_string(getattr(row, "unit", None) if has_unit else "")
            }
        else:
            # Synonym (tty=SY)
            return {
                "label": "CODE",
                "start_id": row.assigned_cui,
                "end_id": row.node_synonym, # synonym instead of label
                "properties_sab": self.sab,
                "properties_def": "", # The synonym does not get the definition.
                "properties_codeid": row.node_id,
                "properties_tty": "SY",
                # Optional keys are null,
                # so downstream Parquet/Arrow typing is consistent (nullable column).
                "properties_attribute": "",
                "properties_valuestr": "",
                "properties_value": None,
                "properties_lowerbound": None,
                "properties_upperbound": None,
                "properties_unit": "",
            }


    def _build_new_coderels(self)-> list[dict]:
        """
        Builds a list of new coderel objects for the JKG JSON rels array from JKGEN nodes.

        :return: list of coderel objects (dicts) for:
             - the node
             - the node's synonyms
        """

        list_new_coderels = []

        """
        Explode the DataFrame of JKGEN nodes on the CUIs that
        were assigned by the equivalence class algorithm.
        
        First, add any CUIs that were minted by the preferred concept
        logic (aka the exhaustion logic).
        """

        """
        Drop any nodes that are actually UMLS CUIs.
        These are usually objects of predicates in the edge file.
        These do not need coderels.
        """
        df_nodes = self.jkgen.nodes.copy()
        df_nodes=df_nodes[~df_nodes['node_id'].str.startswith('UMLS:')]

        #df_nodes_exploded_on_cuis = (
            #df_nodes.explode('cuis')
            #.rename(columns={'cuis': 'cui'})
            #.reset_index(drop=True)
        #)

        #df_new_coderels = df_nodes_exploded_on_cuis
        df_new_coderels = df_nodes

        """
            The nodes DataFrame is flattened.
             
            The nodes file can include optional columns that correspond to coderel properties for:
            attribute
            valuestr
            value
            upperbound
            lowerbound
            unit
            
            Add any values from optional columns with a "properties_" prefix to indicate that they will
            be in the eventual nested properties object.
            e.g., if the nodes file has a column "X", the properties 
            dict will contain a key "X".

        """

        """
        Build the flattened coderels that correspond to the PT term type for
        new concepts. These will link a Concept node object
        to a Term node object corresponding to the node label, with
        properties that define the node's code.
    
        Write optional properties to the PT term.
        """

        list_new_coderels.extend(
            [
                self._build_coderel_row(row=row,tty='PT')
                for row in tqdm(
                df_new_coderels.itertuples(),
                total=len(df_new_coderels),
                desc="Building Coderel objects for new concepts (term type = PT)",
            )
            ]
        )

        # Unload the exploded DataFrame.
        #self._unload_item(item_to_unload=df_nodes_exploded_on_cuis,item_name='_build_new_coderels: df_nodes_exploded_on_cuis')

        """
        Build the flattened coderels that correspond to the SY term type for
        new concepts. These will link a Concept node object
        to a Term node object corresponding to each synonym, with
        properties that define the node's code.
        
        """

        # Explode again, this time on synonyms list.
        df_exploded_on_cuis_synonyms = (
            df_new_coderels
            .explode('node_synonyms')
            .rename(columns={'node_synonyms': 'node_synonym'})
            .reset_index(drop=True)
        )
        # Filter to codes with synonyms.
        df_exploded_on_cuis_synonyms = df_exploded_on_cuis_synonyms[df_exploded_on_cuis_synonyms['node_synonym']!='']


        # Terms of type SY do not get the definition.
        list_new_coderels.extend(
            [
                self._build_coderel_row(row=row, tty='SY')
                for row in tqdm(
                df_exploded_on_cuis_synonyms.itertuples(),
                total=len(df_exploded_on_cuis_synonyms),
                desc="Building Coderel objects for new concepts (term type = SY)",
            )
            ]
        )
        return list_new_coderels

    def _parse_cui_list(self, val):
        """
        Parse a cui value.
        :param val: representation of a CUI that may be:
                    - a list string
                    - an empty list string
                    - NaN

        """

        if pd.isna(val) if not isinstance(val, list) else False:
            return []
        if isinstance(val, list):
            return val
        try:
            parsed = ast.literal_eval(val)
            return parsed if isinstance(parsed, list) else []
        except (ValueError, SyntaxError):
            return []


    def _mint_new_cui(self, code:Any) -> str:
        """
        Mints a new CUI based on a code.
        :param code: code, presumably in format SAB:code
        """
        if type(code) == str:
            return code #+ ' CUI'
        elif type(code) == pd.Series:
            return code.iloc[0] #+ ' CUI'
        else:
            raise TypeError(f"Minting new CUI: Unknown type for code {code}")

    def _get_cuis_for_nodes(self) -> pd.Series:
        """

        Implements the UBKG-JKG equivalence class algorithm.

        Identifies the CUIs for the concepts to which to link
        JKGEN nodes, based on a ranked evaluation of the cross-references
        (dbxrefs) for each JKGEN node.

        ---
        The dbxref column of each row in the DataFrame
        is a pipe-delimited list of cross-references.

        Examples:
        node_id           node_dbxrefs
        UBERON:0001748    emapa:35663|fma:55566|umls:c0927176|ma:0002676|ncit:c33265
        UBERON:0005030    fma:59772
        MP:0011739        cl:0002084

        Cross-references can be of the following types:
        1. A UMLS CUI (e.g., umls:c0927176). The dbxref is a "direct equivalence"
           --i.e., the node is explicitly mapped to a UMLS CUI.
        2. Codes linked to CUIs that are in the JKG JSON. The dbxref is a
           "transitive equivalence".
           Transitive codes are of two types:
           a. A code from a UMLS vocabulary that has a dbxref to a UMLS CUI.
              In the case of UBERON:0005030, FMA is a UMLS vocabulary,
              and fma:55566 has a UMLS CUI.
           b. A code from a non-UMLS vocabulary that was ingested into JKG
              prior to the current ingestion, with a non-UMLS CUI.
              This is known as an "other code". MP:0011739 is an example: its
              dbxref is to CL:0002084. When CL is ingested prior to MP,
              it has a CUI ("CL:0002084 CUI") in JKGJSON.

        The available CUIs for a code from a vocabulary (SAB)
        are ranked in order of preference:
        1. the first direct UMLS CUI
        2. the first UMLS CUI for a transitive code
        3. the first other CUI for a transitive code
        4. the node itself, if the node is a CUI
        5. a CUI minted from the code
        """

        self.ulog.print_and_logger_info("* IDENTIFYING CUIS FOR NODES")

        utimer = UbkgTimer(display_msg="** Expanding dbxrefs")
        direct_umls_map = {}
        other_umls_map = {}
        other_non_umls_map = {}
        node_cui_map = {}

        """
        1. Explode to one row per dbxref.
        
        In other words, transform the DataFrame rows  
        
            from original:
            node_id node_dbxrefs
            node1   SAB1:Code1|SAB2:Code2
            
            to:
            node_id node_dbxrefs
            node1   [SAB1:Code1, SAB2:Code2]
            (done by JKGEdgeNode object)
        
            then to:
            node_id node_dbxrefs
            node1   SAB1:Code1
            node1   SAB2:Code2
        """

        #df_nodes = self.jkgen.nodes.copy()

        df_exploded = self.jkgen.nodes[['node_id', 'node_dbxrefs']].explode('node_dbxrefs').reset_index(drop=True)
        utimer.stop()

        utimer = UbkgTimer(display_msg="** Standardizing dbxref codes")
        """
        2. Standardize dbxref codes, grouping by SAB. 
           (The standardization of a code depends on the code SAB.)
           a. Extract SABs from dbxref codes.
           b. Convert each dbxref into a Series to standardize the code.
           c. Group standardized codes by SAB.
           d. Collect standardized codes into lists.
        """
        # 2a.
        df_exploded['sab'] = df_exploded['node_dbxrefs'].str.split(':').str[0]
        # 2b-d.
        if df_exploded.empty:
            # Default empty Series.
            df_exploded['node_dbxrefs'] = pd.Series(dtype=str)
        else:
            df_exploded['node_dbxrefs'] = pd.concat([
                pd.Series(
                    self.ustand.standardize_code(x=group['node_dbxrefs'], sab=sab_val).tolist(),
                    index=group.index
                )
                for sab_val, group in df_exploded.groupby('sab')
            ])
        utimer.stop()

        utimer = UbkgTimer(display_msg="** Identifying direct UMLS CUIs")
        """
        3. Identify direct UMLS CUIs--dbxrefs that start with 'umls:' or "umls cui:" (DOID)
           a. Filter to only those dbxrefs that start with UMLS.
           b. Filter to only those UMLS dbxrefs that are in the existing JKG JSON--i.e., those 
              that are not obsolete or suppressed (e.g., from merging between releases of the UMLS).
           c. Create a "map" of dbxref to lists of UMLS CUIs. 
              Group by node_id and collect UMLS CUIs into lists.
        """
        # 3a.
        # In dbxrefs, UMLS CUIs are in lowercase.
        df_direct_umls = df_exploded.copy()
        df_direct_umls = df_direct_umls[df_direct_umls['node_dbxrefs'].str.lower().str.startswith('umls')]
        df_direct_umls['node_dbxrefs'] = df_direct_umls['node_dbxrefs'].apply(lambda x: str(x).upper())
        # Handle case of DOID.
        df_direct_umls['node_dbxrefs'] = df_direct_umls['node_dbxrefs'].apply(lambda x: str(x).replace('CUI ', ''))


        """
        3b. Filter out obsolete or suppressed UMLS CUIs.
        """

        if self.jkgjson.coderels.empty:
            direct_umls_map = {}
        else:
            df_direct_umls = (df_direct_umls.merge(self.jkgjson.coderels,
                                          how='left',
                                          left_on='node_dbxrefs',
                                          right_on='start_id')
                        .rename(columns={'node_label_x': 'node_label'}))

            # Log coderels that refer to suppressed/obsolete UMLS CUIs.
            df_obsolete_umls = df_direct_umls[df_direct_umls['start_id'].isnull()].copy()
            outfile = os.path.join(self.sab_jkg_dir, 'obsolete_umls_cuis.tsv')
            df_obsolete_umls.to_csv(outfile, sep='\t', index=False)

            """
            Keep only direct UMLS CUIs dbxrefs that are not suppressed/obsolete. 
            The script will mint new concepts for these codes.
            """
            df_direct_umls = df_direct_umls[df_direct_umls['start_id'].notnull()].copy()

            """
            3c.
            The map is a dict in format
            {'UBERON:0001794':[UMLS:c1512783]...}
            """
            direct_umls_map = (
                df_direct_umls.groupby('node_id', sort=False)['node_dbxrefs']
                .apply(lambda x: x.dropna().unique().tolist())
                .to_dict()
            )

        utimer.stop()
        utimer = UbkgTimer(display_msg="** Identifying other CUIs")

        """
        4. Identify "other CUIs"--dbxrefs with codes that have CUIs in coderels.
           a. Merge against coderels.
           b. Group by node_id and collect CUIs into lists.
           c. Distinguish CUIs by whether they are from the UMLS or a non-UMLS SAB.
           
        """
        if self.jkgjson.coderels.empty:
            """
            Defensive, as it is unlikely that the JKG JSON will have 
            no concept-code links. 
            It can happen if the source JKG JSON is actually one of 
            the "batched" files that contain only a nodes array.
            """
            df_other = df_exploded
            other_umls_map = {}
            other_non_umls_map = {}
        else:
            """
            Get the other CUIs for each dbxref from coderels.
            The merge renames the node label, so restore the header.
            """
            df_other = (df_exploded.merge(self.jkgjson.coderels,
                                          how='left',
                                          left_on='node_dbxrefs',
                                          right_on='properties_codeid')
                        .rename(columns={'node_label_x': 'node_label'}))

            """
            4b. Split other CUIs into UMLS and non-UMLS
            The filter on dbxrefs not including UMLS prevents
            direct UMLS dbxrefs from being included again here.
            """

            df_other_umls = df_other[
                df_other['start_id'].str.startswith('UMLS', na=False) &
                ~df_other['node_dbxrefs'].str.upper().str.startswith('UMLS', na=False)
                ]
            df_other_non_umls = df_other[~df_other['start_id'].str.startswith('UMLS', na=False)]

            """
            Create "maps" of dbxrefs to lists of CUIs. 
            These maps are dicts with a dbxref for a key
            and a value that is a list of CUIs--e.g.,
            {'UBERON:0000006': ['UMLS:C0022131'],...}
            """

            other_umls_map = (
                df_other_umls.groupby('node_id')['start_id']
                .apply(lambda x: x.dropna().unique().tolist())
                .to_dict()
            )

            other_non_umls_map = (
                df_other_non_umls.groupby('node_id')['start_id']
                .apply(lambda x: x.dropna().unique().tolist())
                .to_dict()
            )

            # Unload analysis DataFrames that are no longer needed.
            self._unload_item(item_to_unload=df_exploded,item_name='get_cui_for_nodes: df_exploded')
            self._unload_item(item_to_unload=df_direct_umls,item_name='get_cui_for_nodes: df_direct_umls')
            self._unload_item(item_to_unload=df_other,item_name='get_cui_for_nodes: df_other')
            self._unload_item(item_to_unload=df_other_umls,item_name='get_cui_for_nodes: df_other_umls')
            self._unload_item(item_to_unload=df_other_non_umls,item_name='get_cui_for_nodes: df_other_non_umls')

            utimer.stop()

            utimer = UbkgTimer(display_msg="** Identifying nodes with existing CUIs")
            """
            Identify any nodes that already have a CUI.    
            A node_id can be either a code or a CUI, so join on both
            codeid and start_id.        
            """

            """
            1. Identify in the existing set of coderels the codes that
               map to CUIs. Rename the codeid to node_id and merge against
               the node_id in the JKGEN node set to get the JKGEN nodes
               that are codes with CUIs.
            """
            df_node_to_cui = self.jkgjson.coderels[['properties_codeid', 'start_id']].rename(
                columns={'properties_codeid': 'node_id', 'start_id': 'cui'}
            )

            """
            2. Identify the CUIs in the existing set of coderels. 
               Merging this against the node_id in the JKGEN node set to 
               get JKGEN nodes that are CUIs.
            """
            df_node_as_cui = self.jkgjson.coderels[['start_id']].drop_duplicates().rename(
                columns={'start_id': 'node_id'}
            )
            df_node_as_cui['cui'] = df_node_as_cui['node_id']


            """
            Concatenate the sets of 
            "CUIs that map to nodes" 
            and 
            "CUIs that are nodes"
            to get unique set of node-CUI maps
            (because a node with a minted CUI will have a row in each set)
            """
            df_node_cui = pd.concat([df_node_to_cui, df_node_as_cui], ignore_index=True)#
            df_node_cui = df_node_cui.drop_duplicates(subset='node_id', keep='first')

            # Map nodes in node file to CUIs.
            df_nodes_with_cuis = self.jkgen.nodes.merge(df_node_cui, how='inner', on='node_id')
            debug = os.path.join(self.sab_jkg_dir,'df_nodes_with_cuis.csv')
            df_nodes_with_cuis.to_csv(debug, index=False)

            node_cui_map = (
                df_nodes_with_cuis.groupby('node_id')['cui']
                .apply(lambda x: x.dropna().unique().tolist())
                .to_dict()
            )

            self._unload_item(item_to_unload=df_node_as_cui,item_name='get_cui_for_nodes: df_node_as_cui')
            self._unload_item(item_to_unload=df_node_to_cui,item_name='get_cui_for_nodes: df_node_to_cui')
            self._unload_item(item_to_unload=df_node_cui,item_name='get_cui_for_nodes: df_node_cui')
            self._unload_item(item_to_unload=df_nodes_with_cuis,item_name='get_cui_for_nodes: df_nodes_with_cuis')

            """
            Identify CUIs for the node_id. Select the first CUI from lists 
            in order of:
            1. direct UMLS CUIs
            2. other UMLS CUIs
            3. other non-UMLS CUIs
            
            If no CUI identified, then check whether the node itself is 
            linked to a CUI. If not, then mint a new CUI.
                
            """

        utimer.stop()

        return self.jkgen.nodes['node_id'].map(
        lambda node_id: self._get_cuis_from_maps(
            node_id=node_id,
            direct_umls_map=direct_umls_map,
            other_umls_map=other_umls_map,
            other_non_umls_map=other_non_umls_map,
            node_cui_map=node_cui_map
        )
    )

    def _get_cuis_from_maps(self, node_id: str,
                                direct_umls_map: dict,
                                other_umls_map: dict,
                                other_non_umls_map: dict,
                                node_cui_map: dict) -> list[str]:

        """
        Selects all available CUIs for a node's code, using map objects
        built in the _get_cuis_for_nodes function.

        :param node_id: code for a node
        :param direct_umls_map: map of nodes to direct UMLS CUIs
        :param other_umls_map: map of nodes to other UMLS CUIs
        :param other_non_umls_map: map of nodes to other non-UMLS CUIs
        :param node_cui_map: map of existing CUIs for the node

        Each map has keys that are codes from the JKGEN node file, with
        values that are lists of CUIs--e.g.,
        # {'UBERON:0001794':[UMLS:c1512783]...}

        :return: a list of CUI strings

        Rule: only consider cross-references for a node that shares
        SAB with the ingestion SAB--i.e., cross-references from the
        source that maintains the code for the node.

        """

        # Check the maps of code to CUIs.
        direct_umls_cuis = direct_umls_map.get(node_id, [])
        other_umls_cuis = other_umls_map.get(node_id, [])
        other_non_umls_cuis = other_non_umls_map.get(node_id, [])
        node_cuis = node_cui_map.get(node_id, [])

        all_cuis = []


        """
        Assignment logic:
        1. Check whether
           the node itself either is a UMLS CUI or has a link to a CUI.
        2. If the node is neither a UMLS CUI or lined to a CUI,
           Order of preference for dbxrefs:
           a. Direct UMLS CUIs
           b. Other UMLS CUIs
           c. Other non-UMLS CUis
        3. If no other CUIs, then mint a new CUI.
        
        """

        if node_cuis:
            all_cuis = all_cuis + node_cuis
        if direct_umls_cuis:
            all_cuis = all_cuis + direct_umls_cuis
        if other_umls_cuis:
            all_cuis = all_cuis + other_umls_cuis
        if other_non_umls_cuis:
            all_cuis = all_cuis + other_non_umls_cuis

        if not (direct_umls_cuis or
                other_umls_cuis or
                other_non_umls_cuis or
                node_cuis):
            all_cuis = [self._mint_new_cui(node_id)]

        # DOID formats UMLS CUIs as "umls_cui:x", which is translated to "UMLS CUI:x".
        stripped_all_cuis = []
        for a in all_cuis:
            stripped_all_cuis.append(a.replace(':CUI ',':'))

        # Get unique list of CUIs in original order, by rank.
        return list(dict.fromkeys(stripped_all_cuis))

    def _get_preferred_cui(self):
        """
        Identifies the preferred CUIs for nodes.

        The _get_cuis_for_codes function associates with
        each node in the JKGEN node file a set of CUIs to associate
        with the node's code via coderels, ordered by proximity to
        UMLS CUIs.

        The majority of node codes associate with only one concept,
        which is either an existing concept in the JKG or a concept
        minted expressly for the code.

        There are two cases which must be addressed:
        1. A code associates with multiple concepts.
           This is often a reflection of an ingested SAB that has a
           lower code-concept resolution than that of the JKG.
           An example is UBERON:0000011, which
           maps to both UMLS:C0030510 and UMLS:C1305770.

        2. A concept associates with multiple codes.
           This is often a reflection of an ingested SAB that has
           a higher code-concept resolution than that of the JKG.
           Alternatively, it can be the result of two codes with multiple
           concepts sharing the highest-priority concept.
           An example is UBERON:0001421 and UBERON:0007831, which
           share UMLS:C0427245.

        To accurately replicate the edges of anm ingested SAB
        in the JKG, the code for each ingested node must associate uniquely with
        a JKG concept.
        1. If a code associates with multiple concepts, then
           a rel in JKG involving the code will have multiple paths.
        2. If a concept associates with two codes, then a rel involving
           the codes will be "self-referential" with respect to the
           concept--i.e., a loop.

        """

        self.ulog.print_and_logger_info('Assigning preferred concepts')
        """
        First, select the first concept in the list for each node. 
        Because the list of concepts is ordered by preference
        (i.e., proximity to a UMLS CUI), selecting the first
        concept works for almost all cases.
        """
        self.jkgen.nodes['assigned_cui'] = self.jkgen.nodes['cuis'].str[0]
        self.jkgen.nodes['assignment_comment'] = 'default'

        """
        Next, resolve duplicate assignments via the "exhaustion algorithm".
        For the case in which a node codes shares its default concept assignment
        with another code, look through the available concepts for the code,
        picking the first one that does not already have an assignment.
        If all concepts in the list are already assigned, then 
        mint a new CUI.
        """

        """
        1. Identify nodes that share assigned concepts.
        """
        node_metadata_duplicates = self.jkgen.nodes.groupby(['assigned_cui']).count().reset_index()
        node_metadata_duplicates = node_metadata_duplicates[node_metadata_duplicates['node_id'] > 1]

        """
        2. Exhaustion algorithm:
           For each cui that has shared code assignments,
           a. Get the codes that share assignments to the shared cui.
           b. For each code, find the first assigned concept that has not already been 
              assigned either to the code itself or to another code in the set of codes *from the same vocabulary*.
           c. If no unassigned concepts remain, mint a new cui for the node.
           
        Example:
        node_id         cuis                                default assigned cui
        UBERON:0002637  ['UMLS:C0175276']                   UMLS:C0175276
        UBERON:0002596  ['UMLS:C0175276', 'UMLS:C0228336']  UMLS:C0175276
        
        the set of cuis for the shared codes is ['UMLS:C0175276', 'UMLS:C0228336']
        cui=UMLS:C0175276 is assigned to UBERON:0002637
        cui=UMLS:C0228336 is not assigned to UBERON:0002637 because that code is already assigned
        cui=UMLS:C0228336 is assigned to UBERON:0002596.
        
        If the order of nodes was reversed, then 
        UMLS:C0175276 would be mapped to UBERON:0002596
        UBERON:0002637 would get a minted CUI.
        
        For sets of duplicate nodes that do have the same vocabulary SAB, 
        the first code from each vocabulary will share the duplicated concept.
        e.g.
        HGNC:X - gets the duplicated concept
        OMIM:Y - gets the duplicated concept
        HGNC:Z - gets its first alternate concept
        """

        self.ulog.print_and_logger_info('Exhaustion algorithm for codes that share concept assignments.')
        for cui in tqdm(node_metadata_duplicates['assigned_cui']):
            # Get rows for nodes that share the assigned concept.
            dfduplicatenodes = self.jkgen.nodes[self.jkgen.nodes['assigned_cui'] == cui]

            cui_assigned = []
            shared_node_ids = []

            duplicate_sab = []
            # Loop through nodes.
            for index, rows in dfduplicatenodes.iterrows():
                # Track node for comment display.
                shared_node_ids.append(rows['node_id'])

                """
                    Get vocabulary for node.
                    If the shared CUI has not yet been assigned to a code from the current code's
                    vocabulary, assign the shared CUI; otherwise, loop through the list of alternate CUIs.
                """
                sab = rows['node_id'].split(':')[0]

                if sab not in duplicate_sab or len(duplicate_sab) < 1:
                    duplicate_sab.append(sab)
                    cui_assigned.append(rows['cuis'][0])
                    assigned = True
                else:
                    duplicate_sab.append(sab)
                    assigned = False
                    """
                    Look through concepts assigned to the node.
                    Find the first concept that is not already assigned, if one exists.
                    However, if the concept is identical to the node_id, then
                    override assignment.
           
                    """
                    for c in rows['cuis']:
                        if not (c in cui_assigned):
                            # possible assignment
                            if not assigned:
                                """
                                    If the cui matches the node code, then the cui was minted 
                                    for the code in a prior ingestion and assigned to the code.
                                """
                                if c == rows['node_id']:
                                    cui_assigned.append(c)
                                    assigned = True

                """
                If all the node's assigned concepts were exhausted:
                1. Mint a new cui for the node.
                2. Assign the minted cui.
                """
                if not assigned:
                    cui_assigned.append(self._mint_new_cui(rows['node_id']))

            # Revise CUI assignments.
            # First, update comments in all affected node rows.
            self.jkgen.nodes.loc[self.jkgen.nodes[
                                     'assigned_cui'] == cui, 'assignment_comment'] = f'exhaustion algorithm for shared nodes {shared_node_ids}'

            # Revise those codes that were reassigned by replacing the entire column with the list of mapped cuis.
            self.jkgen.nodes.loc[self.jkgen.nodes['assigned_cui'] == cui, 'assigned_cui'] = cui_assigned

            # Add any newly minted assigned concepts to the lists of node concepts.
            # This results in concepts and coderels being created for the minted concepts.
            self._add_assigned_cuis_to_nodes()

    def _map_restored_custom_col_names(self, dfrels: pd.DataFrame,custom_prop_cols:list):

        """
        Used to restore custom property column names for which a _x suffix was attacjed
        due to naming collisions.
        :param dfrels: Frame of JKGEN rels information
        :param custom_prop_cols: list of custom property column names
        :return: dict to be used in renaming.
        """

        rename_map = {}
        for col in custom_prop_cols:
            if col not in dfrels.columns and f'{col}_x' in dfrels.columns:
                rename_map[f'{col}_x'] = col
        return rename_map

    def _build_new_non_coderelrow(self, row:pd.Series, sab:str):
        """
        Builds a single edge dict from a row of self.jkgen.edges (a pandas Series,
        as passed by DataFrame.apply(..., axis=1)).

        :param row: pandas Series representing one row of the edges DataFrame
        :param sab: source abbreviation to stamp onto the edge
        :raises Exception: if the row contains a column not in EXPECTED_COLUMNS
        """

        """
        The row contains fields from merging.
        """
        #EXPECTED_COLUMNS = {
           # "subject",
           # "predicate",
           # "object",
           # "node_id_x",
           # "node_label_x",
           # "node_definition_x",
            #"node_synonyms_x",
            #"node_dbxrefs_x",
           # "cuis_x",
            #"start_cui",
           # "start_cui",
            #"assignment_comment_x",
            #"node_id_y",
            #"node_label_y",
            #"node_definition_y",
            #"node_synonyms_y",
            #"node_dbxrefs_y",
            #"cuis_y",
            #"end_cui",
            #"assignment_comment_y",
            #"evidence_class",
            #"lowerbound_x",
            #"lowerbound_y",
            #"unit_x",
            #"unit_y",
            #"upperbound_x",
            #"upperbound_y",
            #"value_x",
            #"value_y",
            #"node_namespace_x",
            #"node_namespace_y"
        #}
        #row_columns = set(row.index)

        #unexpected = row_columns - EXPECTED_COLUMNS
        #if unexpected:
            #raise Exception(f"Unexpected field(s) in edge row: {sorted(unexpected)}")

        has_evidence_class = self._optional_string(getattr(row, "evidence_class", None)) != ""
        has_value = self._optional_string(getattr(row, "value_x", None)) != ""
        has_lowerbound = self._optional_string(getattr(row, "lowerbound", None)) != ""
        has_upperbound = self._optional_string(getattr(row, "upperbound", None)) != ""
        has_unit = self._optional_string(getattr(row, "unit", None)) != ""
        value = row.get("value_x")

        if has_evidence_class:
            evidence_class = row.get("evidence_class")

            if self._is_a_number_or_numeric_string(value=evidence_class):
                value = evidence_class
                valuestr = str(evidence_class)
                has_value = True
                has_valuestr = True
            else:
                value = None
                has_value = False
                valuestr = evidence_class
                has_valuestr = True
        else:
            if has_value:
                if self._is_a_number_or_numeric_string(value=value):
                    valuestr = str(value)
                    has_valuestr = True
                    if isinstance(value, int):
                        value = int(value)
                        has_value = True
                    else:
                        value = float(value)
                        has_value = True
                else:
                    valuestr = value
                    has_valuestr = True
                    value = None
            else:
                valuestr = ""
                has_valuestr = False

        return {
            "label": row["predicate"],
            "start_id": row["start_cui"],
            "end_id": row["end_cui"],
            "properties_sab": sab,
            # Optional attribute columns: null when absent rather than omitted,
            # for a consistent/nullable schema.
            "properties_attribute": "evidence_class",# if has_evidence_class else "",
            "properties_valuestr": valuestr if has_valuestr else "",
            "properties_value": value if has_value else None,
            "properties_lowerbound": self._nullable_float(getattr(row, "lowerbound", None)) if has_lowerbound else None,
            "properties_upperbound": self._nullable_float(getattr(row, "upperbound", None)) if has_upperbound  else None,
            "properties_unit": str(getattr(row, "unit", None)) if has_unit else "",
        }

    def _build_new_non_coderels(self) -> list[dict]:
        """
        Translates the edges in a JKGEN edge file to a list of
        new concept-concept relationships for the
        rels array of the JKG JSON.

        """

        utimer = UbkgTimer(display_msg='Building new non-CODE rels.')

        """
        OPTIONAL EDGE PROPERTIES
        The edge file may have columns that
        represent attribute-related edge properties. Include these as flattened
        members of a "properties" object. 

        For each optional column, there will be a corresponding
        "properties_" field. This field will eventually be 
        "unflattened and added to a properties dict in an node object.

        """
        # Set of column names that are not for custom properties.
        base_cols = {
            # Correspond to standard rel keys
            'start_cui',
            'end_cui',
            'predicate',
            'subject',
            'object',
            # merge artifacts
            'properties_sab',
            'properties_def',
            'properties_codeid',
            'properties_tty'
        }
        # Optional property columns.
        custom_prop_cols = [c for c in self.jkgen.edges.columns if c not in base_cols]

        """
        IDENTIFY SUBJECT CUIS
        
        Merge edges against the nodes DataFrame to obtain
        CUIs for JKGEN edge subjects.
       
        """

        self.jkgen.edges = self.jkgen.edges.merge(
            self.jkgen.nodes,
            how='inner',
            left_on='subject',
            right_on='node_id').rename(columns={'assigned_cui': 'start_cui'})

        # Restore names of custom property columns that got a _x suffix due to naming collisions.
        rename_map = self._map_restored_custom_col_names(dfrels=self.jkgen.edges, custom_prop_cols=custom_prop_cols)
        if rename_map:
            self.jkgen.edges = self.jkgen.edges.rename(columns=rename_map)

        """
        IDENTIFY OBJECT CUIS
        
        Merge edges against nodes DataFrame to obtain
        CUIs for JKGEN edge objects.
        
        """

        self.jkgen.edges = self.jkgen.edges.merge(
            self.jkgen.nodes,
            how='inner',
            left_on='object',
            right_on='node_id').rename(columns={'assigned_cui': 'end_cui'})

        # Fix any custom property columns that got a _x suffix due to naming collisions.
        #rename_map = self._map_restored_custom_col_names(dfrels=self.jkgen.edges, custom_prop_cols=custom_prop_cols)
        #if rename_map:
            #self.jkgen.edges = self.jkgen.edges.rename(columns=rename_map)


        utimer.stop()

        # Identify and remove self-referential edges.
        self.ulog.print_and_logger_info('Removing self-referential edges from JKGEN edge file.')
        df_self_edge = self.jkgen.edges[self.jkgen.edges['start_cui'] == self.jkgen.edges['end_cui']]
        self_edge_file = os.path.join(self.sab_jkg_dir, 'self_referential_edges_jkgen.tsv')
        df_self_edge.to_csv(self_edge_file, sep='\t',index=False)
        self._unload_item(item_to_unload=df_self_edge,item_name='_build_new_non_coderels: df_self_edge')

        # Remove self-referential edges.
        self.jkgen.edges=self.jkgen.edges[self.jkgen.edges['start_cui'] != self.jkgen.edges['end_cui']]

        return self.jkgen.edges.apply(
            lambda row: self._build_new_non_coderelrow(row, self.sab), axis=1
        ).tolist()


    def _unflatten_objects(self, progress_display: str = "", list_flat_objects: list = "") -> list:

        """
        Converts a list of flattened JKG JSON objects into a
        "unflattened", or nested, JKG JSON array.

        :param list_flat_objects: list of flattened JKG JSON objects
        :param progress_display: name of list for progress bar
        :return: JKG JSON array

        list_flat_objects can contain a variety of elements.
        Each element is a dict. If the dict key contains a prefix,
        it should go into a nested object--e.g.,
        properties_tty = > {"properties": {"tty":...}}

        Because list_flat_objects may be very large, but must
        be handled in memory, this function contains some
        adjustments to address CPU.
        """

        out = []

        # Reduce tqdm update frequency to address "stuttering" in terminal output.
        for flat in tqdm(list_flat_objects, mininterval=0.5, miniters=100, desc=f"Unflattening {progress_display}"):

            unflat = self._unflatten_object(flat_object=flat)

            out.append(unflat)

        return out

    def _unflatten_objects_generator(self, progress_display: str = "", list_flat_objects=None):
        """
        Converts an iterable of flattened JKG JSON objects into an
        iterator of "unflattened" (nested) JKG JSON objects.

        Accepts any iterable (list or generator) and yields results lazily,
        so the full unflattened collection is never held in memory at once.
        """
        list_flat_objects = list_flat_objects or []

        def _generator():
            for flat in tqdm(list_flat_objects, mininterval=0.5, miniters=100,
                             desc=f"Unflattening {progress_display}"):
                yield self._unflatten_object(flat_object=flat)

        return _generator()

    def _unflatten_object(self, flat_object: dict={}) -> dict:

        """
        Converts a single JKG JSON object into a
        "unflattened", or nested item suitable for writing to the JKG JSON.

        :param flat_objects: flattened JKG JSON object
        :return: JKG JSON nested object

        flat_object can contain a variety of elements.
        If the dict key contains a prefix,
        it should go into a nested object--e.g.,
        properties_tty = > {"properties": {"tty":...}}
        """

        unflat = {}

        properties = None
        start_props = None
        end_props = None

        for k, v in flat_object.items():
            # Lazily create nested objects, which should
            # (maybe?) reduce garbage collection.

            if k.startswith("properties_"):
                if properties is None:
                    properties = {}
                properties[k[11:]] = v  # len("properties_") == 11

            elif k.startswith("start_"):
                if start_props is None:
                    start_props = {}
                start_props[k[6:]] = v  # len("start_") == 6

            elif k.startswith("end_"):
                if end_props is None:
                    end_props = {}
                end_props[k[4:]] = v  # len("end_") == 4
            else:
                unflat[k] = v

            if properties:
                unflat["properties"] = properties
            if start_props:
                unflat["start"] = {"properties": start_props}
            if end_props:
                unflat["end"] = {"properties": end_props}

        return unflat

