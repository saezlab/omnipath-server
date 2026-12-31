#!/usr/bin/env python

#
# This file is part of the `omnipath_server` Python module
#
# Copyright 2026
# Heidelberg University Hospital
#
# File author(s): OmniPath Team (omnipathdb@gmail.com)
#
# Distributed under the GPLv3 license
# See the file `LICENSE` or read a copy at
# https://www.gnu.org/licenses/gpl-3.0.txt
#

"""
License filtered versions of the legacy tables.

For each license level a schema is created in the database, with views named
the same way as the legacy tables. The service runs its queries on one of these
schemas, according to the license level of the request. See `_license.sql` for
the details of the filtering.

The schemas have to be rebuilt after any change in the legacy tables or in the
license data. The loader does it automatically.
"""

from __future__ import annotations

from contextlib import closing
import pathlib as pl

from .. import _log, _connection
from ..schema import _legacy as _schema

__all__ = [
    'DEFAULT_LEVEL',
    'PURPOSES',
    'build',
    'drop',
    'missing',
    'schema_name',
]

DEFAULT_LEVEL = 'academic'

#  License purposes enabled on each level.
PURPOSES = {
    'academic': (
        'academic',
        'non_profit',
        'nonprofit',
        'for_profit',
        'forprofit',
        'commercial',
        'free',
    ),
    'commercial': (
        'for_profit',
        'forprofit',
        'commercial',
        'free',
    ),
}

#  Expressions for the columns affected by the filtering; all other columns are
#  used unchanged. For the table aliases see `_license.sql`.
_ADJUSTED = {
    'interactions': {
        'sources': 's.sources::varchar[]',
        'references': "coalesce(f.refs, '')",
        'evidences': 'c.evidences || coalesce(m.evidences, \'{}\')',
        'extra_attrs': 'coalesce(x.extra_attrs, c.extra_attrs)',
        'is_directed':
            'c.is_directed AND '
            '(NOT coalesce(m.had_directed, false) OR m.directed)',
        'is_stimulation': 'c.is_stimulation AND coalesce(m.positive, false)',
        'is_inhibition': 'c.is_inhibition AND coalesce(m.negative, false)',
        'consensus_direction': 'coalesce(k.direction, false)',
        'consensus_stimulation': 'coalesce(k.stimulation, false)',
        'consensus_inhibition': 'coalesce(k.inhibition, false)',
        'curation_effort':
            'greatest(0, c.curation_effort '
            '- (coalesce(m.ce_all, 0) - coalesce(m.ce, 0)) '
            '- coalesce(f.n_removed, 0))',
    },
    'enzsub': {
        'sources': 's.sources',
        'references': "coalesce(f.refs, '')",
        'curation_effort': 'greatest(0, c.curation_effort - f.n_removed)',
    },
    'complexes': {
        'sources': 's.sources',
        'identifiers': "coalesce(f.identifiers, '')",
    },
    'intercell': {
        'consensus_score':
            'CASE WHEN s.uniprot IS NULL THEN c.consensus_score ELSE '
            'greatest(least(c.consensus_score, 1), '
            'c.consensus_score - s.n_removed) END',
        'secreted': 'c.secreted AND NOT coalesce(g.secreted, false)',
        'plasma_membrane_transmembrane':
            'c.plasma_membrane_transmembrane AND NOT coalesce(g.pmtm, false)',
        'plasma_membrane_peripheral':
            'c.plasma_membrane_peripheral AND NOT coalesce(g.pmp, false)',
    },
}

_DATASETS = (
    'omnipath',
    'kinaseextra',
    'ligrecextra',
    'pathwayextra',
    'mirnatarget',
    'dorothea',
    'collectri',
    'collectri2',
    'tf_target',
    'lncrna_mrna',
    'tf_mirna',
    'small_molecule',
)

#  A dataset label is removed if it was supported by the evidences, but not any
#  more after the filtering.
_ADJUSTED['interactions'].update({
    dataset: (
        f"c.{dataset} AND ("
        f"'{dataset}' <> ALL(coalesce(m.datasets_all, '{{}}')) OR "
        f"'{dataset}' = ANY(coalesce(m.datasets, '{{}}')))"
    )
    for dataset in _DATASETS
})

#  DoRothEA specific attributes make sense only within DoRothEA
_ADJUSTED['interactions'].update({
    col: (
        f"CASE WHEN {_ADJUSTED['interactions']['dorothea']} "
        f"THEN c.{col} END"
    )
    for col in (
        'dorothea_curated',
        'dorothea_chipseq',
        'dorothea_tfbs',
        'dorothea_coexp',
        'dorothea_level',
    )
})


def schema_name(level: str) -> str:
    """
    Name of the database schema for a license level.
    """

    return f'license_{level}'


def _sql(level: str, schema: str) -> str:
    """
    SQL script building the tables and views of one license level.
    """

    sql = (pl.Path(__file__).parent / '_license.sql').read_text()

    for table, adjusted in _ADJUSTED.items():

        columns = [
            c.name
            for c in _schema.Base.metadata.tables[table].columns
        ]

        if unknown := set(adjusted) - set(columns):

            raise ValueError(f'No such columns in `{table}`: {unknown}')

        sql = sql.replace(
            f'__{table.upper()}_COLUMNS__',
            ', '.join(f'"{c}"' for c in columns),
        )
        sql = sql.replace(
            f'__{table.upper()}_ADJUSTED__',
            ',\n    '.join(adjusted.get(c, f'c."{c}"') for c in columns),
        )

    sql = sql.replace(
        '__PURPOSES__',
        ', '.join(f"'{p}'" for p in PURPOSES[level]),
    )

    return sql.replace('__SCHEMA__', schema)


def build(con: _connection.Connection) -> None:
    """
    (Re)build the license filtered tables and views for all license levels.

    All levels are replaced in one transaction: the service can run meanwhile,
    and either all or none of the levels are updated.
    """

    with closing(con.engine.raw_connection()) as conn:

        try:

            with closing(conn.cursor()) as cur:

                #  drop the temporary tables between the levels
                for level in PURPOSES:

                    schema = f'{schema_name(level)}_new'
                    _log(f'Building license filtered tables: `{level}`.')
                    cur.execute(f'DROP SCHEMA IF EXISTS {schema} CASCADE')
                    cur.execute(_sql(level, schema))
                    conn.commit()

                for level in PURPOSES:

                    schema = schema_name(level)
                    cur.execute(f'DROP SCHEMA IF EXISTS {schema} CASCADE')
                    cur.execute(f'ALTER SCHEMA {schema}_new RENAME TO {schema}')

            conn.commit()

        except Exception:

            conn.rollback()
            raise

    _log('Finished building license filtered tables.')


def drop(con: _connection.Connection) -> None:
    """
    Remove the license filtered tables and views.

    Necessary before dropping any of the legacy tables, as the views depend on
    them.
    """

    with closing(con.engine.raw_connection()) as conn:

        with closing(conn.cursor()) as cur:

            for level in PURPOSES:

                for suffix in ('', '_new'):

                    cur.execute(
                        'DROP SCHEMA IF EXISTS '
                        f'{schema_name(level)}{suffix} CASCADE',
                    )

        conn.commit()


def missing(con: _connection.Connection) -> set[str]:
    """
    License levels not available in the database.
    """

    query = 'SELECT nspname FROM pg_catalog.pg_namespace'

    with closing(con.engine.raw_connection()) as conn:

        with closing(conn.cursor()) as cur:

            cur.execute(query)
            schemas = {row[0] for row in cur}

    return {level for level in PURPOSES if schema_name(level) not in schemas}
