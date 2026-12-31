import json

from sqlalchemy import text
import pytest

from omnipath_server.loader import _license
from omnipath_server.service._legacy import LegacyService

__all__ = [
    'license_service',
]

pytestmark = pytest.mark.requires_loader

#  The test resources: commercial, academic, disabled, and a composite one
LICENSES = {
    'TstCom': 'commercial',
    'TstCom2': 'commercial',
    'TstAca': 'academic',
    'TstIgn': 'ignore',
    'TstComposite': 'composite',
}


def ev(resource, *refs, via = None, dataset = 'omnipath', **attrs):

    return {
        'resource': resource,
        'via': via,
        'references': list(refs),
        'dataset': dataset,
        'attrs': attrs,
    }


def interaction(source, target, sources, refs, ce, evidences, **kwargs):

    pos, neg, dirs = (
        bool(evidences.get(k))
        for k in ('positive', 'negative', 'directed')
    )

    return {
        'source': source,
        'target': target,
        'source_genesymbol': source,
        'target_genesymbol': target,
        'is_directed': pos or neg or dirs,
        'is_stimulation': pos,
        'is_inhibition': neg,
        'consensus_direction': pos or neg,
        'consensus_stimulation': pos,
        'consensus_inhibition': False,
        'sources': sources,
        'references': refs,
        'omnipath': True,
        'collectri': False,
        'type': 'post_translational',
        'curation_effort': ce,
        'extra_attrs': '{}',
        'evidences': json.dumps({
            'id_a': source,
            'id_b': target,
            'positive': [],
            'negative': [],
            'directed': [],
            'undirected': [],
            **evidences,
        }),
        'ncbi_tax_id_source': 9606,
        'ncbi_tax_id_target': 9606,
        'entity_type_source': 'protein',
        'entity_type_target': 'protein',
        **kwargs,
    }


INTERACTIONS = [
    #  stimulation is supported only by the academic resource
    interaction(
        'TSTA', 'TSTB', ['TstAca', 'TstCom'], 'TstAca:1;TstAca:2;TstCom:3', 3,
        {
            'positive': [ev('TstAca', '1', '2')],
            'negative': [ev('TstCom', '3')],
        },
        extra_attrs = '{"TstAca_x": 1, "TstCom_x": 2}',
    ),
    #  the opposite direction: it gains the consensus if the other loses it
    interaction(
        'TSTB', 'TSTA', ['TstCom'], 'TstCom:3', 1,
        {'negative': [ev('TstCom', '3')]},
        consensus_direction = False,
    ),
    #  only academic
    interaction(
        'TSTA', 'TSTC', ['TstAca'], 'TstAca:1', 1,
        {'positive': [ev('TstAca', '1')]},
    ),
    #  composite with and without commercial component in the same sign
    interaction(
        'TSTA', 'TSTD',
        ['TstComposite', 'TstAca_TstComposite', 'TstCom_TstComposite'],
        'TstComposite:4;TstComposite:5', 2,
        {
            'positive': [
                ev('TstComposite', '4', dataset = 'collectri'),
                ev('TstAca', via = 'TstComposite', dataset = 'collectri'),
            ],
            'negative': [
                ev('TstComposite', '5', dataset = 'collectri'),
                ev(
                    'TstCom',
                    via = 'TstComposite',
                    dataset = 'collectri',
                    #  attributes of the components of a composite resource
                    evidence = {'TstAca': {'e': 1}, 'TstCom': {'e': 2}},
                    listed = [{'TstAca': 1, 'TstCom': 2}, 'x'],
                    plain = 'y',
                ),
            ],
        },
        omnipath = False,
        collectri = True,
        extra_attrs = (
            '{"TstComposite_evidence": '
            '[{"TstAca": {"e": 1}, "TstCom": {"e": 2}}]}'
        ),
    ),
    interaction(
        'TSTA', 'TSTE', ['TstComposite', 'TstAca_TstComposite'],
        'TstComposite:4', 1,
        {
            'positive': [
                ev('TstComposite', '4', dataset = 'collectri'),
                ev('TstAca', via = 'TstComposite', dataset = 'collectri'),
            ],
        },
        omnipath = False,
        collectri = True,
    ),
    #  direction only from academic, and the dataset label too
    #  the disabled resource is mentioned only in the attributes
    interaction(
        'TSTA', 'TSTI', ['TstComposite', 'TstCom_TstComposite'],
        'TstComposite:4', 1,
        {
            'positive': [
                ev('TstComposite', '4', dataset = 'collectri'),
                ev(
                    'TstCom',
                    via = 'TstComposite',
                    dataset = 'collectri',
                    evidence = {'TstAca': {'e': 1}, 'TstCom': {'e': 2}},
                ),
            ],
        },
        omnipath = False,
        collectri = True,
    ),
    interaction(
        'TSTA', 'TSTF', ['TstAca', 'TstCom'], 'TstAca:1;TstCom:2', 2,
        {
            'directed': [ev('TstAca', '1')],
            'undirected': [ev('TstCom', '2', dataset = 'pathwayextra')],
        },
        pathwayextra = True,
    ),
    #  no license is disabled on all levels
    interaction(
        'TSTA', 'TSTG', ['TstIgn', 'TstAca'], 'TstIgn:1', 1,
        {
            'positive': [ev('TstIgn', '1')],
            'negative': [ev('TstAca')],
        },
    ),
    interaction(
        'TSTA', 'TSTH', ['TstUnknown'], '', 0,
        {'positive': [ev('TstUnknown')]},
    ),
]

ENZSUB = {
    'enzyme': 'TSTA',
    'enzyme_genesymbol': 'TSTA',
    'substrate': 'TSTB',
    'substrate_genesymbol': 'TSTB',
    'ncbi_tax_id': 9606,
}

INTERCELL = {
    'category': 'secreted',
    'parent': 'secreted',
    'scope': 'generic',
    'aspect': 'locational',
    'genesymbol': 'x',
    'entity_type': 'protein',
    'transmitter': True,
    'receiver': False,
    'secreted': True,
    'plasma_membrane_transmembrane': False,
    'plasma_membrane_peripheral': False,
}

RECORDS = {
    'licenses': [
        {'resource': k, 'name': k, 'purpose': v}
        for k, v in LICENSES.items()
    ],
    'interactions': INTERACTIONS,
    'enzsub': [
        {
            **ENZSUB,
            'residue_offset': 1,
            'sources': ['TstAca', 'TstCom'],
            'references': 'TstAca:1;TstCom:1',
            'curation_effort': 2,
        },
        {
            **ENZSUB,
            'residue_offset': 2,
            'sources': ['TstAca'],
            'references': 'TstAca:1',
            'curation_effort': 1,
        },
    ],
    'complexes': [
        {
            'name': name,
            'components': ['TSTA', name],
            'sources': sources,
            'references': '1;2',
            'identifiers': identifiers,
        }
        for name, sources, identifiers in (
            ('TSTBOTH', ['TstAca', 'TstCom'], 'TstAca:a;TstCom:c'),
            ('TSTACA', ['TstAca'], 'TstAca:a'),
            ('TSTCOM', ['TstCom'], 'TstCom:c'),
        )
    ],
    'intercell': [
        {
            **INTERCELL,
            'uniprot': uniprot,
            'database': database,
            'source': (
                'composite'
                    if database == 'OmniPath' else
                'resource_specific'
            ),
            'consensus_score': score,
        }
        for uniprot, database, score in (
            ('TSTA', 'OmniPath', 2),
            ('TSTA', 'TstAca', 2),
            ('TSTA', 'TstCom', 2),
            ('TSTB', 'OmniPath', 1),
            ('TSTB', 'TstAca', 1),
        )
    ] + [
        {
            **INTERCELL,
            'uniprot': 'TSTB',
            'category': 'ligand',
            'database': 'TstCom',
            'source': 'resource_specific',
            'consensus_score': 1,
        },
    ],
    'annotations': [
        {
            'uniprot': 'TSTA',
            'genesymbol': 'TSTA',
            'entity_type': 'protein',
            'source': source,
            'label': 'l',
            'value': 'v',
            'record_id': 1,
        }
        for source in ('TstAca', 'TstCom', 'TstIgn')
    ],
}


@pytest.fixture(scope = 'module')
def license_service(postgres_con, legacy_db_loaded):

    first_id = {}

    with postgres_con.engine.begin() as con:

        for table, records in RECORDS.items():

            first_id[table] = con.execute(
                text(f'SELECT coalesce(max(id), 0) + 1 FROM {table}'),
            ).scalar()

            for i, rec in enumerate(records):

                #  IDs are far from the ones used by the sequence
                rec = {'id': first_id[table] + 1000000 + i, **rec}
                cols = ', '.join(f'"{c}"' for c in rec)
                vals = ', '.join(
                    f'CAST(:{c} AS jsonb)'
                        if c in ('evidences', 'extra_attrs') else
                    f':{c}'
                    for c in rec
                )
                con.execute(
                    text(f'INSERT INTO {table} ({cols}) VALUES ({vals})'),
                    rec,
                )

    _license.build(postgres_con)

    yield LegacyService(postgres_con)

    with postgres_con.engine.begin() as con:

        for table in RECORDS:

            con.execute(
                text(f'DELETE FROM {table} WHERE id >= :first'),
                {'first': first_id[table] + 1000000},
            )

    _license.build(postgres_con)


def _interactions(service, license, **kwargs):

    #  the web server passes the arguments as lists
    result = service.interactions(
        resources = [
            'TstCom,TstAca,TstIgn,TstUnknown,TstComposite',
        ],
        fields = [
            'sources,references,evidences,extra_attrs,'
            'curation_effort,datasets',
        ],
        license = [license] if license else None,
        format = 'raw',
        directed = None,
        **kwargs,
    )

    return {(r.source, r.target): r for r in result}


@pytest.mark.parametrize('license', ['commercial', 'for_profit', 'forprofit'])
def test_interactions_commercial(license_service, license):

    result = _interactions(license_service, license)

    assert set(result) == {
        ('TSTA', 'TSTB'),
        ('TSTB', 'TSTA'),
        ('TSTA', 'TSTD'),
        ('TSTA', 'TSTF'),
        ('TSTA', 'TSTI'),
    }
    assert 'TstAca' not in str(result)
    assert 'TstIgn' not in str(result)


def test_interactions_sign(license_service):

    rec = _interactions(license_service, 'commercial')[('TSTA', 'TSTB')]

    assert rec.sources == ['TstCom']
    assert rec.references == 'TstCom:3'
    assert rec.curation_effort == 1
    assert rec.extra_attrs == {'TstCom_x': 2}
    assert rec.evidences['positive'] == []
    assert len(rec.evidences['negative']) == 1
    assert rec.evidences['id_a'] == 'TSTA'
    assert rec.is_directed
    assert not rec.is_stimulation
    assert rec.is_inhibition
    assert not rec.consensus_stimulation
    assert rec.consensus_inhibition


def test_interactions_opposite_direction(license_service):

    key = ('TSTB', 'TSTA')

    academic = _interactions(license_service, 'academic')[key]
    commercial = _interactions(license_service, 'commercial')[key]

    assert not academic.consensus_direction
    assert commercial.consensus_direction
    assert commercial.consensus_inhibition
    assert commercial.sources == academic.sources


def test_interactions_composite(license_service):

    rec = _interactions(license_service, 'commercial')[('TSTA', 'TSTD')]

    assert rec.sources == ['TstComposite', 'TstCom_TstComposite']
    assert rec.references == 'TstComposite:5'
    assert not rec.is_stimulation
    assert rec.is_inhibition
    assert rec.collectri
    assert rec.extra_attrs == {
        'TstComposite_evidence': [{'TstCom': {'e': 2}}],
    }

    attrs = {
        e['resource']: e['attrs']
        for e in rec.evidences['negative']
    }

    assert attrs == {
        'TstComposite': {},
        'TstCom': {
            'evidence': {'TstCom': {'e': 2}},
            'listed': [{'TstCom': 2}, 'x'],
            'plain': 'y',
        },
    }


def test_interactions_disabled_only_in_attrs(license_service):

    rec = _interactions(license_service, 'commercial')[('TSTA', 'TSTI')]

    assert rec.sources == ['TstComposite', 'TstCom_TstComposite']
    assert rec.references == 'TstComposite:4'
    assert rec.is_stimulation
    assert rec.evidences['positive'][1]['attrs'] == {
        'evidence': {'TstCom': {'e': 2}},
    }


def test_interactions_direction_and_dataset(license_service):

    rec = _interactions(license_service, 'commercial')[('TSTA', 'TSTF')]

    assert not rec.is_directed
    assert not rec.omnipath
    assert rec.pathwayextra


def test_query_conditions_after_filtering(license_service):
    """
    The conditions of the query apply on the filtered records.
    """

    args = {
        'partners': ['TSTB'],
        'signed': True,
        'format': 'raw',
        'datasets': ['omnipath'],
    }

    def signs(license):

        return {
            (r.source, r.is_stimulation)
            for r in license_service.interactions(license = license, **args)
        }

    assert signs('academic') == {('TSTA', True), ('TSTB', False)}
    assert signs('commercial') == {('TSTA', False), ('TSTB', False)}
    assert not list(
        license_service.interactions(
            resources = ['TstAca'],
            license = 'commercial',
            format = 'raw',
        ),
    )


@pytest.mark.parametrize('license', ['academic', None, 'nonprofit', 'ignore'])
def test_interactions_academic(license_service, license):

    result = _interactions(license_service, license)

    assert len(result) == 8
    assert 'TstIgn' not in str(result)
    assert 'TstUnknown' not in str(result)
    assert result[('TSTA', 'TSTB')].sources == ['TstAca', 'TstCom']
    assert result[('TSTA', 'TSTB')].is_stimulation
    assert not result[('TSTA', 'TSTG')].is_stimulation


def test_ignore_with_password(license_service, monkeypatch):

    wrong = _interactions(license_service, 'ignore', password = ['secret'])
    assert 'TstIgn' not in str(wrong)

    monkeypatch.setenv('OMNIPATH_LICENSE_PASSWORD', 'secret')

    wrong = _interactions(license_service, 'ignore', password = ['x'])
    assert 'TstIgn' not in str(wrong)

    right = _interactions(license_service, 'ignore', password = ['secret'])
    assert len(right) == len(INTERACTIONS)
    assert 'TstIgn' in str(right)


def test_enzsub(license_service):

    def query(license):

        return list(
            license_service.enzsub(
                enzymes = ['TSTA'],
                fields = ['sources,references,curation_effort'],
                license = [license],
                format = 'raw',
            ),
        )

    assert len(query('academic')) == 2

    (rec,) = query('commercial')

    assert rec.sources == ['TstCom']
    assert rec.references == 'TstCom:1'
    assert rec.curation_effort == 1


def test_complexes(license_service):

    def query(license):

        return {
            r.name: r
            for r in license_service.complexes(
                resources = ['TstAca,TstCom'],
                license = [license],
                format = 'raw',
            )
        }

    assert set(query('academic')) == {'TSTBOTH', 'TSTACA', 'TSTCOM'}

    result = query('commercial')

    assert set(result) == {'TSTBOTH', 'TSTCOM'}
    assert result['TSTBOTH'].sources == ['TstCom']
    assert result['TSTBOTH'].identifiers == 'TstCom:c'
    #  not possible to know the origin of the references, all of them are kept
    assert result['TSTBOTH'].references == '1;2'
    assert result['TSTCOM'].references == '1;2'


def test_intercell(license_service):

    def query(license):

        return {
            (r.uniprot, r.category, r.database):
            (r.consensus_score, r.secreted)
            for r in license_service.intercell(
                proteins = ['TSTA', 'TSTB'],
                license = [license],
                format = 'raw',
            )
        }

    assert len(query('academic')) == 6
    assert query('commercial') == {
        ('TSTA', 'secreted', 'OmniPath'): (1, True),
        ('TSTA', 'secreted', 'TstCom'): (1, True),
        ('TSTB', 'ligand', 'TstCom'): (1, False),
    }


def test_annotations(license_service):

    def query(license):

        return {
            r.source
            for r in license_service.annotations(
                proteins = ['TSTA'],
                license = [license],
                format = 'raw',
            )
        }

    assert query('academic') == {'TstAca', 'TstCom'}
    assert query('commercial') == {'TstCom'}


def test_resources(license_service):

    def query(license):

        result = next(license_service.resources(license = [license]))

        return {r for r in json.loads(result) if r.startswith('Tst')}

    assert query('commercial') == {
        'TstCom',
        'TstComposite',
        'TstCom_TstComposite',
    }
    assert query('academic') == {
        'TstAca',
        'TstCom',
        'TstComposite',
        'TstCom_TstComposite',
        'TstAca_TstComposite',
    }


def test_missing_license_tables(license_service, postgres_con):
    """
    Without the license filtered tables the service must not start.
    """

    _license.drop(postgres_con)

    try:

        with pytest.raises(RuntimeError, match = 'License filtered tables'):

            LegacyService(postgres_con)

    finally:

        _license.build(postgres_con)
