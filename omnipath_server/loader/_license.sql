--  License filtered version of the legacy tables, for one license level.
--
--  Tokens replaced before execution:
--    __SCHEMA__   the schema to build
--    __PURPOSES__ the license purposes allowed on this level
--
--  The schema contains one view for each legacy table, under the same name, so
--  a query is license filtered simply by running it on this schema. A view is
--  the base table without the records affected by the filter, plus the adjusted
--  version of these records from the `*_adjusted` tables.
--
--  Adjusted means that the record looks as if the disabled resources had never
--  been integrated: they are removed from the resources, references, evidences
--  and extra attributes; and directions, effect signs, consensus, curation
--  effort and dataset labels are kept only if an enabled resource supports them.

CREATE SCHEMA __SCHEMA__;

--  ### Resources ###

CREATE TEMP TABLE _resource ON COMMIT DROP AS
WITH used AS (
    SELECT DISTINCT unnest(sources)::text AS resource FROM public.interactions
    UNION SELECT DISTINCT unnest(sources)::text FROM public.enzsub
    UNION SELECT DISTINCT unnest(sources)::text FROM public.complexes
    UNION SELECT DISTINCT database::text FROM public.intercell
    UNION SELECT DISTINCT source::text FROM public.annotations
    UNION SELECT resource::text FROM public.licenses
),
--  Secondary resources are named as `Primary_Secondary`; without a license of
--  its own, the license of the primary resource applies. Resources without
--  license information are disabled on all levels.
resolved AS (
    SELECT
        u.resource,
        CASE
            WHEN own.purpose NOT IN ('ignore', 'composite') THEN own.purpose
            WHEN strpos(u.resource, '_') > 0 AND prim.purpose IS NOT NULL
                THEN prim.purpose
            ELSE coalesce(own.purpose, 'ignore')
        END AS purpose
    FROM used u
    LEFT JOIN public.licenses own ON own.resource = u.resource
    LEFT JOIN public.licenses prim
        ON prim.resource = split_part(u.resource, '_', 1)
    WHERE u.resource IS NOT NULL
)
SELECT
    resource,
    purpose = 'composite' AS composite,
    purpose IN (__PURPOSES__) AS enabled
FROM resolved;

--  A composite resource is available if any of its components is. In
--  interactions this is further restricted record by record.
UPDATE _resource c
SET enabled = true
WHERE c.composite AND EXISTS (
    SELECT 1 FROM _resource r
    WHERE
        r.enabled AND NOT r.composite AND
        right(r.resource, length(c.resource) + 1) = '_' || c.resource
);

CREATE TABLE __SCHEMA__.enabled_resources AS
SELECT DISTINCT resource, composite FROM _resource WHERE enabled;

CREATE UNIQUE INDEX ON __SCHEMA__.enabled_resources (resource);

CREATE TEMP TABLE _disabled ON COMMIT DROP AS
SELECT coalesce(array_agg(resource::varchar), '{}') AS names
FROM _resource WHERE NOT enabled;

ANALYZE _resource;

--  Attributes of composite resources might contain the attributes of their
--  components, as objects with the resource names as keys. This function
--  removes the disabled resources from these.
CREATE FUNCTION __SCHEMA__.clean_attrs(attrs jsonb, disabled text[])
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT CASE
        WHEN
            jsonb_typeof(attrs) = 'object' AND
            jsonb_path_exists(attrs, '$.*[*] ? (@.type() == "object")')
        THEN (
            SELECT jsonb_object_agg(
                a.key,
                CASE jsonb_typeof(a.value)
                    WHEN 'object' THEN a.value - disabled
                    WHEN 'array' THEN (
                        SELECT coalesce(
                            jsonb_agg(
                                CASE jsonb_typeof(x.value)
                                    WHEN 'object' THEN x.value - disabled
                                    ELSE x.value
                                END
                                ORDER BY x.ord
                            ),
                            '[]'
                        )
                        FROM jsonb_array_elements(a.value)
                            WITH ORDINALITY x (value, ord)
                    )
                    ELSE a.value
                END
            )
            FROM jsonb_each(attrs) a (key, value)
        )
        ELSE attrs
    END
$$;

--  ### Interactions ###

--  Within composite resources, the attributes might mention a disabled resource
--  even if it is not among the resources of the record.
CREATE TEMP TABLE _affected ON COMMIT DROP AS
SELECT i.id, i.source, i.target, i.type
FROM public.interactions i
WHERE
    i.sources && (SELECT names FROM _disabled) OR
    (
        i.sources && (
            SELECT coalesce(array_agg(resource::varchar), '{}')
            FROM _resource WHERE composite
        ) AND
        EXISTS (
            SELECT 1
            FROM (
                SELECT jsonb_path_query(i.evidences, '$.*[*].attrs.*[*]')
                UNION ALL
                SELECT jsonb_path_query(i.extra_attrs, '$.*[*]')
            ) a (value)
            WHERE
                jsonb_typeof(a.value) = 'object' AND
                a.value ?| (SELECT names::text[] FROM _disabled)
        )
    );

CREATE INDEX ON _affected (id);
ANALYZE _affected;

--  The consensus direction depends also on the opposite direction of the same
--  interaction, hence these records have to be re-evaluated too.
CREATE TEMP TABLE _pair ON COMMIT DROP AS
SELECT a.id, o.id AS opposite
FROM _affected a
JOIN public.interactions o
    ON o.source = a.target AND o.target = a.source AND o.type = a.type
UNION
SELECT o.id, a.id
FROM _affected a
JOIN public.interactions o
    ON o.source = a.target AND o.target = a.source AND o.type = a.type;

CREATE TEMP TABLE _candidate ON COMMIT DROP AS
SELECT i.*
FROM public.interactions i
JOIN (
    SELECT id FROM _affected UNION SELECT id FROM _pair
) c USING (id);

CREATE INDEX ON _candidate (id);
ANALYZE _candidate;

CREATE TEMP TABLE _evidence ON COMMIT DROP AS
WITH ev AS (
    SELECT
        c.id,
        s.slot,
        e.ord,
        CASE
            WHEN e.value ? 'attrs'
            THEN jsonb_set(
                e.value,
                '{attrs}',
                coalesce(
                    __SCHEMA__.clean_attrs(
                        e.value->'attrs',
                        (SELECT names::text[] FROM _disabled)
                    ),
                    'null'
                )
            )
            ELSE e.value
        END AS evidence,
        e.value->>'via' AS via,
        concat_ws('_', e.value->>'resource', e.value->>'via') AS resource,
        e.value->>'dataset' AS dataset
    FROM _candidate c
    CROSS JOIN (
        VALUES ('positive'), ('negative'), ('directed'), ('undirected')
    ) s (slot)
    CROSS JOIN LATERAL jsonb_array_elements(
        CASE
            WHEN jsonb_typeof(c.evidences->s.slot) = 'array'
            THEN c.evidences->s.slot
            ELSE '[]'
        END
    ) WITH ORDINALITY e (value, ord)
),
labeled AS (
    SELECT
        ev.*,
        coalesce(r.composite, false) AS composite,
        coalesce(r.enabled, false) AS enabled
    FROM ev LEFT JOIN _resource r USING (resource)
),
--  Components supporting a composite resource, by direction and sign.
component AS (
    SELECT DISTINCT id, slot, via
    FROM labeled
    WHERE via IS NOT NULL AND enabled AND NOT composite
)
SELECT
    l.*,
    l.enabled AND (NOT l.composite OR c.via IS NOT NULL) AS keep
FROM labeled l
LEFT JOIN component c
    ON l.composite AND
    c.id = l.id AND c.slot = l.slot AND c.via = l.resource;

CREATE INDEX ON _evidence (id);
ANALYZE _evidence;

CREATE TEMP TABLE _evidence_ref ON COMMIT DROP AS
SELECT DISTINCT
    e.id,
    e.slot = 'undirected' AS undirected,
    e.slot,
    e.resource,
    e.keep,
    r.ref
FROM _evidence e
CROSS JOIN LATERAL jsonb_array_elements_text(
    CASE
        WHEN jsonb_typeof(e.evidence->'references') = 'array'
        THEN e.evidence->'references'
        ELSE '[]'
    END
) r (ref);

CREATE INDEX ON _evidence_ref (id);
ANALYZE _evidence_ref;

--  What remains from the evidences of each record.
CREATE TEMP TABLE _remaining ON COMMIT DROP AS
WITH ev AS (
    SELECT
        id,
        bool_or(slot <> 'undirected') AS had_directed,
        coalesce(bool_or(keep AND slot <> 'undirected'), false) AS directed,
        coalesce(bool_or(keep AND slot = 'positive'), false) AS positive,
        coalesce(bool_or(keep AND slot = 'negative'), false) AS negative,
        array_agg(DISTINCT resource) AS resources_all,
        array_agg(DISTINCT resource) FILTER (WHERE keep) AS resources,
        array_agg(DISTINCT dataset) AS datasets_all,
        array_agg(DISTINCT dataset) FILTER (WHERE keep) AS datasets,
        count(DISTINCT resource) FILTER (
            WHERE keep AND slot <> 'undirected'
        ) AS n_dir,
        count(DISTINCT resource) FILTER (
            WHERE keep AND slot = 'positive'
        ) AS n_pos,
        count(DISTINCT resource) FILTER (
            WHERE keep AND slot = 'negative'
        ) AS n_neg,
        jsonb_build_object(
            'positive', coalesce(jsonb_agg(evidence ORDER BY ord)
                FILTER (WHERE keep AND slot = 'positive'), '[]'),
            'negative', coalesce(jsonb_agg(evidence ORDER BY ord)
                FILTER (WHERE keep AND slot = 'negative'), '[]'),
            'directed', coalesce(jsonb_agg(evidence ORDER BY ord)
                FILTER (WHERE keep AND slot = 'directed'), '[]'),
            'undirected', coalesce(jsonb_agg(evidence ORDER BY ord)
                FILTER (WHERE keep AND slot = 'undirected'), '[]')
        ) AS evidences
    FROM _evidence
    GROUP BY id
),
--  Curation effort: number of unique resource-reference pairs.
ref AS (
    SELECT
        id,
        array_agg(DISTINCT resource || ':' || ref) AS refs_all,
        array_agg(DISTINCT resource || ':' || ref) FILTER (WHERE keep) AS refs,
        count(DISTINCT (undirected, resource, ref)) AS ce_all,
        count(DISTINCT (undirected, resource, ref)) FILTER (WHERE keep) AS ce,
        count(DISTINCT (resource, ref)) FILTER (
            WHERE keep AND NOT undirected
        ) AS ce_dir,
        count(DISTINCT (resource, ref)) FILTER (
            WHERE keep AND slot = 'positive'
        ) AS ce_pos,
        count(DISTINCT (resource, ref)) FILTER (
            WHERE keep AND slot = 'negative'
        ) AS ce_neg
    FROM _evidence_ref
    GROUP BY id
)
SELECT
    ev.*,
    coalesce(ref.refs_all, '{}') AS refs_all,
    coalesce(ref.refs, '{}') AS refs,
    coalesce(ref.ce_all, 0) AS ce_all,
    coalesce(ref.ce, 0) AS ce,
    coalesce(ref.ce_dir, 0) AS ce_dir,
    coalesce(ref.ce_pos, 0) AS ce_pos,
    coalesce(ref.ce_neg, 0) AS ce_neg
FROM ev LEFT JOIN ref USING (id);

CREATE UNIQUE INDEX ON _remaining (id);
ANALYZE _remaining;

--  Consensus direction and sign: majority by curation effort, ties are
--  resolved by the number of resources; if still tied, both are accepted.
CREATE TEMP TABLE _consensus ON COMMIT DROP AS
WITH opposite AS (
    SELECT p.id, max(r.ce_dir) AS ce_dir, max(r.n_dir) AS n_dir
    FROM _pair p JOIN _remaining r ON r.id = p.opposite
    GROUP BY p.id
),
majority AS (
    SELECT
        r.id,
        r.positive,
        r.negative,
        CASE
            WHEN r.ce_dir = coalesce(o.ce_dir, 0)
            THEN r.n_dir > 0 AND r.n_dir >= coalesce(o.n_dir, 0)
            ELSE r.ce_dir > coalesce(o.ce_dir, 0)
        END AS direction,
        CASE
            WHEN r.ce_pos = r.ce_neg
            THEN r.n_pos >= r.n_neg
            ELSE r.ce_pos > r.ce_neg
        END AS stimulation,
        CASE
            WHEN r.ce_pos = r.ce_neg
            THEN r.n_neg >= r.n_pos
            ELSE r.ce_neg > r.ce_pos
        END AS inhibition
    FROM _remaining r LEFT JOIN opposite o USING (id)
)
SELECT
    id,
    direction AND (positive OR negative) AS direction,
    direction AND positive AND stimulation AS stimulation,
    direction AND negative AND inhibition AS inhibition
FROM majority;

CREATE UNIQUE INDEX ON _consensus (id);
ANALYZE _consensus;

CREATE TEMP TABLE _sources ON COMMIT DROP AS
WITH src AS (
    SELECT
        c.id,
        s.ord,
        s.resource::text AS resource,
        coalesce(r.composite, false) AS composite,
        coalesce(r.enabled, false) AS enabled
    FROM _candidate c
    CROSS JOIN LATERAL unnest(c.sources) WITH ORDINALITY s (resource, ord)
    LEFT JOIN _resource r ON r.resource = s.resource
),
grouped AS (
    SELECT
        id,
        array_agg(resource ORDER BY ord) AS sources_all,
        array_agg(resource) FILTER (
            WHERE enabled AND NOT composite
        ) AS simple,
        array_agg(resource) FILTER (WHERE enabled AND composite) AS composite
    FROM src
    GROUP BY id
)
SELECT
    g.id,
    g.sources_all,
    ARRAY(
        SELECT u.name
        FROM unnest(g.sources_all) WITH ORDINALITY u (name, ord)
        WHERE
            u.name = ANY(g.simple) OR (
                u.name = ANY(g.composite) AND
                CASE
                    WHEN u.name = ANY(m.resources_all)
                    THEN u.name = ANY(m.resources)
                    --  not in the evidences: any of its components will do
                    ELSE EXISTS (
                        SELECT 1 FROM unnest(g.simple) x (name)
                        WHERE right(x.name, length(u.name) + 1) =
                            '_' || u.name
                    )
                END
            )
        ORDER BY u.ord
    ) AS sources
FROM grouped g LEFT JOIN _remaining m USING (id);

CREATE UNIQUE INDEX ON _sources (id);
ANALYZE _sources;

CREATE TEMP TABLE _references ON COMMIT DROP AS
SELECT
    c.id,
    string_agg(x.ref, ';' ORDER BY x.ord) FILTER (WHERE x.keep) AS refs,
    --  removed references which are not listed in the evidences
    count(*) FILTER (WHERE NOT x.keep AND NOT x.in_evidences) AS n_removed
FROM _candidate c
JOIN _sources s USING (id)
LEFT JOIN _remaining m USING (id)
CROSS JOIN LATERAL (
    SELECT
        r.ref,
        r.ord,
        r.ref = ANY(coalesce(m.refs_all, '{}')) AS in_evidences,
        split_part(r.ref, ':', 1) = ANY(s.sources) AND (
            r.ref <> ALL(coalesce(m.refs_all, '{}')) OR
            r.ref = ANY(m.refs)
        ) AS keep
    FROM unnest(string_to_array(nullif(c."references", ''), ';'))
        WITH ORDINALITY r (ref, ord)
) x
GROUP BY c.id;

CREATE UNIQUE INDEX ON _references (id);
ANALYZE _references;

--  Extra attributes are labeled by the name of the resource. As one resource
--  name might be the prefix of another, the longest match is the owner.
CREATE TEMP TABLE _extra_attrs ON COMMIT DROP AS
SELECT
    c.id,
    __SCHEMA__.clean_attrs(
        coalesce(
            jsonb_object_agg(a.key, a.value) FILTER (
                WHERE owner.name IS NULL OR owner.name = ANY(s.sources)
            ),
            '{}'
        ),
        (SELECT names::text[] FROM _disabled)
    ) AS extra_attrs
FROM _candidate c
JOIN _sources s USING (id)
CROSS JOIN LATERAL jsonb_each(
    CASE
        WHEN jsonb_typeof(c.extra_attrs) = 'object' THEN c.extra_attrs
        ELSE '{}'
    END
) a (key, value)
LEFT JOIN LATERAL (
    SELECT n.name
    FROM unnest(s.sources_all) n (name)
    WHERE starts_with(a.key, n.name || '_')
    ORDER BY length(n.name) DESC
    LIMIT 1
) owner ON true
GROUP BY c.id;

CREATE UNIQUE INDEX ON _extra_attrs (id);
ANALYZE _extra_attrs;

CREATE TABLE __SCHEMA__.interactions_adjusted
    (LIKE public.interactions INCLUDING INDEXES, removed boolean NOT NULL);

INSERT INTO __SCHEMA__.interactions_adjusted (
    __INTERACTIONS_COLUMNS__, removed
)
SELECT __INTERACTIONS_ADJUSTED__, cardinality(s.sources) = 0
FROM _candidate c
JOIN _sources s USING (id)
LEFT JOIN _remaining m USING (id)
LEFT JOIN _consensus k USING (id)
LEFT JOIN _references f USING (id)
LEFT JOIN _extra_attrs x USING (id)
WHERE
    c.id IN (SELECT id FROM _affected) OR
    --  opposite direction of an affected record: only its consensus can change
    k.direction IS DISTINCT FROM c.consensus_direction OR
    k.stimulation IS DISTINCT FROM c.consensus_stimulation OR
    k.inhibition IS DISTINCT FROM c.consensus_inhibition;

--  ### Enzyme-substrate ###

CREATE TABLE __SCHEMA__.enzsub_adjusted
    (LIKE public.enzsub INCLUDING INDEXES, removed boolean NOT NULL);

INSERT INTO __SCHEMA__.enzsub_adjusted (__ENZSUB_COLUMNS__, removed)
SELECT __ENZSUB_ADJUSTED__, cardinality(s.sources) = 0
FROM public.enzsub c
CROSS JOIN LATERAL (
    SELECT coalesce(array_agg(u.name ORDER BY u.ord), '{}') AS sources
    FROM unnest(c.sources) WITH ORDINALITY u (name, ord)
    JOIN __SCHEMA__.enabled_resources e ON e.resource = u.name
) s
CROSS JOIN LATERAL (
    SELECT
        string_agg(r.ref, ';' ORDER BY r.ord) FILTER (WHERE r.keep) AS refs,
        count(*) FILTER (WHERE NOT r.keep) AS n_removed
    FROM (
        SELECT
            u.ref,
            u.ord,
            split_part(u.ref, ':', 1) = ANY(s.sources) AS keep
        FROM unnest(string_to_array(nullif(c."references", ''), ';'))
            WITH ORDINALITY u (ref, ord)
    ) r
) f
WHERE c.sources && (SELECT names FROM _disabled);

--  ### Complexes ###

CREATE TABLE __SCHEMA__.complexes_adjusted
    (LIKE public.complexes INCLUDING INDEXES, removed boolean NOT NULL);

--  References of complexes are not labeled by resource, it is not possible to
--  know which ones come from the enabled resources: we keep all of them.
INSERT INTO __SCHEMA__.complexes_adjusted (__COMPLEXES_COLUMNS__, removed)
SELECT __COMPLEXES_ADJUSTED__, cardinality(s.sources) = 0
FROM public.complexes c
CROSS JOIN LATERAL (
    SELECT coalesce(array_agg(u.name ORDER BY u.ord), '{}') AS sources
    FROM unnest(c.sources) WITH ORDINALITY u (name, ord)
    JOIN __SCHEMA__.enabled_resources e ON e.resource = u.name
) s
CROSS JOIN LATERAL (
    SELECT string_agg(u.ident, ';' ORDER BY u.ord) AS identifiers
    FROM unnest(string_to_array(nullif(c.identifiers, ''), ';'))
        WITH ORDINALITY u (ident, ord)
    WHERE lower(split_part(u.ident, ':', 1)) IN (
        SELECT lower(resource) FROM __SCHEMA__.enabled_resources
    )
) f
WHERE c.sources && (SELECT names FROM _disabled);

--  ### Intercell ###

--  Support for each generic category of each molecule.
CREATE TEMP TABLE _intercell_support ON COMMIT DROP AS
SELECT
    i.category,
    i.uniprot,
    count(DISTINCT i.database) FILTER (WHERE e.resource IS NULL) AS n_removed,
    count(DISTINCT i.database) FILTER (WHERE e.resource IS NOT NULL) AS n_kept
FROM public.intercell i
LEFT JOIN __SCHEMA__.enabled_resources e ON e.resource = i.database
WHERE i.source = 'resource_specific' AND i.scope = 'generic'
GROUP BY i.category, i.uniprot
HAVING count(*) FILTER (WHERE e.resource IS NULL) > 0;

CREATE INDEX ON _intercell_support (uniprot, category);
ANALYZE _intercell_support;

--  A composite record is removed if all its support is removed.
CREATE TEMP TABLE _intercell_removed ON COMMIT DROP AS
SELECT i.id, i.uniprot, i.category, i.source
FROM public.intercell i
LEFT JOIN __SCHEMA__.enabled_resources e ON e.resource = i.database
LEFT JOIN _intercell_support s
    ON s.uniprot = i.uniprot AND s.category = i.category AND s.n_kept = 0
WHERE
    e.resource IS NULL OR
    (i.source = 'composite' AND s.uniprot IS NOT NULL);

--  The localization of a molecule comes from the composite categories.
CREATE TEMP TABLE _intercell_flags ON COMMIT DROP AS
SELECT
    uniprot,
    bool_or(category = 'secreted') AS secreted,
    bool_or(category = 'plasma_membrane_transmembrane') AS pmtm,
    bool_or(category = 'plasma_membrane_peripheral') AS pmp
FROM _intercell_removed
WHERE
    source = 'composite' AND
    category IN (
        'secreted',
        'plasma_membrane_transmembrane',
        'plasma_membrane_peripheral'
    )
GROUP BY uniprot;

CREATE TABLE __SCHEMA__.intercell_adjusted
    (LIKE public.intercell INCLUDING INDEXES, removed boolean NOT NULL);

INSERT INTO __SCHEMA__.intercell_adjusted (__INTERCELL_COLUMNS__, removed)
SELECT __INTERCELL_ADJUSTED__, r.id IS NOT NULL
FROM public.intercell c
LEFT JOIN _intercell_removed r USING (id)
LEFT JOIN _intercell_support s
    ON c.scope = 'generic' AND
    s.uniprot = c.uniprot AND s.category = c.category
LEFT JOIN _intercell_flags g ON g.uniprot = c.uniprot
WHERE
    r.id IS NOT NULL OR s.uniprot IS NOT NULL OR g.uniprot IS NOT NULL;

--  ### Views ###

CREATE VIEW __SCHEMA__.interactions AS
SELECT __INTERACTIONS_COLUMNS__ FROM public.interactions b
WHERE NOT EXISTS (
    SELECT 1 FROM __SCHEMA__.interactions_adjusted a WHERE a.id = b.id
)
UNION ALL
SELECT __INTERACTIONS_COLUMNS__ FROM __SCHEMA__.interactions_adjusted
WHERE NOT removed;

CREATE VIEW __SCHEMA__.enzsub AS
SELECT __ENZSUB_COLUMNS__ FROM public.enzsub b
WHERE NOT EXISTS (
    SELECT 1 FROM __SCHEMA__.enzsub_adjusted a WHERE a.id = b.id
)
UNION ALL
SELECT __ENZSUB_COLUMNS__ FROM __SCHEMA__.enzsub_adjusted
WHERE NOT removed;

CREATE VIEW __SCHEMA__.complexes AS
SELECT __COMPLEXES_COLUMNS__ FROM public.complexes b
WHERE NOT EXISTS (
    SELECT 1 FROM __SCHEMA__.complexes_adjusted a WHERE a.id = b.id
)
UNION ALL
SELECT __COMPLEXES_COLUMNS__ FROM __SCHEMA__.complexes_adjusted
WHERE NOT removed;

CREATE VIEW __SCHEMA__.intercell AS
SELECT __INTERCELL_COLUMNS__ FROM public.intercell b
WHERE NOT EXISTS (
    SELECT 1 FROM __SCHEMA__.intercell_adjusted a WHERE a.id = b.id
)
UNION ALL
SELECT __INTERCELL_COLUMNS__ FROM __SCHEMA__.intercell_adjusted
WHERE NOT removed;

--  Each annotation record belongs to one single resource.
CREATE VIEW __SCHEMA__.annotations AS
SELECT * FROM public.annotations
WHERE source IN (SELECT resource FROM __SCHEMA__.enabled_resources);

ANALYZE __SCHEMA__.enabled_resources;
ANALYZE __SCHEMA__.interactions_adjusted;
ANALYZE __SCHEMA__.enzsub_adjusted;
ANALYZE __SCHEMA__.complexes_adjusted;
ANALYZE __SCHEMA__.intercell_adjusted;
