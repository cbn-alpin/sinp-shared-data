\echo 'Insert utils functions'
\echo 'Required rights: db owner'
\echo 'GeoNature database compatibility : v2.3.0+'
BEGIN;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "get_id_area_type_by_code()"'
CREATE OR REPLACE FUNCTION ref_geo.get_id_area_type_by_code(areaTypeCode character varying)
    RETURNS integer
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which return the id_type from a bib_areas_types
    DECLARE idType integer;

    BEGIN
        SELECT INTO idType id_type
        FROM ref_geo.bib_areas_types AS bat
        WHERE bat.type_code = areaTypeCode ;

        RETURN idType ;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "get_id_area_by_code()"'
CREATE OR REPLACE FUNCTION ref_geo.get_id_area_by_code(typecode VARCHAR, areacode VARCHAR)
    RETURNS integer
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which return the id_area from l_areas
    DECLARE idArea integer;

    BEGIN
        SELECT INTO idArea id_area
        FROM ref_geo.l_areas AS a
            JOIN ref_geo.bib_areas_types AS t
                ON t.id_type = a.id_type
        WHERE t.type_code = typeCode
            AND a.area_code = areaCode ;

        RETURN idArea ;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "get_id_area_by_name()"'
CREATE OR REPLACE FUNCTION ref_geo.get_id_area_by_name(type_code VARCHAR, area_name VARCHAR)
 RETURNS integer
 LANGUAGE plpgsql
 IMMUTABLE
AS $function$
    -- Function which return the id_area from l_areas
    DECLARE id_area integer;

    BEGIN
        SELECT INTO id_area id_area
        FROM ref_geo.l_areas AS a
            JOIN ref_geo.bib_areas_types AS t
                ON t.id_type = a.id_type
        WHERE t.type_code = type_code
            AND a.area_name = area_name ;

        RETURN id_area ;
    END;
$function$
;

\echo '-------------------------------------------------------------------------------'
\echo 'Set function "get_id_acquisition_framework_by_name()"'
CREATE OR REPLACE FUNCTION gn_meta.get_id_acquisition_framework_by_name(afName character varying)
    RETURNS integer
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which return the id_acquisition_framework from an acquition_framework_name
    DECLARE idAcquisitionFramework integer;

    BEGIN
        SELECT INTO idAcquisitionFramework id_acquisition_framework
        FROM gn_meta.t_acquisition_frameworks AS af
        WHERE af.acquisition_framework_name = afName ;

        RETURN idAcquisitionFramework ;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "get_id_acquisition_framework_by_uuid()"'
CREATE OR REPLACE FUNCTION gn_meta.get_id_acquisition_framework_by_uuid(afUuid uuid)
    RETURNS integer
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which return the id_acquisition_framework from an unique_acquisition_framework_id
    DECLARE idAcquisitionFramework integer;

    BEGIN
        SELECT INTO idAcquisitionFramework id_acquisition_framework
        FROM gn_meta.t_acquisition_frameworks AS af
        WHERE af.unique_acquisition_framework_id = afUuid ;

        RETURN idAcquisitionFramework ;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "get_id_dataset_by_shortname()"'
CREATE OR REPLACE FUNCTION gn_meta.get_id_dataset_by_shortname(shortName character varying)
    RETURNS integer
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which return the id_dataset from an dataset_shortname
    DECLARE idDataset integer;

    BEGIN
        SELECT INTO idDataset id_dataset
        FROM gn_meta.t_datasets AS td
        WHERE td.dataset_shortname = shortName ;

        RETURN idDataset ;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "get_id_dataset_by_uuid()"'
CREATE OR REPLACE FUNCTION gn_meta.get_id_dataset_by_uuid(dUuid uuid)
    RETURNS integer
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which return the id_dataset from an unique_dataset_id
    DECLARE idDataset integer;

    BEGIN
        SELECT INTO idDataset id_dataset
        FROM gn_meta.t_datasets AS td
        WHERE td.unique_dataset_id = dUuid ;

        RETURN idDataset ;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "get_id_publication_by_reference()"'
CREATE OR REPLACE FUNCTION gn_meta.get_id_publication_by_reference(reference VARCHAR)
    RETURNS integer
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which return the id_publication from a reference
    DECLARE idPublication integer;

    BEGIN
        SELECT INTO idPublication id_publication
        FROM gn_meta.sinp_datatype_publications AS sdp
        WHERE sdp.publication_reference = reference ;

        RETURN idPublication ;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "get_id_organism_by_name()"'
CREATE OR REPLACE FUNCTION utilisateurs.get_id_organism_by_name(oName character varying)
    RETURNS integer
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which return the id_organisme from an nom_organisme
    DECLARE idOrganism integer;

    BEGIN
        SELECT INTO idOrganism id_organisme
        FROM utilisateurs.bib_organismes AS bo
        WHERE bo.nom_organisme = oName ;

        RETURN idOrganism ;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "get_id_organism_by_uuid()"'
CREATE OR REPLACE FUNCTION utilisateurs.get_id_organism_by_uuid(oUuid uuid)
    RETURNS integer
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which return the id_organisme from an uuid_organisme
    DECLARE idOrganism integer;

    BEGIN
        SELECT INTO idOrganism id_organisme
        FROM utilisateurs.bib_organismes AS bo
        WHERE bo.uuid_organisme = oUuid ;

        RETURN idOrganism ;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "get_uuid_organism_by_id()"'
CREATE OR REPLACE FUNCTION utilisateurs.get_uuid_organism_by_id(oId INT)
    RETURNS uuid
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which return the organism UUID from an organisme ID
    DECLARE uuidOrganism UUID;

    BEGIN
        SELECT INTO uuidOrganism uuid_organisme
        FROM utilisateurs.bib_organismes AS bo
        WHERE bo.id_organisme = oId ;

        RETURN uuidOrganism ;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "get_id_role_by_identifier()"'
CREATE OR REPLACE FUNCTION utilisateurs.get_id_role_by_identifier(identifier character varying)
    RETURNS integer
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which return the id_role from an identifer
    DECLARE idRole integer;

    BEGIN
        SELECT INTO idRole id_role
        FROM utilisateurs.t_roles AS tr
        WHERE tr.identifiant = identifier ;

        RETURN idRole ;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "get_id_role_by_uuid()"'
CREATE OR REPLACE FUNCTION utilisateurs.get_id_role_by_uuid(rUuid uuid)
    RETURNS integer
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which return the id_role from an uuid_role
    DECLARE idRole integer;

    BEGIN
        SELECT INTO idRole id_role
        FROM utilisateurs.t_roles AS tr
        WHERE tr.uuid_role = rUuid ;

        RETURN idRole ;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "get_uuid_by_id_role()"'
CREATE OR REPLACE FUNCTION utilisateurs.get_uuid_by_id_role(roleId INT)
    RETURNS UUID
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which return the id_role from an uuid_role
    DECLARE uuidRole UUID;

    BEGIN
        SELECT INTO uuidRole r.uuid_role
        FROM utilisateurs.t_roles AS r
        WHERE r.id_role = roleId ;

        RETURN uuidRole ;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function"get_id_group_by_name()"'
CREATE OR REPLACE FUNCTION utilisateurs.get_id_group_by_name(groupName character varying)
    RETURNS integer
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which return the id_role of a group by its name
    DECLARE idRole integer;

    BEGIN
        SELECT INTO idRole tr.id_role
        FROM utilisateurs.t_roles AS tr
        WHERE tr.nom_role = groupName
            AND tr.groupe = true ;

        RETURN idRole ;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function"get_id_app_by_code()"'
CREATE OR REPLACE FUNCTION utilisateurs.get_id_app_by_code(appCode character varying)
    RETURNS integer
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which return the id_application of an application by its code
    DECLARE idApp integer;

    BEGIN
        SELECT INTO idApp a.id_application
        FROM utilisateurs.t_applications AS a
        WHERE a.code_application = appCode ;

        RETURN idApp ;
    END;
$function$ ;




\echo '-------------------------------------------------------------------------------'
\echo 'Set function"get_id_profil_by_name()"'
CREATE OR REPLACE FUNCTION utilisateurs.get_id_profil_by_name(profilName character varying)
    RETURNS integer
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which return the id_profil of a profil by its name
    DECLARE idProfil integer;

    BEGIN
        SELECT INTO idProfil p.id_profil
        FROM utilisateurs.t_profils AS p
        WHERE p.nom_profil = profilName ;

        RETURN idProfil ;
    END;
$function$ ;

\echo '-------------------------------------------------------------------------------'
\echo 'Set function "get_id_source_by_name()"'
CREATE OR REPLACE FUNCTION gn_synthese.get_id_source_by_name(sourceName character varying)
    RETURNS integer
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which return the id_source from an name_source
    DECLARE idSource integer;

    BEGIN
        SELECT INTO idSource id_source
        FROM gn_synthese.t_sources AS ts
        WHERE ts.name_source = sourceName ;

        RETURN idSource ;
    END;
$function$ ;


\echo '----------------------------------------------------------------------------'
\echo 'Set function "get_id_module_by_code()"'
CREATE OR REPLACE FUNCTION gn_commons.get_id_module_by_code(moduleCode character varying)
    RETURNS int
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which return the id_module from a module code
    DECLARE idModule INTEGER;

    BEGIN
        SELECT id_module INTO idModule
        FROM gn_commons.t_modules
        WHERE module_code ILIKE moduleCode ;

        RETURN idModule ;
    END ;
$function$ ;


\echo '----------------------------------------------------------------------------'
\echo 'Set function "get_id_action_by_code()"'
CREATE OR REPLACE FUNCTION gn_permissions.get_id_action_by_code(actionCode character varying)
    RETURNS int
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which return the id_action from an action code
    DECLARE idAction INTEGER;

    BEGIN
        SELECT id_action INTO idAction
        FROM gn_permissions.bib_actions
        WHERE code_action ILIKE actionCode ;

        RETURN idAction ;
    END ;
$function$ ;


\echo '----------------------------------------------------------------------------'
\echo 'Set function "get_id_object_by_code()"'
CREATE OR REPLACE FUNCTION gn_permissions.get_id_object_by_code(objectCode character varying)
    RETURNS int
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which return the id_object from an object code
    DECLARE idObject INTEGER;

    BEGIN
        SELECT id_object INTO idObject
        FROM gn_permissions.t_objects
        WHERE code_object ILIKE objectCode ;

        RETURN idObject ;
    END ;
$function$ ;


\echo '----------------------------------------------------------------------------'
\echo 'Set function "get_id_scope_by_label()"'
CREATE OR REPLACE FUNCTION gn_permissions.get_id_scope_by_label(scopeLabel character varying)
    RETURNS int
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which return the id_object from an object code
    DECLARE idScope INTEGER;

    BEGIN
        SELECT value INTO idScope
        FROM gn_permissions.bib_filters_scope
        WHERE label = scopeLabel ;

        RETURN idScope ;
    END ;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set DEPRECATED LEGACY function "reset_sequence()"'
DROP FUNCTION IF EXISTS reset_sequence(text,text,text,text) ;
CREATE OR REPLACE FUNCTION public.reset_sequence(tableSchema text, tableName text, columnName text, sequenceName text)
    RETURNS "pg_catalog"."void"
    LANGUAGE plpgsql
AS
$function$
    BEGIN
        RAISE INFO 'reset_sequence() function with sequenceName parameter is DEPRECATED. Use it witout sequenceName (%).', sequenceName ;
        PERFORM public.reset_sequence(tableSchema, tableName, columnName) ;
    END ;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "reset_sequence()"'
DROP FUNCTION IF EXISTS reset_sequence(text,text,text) ;
CREATE OR REPLACE FUNCTION public.reset_sequence(tableSchema text, tableName text, columnName text)
    RETURNS INT
    LANGUAGE plpgsql
AS
$function$
    DECLARE
        fullTableName text;
        seqName text;
        maxId bigint;
    BEGIN

        fullTableName := format('%I.%I', tableSchema, tableName);
        EXECUTE format('LOCK TABLE %s IN EXCLUSIVE MODE', fullTableName);
        seqName := pg_get_serial_sequence(fullTableName, columnName);

        IF seqName IS NULL THEN
            RAISE INFO 'Sequence not found for table % and column %', fullTableName, columnName;
            RETURN 0;
        END IF;

        EXECUTE format('SELECT MAX(%I) FROM %s', columnName, fullTableName)
        INTO maxId;

        IF maxId IS NULL THEN
            PERFORM setval(seqName, 1, false);
            RETURN 1 ;
        ELSE
            PERFORM setval(seqName, maxId);
            RETURN maxId ;
        END IF;
    END ;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "computeImportTotal()"'
CREATE OR REPLACE FUNCTION gn_imports.computeImportTotal(
    tableImport VARCHAR, actionImport VARCHAR, OUT total integer
)
    LANGUAGE plpgsql
AS
$function$
    DECLARE
        schemaImport VARCHAR ;
        parsed_ident VARCHAR[] ;
        parsed_count INT ;
    BEGIN
        parsed_ident := parse_ident(tableImport) ;
        parsed_count := array_length(parsed_ident, 1) ;

        IF parsed_count = 2 THEN
            SELECT parsed_ident[1] INTO schemaImport ;
            SELECT parsed_ident[2] INTO tableImport ;
        ELSIF parsed_count = 1 THEN
            schemaImport := 'gn_imports' ;
            SELECT parsed_ident[1] INTO tableImport ;
        END IF;

        --RAISE NOTICE 'Schema %, table %', schemaImport, tableImport ;
        EXECUTE format(
            'SELECT COUNT(*) FROM %I.%I WHERE meta_last_action = $1 ',
            schemaImport, tableImport
        ) USING actionImport INTO total ;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "computeImportStep()"'
CREATE OR REPLACE FUNCTION gn_imports.computeImportStep(total INT)
    RETURNS INT
    LANGUAGE plpgsql
AS
$function$
    BEGIN
        IF total <= 100000 THEN
            RETURN 10000;
        ELSIF total > 100000 AND total <= 2500000 THEN
            RETURN 100000;
        ELSIF total > 2500000 THEN
            RETURN 500000;
        END IF;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "clean_observers_uuid()"'
CREATE OR REPLACE FUNCTION gn_imports.clean_observers_uuid(observersImported varchar)
    RETURNS text
    LANGUAGE plpgsql
    SECURITY DEFINER
AS
$function$
    -- Function which clean the observers imported string
    DECLARE
        observersExported text;

    BEGIN
        observersExported := '';

        SELECT INTO observersExported
            regexp_replace(observersImported,'[\s]\[(.*?)\]','','g');

        RETURN observersExported;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "utilisateurs.get_one_role_id_from_uuid_in_string()"'
CREATE OR REPLACE FUNCTION utilisateurs.get_one_role_id_from_uuid_in_string(strWithUuid varchar)
    RETURNS integer
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which returns the validator id_role from a string potentially containing a UUID
    DECLARE idRole integer;
    DECLARE extractedUuid uuid;
    BEGIN
        IF strWithUuid IS NOT NULL AND strWithUuid != '' AND strWithUuid ~* '\[([-0-9a-fA-F]{36})\]' THEN
            extractedUuid := regexp_replace(strWithUuid, '.*\[([-0-9a-fA-F]{36})\].*', '\1')::uuid;
            SELECT utilisateurs.get_id_role_by_uuid(extractedUuid) INTO idRole;
        ELSE
            idRole := NULL;
        END IF;
        RETURN idRole;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "gn_commons.format_validation_comment()"'
CREATE OR REPLACE FUNCTION gn_commons.format_validation_comment(commentStr text, validatorStr varchar)
    RETURNS text
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function which formats the validation comment
    BEGIN
        IF (
            validatorStr IS NOT NULL
            AND validatorStr != ''
            AND validatorStr !~ '\[([-0-9a-fA-F]{36})\]'
            AND TRIM(validatorStr) != '(Inconnu)'
        ) THEN
            IF commentStr IS NOT NULL AND commentStr != '' THEN
                RETURN concat_ws(' ', commentStr, '- Validateur :', validatorStr);
            ELSE
                RETURN concat_ws(' ', 'Validateur :', validatorStr);
            END IF;
        END IF;
        RETURN commentStr;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "gn_commons.determine_auto_validation()"'
CREATE OR REPLACE FUNCTION gn_commons.determine_auto_validation(validatorStr text, validationDate timestamp, validStatusId int)
    RETURNS bool
    LANGUAGE plpgsql
    IMMUTABLE
AS
$function$
    -- Function that determines whether a validation was automatic (=TRUE) or manual (=FALSE)
    BEGIN
        IF validatorStr IS NOT NULL AND validatorStr != '' AND TRIM(validatorStr) != '(Inconnu)'
            AND validStatusId != ref_nomenclatures.get_id_nomenclature('STATUT_VALID', '0') THEN
                RETURN FALSE;
        END IF;
        RETURN TRUE;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "public.fct_trg_meta_dates_change()"'
CREATE OR REPLACE FUNCTION public.fct_trg_meta_dates_change()
 RETURNS trigger
 LANGUAGE plpgsql
AS
$function$
    BEGIN
        IF (TG_OP = 'INSERT') THEN
            NEW.meta_create_date = NOW();
        ELSIF(TG_OP = 'UPDATE') THEN
            NEW.meta_update_date = NOW();
            IF (NEW.meta_create_date IS NULL) THEN
                NEW.meta_create_date = NOW();
            END IF;
        END IF;
        RETURN NEW;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "utilisateurs.modify_date_insert()"'
-- Modify function to keep origin date when exists.
CREATE OR REPLACE FUNCTION utilisateurs.modify_date_insert()
    RETURNS trigger
    LANGUAGE plpgsql
AS
$function$
    -- Modify function to keep origin date when exists.
    BEGIN
        -- Test if NEW.date_insert is null or empty
        IF (NEW.date_insert IS NULL) THEN
            NEW.date_insert := NOW();
        END IF;
        -- Test if NEW.date_update is null or empty
        IF (NEW.date_update IS NULL) THEN
            NEW.date_update := NOW();
        END IF;
        RETURN NEW;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "utilisateurs.modify_date_update()"'
CREATE OR REPLACE FUNCTION utilisateurs.modify_date_update()
    RETURNS trigger
    LANGUAGE plpgsql
AS
$function$
    -- Modify function to keep origin date when exists.
    BEGIN
        -- Test if NEW.date_update is null or empty
        IF (NEW.date_update IS NULL) THEN
            NEW.date_update := NOW();
        END IF;
        RETURN NEW;
    END;
$function$ ;


\echo '----------------------------------------------------------------------------'
\echo 'Verify if "pr_occtax" schema exists'
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM information_schema.schemata
        WHERE schema_name = 'pr_occtax'
    ) THEN
        RAISE NOTICE 'Schema "pr_occtax" found.';

        RAISE NOTICE 'Create function to get id_releve_occtax from unique_id_sinp_grp';

        CREATE OR REPLACE FUNCTION pr_occtax.get_id_survey_by_uuid(uuidSurvey uuid)
            RETURNS integer
            LANGUAGE plpgsql
            IMMUTABLE
        AS
        $function$
            -- Function which return the id_releve from an unique_id_sinp_grp
            DECLARE idReleve integer;

            BEGIN
                SELECT INTO idReleve id_releve_occtax
                FROM pr_occtax.t_releves_occtax AS tr
                WHERE tr.unique_id_sinp_grp = uuidSurvey ;

                RETURN idReleve ;
            END;
        $function$ ;

        RAISE NOTICE 'Create function to get id_occurence_occtax from unique_id_occurence_occtax';

        CREATE OR REPLACE FUNCTION pr_occtax.get_id_occurrence_by_uuid(uuidOccurrence uuid)
            RETURNS integer
            LANGUAGE plpgsql
            IMMUTABLE
        AS
        $function$
            -- Function which return the id_occurence from an unique_id_occurence_occtax
            DECLARE idOccurence integer;

            BEGIN
                SELECT INTO idOccurence id_occurrence_occtax
                FROM pr_occtax.t_occurrences_occtax AS toc
                WHERE toc.unique_id_occurence_occtax = uuidOccurrence ;

                RETURN idOccurence ;
            END;
        $function$ ;
    ELSE
        RAISE NOTICE 'Schema "pr_occtax" not found. Skip functions creation';
    END IF;
END
$$;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "public.get_materialized_view_dependencies()"'
CREATE OR REPLACE FUNCTION public.get_materialized_view_dependencies(mvName text)
    RETURNS TABLE (kind text, "name" text)
    LANGUAGE SQL
AS
$function$
    -- Function which return the dependencies of a materialized view
    -- Src: https://gist.github.com/bitdivine/4b63fb088fd8fd58d61ffb8246d07369
    -- Src: https://stackoverflow.com/a/4337615
    SELECT
        cl_d.relkind::text as kind,
        cl_d.relname::text AS "name"
    FROM pg_rewrite AS r
        JOIN pg_class AS cl_r
            ON r.ev_class = cl_r.oid
        JOIN pg_depend AS d
            ON r.oid = d.objid
        JOIN pg_class AS cl_d
            ON d.refobjid = cl_d.oid
    WHERE cl_d.relkind IN ('m')
        AND cl_r.relname = $1
        AND cl_d.relname != $1
    GROUP BY cl_d.relname, cl_d.relkind
    ORDER BY cl_d.relname ;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "public.refresh_recursive_concurrently()"'
CREATE OR REPLACE FUNCTION public.refresh_recursive_concurrently(mvName text)
    RETURNS TABLE("action" text, kind text, "object" text)
    LANGUAGE plpgsql
AS
$function$
    -- Function which refresh recursively a materialized view and its dependencies
    -- Src: https://gist.github.com/bitdivine/4b63fb088fd8fd58d61ffb8246d07369
    DECLARE parentMvName text ;
    BEGIN
        FOR parentMvName IN SELECT name FROM public.get_materialized_view_dependencies(mvName)
        LOOP
            RETURN QUERY
                SELECT 'explore'::text, relkind::text, relname::text
                FROM pg_class
                WHERE relname = mvName ;
            RETURN QUERY SELECT * FROM public.refresh_recursive_concurrently(parentMvName) ;
        END LOOP;

        FOR parentMvName IN (
            SELECT n.nspname || '.' || c.relname
            FROM pg_class AS c
                JOIN pg_namespace AS n
                    ON c.relnamespace = n.oid
            WHERE relname = mvName
                AND relkind = 'm'
        )
        LOOP
            RETURN QUERY
                SELECT 'refresh'::text, relkind::text, relname::text
                FROM pg_class
                WHERE relname = mvName ;
            EXECUTE 'REFRESH MATERIALIZED VIEW CONCURRENTLY ' || parentMvName ;
        END LOOP;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "taxonomie.get_id_theme_by_name()"'
CREATE OR REPLACE FUNCTION taxonomie.get_id_theme_by_name(themename character varying)
 RETURNS integer
 LANGUAGE plpgsql
 IMMUTABLE
AS $function$
    -- Function which return the id_theme from Taxhub Attributs theme
    DECLARE idTheme integer;

    BEGIN
        SELECT INTO idTheme id_theme
        FROM taxonomie.bib_themes
        WHERE nom_theme = themeName ;

        RETURN idTheme ;
    END;
$function$ ;


\echo '-------------------------------------------------------------------------------'
\echo 'Set function "taxonomie.get_id_attribut_by_name()"'
CREATE OR REPLACE FUNCTION taxonomie.get_id_attribut_by_name(attname character varying)
 RETURNS integer
 LANGUAGE plpgsql
 IMMUTABLE
AS $function$
    -- Function which return the id_attribut from Taxhub Attributs
    DECLARE idAttribut integer;

    BEGIN
        SELECT INTO idAttribut id_attribut
        FROM taxonomie.bib_attributs
        WHERE nom_attribut = attName ;

        RETURN idAttribut ;
    END;
$function$ ;


\echo '----------------------------------------------------------------------------'
\echo 'COMMIT if all is ok:'
COMMIT;
