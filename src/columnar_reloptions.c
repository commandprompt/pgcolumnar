/*-------------------------------------------------------------------------
 *
 * columnar_reloptions.c
 *	  Storage options in CREATE TABLE ... WITH and ALTER TABLE ... SET/RESET,
 *	  and a partitioned parent's defaults for its new partitions (#2115).
 *
 * pgcolumnar's per-table options live in pgcolumnar.options and are validated
 * by pgcolumnar.set_options. Core checks WITH (...) and ALTER TABLE ... SET
 * (...) against heap's reloption table for EVERY table access method: on
 * PostgreSQL 15 through 19, DefineRelation and ATExecSetRelOptions call
 * heap_reloptions(relkind, ...) for a table and partitioned_table_reloptions()
 * for a partitioned one, and neither asks the access method. Registering a
 * custom reloption under RELOPT_KIND_HEAP gets past the name check and then
 * fails in fillRelOptions ("not found in parse table"), because
 * default_reloptions parses into heap's fixed StdRdOptions. So there is no
 * reloption route on any supported major.
 *
 * Instead the utility hook takes pgcolumnar's own option names out of the
 * statement before core sees it, when the target is a pgcolumnar relation,
 * and stores them through set_options after the statement. Three properties
 * follow:
 *
 *	 - ONE VALIDATOR. Every value reaches set_options, so a bad value gives the
 *	   SQLSTATE set_options gives, whichever door it came in by. Only what
 *	   set_options cannot see is checked here: that an integer option is an
 *	   integer, that a column list parses, that no option is given twice or
 *	   without a value.
 *
 *	 - ONE CATALOG. pg_class.reloptions never holds a pgcolumnar option.
 *	   pg_dump already carries pgcolumnar.options (pg_extension_config_dump,
 *	   #248); a WITH clause in the dump as well would make the restore insert
 *	   each row twice and fail on options_pkey.
 *
 *	 - CORE UNCHANGED ELSEWHERE. A statement whose target is not a pgcolumnar
 *	   relation is passed through untouched, so a heap table, or a partitioned
 *	   table without the pgcolumnar access method, gets core's own refusal.
 *
 * A partitioned parent using pgcolumnar (PostgreSQL 17 and later) may hold an
 * options row: its defaults. CREATE TABLE ... PARTITION OF and ALTER TABLE ...
 * ATTACH PARTITION copy them into a new columnar partition, filling only what
 * the partition did not set itself. partition_create_ahead creates and then
 * attaches, so it is covered by the second. A later change to the parent does
 * not reach partitions that already exist.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "columnar.h"

#include "access/relation.h"
#include "catalog/namespace.h"
#include "catalog/partition.h"
#include "catalog/pg_class.h"
#include "catalog/pg_type.h"
#include "commands/defrem.h"
#include "commands/tablecmds.h"
#include "executor/spi.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "nodes/parsenodes.h"
#include "storage/lmgr.h"
#include "utils/acl.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/relcache.h"
#include "utils/syscache.h"
#include "utils/varlena.h"

#include "columnar_reloptions.h"

typedef enum PgColumnarOptKind
{
	PGC_OPT_INT,
	PGC_OPT_NAME,
	PGC_OPT_COLUMN,
	PGC_OPT_COLUMNS,
	PGC_OPT_INTERVAL
} PgColumnarOptKind;

/*
 * The options, in pgcolumnar.options' column order. Each name is the
 * set_options argument and the catalog column of the same name.
 */
static const struct
{
	const char *name;
	PgColumnarOptKind kind;
}			pgcolumnar_reloptions[] =
{
	{"chunk_group_row_limit", PGC_OPT_INT},
	{"stripe_row_limit", PGC_OPT_INT},
	{"compression_level", PGC_OPT_INT},
	{"compression", PGC_OPT_NAME},
	{"encode_effort", PGC_OPT_NAME},
	{"sort_by", PGC_OPT_COLUMNS},
	{"ttl_column", PGC_OPT_COLUMN},
	{"ttl_interval", PGC_OPT_INTERVAL},
	{"sketch_columns", PGC_OPT_COLUMNS},
};

#define PGC_NOPTS lengthof(pgcolumnar_reloptions)

/* the option's index, or -1 when the DefElem is not a pgcolumnar option */
static int
pgcolumnar_reloption_index(DefElem *def)
{
	int			i;

	if (def->defnamespace != NULL)
		return -1;
	for (i = 0; i < (int) PGC_NOPTS; i++)
		if (strcmp(def->defname, pgcolumnar_reloptions[i].name) == 0)
			return i;
	return -1;
}

/*
 * Split a WITH / SET / RESET list into pgcolumnar's options (*ours) and the
 * rest, which is returned for core.
 */
static List *
pgcolumnar_split_reloptions(List *options, List **ours)
{
	List	   *rest = NIL;
	ListCell   *lc;

	foreach(lc, options)
	{
		DefElem    *def = lfirst_node(DefElem, lc);

		if (pgcolumnar_reloption_index(def) >= 0)
			*ours = lappend(*ours, def);
		else
			rest = lappend(rest, def);
	}
	return rest;
}

static bool
pgcolumnar_has_reloption(List *options)
{
	ListCell   *lc;

	foreach(lc, options)
		if (pgcolumnar_reloption_index(lfirst_node(DefElem, lc)) >= 0)
			return true;
	return false;
}

/*
 * A pgcolumnar relation that may hold an options row: an ordinary table, a
 * materialized view or a partitioned parent, using pgcolumnar.
 * The same set set_options accepts.
 */
static bool
pgcolumnar_options_target(Oid relid)
{
	Oid			am = PgColumnarAmOid();
	char		relkind;

	if (!OidIsValid(am) || !OidIsValid(relid) || get_rel_relam(relid) != am)
		return false;
	relkind = get_rel_relkind(relid);
	return relkind == RELKIND_RELATION || relkind == RELKIND_MATVIEW ||
		relkind == RELKIND_PARTITIONED_TABLE;
}

/* the list of column names an option names, by SQL identifier rules */
static List *
pgcolumnar_option_columns(DefElem *def, const char *value, bool single)
{
	List	   *names = NIL;

	if (!SplitIdentifierString(pstrdup(value), ',', &names))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("invalid list syntax in parameter \"%s\"", def->defname),
				 errhint("Name the columns separated by commas, quoting a name in double quotes as in SQL.")));
	if (names == NIL || (single && list_length(names) != 1))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("parameter \"%s\" must name %s", def->defname,
						single ? "exactly one column" : "at least one column")));
	return names;
}

/*
 * Run the extension's SPI SQL under search_path pg_catalog, pg_temp, as the
 * extension's functions are, and as core restricts it for maintenance code:
 * these statements run inside the caller's DDL (the publication member check
 * in columnar_tableam.c; this file's own option writes pin it through
 * options_writer_begin), and must resolve every operator and name in
 * pg_catalog, never through a schema on the caller's search_path.
 * Returns the GUC nest level to pass to AtEOXact_GUC once the SQL is done; an
 * error unwinds it with the transaction.
 */
int
pgcolumnar_pin_search_path(void)
{
	int			nest = NewGUCNestLevel();

	(void) set_config_option("search_path", "pg_catalog, pg_temp",
							 PGC_USERSET, PGC_S_SESSION,
							 GUC_ACTION_SAVE, true, 0, false);
	return nest;
}

/*
 * The relation whose options the statement now being finished may write
 * (#2477), or InvalidOid. Set only around this file's own SPI writes, which
 * run after core has checked ownership of that relation under its lock: ALTER
 * TABLE through RangeVarCallbackOwnsRelation, CREATE TABLE because the caller
 * made the table, and PARTITION OF and ATTACH PARTITION because core requires
 * the caller to own the parent. require_options_owner then has nothing left to
 * check for it.
 */
static Oid	pgcolumnar_options_authorized = InvalidOid;

/* The caller's identity, saved while this file writes pgcolumnar.options. */
typedef struct OptionsWriter
{
	Oid			userid;
	int			secContext;
	int			gucNestLevel;
	Oid			authorized;
} OptionsWriter;

/*
 * options_writer_begin
 *		Write pgcolumnar.options as the catalog's owner, for a relation core has
 *		already let the caller change (#2477).
 *
 *		The catalog carries no GRANT, and the pgcolumnar schema does not grant
 *		USAGE to PUBLIC, so as the caller these writes refused every owner who is
 *		not a superuser, through core statements that core had already allowed.
 *		The statements are this file's own, with the values as parameters, and
 *		search_path is pinned on every major, because the catalog's owner is a
 *		superuser and an operator must not resolve through a path the caller
 *		chose. RestrictSearchPath exists only from 17, so set_config_option does
 *		what it does.
 *
 *		A failure needs no restore of the user or the GUC level: transaction and
 *		subtransaction abort put them back. The authorized relation is put back
 *		by options_writer_end in the caller's PG_FINALLY, and at transaction end.
 */
static void
options_writer_begin(OptionsWriter *w, Oid relid)
{
	Oid			nsp = get_namespace_oid("pgcolumnar", false);
	Oid			catalog = get_relname_relid("options", nsp);
	HeapTuple	tup;
	Oid			owner;

	if (!OidIsValid(catalog))
		elog(ERROR, "pgcolumnar.options does not exist");
	tup = SearchSysCache1(RELOID, ObjectIdGetDatum(catalog));
	if (!HeapTupleIsValid(tup))
		elog(ERROR, "cache lookup failed for relation %u", catalog);
	owner = ((Form_pg_class) GETSTRUCT(tup))->relowner;
	ReleaseSysCache(tup);

	GetUserIdAndSecContext(&w->userid, &w->secContext);
	SetUserIdAndSecContext(owner, w->secContext | SECURITY_LOCAL_USERID_CHANGE |
						   SECURITY_RESTRICTED_OPERATION);
	w->gucNestLevel = NewGUCNestLevel();
	(void) set_config_option("search_path", "pg_catalog, pg_temp",
							 PGC_USERSET, PGC_S_SESSION, GUC_ACTION_SAVE,
							 true, 0, false);
	w->authorized = pgcolumnar_options_authorized;
	pgcolumnar_options_authorized = relid;
}

/* options_writer_end: the caller's identity back, on the success path. */
static void
options_writer_end(OptionsWriter *w)
{
	AtEOXact_GUC(false, w->gucNestLevel);
	SetUserIdAndSecContext(w->userid, w->secContext);
}

/*
 * pgcolumnar.require_options_owner(rel regclass) -> void
 *		Raise 42501 unless the caller owns rel; called first by set_options and
 *		reset_options (#2477).
 *
 *		Those two are SECURITY DEFINER, so that a table's owner may write the
 *		catalog without a GRANT on it, and this is then the only thing that
 *		refuses anyone. GetOuterUserId, as in require_caller_select (#560):
 *		inside a SECURITY DEFINER function GetUserId is the function's owner, a
 *		superuser, for whom every ownership test passes.
 *
 *		The caller is judged before the lock and again after it, as #2472 does
 *		for the maintenance verbs. Before, so a role that owns nothing never
 *		queues for a lock on a table it cannot change (#568). After, because an
 *		ALTER TABLE ... OWNER TO can commit while the call waits, and the former
 *		owner must then be refused, as core's ALTER TABLE ... SET refuses her.
 *		The lock is ShareUpdateExclusiveLock, the one ALTER TABLE ... SET takes
 *		for a reloption, so a call and the statement exclude each other alike.
 *
 *		A write this file makes for a statement core has already authorized
 *		skips the test: core checked the role the statement ran as, which inside
 *		another role's SECURITY DEFINER function is that role, not the outer one.
 */
PG_FUNCTION_INFO_V1(pgcolumnar_require_options_owner);

Datum
pgcolumnar_require_options_owner(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	Oid			caller = GetOuterUserId();

	if (OidIsValid(pgcolumnar_options_authorized) && relid == pgcolumnar_options_authorized)
		PG_RETURN_VOID();

	if (!COLUMNAR_TABLE_OWNERCHECK_ROLE(relid, caller))
		aclcheck_error(ACLCHECK_NOT_OWNER, OBJECT_TABLE, get_rel_name(relid));
	LockRelationOid(relid, ShareUpdateExclusiveLock);
	if (!SearchSysCacheExists1(RELOID, ObjectIdGetDatum(relid)))
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_TABLE),
				 errmsg("relation with OID %u does not exist", relid)));
	if (!COLUMNAR_TABLE_OWNERCHECK_ROLE(relid, caller))
		aclcheck_error(ACLCHECK_NOT_OWNER, OBJECT_TABLE, get_rel_name(relid));
	PG_RETURN_VOID();
}

/*
 * Store the options through set_options: SELECT pgcolumnar.set_options($1,
 * name => $n, ...), with only the options given.
 */
static void
pgcolumnar_apply_reloptions(Oid relid, List *ours)
{
	StringInfoData sql;
	Oid			types[PGC_NOPTS + 1];
	Datum		values[PGC_NOPTS + 1];
	bool		seen[PGC_NOPTS];
	int			nargs = 1;
	ListCell   *lc;
	OptionsWriter w;

	if (ours == NIL)
		return;

	memset(seen, 0, sizeof(seen));
	initStringInfo(&sql);
	appendStringInfoString(&sql, "SELECT pgcolumnar.set_options($1");
	types[0] = REGCLASSOID;
	values[0] = ObjectIdGetDatum(relid);

	foreach(lc, ours)
	{
		DefElem    *def = lfirst_node(DefElem, lc);
		int			i = pgcolumnar_reloption_index(def);
		const char *value;
		const char *cast = "";

		if (seen[i])
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("parameter \"%s\" specified more than once", def->defname)));
		seen[i] = true;
		if (def->arg == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("parameter \"%s\" requires a value", def->defname)));
		value = defGetString(def);

		switch (pgcolumnar_reloptions[i].kind)
		{
			case PGC_OPT_INT:
				{
					int			n;

					if (!parse_int(value, &n, 0, NULL))
						ereport(ERROR,
								(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
								 errmsg("invalid value for integer option \"%s\": %s",
										def->defname, value)));
					types[nargs] = INT4OID;
					values[nargs] = Int32GetDatum(n);
					break;
				}
			case PGC_OPT_NAME:
				types[nargs] = TEXTOID;
				values[nargs] = CStringGetTextDatum(value);
				cast = "::name";
				break;
			case PGC_OPT_COLUMN:
				types[nargs] = TEXTOID;
				values[nargs] = CStringGetTextDatum(
					(char *) linitial(pgcolumnar_option_columns(def, value, true)));
				cast = "::name";
				break;
			case PGC_OPT_INTERVAL:
				types[nargs] = TEXTOID;
				values[nargs] = CStringGetTextDatum(value);
				cast = "::interval";
				break;
			case PGC_OPT_COLUMNS:
				{
					List	   *names = pgcolumnar_option_columns(def, value, false);
					Datum	   *elems = palloc(sizeof(Datum) * list_length(names));
					ListCell   *lc2;
					int			n = 0;

					foreach(lc2, names)
						elems[n++] = CStringGetTextDatum((char *) lfirst(lc2));
					types[nargs] = TEXTARRAYOID;
					values[nargs] = PointerGetDatum(construct_array(elems, n, TEXTOID,
																	-1, false, TYPALIGN_INT));
					cast = "::name[]";
					break;
				}
		}
		appendStringInfo(&sql, ", %s => $%d%s", pgcolumnar_reloptions[i].name,
						 nargs + 1, cast);
		nargs++;
	}
	appendStringInfoChar(&sql, ')');

	CommandCounterIncrement();
	options_writer_begin(&w, relid);
	PG_TRY();
	{
		if (SPI_connect() != SPI_OK_CONNECT)
			elog(ERROR, "SPI_connect failed");
		if (SPI_execute_with_args(sql.data, nargs, types, values, NULL, false, 0) != SPI_OK_SELECT)
			elog(ERROR, "pgcolumnar.set_options failed");
		SPI_finish();
	}
	PG_FINALLY();
	{
		pgcolumnar_options_authorized = w.authorized;
	}
	PG_END_TRY();
	options_writer_end(&w);
	CommandCounterIncrement();
}

/* ALTER TABLE ... RESET: clear the named columns of the options row */
static void
pgcolumnar_reset_reloptions(Oid relid, List *ours)
{
	StringInfoData sql;
	bool		seen[PGC_NOPTS];
	Oid			types[1] = {REGCLASSOID};
	Datum		values[1];
	ListCell   *lc;
	bool		any = false;
	OptionsWriter w;

	if (ours == NIL)
		return;
	memset(seen, 0, sizeof(seen));
	initStringInfo(&sql);
	appendStringInfoString(&sql, "UPDATE pgcolumnar.options SET ");
	foreach(lc, ours)
	{
		DefElem    *def = lfirst_node(DefElem, lc);
		int			i = pgcolumnar_reloption_index(def);

		/* core's own wording for the same mistake on a heap option */
		if (def->arg != NULL)
			ereport(ERROR,
					(errcode(ERRCODE_SYNTAX_ERROR),
					 errmsg("RESET must not include values for parameters")));
		if (seen[i])
			continue;
		seen[i] = true;
		appendStringInfo(&sql, "%s%s = NULL", any ? ", " : "", pgcolumnar_reloptions[i].name);
		any = true;
	}
	appendStringInfoString(&sql, " WHERE regclass = $1");
	values[0] = ObjectIdGetDatum(relid);

	CommandCounterIncrement();
	options_writer_begin(&w, relid);
	PG_TRY();
	{
		if (SPI_connect() != SPI_OK_CONNECT)
			elog(ERROR, "SPI_connect failed");
		if (SPI_execute_with_args(sql.data, 1, types, values, NULL, false, 0) != SPI_OK_UPDATE)
			elog(ERROR, "clearing pgcolumnar options failed");
		SPI_finish();
	}
	PG_FINALLY();
	{
		pgcolumnar_options_authorized = w.authorized;
	}
	PG_END_TRY();
	options_writer_end(&w);
	CommandCounterIncrement();
}

/*
 * Give a new partition its parent's defaults: each option the partition has
 * not set comes from the parent's row. Nothing happens unless both are
 * pgcolumnar, the parent is partitioned and holds a row, and the partition can
 * hold one.
 *
 * The existence test comes first and on its own, so a catalog that predates
 * parent defaults -- an extension not yet updated -- is never asked for a
 * column it lacks: its set_options refuses a parent, so no parent has a row.
 */
static void inherit_options_spi(Oid *types, Datum *values);

static void
pgcolumnar_inherit_options(Oid child, Oid parent)
{
	Oid			types[2] = {REGCLASSOID, REGCLASSOID};
	Datum		values[2];
	OptionsWriter w;

	if (!OidIsValid(child) || !OidIsValid(parent) ||
		get_rel_relkind(parent) != RELKIND_PARTITIONED_TABLE ||
		!pgcolumnar_options_target(parent) || !pgcolumnar_options_target(child))
		return;

	values[0] = ObjectIdGetDatum(child);
	values[1] = ObjectIdGetDatum(parent);

	CommandCounterIncrement();
	options_writer_begin(&w, child);
	PG_TRY();
	{
		inherit_options_spi(types, values);
	}
	PG_FINALLY();
	{
		pgcolumnar_options_authorized = w.authorized;
	}
	PG_END_TRY();
	options_writer_end(&w);
	CommandCounterIncrement();
}

/* pgcolumnar_inherit_options' reads and write, as the catalog's owner */
static void
inherit_options_spi(Oid *types, Datum *values)
{
	StringInfoData sql;
	int			i;

	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "SPI_connect failed");
	if (SPI_execute_with_args("SELECT 1 FROM pgcolumnar.options WHERE regclass = $1",
							  1, &types[1], &values[1], NULL, true, 1) != SPI_OK_SELECT)
		elog(ERROR, "reading the parent's pgcolumnar options failed");
	if (SPI_processed == 0)
	{
		SPI_finish();
		return;
	}

	initStringInfo(&sql);
	appendStringInfoString(&sql, "INSERT INTO pgcolumnar.options AS o (regclass");
	for (i = 0; i < (int) PGC_NOPTS; i++)
		appendStringInfo(&sql, ", %s", pgcolumnar_reloptions[i].name);
	appendStringInfoString(&sql, ") SELECT $1");
	for (i = 0; i < (int) PGC_NOPTS; i++)
		appendStringInfo(&sql, ", p.%s", pgcolumnar_reloptions[i].name);
	appendStringInfoString(&sql, " FROM pgcolumnar.options p WHERE p.regclass = $2"
						   " ON CONFLICT (regclass) DO UPDATE SET ");
	for (i = 0; i < (int) PGC_NOPTS; i++)
		appendStringInfo(&sql, "%s%s = COALESCE(o.%s, EXCLUDED.%s)", i ? ", " : "",
						 pgcolumnar_reloptions[i].name, pgcolumnar_reloptions[i].name,
						 pgcolumnar_reloptions[i].name);

	if (SPI_execute_with_args(sql.data, 2, types, values, NULL, false, 0) != SPI_OK_INSERT)
		elog(ERROR, "copying the parent's pgcolumnar options failed");
	SPI_finish();
}

/*
 * The access method DefineRelation will give the new relation, or InvalidOid
 * for none. The same order core uses: USING; on PostgreSQL 17 and later a
 * partition with no USING takes its parent's; a table otherwise takes
 * default_table_access_method; a partitioned table without USING has none.
 */
static Oid
pgcolumnar_create_am(CreateStmt *stmt)
{
	bool		partitioned = (stmt->partspec != NULL);

	if (stmt->accessMethod != NULL)
		return get_table_am_oid(stmt->accessMethod, true);
#if PG_VERSION_NUM >= 170000
	if (stmt->partbound != NULL && stmt->inhRelations != NIL)
	{
		Oid			parent = RangeVarGetRelid(linitial_node(RangeVar, stmt->inhRelations),
											  NoLock, true);
		Oid			am = OidIsValid(parent) ? get_rel_relam(parent) : InvalidOid;

		if (OidIsValid(am))
			return am;
	}
#endif
	if (partitioned)
		return InvalidOid;
	return get_table_am_oid(default_table_access_method, true);
}

/* ---- the statement in flight ------------------------------------------- */

/* one SET (...) or RESET (...) subcommand of an ALTER TABLE, kept in order (#2536) */
typedef struct PgColumnarOptionsStep
{
	bool		is_reset;
	List	   *defs;
} PgColumnarOptionsStep;

struct PgColumnarOptionsWork
{
	NodeTag		tag;			/* T_CreateStmt or T_AlterTableStmt */
	/* CREATE TABLE */
	char	   *relname;
	List	   *ours;
	Oid			created;
	/* ALTER TABLE */
	Oid			relid;
	List	   *steps;			/* PgColumnarOptionsStep *, in statement order */
	Oid			attachParent;	/* ATTACH PARTITION: resolved once, before core runs */
	List	   *attached;		/* their children's OIDs, resolved with it */
	struct PgColumnarOptionsWork *outer;
};

/* the CREATE TABLE whose relation the object-access hook should note */
static PgColumnarOptionsWork *pgcolumnar_creating = NULL;

/*
 * Called from the object-access hook for every new relation. The first
 * ordinary or partitioned table carrying the statement's name is the one it
 * creates: a serial column's sequence, the toast table and the indexes are
 * other relkinds. The relcache entry is already built here, so no catalog
 * read is needed to see the relation that is not yet visible.
 */
void
PgColumnarNoteCreatedRelation(Oid relid)
{
	Relation	rel;

	if (pgcolumnar_creating == NULL || OidIsValid(pgcolumnar_creating->created))
		return;
	rel = RelationIdGetRelation(relid);
	if (!RelationIsValid(rel))
		return;
	if ((rel->rd_rel->relkind == RELKIND_RELATION ||
		 rel->rd_rel->relkind == RELKIND_PARTITIONED_TABLE) &&
		strcmp(RelationGetRelationName(rel), pgcolumnar_creating->relname) == 0)
		pgcolumnar_creating->created = relid;
	RelationClose(rel);
}

/*
 * Before the statement. *parsetree may be replaced with a copy whose option
 * lists no longer hold pgcolumnar's names; *skip is set when nothing is left
 * for core to do. Returns the work to finish after the statement, or NULL.
 */
PgColumnarOptionsWork *
PgColumnarOptionsBefore(Node **parsetree, bool *skip)
{
	PgColumnarOptionsWork *work;

	*skip = false;
	if (*parsetree == NULL || !OidIsValid(PgColumnarAmOid()))
		return NULL;

	if (IsA(*parsetree, CreateStmt))
	{
		CreateStmt *stmt = (CreateStmt *) *parsetree;
		bool		ours = pgcolumnar_has_reloption(stmt->options);

		/* a partition may take its parent's defaults, so it is noted too */
		if (!ours && stmt->partbound == NULL)
			return NULL;
		if (ours && pgcolumnar_create_am(stmt) != PgColumnarAmOid())
			return NULL;		/* core refuses the name, as before */

		work = palloc0(sizeof(PgColumnarOptionsWork));
		work->tag = T_CreateStmt;
		if (ours)
		{
			stmt = copyObject(stmt);
			stmt->options = pgcolumnar_split_reloptions(stmt->options, &work->ours);
			*parsetree = (Node *) stmt;
		}
		work->relname = pstrdup(stmt->relation->relname);
		work->outer = pgcolumnar_creating;
		pgcolumnar_creating = work;
		return work;
	}

	if (IsA(*parsetree, AlterTableStmt))
	{
		AlterTableStmt *stmt = (AlterTableStmt *) *parsetree;
		bool		ours = false;
		bool		attach = false;
		ListCell   *lc;

		foreach(lc, stmt->cmds)
		{
			AlterTableCmd *cmd = lfirst_node(AlterTableCmd, lc);

			if ((cmd->subtype == AT_SetRelOptions || cmd->subtype == AT_ResetRelOptions) &&
				pgcolumnar_has_reloption((List *) cmd->def))
				ours = true;
			if (cmd->subtype == AT_AttachPartition)
				attach = true;
		}
		if (!ours && !attach)
			return NULL;

		work = palloc0(sizeof(PgColumnarOptionsWork));
		work->tag = T_AlterTableStmt;
		if (ours)
		{
			/*
			 * The lock SET (...) takes for most options, and core's ownership
			 * test. A missing relation under IF EXISTS, or one that is not
			 * pgcolumnar, leaves the statement to core, which skips it with a
			 * notice or refuses the names.
			 */
			Oid			relid = RangeVarGetRelidExtended(stmt->relation,
														 ShareUpdateExclusiveLock,
														 stmt->missing_ok ? RVR_MISSING_OK : 0,
														 RangeVarCallbackOwnsRelation, NULL);

			if (pgcolumnar_options_target(relid))
			{
				List	   *cmds = NIL;

				work->relid = relid;
				stmt = copyObject(stmt);
				foreach(lc, stmt->cmds)
				{
					AlterTableCmd *cmd = lfirst_node(AlterTableCmd, lc);

					if (cmd->subtype == AT_SetRelOptions || cmd->subtype == AT_ResetRelOptions)
					{
						List	   *mine = NIL;

						cmd->def = (Node *) pgcolumnar_split_reloptions((List *) cmd->def, &mine);
						if (mine != NIL)
						{
							PgColumnarOptionsStep *step = palloc(sizeof(PgColumnarOptionsStep));

							step->is_reset = (cmd->subtype == AT_ResetRelOptions);
							step->defs = mine;
							work->steps = lappend(work->steps, step);
						}
						if (cmd->def == NULL)
							continue;	/* nothing left of it for core */
					}
					cmds = lappend(cmds, cmd);
				}
				stmt->cmds = cmds;
				*parsetree = (Node *) stmt;
				*skip = (cmds == NIL);
			}
		}

		/*
		 * ATTACH PARTITION copies the parent's options to the child once the
		 * statement is done, as the catalog's owner. So both are resolved here,
		 * once, under the locks core takes for them: the parent with core's
		 * ownership test, and the child in ACCESS EXCLUSIVE, before any user
		 * code runs. They are never looked up by name again: the partition key
		 * runs user code during the ATTACH, and that code may change
		 * search_path, after which the same names can find another role's
		 * tables (#2477 review). A missing name is left for core to report.
		 */
		if (attach)
		{
			work->attachParent = RangeVarGetRelidExtended(stmt->relation,
														  ShareUpdateExclusiveLock,
														  RVR_MISSING_OK,
														  RangeVarCallbackOwnsRelation,
														  NULL);
			foreach(lc, stmt->cmds)
			{
				AlterTableCmd *cmd = lfirst_node(AlterTableCmd, lc);

				if (cmd->subtype == AT_AttachPartition)
					work->attached =
						lappend_oid(work->attached,
									RangeVarGetRelid(((PartitionCmd *) cmd->def)->name,
													 AccessExclusiveLock, true));
			}
		}
		return work;
	}

	return NULL;
}

/*
 * any transaction end: nothing is in flight. pgcolumnar_options_authorized
 * needs no reset here: each write restores it in PG_FINALLY, on error too.
 */
void
PgColumnarOptionsReset(void)
{
	pgcolumnar_creating = NULL;
}

/* the statement ended in error: stop noting relations for it */
void
PgColumnarOptionsAbort(PgColumnarOptionsWork *work)
{
	if (work != NULL && work->tag == T_CreateStmt)
		pgcolumnar_creating = work->outer;
}

/* after the statement succeeded */
void
PgColumnarOptionsAfter(PgColumnarOptionsWork *work)
{
	ListCell   *lc;

	if (work == NULL)
		return;

	if (work->tag == T_CreateStmt)
	{
		Oid			relid = work->created;

		pgcolumnar_creating = work->outer;
		if (!OidIsValid(relid))
			return;				/* IF NOT EXISTS found the table already there */
		CommandCounterIncrement();
		if (work->ours != NIL && !pgcolumnar_options_target(relid))
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("unrecognized parameter \"%s\"",
							linitial_node(DefElem, work->ours)->defname),
					 errhint("pgcolumnar's storage options apply only to a relation using the pgcolumnar access method.")));
		if (get_rel_relispartition(relid))
			pgcolumnar_inherit_options(relid, get_partition_parent(relid, true));
		pgcolumnar_apply_reloptions(relid, work->ours);
		return;
	}

	if (OidIsValid(work->relid))
	{
		foreach(lc, work->steps)
		{
			PgColumnarOptionsStep *step = (PgColumnarOptionsStep *) lfirst(lc);

			if (step->is_reset)
				pgcolumnar_reset_reloptions(work->relid, step->defs);
			else
				pgcolumnar_apply_reloptions(work->relid, step->defs);
		}
	}
	/*
	 * Copy only into a child that this statement made a partition of the parent
	 * resolved before it ran. Anything else is left alone.
	 */
	foreach(lc, work->attached)
	{
		Oid			child = lfirst_oid(lc);

		if (OidIsValid(child) && OidIsValid(work->attachParent) &&
			get_rel_relispartition(child) &&
			get_partition_parent(child, true) == work->attachParent)
			pgcolumnar_inherit_options(child, work->attachParent);
	}
}
