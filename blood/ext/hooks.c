/* Noticing that relations or the extension are dropped, which no trigger tells. */
#include "bridge.h"

#include "access/xact.h"
#include "catalog/namespace.h"
#include "catalog/objectaccess.h"
#include "catalog/pg_class.h"
#include "catalog/pg_extension.h"
#include "catalog/pg_namespace.h"
#include "commands/extension.h"
#include "miscadmin.h"
#include "utils/lsyscache.h"

static object_access_hook_type next_hook = NULL;

/* The schema of the extension if its tables are there. */
static Oid
catalog_schema(void)
{
	Oid			schema;

	if (!IsTransactionState() || MyDatabaseId == InvalidOid)
		return InvalidOid;
	schema = get_namespace_oid("lamina", true);
	return OidIsValid(schema) && OidIsValid(get_relname_relid("tables", schema)) ? schema : InvalidOid;
}

bool
lamina_catalog_is_ready(void)
{
	Oid			schema = catalog_schema();

	return OidIsValid(schema) && OidIsValid(get_relname_relid("sync_state", schema));
}

static void
relation_dropped(Oid relation)
{
	Oid			ours = catalog_schema();
	Oid			schema = OidIsValid(ours) ? get_rel_namespace(relation) : InvalidOid;
	char		kind;

	if (!OidIsValid(schema) || schema == PG_CATALOG_NAMESPACE || schema == PG_TOAST_NAMESPACE || isAnyTempNamespace(schema))
		return;
	if (schema == ours)
	{
		if (relation == get_relname_relid("tables", ours))
			lamina_catalog_dropped();
		return;
	}
	kind = get_rel_relkind(relation);
	if ((kind == RELKIND_RELATION || kind == RELKIND_PARTITIONED_TABLE || kind == RELKIND_MATVIEW) && lamina_catalog_is_ready())
		lamina_heap_dropped(relation);
}

static void
object_accessed(ObjectAccessType access, Oid class, Oid object, int part, void *arg)
{
	if (next_hook)
		next_hook(access, class, object, part, arg);
	if (access != OAT_DROP || part != 0 || !IsTransactionState() || MyDatabaseId == InvalidOid)
		return;
	if (class == RelationRelationId)
		relation_dropped(object);
	else if (class == ExtensionRelationId)
	{
		char	   *name = get_extension_name(object);

		if (name && strcmp(name, "pg_lamina") == 0)
			lamina_catalog_dropped();
	}
}

void
lamina_install_hooks(void)
{
	next_hook = object_access_hook;
	object_access_hook = object_accessed;
}
