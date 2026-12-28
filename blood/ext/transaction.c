/* Locks on tables, and the end of transactions.
 *
 * What to do with files when a transaction ends is kept by the Blood side in a ledger, of which this file only stores
 * the bytes. */
#include "bridge.h"

#include "access/xact.h"
#include "miscadmin.h"
#include "storage/lmgr.h"
#include "storage/lock.h"
#include "storage/proc.h"
#include "utils/memutils.h"

#define LOCK_TAG_FIELD 0x4C4D	/* "LM" */

static char *ledger = NULL;
static size_t ledger_len = 0;
static bool watching = false;

extern void lamina_forget_subtransactions(void);

int64
lamina_ledger(void)
{
	return lamina_answer(ledger ? ledger : "", ledger_len);
}

int32
lamina_set_ledger(const uint8_t *data, size_t n)
{
	GUARD(-1, {
		char	   *copy = n ? MemoryContextAlloc(TopMemoryContext, n) : NULL;

		if (n)
			memcpy(copy, data, n);
		if (ledger)
			pfree(ledger);
		ledger = copy;
		ledger_len = n;
		lamina_watch_transactions();
	});
	return 0;
}

static LOCKTAG
tag_of(int64 table)
{
	LOCKTAG		tag;

	SET_LOCKTAG_ADVISORY(tag, MyDatabaseId, (uint32) ((uint64) table >> 32), (uint32) table, LOCK_TAG_FIELD);
	return tag;
}

/* Tables that this backend reads right now, which it must not remove files of. */
#define MOST_PINS 256
static struct
{
	int64		table;
	SubTransactionId taken_in;
}			pins[MOST_PINS];
static int	pin_count = 0;

static bool
is_pinned(int64 table)
{
	for (int i = 0; i < pin_count; i++)
		if (pins[i].table == table)
			return true;
	return false;
}

/* Keep the files of a table while reading it. Others wait or postpone the removal. */
int32
lamina_pin(int64 table)
{
	GUARD(-1, {
		LOCKTAG		tag = tag_of(table);

		if (pin_count == MOST_PINS)
			ereport(ERROR, (errmsg("too many lamina tables are read at the same time")));
		(void) LockAcquire(&tag, ShareLock, false, false);
		pins[pin_count].table = table;
		pins[pin_count++].taken_in = GetCurrentSubTransactionId();
		lamina_watch_transactions();
	});
	return 0;
}

int32
lamina_unpin(int64 table)
{
	for (int i = pin_count - 1; i >= 0; i--)
		if (pins[i].table == table)
		{
			pins[i] = pins[--pin_count];
			break;
		}
	GUARD(-1, {
		LOCKTAG		tag = tag_of(table);

		(void) LockRelease(&tag, ShareLock, false);
	});
	return 0;
}

/* Lock a relation against everybody. Returns 0 if somebody uses it. */
int32
lamina_lock_relation(uint32 relation)
{
	int32		got = 0;

	GUARD(-1, got = ConditionalLockRelationOid(relation, AccessExclusiveLock));
	return got;
}

/* Keep a relation from changing its columns or disappearing. Without `wait`, returns 0 if somebody does that now. */
int32
lamina_share_relation(uint32 relation, int32 wait)
{
	int32		got = 1;

	GUARD(-1, {
		if (wait)
			LockRelationOid(relation, AccessShareLock);
		else
			got = ConditionalLockRelationOid(relation, AccessShareLock);
	});
	return got;
}

int32
lamina_unshare_relation(uint32 relation)
{
	GUARD(-1, UnlockRelationOid(relation, AccessShareLock));
	return 0;
}

/* Wait a millisecond for somebody. */
int32
lamina_nap(void)
{
	GUARD(-1, {
		CHECK_FOR_INTERRUPTS();
		pg_usleep(1000);
	});
	return 0;
}

/* Lock a table's files against readers. Returns 1 when that worked; without `wait` 0 if somebody reads them. */
int32
lamina_lock(int64 table, int32 wait)
{
	int32		got = 0;

	if (MyProc == NULL)
		return 1;
	if (!wait && is_pinned(table))
		return 0;
	GUARD(-1, {
		LOCKTAG		tag = tag_of(table);

		got = LockAcquire(&tag, ExclusiveLock, false, !wait) != LOCKACQUIRE_NOT_AVAIL;
	});
	return got;
}

int32
lamina_unlock(int64 table)
{
	if (MyProc == NULL)
		return 0;
	GUARD(-1, {
		LOCKTAG		tag = tag_of(table);

		(void) LockRelease(&tag, ExclusiveLock, false);
	});
	return 0;
}

/* Let the Blood side act on the ledger. After the commit nothing may throw; errors become warnings. */
static void
settle(int32 event, SubTransactionId mine, SubTransactionId parent, bool may_throw)
{
	CallState	outer;
	ErrorData  *e;

	if (ledger_len == 0)
		return;
	lamina_call_begins(&outer);
	lamina_transaction_event(event, mine, parent);
	e = lamina_call_ends(&outer, NULL);
	if (e != NULL && may_throw)
		lamina_throw(e);
	if (e != NULL)
		ereport(WARNING, (errmsg("pg_lamina could not clean up all of its files"),
						  errdetail("%s", e->detail ? e->detail : e->message)));
}

static void
free_ledger(void)
{
	if (ledger)
		pfree(ledger);
	ledger = NULL;
	ledger_len = 0;
	pin_count = 0;
	lamina_forget_subtransactions();
}

static void
at_transaction(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_PRE_COMMIT:
		case XACT_EVENT_PARALLEL_PRE_COMMIT:
			settle(0, 0, 0, true);
			break;
		case XACT_EVENT_PRE_PREPARE:
			if (ledger_len != 0)
				ereport(ERROR, (errmsg("cannot PREPARE TRANSACTION with pending pg_lamina filesystem operations")));
			break;
		case XACT_EVENT_COMMIT:
		case XACT_EVENT_PARALLEL_COMMIT:
			settle(1, 0, 0, false);
			free_ledger();
			break;
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PARALLEL_ABORT:
			settle(2, 0, 0, false);
			free_ledger();
			break;
		default:
			break;
	}
}

static void
at_subtransaction(SubXactEvent event, SubTransactionId mine, SubTransactionId parent, void *arg)
{
	if (event == SUBXACT_EVENT_COMMIT_SUB)
		settle(3, mine, parent, false);
	else if (event == SUBXACT_EVENT_ABORT_SUB)
	{
		int			left = 0;

		/* PostgreSQL releases the locks. Subtransactions inside this one have greater numbers. */
		for (int i = 0; i < pin_count; i++)
			if (pins[i].taken_in < mine)
				pins[left++] = pins[i];
		pin_count = left;
		settle(4, mine, parent, false);
	}
}

void
lamina_watch_transactions(void)
{
	if (watching)
		return;
	RegisterXactCallback(at_transaction, NULL);
	RegisterSubXactCallback(at_subtransaction, NULL);
	watching = true;
}
