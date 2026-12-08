/*-------------------------------------------------------------------------
 * columnar_objstore_module.c
 *		Object-store byte source for pgColumnar (#393).
 *
 * Loaded on demand by PgColumnarObjStoreGet, never preloaded. See
 * src/columnar_objstore.h for why it is a separate library and for the ABI.
 *
 * M1 scope (design/ISSUE_393_M1_HTTP_SOURCE.md): plain-HTTP/1.1 ranged reads,
 * exact object keys only. GET and HEAD are the whole request set. SigV4 (M2)
 * and TLS (M3) layer on top of the same transport; https:// and s3:// report
 * unsupported until then, which is a better failure than a cleartext fallback.
 *
 * Transport rules, which are constraints rather than style:
 *
 * - No blocking syscall ever touches the socket. The backend's signal handlers
 *   are installed with SA_RESTART, so a blocking recv would resume around a
 *   query cancel instead of failing with EINTR; the tree documents the same
 *   failure shape for FIFOs (columnar_parquet_reader.c, pq_path_is_candidate).
 *   Every wait is WaitLatchOrSocket + CHECK_FOR_INTERRUPTS, which is what makes
 *   statement_timeout able to get the backend back mid-transfer.
 *
 * - A server that answers a Range request with 200 is an error, never a silent
 *   whole-object read: the caller sized its buffer for `n` bytes, and "the
 *   wrong bytes quietly" is the failure mode this tree keeps deciding not to
 *   ship.
 *
 * - One read sees one version of the object (#1805). Open keeps the HEAD's
 *   strong ETag and every ranged GET sends it as If-Match, so a key that is
 *   overwritten mid-read answers 412 and the read fails, instead of mixing a
 *   footer from one object with chunks from another. When the HEAD names a
 *   version (x-amz-version-id), every ranged GET also asks for that version,
 *   so the read finishes on it (#1867). pgcolumnar.objstore_pin_reads = off
 *   sends neither (#1866). A 403 to a GET that names a version (a caller
 *   without s3:GetObjectVersion) drops the version for the rest of the read;
 *   If-Match stays. Whatever the pin, a 206 whose Content-Range total differs
 *   from the HEAD's length fails the read, and so does a 416 for bytes inside
 *   that length (#1867). The pin lasts the statement (#1894): a later read
 *   of the same object in the statement asks for the first read's version,
 *   or, with no version, fails if the ETag or length changed. "The same
 *   object" is the same host, port and path, not the same URL text.
 *
 * - Sockets are cleaned up on abort through a resource-release callback over
 *   the open-handle list. The invariant that makes close-all-on-abort correct:
 *   no handle survives its statement, so a live handle during an abort belongs
 *   to the statement being aborted. The streaming FDW (#620) holds a read
 *   handle open across IterateForeignScan calls, so a handle no longer always
 *   closes before its opener returns. The invariant still holds: the handle is
 *   the running statement's, EndForeignScan closes it on the normal path, and
 *   the release callback closes it on abort, whoever holds the pointer.
 *
 * - A subtransaction abort closes only the handles its resource owner holds
 *   (#2089). Each handle records CurrentResourceOwner when it opens. When a
 *   subtransaction aborts, the release callback closes the handles of each
 *   owner being released; when one commits, or a portal is dropped, they move
 *   to the parent owner. Closing every handle there would be wrong: a scan of
 *   the outer statement can call a function whose EXCEPTION block aborts, and
 *   a cursor opened before a SAVEPOINT stays usable after ROLLBACK TO. Their
 *   handles belong to owners the abort does not release. Before #2089 the
 *   callback skipped subtransactions, so each caught read error kept its
 *   socket and external FD until the transaction ended.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#ifdef HAVE_OBJSTORE_OPENSSL
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#endif

#include "access/xact.h"
#include "common/cryptohash.h"
#include "common/hashfn.h"
#include "common/hmac.h"
#include "common/sha2.h"
#include "fmgr.h"
#include "lib/ilist.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "pgtime.h"
#include "storage/fd.h"
#include "storage/latch.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "utils/memutils.h"
#include "utils/resowner.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"

#include "columnar_objstore.h"

PG_MODULE_MAGIC;

PGDLLEXPORT const PgColumnarObjStoreApi *pgcolumnar_objstore_init(void);
PGDLLEXPORT void pgcolumnar_objstore_statement_end(void);

/* Response head is bounded before it is parsed; a server cannot size us. */
#define OS_MAX_HEAD		16384
/* Receive staging buffer; body bytes stream through it into the caller's. */
#define OS_RBUF			65536
/* One wait slice; consecutive silent slices add up to the inactivity limit. */
#define OS_WAIT_SLICE_MS	5000
#define OS_MAX_QUIET_SLICES	12	/* 60 s of silence is a dead peer */
/*
 * Bytes kept of a response ETag, terminator included, so the longest ETag kept
 * is OS_ETAG_BUF - 1 characters. The parsed ETag and the read pin share this one
 * size: a pin smaller than the parse buffer would cut a kept ETag short, and a
 * cut ETag matches nothing, so every pinned GET would fail (#1805 review).
 */
#define OS_ETAG_BUF			80
/*
 * A write whose body is larger than this sends its headers alone first, with
 * Expect: 100-continue, and waits up to OS_EXPECT_WAIT_MS for the store to
 * answer them (#1902). A store that refuses from the headers (403, 404) then
 * says so before any body byte is sent, which works over TLS too, where a
 * failed send leaves an early answer unreadable. A store that ignores Expect
 * costs that wait once per handle: after a wait runs out with no answer, the
 * handle's later writes (a multipart export's later parts) go without Expect
 * (#1903 review). The same threshold and wait as curl's.
 */
#define OS_EXPECT_MIN_BODY	(1024 * 1024)
#define OS_EXPECT_WAIT_MS	1000

/*
 * Bytes kept of a response x-amz-version-id, terminator included. S3 version
 * ids are at most 1024 bytes. A longer one is kept as none: a cut id names
 * no version, so every GET would fail.
 */
#define OS_VERSION_BUF		1025

/*
 * Where a handle's signing key came from (#1796). Only the 403 hint reads it:
 * a refused key is fixed where it was configured, and before this every 403
 * named the server environment, including a key from a user mapping or one a
 * REST catalog vended. OS_CRED_ENV is 0, so a handle that never resolves s3://
 * credentials keeps the hint it always had.
 */
typedef enum OsCredSource
{
	OS_CRED_ENV = 0,			/* AWS_* of the server process */
	OS_CRED_MAPPING,			/* the user mapping for the foreign server */
	OS_CRED_VENDED,				/* a REST catalog's loadTable reply */
	OS_CRED_WEBID				/* STS, for a web identity token (#2123) */
} OsCredSource;

struct PgColumnarObjHandle
{
	char	   *url;			/* full URL, for error messages */
	char	   *host;			/* authority, split for connect (and Host header) */
	char	   *auth_host;		/* endpoint authority for the allow-list, NULL =
								 * use host (#621: virtual-host puts the bucket in
								 * host, but the operator authorizes the endpoint) */
	int			port;
	char	   *abspath;		/* request-target, always starts with '/' */

	int			fd;				/* -1 when disconnected */
	bool		fd_reserved;	/* ReserveExternalFD accounting */
	int64		len;			/* object length from open's HEAD */

	/*
	 * The strong ETag open's HEAD returned, sent as If-Match on every ranged
	 * GET so one read sees one version of the object (#1805). "" when the
	 * server sent none, or only a weak one: then reads are not pinned.
	 */
	char		pin_etag[OS_ETAG_BUF];

	/*
	 * "versionId=<id, percent-encoded>" from the HEAD's x-amz-version-id, sent
	 * as the query of every ranged GET (#1867). NULL when the store named no
	 * version, or the pin is off.
	 */
	char	   *pin_query;
	uint64		served;			/* requests completed on this connection */

	/*
	 * The errno of the send that failed, or of the reset taken as a stale
	 * connection, on the current connection; 0 when neither happened, as on a
	 * clean EOF. os_connect clears it, so it names the last attempt only. The
	 * "failed before a response" errors name it in their DETAIL (#2231).
	 */
	int			fail_errno;

	/*
	 * SigV4 (#393 M2). sign=false is the plain-http M1 path, byte-identical to
	 * before. The credential strings come from the ambient environment at open
	 * and live with the handle; the signing key is the four-HMAC derivation,
	 * cached per UTC day the way pgBackRest caches it.
	 */
	bool		sign;
	char	   *akid;
	char	   *secret;
	char	   *token;			/* session token, or NULL */
	char	   *region;
	OsCredSource credsrc;		/* where akid came from, for the 403 hint */
	char		sigDate[9];		/* YYYYMMDD the cached key was derived for */
	uint8		sigKey[PG_SHA256_DIGEST_LENGTH];

	/*
	 * Web identity renewal (#2123 Part 3). Set only when credsrc is
	 * OS_CRED_WEBID: the role the credentials were assumed for, their expiry
	 * (0 when STS gave none) and the earliest time a renewal that is not yet
	 * mandatory may be tried again. The role is fixed when the handle opens,
	 * so a handle keeps the allow_ambient answer it was opened with.
	 */
	char	   *webidRole;
	int64		webidExpires;
	int64		webidRetryAt;

	/*
	 * TLS (#393 M3). tls=false is the cleartext path, byte-identical to M1/M2.
	 * OpenSSL performs chain verification and hostname binding; this module
	 * only configures it (design/ISSUE_393_M3_TLS.md). The SSL object rides
	 * the same nonblocking fd, so the M1 wait loop and cancel semantics hold.
	 */
	bool		tls;
#ifdef HAVE_OBJSTORE_OPENSSL
	SSL_CTX    *sctx;
	SSL		   *ssl;
#endif

	/*
	 * When not 0, every wait on this handle ends by this time, and the request
	 * raises once it passes (#1743). Set by the calls that take a timeout.
	 */
	TimestampTz deadline;
	int			deadline_ms;	/* the timeout it came from, for the message */

	/*
	 * When true, os_write_request holds interrupts from the last body byte
	 * sent until the answer is read (#1813). Set around a request whose
	 * effect the store may apply even if its answer never arrives.
	 */
	bool		holdForAnswer;

	/*
	 * An Expect: 100-continue wait on this handle ran out with no answer, so
	 * the store ignores Expect (#1903 review). Later writes on the handle,
	 * over this connection or a later one, go without it: each would pay the
	 * whole wait for nothing. It lives on the handle, not the connection, so
	 * a reconnect does not reset it, and a sink's parts share it.
	 */
	bool		expectIgnored;

	/* receive staging */
	uint8	   *rb;
	int			rb_off;			/* consumed up to here */
	int			rb_len;			/* valid bytes */

	dlist_node	node;			/* open-handle list, for abort cleanup */
	ResourceOwner owner;		/* CurrentResourceOwner at open, or its parent
								 * after a subtransaction commit (#2089) */
};

/* SHA-256 of an empty payload; every request we sign sends no body. */
#define OS_EMPTY_SHA256 \
	"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

/* One parsed response head. */
typedef struct OsResponse
{
	int			status;
	int64		content_length; /* -1 when absent */
	bool		chunked;
	bool		conn_close;
	char		etag[OS_ETAG_BUF];	/* response ETag, "" when absent or too long */
	char		version_id[OS_VERSION_BUF]; /* x-amz-version-id, "" when absent
											 * or too long */
	int64		range_total;	/* Content-Range total, -1 when absent or "*" */
} OsResponse;

static dlist_head os_open_handles = DLIST_STATIC_INIT(os_open_handles);
static bool os_callback_registered = false;

/*
 * The pins of the running statement (#1894). The first read of an object in
 * a statement keeps its HEAD's length, strong ETag and version query here. A
 * later read of the same object in that statement reads the same version, or
 * fails if the store names no version and the object has changed.
 *
 * The key is the object as the module reaches it: scheme, host, port and
 * request path after os_resolve_s3, not the URL the user wrote. One s3:// URL
 * on two servers with different endpoints names two objects (#1907 review).
 *
 * A pin lasts one top-level statement. pgColumnar's executor and utility
 * hooks call pgcolumnar_objstore_statement_end when a top-level statement
 * ends, which drops every pin (#1907 second review). That matters for the
 * statements of one simple-query string, such as psql -c 'SELECT ..;
 * SELECT ..': PostgreSQL gives them one statement_timestamp(), so the time
 * alone would let the second statement find the first one's pins. A change of
 * statement_timestamp() and the end of the top-level transaction also drop
 * the pins; they cover a main library too old to make the call.
 *
 * The pins live in os_stmt_pin_cxt, found through a hash of the key, so a
 * statement over a listing of N objects costs N lookups, not N*N string
 * compares. A reset frees the whole context at once.
 */
typedef struct OsStmtPin
{
	dlist_node	node;
	char	   *key;
	int64		len;
	char		etag[OS_ETAG_BUF];	/* "" when the first read was not pinned */
	char	   *query;			/* the first read's pin_query, or NULL */
} OsStmtPin;

/* The pins whose keys share one hash value. */
typedef struct OsStmtPinBucket
{
	uint32		hash;			/* the hash key; must be first */
	dlist_head	pins;
} OsStmtPinBucket;

static MemoryContext os_stmt_pin_cxt = NULL;
static HTAB *os_stmt_pin_tab = NULL;
static TimestampTz os_stmt_pins_stamp = 0;

static void os_tls_handshake(PgColumnarObjHandle *h);

/* ---------------------------------------------------------------- lifecycle */

static void
os_disconnect(PgColumnarObjHandle *h)
{
#ifdef HAVE_OBJSTORE_OPENSSL
	if (h->ssl != NULL)
	{
		/*
		 * Best-effort close_notify: one nonblocking attempt, never a wait. A
		 * peer that already went away would otherwise make disconnect block,
		 * and disconnect runs on error paths.
		 */
		ERR_clear_error();
		(void) SSL_shutdown(h->ssl);
		SSL_free(h->ssl);
		h->ssl = NULL;
	}
	if (h->sctx != NULL)
	{
		SSL_CTX_free(h->sctx);
		h->sctx = NULL;
	}
	ERR_clear_error();
#endif
	if (h->fd >= 0)
	{
		close(h->fd);
		h->fd = -1;
	}
	if (h->fd_reserved)
	{
		ReleaseExternalFD();
		h->fd_reserved = false;
	}
	h->served = 0;
	h->rb_off = h->rb_len = 0;
}

static void
os_free_handle(PgColumnarObjHandle *h)
{
	os_disconnect(h);
	dlist_delete(&h->node);
	if (h->rb)
		pfree(h->rb);
	if (h->url)
		pfree(h->url);
	if (h->host)
		pfree(h->host);
	if (h->abspath)
		pfree(h->abspath);
	if (h->akid)
		pfree(h->akid);
	if (h->secret)
		pfree(h->secret);
	if (h->token)
		pfree(h->token);
	if (h->webidRole)
		pfree(h->webidRole);
	if (h->region)
		pfree(h->region);
	if (h->pin_query)
		pfree(h->pin_query);
	pfree(h);
}

static void
os_stmt_pin_free(OsStmtPin *p)
{
	dlist_delete(&p->node);
	pfree(p->key);
	if (p->query)
		pfree(p->query);
	pfree(p);
}

static void
os_stmt_pins_reset(void)
{
	os_stmt_pin_tab = NULL;		/* it lives in os_stmt_pin_cxt */
	if (os_stmt_pin_cxt != NULL)
		MemoryContextReset(os_stmt_pin_cxt);
}

/* The pin key of an open handle: the object as the module reaches it. */
static char *
os_stmt_pin_key(const PgColumnarObjHandle *h)
{
	return psprintf("%s://%s:%d%s", h->tls ? "https" : "http",
					h->host, h->port, h->abspath);
}

/* This statement's pin for key, or NULL. Drops an earlier statement's pins. */
static OsStmtPin *
os_stmt_pin_find(const char *key)
{
	uint32		hash;
	OsStmtPinBucket *b;
	dlist_iter	it;

	if (os_stmt_pins_stamp != GetCurrentStatementStartTimestamp())
	{
		os_stmt_pins_reset();
		os_stmt_pins_stamp = GetCurrentStatementStartTimestamp();
	}
	if (os_stmt_pin_tab == NULL)
		return NULL;
	hash = hash_bytes((const unsigned char *) key, strlen(key));
	b = hash_search(os_stmt_pin_tab, &hash, HASH_FIND, NULL);
	if (b == NULL)
		return NULL;
	dlist_foreach(it, &b->pins)
	{
		OsStmtPin  *p = dlist_container(OsStmtPin, node, it.cur);

		if (strcmp(p->key, key) == 0)
			return p;
	}
	return NULL;
}

/* A new, zeroed pin for key. The caller has called os_stmt_pin_find first. */
static OsStmtPin *
os_stmt_pin_add(const char *key)
{
	uint32		hash = hash_bytes((const unsigned char *) key, strlen(key));
	OsStmtPinBucket *b;
	OsStmtPin  *p;
	bool		found;

	if (os_stmt_pin_cxt == NULL)
		os_stmt_pin_cxt = AllocSetContextCreate(TopMemoryContext,
												"pgcolumnar objstore statement pins",
												ALLOCSET_SMALL_SIZES);
	if (os_stmt_pin_tab == NULL)
	{
		HASHCTL		ctl;

		ctl.keysize = sizeof(uint32);
		ctl.entrysize = sizeof(OsStmtPinBucket);
		ctl.hcxt = os_stmt_pin_cxt;
		os_stmt_pin_tab = hash_create("pgcolumnar objstore statement pins", 64,
									  &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}
	b = hash_search(os_stmt_pin_tab, &hash, HASH_ENTER, &found);
	if (!found)
		dlist_init(&b->pins);
	p = MemoryContextAllocZero(os_stmt_pin_cxt, sizeof(OsStmtPin));
	p->key = MemoryContextStrdup(os_stmt_pin_cxt, key);
	dlist_push_tail(&b->pins, &p->node);
	return p;
}

/*
 * Abort cleanup. ereport out of a read unwinds the scan without reaching
 * close(); this returns the socket and the ExternalFD reservation. See the
 * header comment for why closing every handle is correct.
 */
static void
os_resource_release(ResourceReleasePhase phase, bool isCommit,
					bool isTopLevel, void *arg)
{
	if (phase != RESOURCE_RELEASE_AFTER_LOCKS)
		return;

	/*
	 * Below the top level, PostgreSQL releases one owner at a time and sets
	 * CurrentResourceOwner to it while the callbacks run (#2089). An abort
	 * closes that owner's handles. A commit, or a portal drop, hands them to
	 * the parent owner, so a later abort of the parent still finds them.
	 */
	if (!isTopLevel)
	{
		ResourceOwner releasing = CurrentResourceOwner;
		dlist_mutable_iter iter;

		if (releasing == NULL)
			return;
		dlist_foreach_modify(iter, &os_open_handles)
		{
			PgColumnarObjHandle *h =
				dlist_container(PgColumnarObjHandle, node, iter.cur);

			if (h->owner != releasing)
				continue;
			if (isCommit)
				h->owner = ResourceOwnerGetParent(releasing);
			else
				os_free_handle(h);
		}
		return;
	}

	os_stmt_pins_reset();
	while (!dlist_is_empty(&os_open_handles))
	{
		PgColumnarObjHandle *h =
			dlist_container(PgColumnarObjHandle, node,
							dlist_head_node(&os_open_handles));

		if (isCommit)
			elog(WARNING,
				 "columnar: object-store handle for \"%s\" leaked to commit",
				 h->url);
		os_free_handle(h);
	}
}

/* ------------------------------------------------------------------ waiting */

static void
os_deadline_passed(PgColumnarObjHandle *h)
{
	ereport(ERROR,
			(errcode(ERRCODE_CONNECTION_FAILURE),
			 errmsg("columnar: \"%s\" did not answer within %d ms",
					h->url, h->deadline_ms)));
}

static void
os_wait(PgColumnarObjHandle *h, uint32 sockEvents, int *quiet)
{
	int			rc;
	uint32		events = WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH | sockEvents;
	long		timeout = OS_WAIT_SLICE_MS;

	/*
	 * WL_TIMEOUT, or the slice is not a slice: without it WaitLatchOrSocket
	 * ignores the timeout and waits for the socket or the latch alone, so a
	 * silent peer never counts a quiet slice. Under proc_exit (a terminated
	 * worker aborting its upload, #1727) interrupts are held and the latch
	 * alone never ends the wait either. A handle with a deadline (#1743) has
	 * each slice cut to the time left, and the deadline is checked before and
	 * after the wait, so it is bounded whether or not interrupts are held.
	 */
	if (h->deadline != 0)
	{
		long		left = TimestampDifferenceMilliseconds(GetCurrentTimestamp(),
														   h->deadline);

		if (left <= 0)
			os_deadline_passed(h);
		timeout = Min(timeout, left);
	}
	rc = WaitLatchOrSocket(MyLatch, events, h->fd, timeout, PG_WAIT_EXTENSION);
	if (rc & WL_LATCH_SET)
		ResetLatch(MyLatch);
	CHECK_FOR_INTERRUPTS();
	if (h->deadline != 0 &&
		!(rc & (WL_SOCKET_READABLE | WL_SOCKET_WRITEABLE)) &&
		GetCurrentTimestamp() >= h->deadline)
		os_deadline_passed(h);

	if (rc & (WL_SOCKET_READABLE | WL_SOCKET_WRITEABLE))
		*quiet = 0;
	else if (++(*quiet) >= OS_MAX_QUIET_SLICES)
		ereport(ERROR,
				(errcode(ERRCODE_CONNECTION_FAILURE),
				 errmsg("columnar: timeout reading \"%s\"", h->url),
				 errdetail("The server sent nothing for %d seconds.",
						   OS_MAX_QUIET_SLICES * OS_WAIT_SLICE_MS / 1000)));
}

/* ---------------------------------------------------------------- connect */

/*
 * The endpoint allow-list (#393, owner decision 2026-08-13). Empty, the
 * default, refuses every remote endpoint: pg_read_server_files must not be an
 * SSRF primitive out of the box. Entries are host or host:port, matched
 * case-insensitively against the endpoint the connection will use, BEFORE any
 * resolution: the list authorizes what the operator wrote. The GUC is defined
 * by the preloaded library (SUSET there, which is load-bearing) and read here
 * by name, so no cross-library symbol exists.
 */
static void
os_check_endpoint_allowed(PgColumnarObjHandle *h)
{
	const char *list =
		GetConfigOption("pgcolumnar.objstore_allowed_endpoints", true, false);
	/* the operator authorizes the endpoint; under virtual-host addressing the
	 * connect host carries the bucket, so match the endpoint authority (#621) */
	const char *checkhost = (h->auth_host != NULL) ? h->auth_host : h->host;
	bool		ok = false;

	if (list != NULL && list[0] != '\0')
	{
		char	   *copy = pstrdup(list);
		char	   *save = NULL;
		char	   *tok;

		for (tok = strtok_r(copy, ",", &save); tok != NULL;
			 tok = strtok_r(NULL, ",", &save))
		{
			char	   *entry = tok;
			char	   *end;
			char	   *colon;

			while (*entry == ' ' || *entry == '\t')
				entry++;
			end = entry + strlen(entry);
			while (end > entry && (end[-1] == ' ' || end[-1] == '\t'))
				*--end = '\0';
			if (entry[0] == '\0')
				continue;

			/*
			 * An entry may pin a port. M1 accepts no IPv6 literals in URLs,
			 * so a colon in the entry can only introduce a port.
			 */
			colon = strrchr(entry, ':');
			if (colon != NULL && colon[1] != '\0' &&
				strspn(colon + 1, "0123456789") == strlen(colon + 1))
			{
				if (atoi(colon + 1) != h->port)
					continue;
				*colon = '\0';
			}
			if (pg_strcasecmp(entry, checkhost) == 0)
			{
				ok = true;
				break;
			}
		}
		pfree(copy);
	}

	if (!ok)
	{
		/*
		 * The hint names the entry the message names, host:port, appended to
		 * the current list (#1796). It suggested the bare host as the whole
		 * list: an entry with no port matches every port on the host, and
		 * ALTER SYSTEM SET replaces the list, so the advice as written opened
		 * every port and dropped every other entry. The list goes inside a SQL
		 * literal, so any quote in it is doubled.
		 */
		StringInfoData want;
		const char *c;

		initStringInfo(&want);
		for (c = (list != NULL) ? list : ""; *c != '\0'; c++)
		{
			if (*c == '\'')
				appendStringInfoChar(&want, '\'');
			appendStringInfoChar(&want, *c);
		}
		if (want.len > 0)
			appendStringInfoChar(&want, ',');
		appendStringInfo(&want, "%s:%d", checkhost, h->port);
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("columnar: endpoint \"%s:%d\" is not in "
						"pgcolumnar.objstore_allowed_endpoints",
						checkhost, h->port),
				 errhint("A superuser can add it: ALTER SYSTEM SET "
						 "pgcolumnar.objstore_allowed_endpoints = '%s'; "
						 "SELECT pg_reload_conf();", want.data)));
	}
}

/*
 * An IPv4 address, in host byte order, that is a metadata address: 169.254/16,
 * or 100.100.100.200, Alibaba Cloud's instance-metadata address (#1848). Only
 * that one address: the rest of 100.64.0.0/10 is carrier-grade NAT.
 */
static bool
os_v4_is_metadata(uint32 a)
{
	return (a & 0xFFFF0000U) == 0xA9FE0000U ||	/* 169.254/16 */
		a == 0x646464C8U;		/* 100.100.100.200 */
}

/* The four bytes at b[i], b[j], b[k], b[l] as an IPv4 address in host order */
static uint32
os_v4_at(const uint8_t *b, int i, int j, int k, int l)
{
	return ((uint32) b[i] << 24) | ((uint32) b[j] << 16) |
		((uint32) b[k] << 8) | (uint32) b[l];
}

/*
 * Metadata-address refusal, UNCONDITIONAL (#393): 169.254.0.0/16 and fe80::/10 are
 * the cloud-metadata credential-theft surface (IMDS lives at
 * 169.254.169.254) and have no legitimate object-storage use. The same
 * surface has IPv6 forms (#1808): AWS's IPv6 IMDS in fd00:ec2::/32, Google
 * Compute Engine's at fd20:ce::254, and
 * 169.254/16 carried inside an IPv6 address -- IPv4-mapped ::ffff:0:0/96,
 * IPv4-compatible ::/96, and the NAT64 prefixes 64:ff9b::/96 and
 * 64:ff9b:1::/48 (RFC 6052, RFC 8215). Alibaba Cloud's metadata address
 * 100.100.100.200 is refused too, as IPv4 and inside each of those IPv6
 * forms (#1848). Checked after
 * resolution so a name pinned to a link-local address is caught, and the
 * whole connection is refused rather than the address skipped, so a resolver
 * returning a mixed set cannot steer the choice.
 */
static bool
os_addr_is_metadata(const struct addrinfo *ai)
{
	if (ai->ai_family == AF_INET)
		return os_v4_is_metadata(ntohl(((const struct sockaddr_in *) ai->ai_addr)->sin_addr.s_addr));
	if (ai->ai_family == AF_INET6)
	{
		const struct in6_addr *a6 =
			&((const struct sockaddr_in6 *) ai->ai_addr)->sin6_addr;

		const uint8_t *b = a6->s6_addr;
		static const uint8_t zero10[10] = {0};
		static const uint8_t nat64wkp[12] = {0x00, 0x64, 0xff, 0x9b};
		static const uint8_t gceimds6[16] = {0xfd, 0x20, 0x00, 0xce,
		0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x02, 0x54};
		bool		v4low = os_v4_is_metadata(os_v4_at(b, 12, 13, 14, 15));

		if (IN6_IS_ADDR_LINKLOCAL(a6))
			return true;
		/* fd00:ec2::/32, AWS IPv6 instance metadata (fd00:ec2::254) */
		if (b[0] == 0xfd && b[1] == 0x00 && b[2] == 0x0e && b[3] == 0xc2)
			return true;
		/* fd20:ce::254, Google Compute Engine IPv6 instance metadata */
		if (memcmp(b, gceimds6, 16) == 0)
			return true;
		/* ::ffff:0:0/96 (mapped) and ::/96 (compatible) carrying a metadata v4 */
		if (memcmp(b, zero10, 10) == 0 &&
			((b[10] == 0xff && b[11] == 0xff) || (b[10] == 0 && b[11] == 0)))
			return v4low;
		/* 64:ff9b::/96, the NAT64 well-known prefix */
		if (memcmp(b, nat64wkp, 12) == 0)
			return v4low;
		/*
		 * 64:ff9b:1::/48, the NAT64 local-use prefix. Its operator picks the
		 * prefix length, so the IPv4 address may sit at any RFC 6052 position:
		 * /48 (bytes 6,7,9,10), /56 (7,9,10,11), /64 (9-12) or /96 (12-15). The guard
		 * cannot tell which, so it checks all four and fails closed. That
		 * also refuses some ordinary addresses whose bytes land on another
		 * layout's position, e.g. 10.169.254.5 behind a /48 prefix; the
		 * docs say so.
		 */
		if (b[0] == 0x00 && b[1] == 0x64 && b[2] == 0xff && b[3] == 0x9b &&
			b[4] == 0x00 && b[5] == 0x01)
			return os_v4_is_metadata(os_v4_at(b, 6, 7, 9, 10)) ||	/* /48 */
				os_v4_is_metadata(os_v4_at(b, 7, 9, 10, 11)) ||	/* /56 */
				os_v4_is_metadata(os_v4_at(b, 9, 10, 11, 12)) ||	/* /64 */
				v4low;			/* /96 */
	}
	return false;
}

/*
 * Request-line splitting guard. The request-target and host go verbatim into
 * "%s %s HTTP/1.1\r\nHost: %s:%d\r\n" in every request builder, so a CR or LF in
 * either (from a user-controlled URL or catalog_uri) would inject a second
 * request line or header onto the connection. This is the same defense the
 * caller-supplied header lines already carry. It lives in os_connect, the one
 * path every request builder (GET, write, list, and the ABI http_request) goes
 * through, so no emit site can be missed.
 */
static void
os_reject_target_ctl(PgColumnarObjHandle *h)
{
	if (h->abspath != NULL && strpbrk(h->abspath, "\r\n") != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_EXCEPTION),
				 errmsg("columnar: an HTTP request path may not contain CR or LF")));
	if (h->host != NULL && strpbrk(h->host, "\r\n") != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_EXCEPTION),
				 errmsg("columnar: an HTTP request host may not contain CR or LF")));
}


/*
 * pgcolumnar.objstore_debug_connect_to = 'HOST:PORT=ADDR:PORT' (#2123): a
 * developer option for tests, like curl's --connect-to. When the endpoint this
 * handle dials is exactly HOST:PORT -- character for character, so no prefix,
 * case or port variant matches -- the address resolved and dialled becomes
 * ADDR:PORT. NOTHING ELSE CHANGES: the allow-list has already been checked on
 * h->host, and the Host header, SNI, certificate verification and the SigV4
 * scope all keep using h->host. The GUC's check hook (columnar_tableam.c) has
 * admitted only one well-formed pair, so this parse cannot fail.
 */
static void
os_debug_connect_to(PgColumnarObjHandle *h, const char **dialhost,
					char *portstr, size_t portlen)
{
	const char *v = GetConfigOption("pgcolumnar.objstore_debug_connect_to",
									true, false);
	const char *eq;
	const char *colon;
	char	   *want;

	if (v == NULL || v[0] == '\0' || (eq = strchr(v, '=')) == NULL)
		return;
	want = psprintf("%s:%d", h->host, h->port);
	if (strlen(want) != (size_t) (eq - v) || strncmp(want, v, eq - v) != 0)
	{
		pfree(want);
		return;
	}
	pfree(want);
	colon = strrchr(eq + 1, ':');
	if (colon == NULL)
		return;
	*dialhost = pnstrdup(eq + 1, colon - (eq + 1));
	strlcpy(portstr, colon + 1, portlen);
}

static void
os_connect(PgColumnarObjHandle *h)
{
	struct addrinfo hints;
	struct addrinfo *addrs = NULL;
	struct addrinfo *ai;
	char		portstr[16];
	const char *dialhost;
	int			rc;
	int			quiet = 0;

	Assert(h->fd < 0);
	dialhost = h->host;

	h->fail_errno = 0;
	os_check_endpoint_allowed(h);
	os_reject_target_ctl(h);

	if (!h->fd_reserved)
	{
		if (!AcquireExternalFD())
			ereport(ERROR,
					(errcode(ERRCODE_INSUFFICIENT_RESOURCES),
					 errmsg("columnar: no file descriptor available to read \"%s\"",
							h->url)));
		h->fd_reserved = true;
	}

	/*
	 * Name resolution is synchronous in M1. The fixture and the ordinary
	 * endpoint form are IP literals, which never block; a DNS name against a
	 * slow resolver blocks here and is a known, documented M1 limitation
	 * rather than a socket-wait violation.
	 */
	memset(&hints, 0, sizeof(hints));
	hints.ai_family = AF_UNSPEC;
	hints.ai_socktype = SOCK_STREAM;
	snprintf(portstr, sizeof(portstr), "%d", h->port);
	os_debug_connect_to(h, &dialhost, portstr, sizeof(portstr));
	rc = getaddrinfo(dialhost, portstr, &hints, &addrs);
	if (rc != 0)
		ereport(ERROR,
				(errcode(ERRCODE_CONNECTION_FAILURE),
				 errmsg("columnar: could not resolve \"%s\": %s",
						h->host, gai_strerror(rc))));

	for (ai = addrs; ai != NULL; ai = ai->ai_next)
		if (os_addr_is_metadata(ai))
		{
			freeaddrinfo(addrs);
			ereport(ERROR,
					(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
					 errmsg("columnar: \"%s\" resolves into a link-local range "
							"or an instance-metadata address, which object "
							"storage never legitimately uses",
							h->host),
					 errdetail("Link-local and instance-metadata addresses "
							   "(169.254.0.0/16, fe80::/10, fd00:ec2::/32, "
							   "fd20:ce::254, Alibaba Cloud's 100.100.100.200, and "
							   "169.254.0.0/16 or 100.100.100.200 inside an "
							   "IPv4-mapped, IPv4-compatible or NAT64 IPv6 "
							   "address) are refused "
							   "unconditionally: they are the cloud "
							   "instance-metadata surface.")));
		}

	for (ai = addrs; ai != NULL; ai = ai->ai_next)
	{
		h->fd = socket(ai->ai_family, SOCK_STREAM, 0);
		if (h->fd < 0)
			continue;
		if (fcntl(h->fd, F_SETFL, O_NONBLOCK) < 0)
		{
			close(h->fd);
			h->fd = -1;
			continue;
		}

		if (connect(h->fd, ai->ai_addr, ai->ai_addrlen) == 0)
			break;
		if (errno == EINPROGRESS)
		{
			socklen_t	errlen = sizeof(rc);

			do
			{
				os_wait(h, WL_SOCKET_WRITEABLE, &quiet);
				rc = -1;
				if (getsockopt(h->fd, SOL_SOCKET, SO_ERROR, &rc, &errlen) < 0)
					rc = errno;
			} while (rc == EINPROGRESS || rc == EALREADY);
			if (rc == 0)
				break;
			errno = rc;
		}
		close(h->fd);
		h->fd = -1;
	}
	freeaddrinfo(addrs);

	if (h->fd < 0)
		ereport(ERROR,
				(errcode(ERRCODE_CONNECTION_FAILURE),
				 errmsg("columnar: could not connect to \"%s\": %m", h->url)));

	rc = 1;
	(void) setsockopt(h->fd, IPPROTO_TCP, TCP_NODELAY, &rc, sizeof(rc));
	h->served = 0;
	h->rb_off = h->rb_len = 0;

	if (h->tls)
		os_tls_handshake(h);
}

#ifdef HAVE_OBJSTORE_OPENSSL
/*
 * TLS handshake on the already-connected nonblocking fd (#393 M3). OpenSSL
 * verifies; we configure: SSL_VERIFY_PEER against the default verify paths
 * (which honour SSL_CERT_FILE/SSL_CERT_DIR), hostname binding through
 * X509_VERIFY_PARAM with partial wildcards refused, set1_ip_asc for IP
 * literals (X509_check_host alone silently misses them, and an IP endpoint is
 * the ordinary MinIO/Garage form), SNI only for names, TLS 1.2 minimum.
 */
static void
os_tls_handshake(PgColumnarObjHandle *h)
{
	X509_VERIFY_PARAM *param;
	unsigned char ipbuf[16];
	bool		isIp;
	int			quiet = 0;

	ERR_clear_error();
	h->sctx = SSL_CTX_new(TLS_client_method());
	if (h->sctx == NULL ||
		SSL_CTX_set_min_proto_version(h->sctx, TLS1_2_VERSION) != 1 ||
		SSL_CTX_set_default_verify_paths(h->sctx) != 1)
		ereport(ERROR,
				(errcode(ERRCODE_CONNECTION_FAILURE),
				 errmsg("columnar: could not initialize TLS for \"%s\"",
						h->url)));
	SSL_CTX_set_verify(h->sctx, SSL_VERIFY_PEER, NULL);

	h->ssl = SSL_new(h->sctx);
	if (h->ssl == NULL || SSL_set_fd(h->ssl, h->fd) != 1)
		ereport(ERROR,
				(errcode(ERRCODE_CONNECTION_FAILURE),
				 errmsg("columnar: could not initialize TLS for \"%s\"",
						h->url)));

	param = SSL_get0_param(h->ssl);
	X509_VERIFY_PARAM_set_hostflags(param, X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS);
	isIp = (inet_pton(AF_INET, h->host, ipbuf) == 1 ||
			inet_pton(AF_INET6, h->host, ipbuf) == 1);
	if (isIp)
	{
		/* IP literal: bind the IP, and no SNI (RFC 6066 forbids it) */
		if (X509_VERIFY_PARAM_set1_ip_asc(param, h->host) != 1)
			ereport(ERROR,
					(errcode(ERRCODE_CONNECTION_FAILURE),
					 errmsg("columnar: could not bind the endpoint address for \"%s\"",
							h->url)));
	}
	else
	{
		if (X509_VERIFY_PARAM_set1_host(param, h->host, 0) != 1 ||
			SSL_set_tlsext_host_name(h->ssl, h->host) != 1)
			ereport(ERROR,
					(errcode(ERRCODE_CONNECTION_FAILURE),
					 errmsg("columnar: could not bind the endpoint name for \"%s\"",
							h->url)));
	}

	for (;;)
	{
		int			rc;
		int			serr;

		ERR_clear_error();
		rc = SSL_connect(h->ssl);
		if (rc == 1)
			return;

		serr = SSL_get_error(h->ssl, rc);
		if (serr == SSL_ERROR_WANT_READ)
		{
			os_wait(h, WL_SOCKET_READABLE, &quiet);
			continue;
		}
		if (serr == SSL_ERROR_WANT_WRITE)
		{
			os_wait(h, WL_SOCKET_WRITEABLE, &quiet);
			continue;
		}

		/*
		 * Failed. A verification failure carries the reason every operator
		 * question starts with; anything else reports OpenSSL's own reason.
		 */
		{
			long		vres = SSL_get_verify_result(h->ssl);

			if (vres != X509_V_OK)
				ereport(ERROR,
						(errcode(ERRCODE_CONNECTION_FAILURE),
						 errmsg("columnar: could not establish TLS to \"%s\"",
								h->url),
						 errdetail("Certificate verification failed: %s.",
								   X509_verify_cert_error_string(vres))));
			ereport(ERROR,
					(errcode(ERRCODE_CONNECTION_FAILURE),
					 errmsg("columnar: could not establish TLS to \"%s\"",
							h->url),
					 errdetail("%s.",
							   ERR_reason_error_string(ERR_peek_last_error()) ?
							   ERR_reason_error_string(ERR_peek_last_error()) :
							   "TLS handshake failed")));
		}
	}
}
#else
static void
os_tls_handshake(PgColumnarObjHandle *h)
{
	/* unreachable: h->tls is never set on a build without OpenSSL */
	elog(ERROR, "columnar: TLS requested but this build has no TLS support");
}
#endif

/* ------------------------------------------------------------------- send */

/*
 * Send the whole request. Returns false on a connection-level failure so the
 * caller can retry once on a stale keep-alive connection; raises for anything
 * that a fresh connection cannot fix.
 */
static bool
os_send_all(PgColumnarObjHandle *h, const char *buf, size_t len)
{
	int			quiet = 0;

#ifdef HAVE_OBJSTORE_OPENSSL
	if (h->tls)
	{
		while (len > 0)
		{
			int			rc;
			int			serr;

			ERR_clear_error();
			rc = SSL_write(h->ssl, buf, (int) len);
			if (rc > 0)
			{
				buf += rc;
				len -= (size_t) rc;
				continue;
			}
			serr = SSL_get_error(h->ssl, rc);
			if (serr == SSL_ERROR_WANT_READ)
				os_wait(h, WL_SOCKET_READABLE, &quiet);
			else if (serr == SSL_ERROR_WANT_WRITE)
				os_wait(h, WL_SOCKET_WRITEABLE, &quiet);
			else if (serr == SSL_ERROR_SYSCALL && errno == EINTR)
				continue;
			else
			{
				if (serr == SSL_ERROR_SYSCALL)
					h->fail_errno = errno;
				return false;	/* peer went away: maybe stale keep-alive */
			}
		}
		return true;
	}
#endif

	while (len > 0)
	{
		ssize_t		sent = send(h->fd, buf, len, MSG_NOSIGNAL);

		if (sent > 0)
		{
			buf += sent;
			len -= (size_t) sent;
			continue;
		}
		if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
		{
			os_wait(h, WL_SOCKET_WRITEABLE, &quiet);
			continue;
		}
		if (sent < 0 && errno == EINTR)
			continue;
		if (sent < 0)
			h->fail_errno = errno;
		return false;			/* EPIPE, ECONNRESET, ... : maybe stale */
	}
	return true;
}

/* ------------------------------------------------------------------- recv */

/*
 * Pull more bytes into the staging buffer. Returns false on orderly EOF.
 *
 * With staleOk, a reset (ECONNRESET) returns false too. os_read_head passes
 * it only while nothing of the response has arrived, an interim head
 * included (#2258): a server that closed
 * a kept-alive connection answers the next request on it with a reset, and
 * that is the stale keep-alive race as much as a clean EOF is (#2198). After
 * any byte of an answer, a reset raises, so a body that ends at connection
 * close is never read short and a half-read answer is never retried.
 */
static bool
os_fill(PgColumnarObjHandle *h, bool staleOk)
{
	int			quiet = 0;

	if (h->rb_off == h->rb_len)
		h->rb_off = h->rb_len = 0;
	else if (h->rb_len == OS_RBUF)
	{
		memmove(h->rb, h->rb + h->rb_off, h->rb_len - h->rb_off);
		h->rb_len -= h->rb_off;
		h->rb_off = 0;
	}

#ifdef HAVE_OBJSTORE_OPENSSL
	if (h->tls)
	{
		for (;;)
		{
			int			rc;
			int			serr;

			ERR_clear_error();
			rc = SSL_read(h->ssl, h->rb + h->rb_len, OS_RBUF - h->rb_len);
			if (rc > 0)
			{
				h->rb_len += rc;
				return true;
			}
			serr = SSL_get_error(h->ssl, rc);
			if (serr == SSL_ERROR_ZERO_RETURN)
				return false;	/* orderly close_notify */
			if (serr == SSL_ERROR_WANT_READ)
			{
				os_wait(h, WL_SOCKET_READABLE, &quiet);
				continue;
			}
			if (serr == SSL_ERROR_WANT_WRITE)
			{
				os_wait(h, WL_SOCKET_WRITEABLE, &quiet);
				continue;
			}
			if (serr == SSL_ERROR_SYSCALL && errno == EINTR)
				continue;
			if (serr == SSL_ERROR_SYSCALL && errno == 0)
				return false;	/* EOF without close_notify: stale keep-alive */
			if (staleOk && serr == SSL_ERROR_SYSCALL && errno == ECONNRESET)
			{
				h->fail_errno = errno;
				return false;	/* reset before an answer: stale keep-alive */
			}
#ifdef SSL_R_UNEXPECTED_EOF_WHILE_READING

			/*
			 * OpenSSL 3 reports an EOF without close_notify as SSL_ERROR_SSL
			 * with this reason, not as SSL_ERROR_SYSCALL with errno 0, so the
			 * branch above never sees it there (#2246). Before any byte of an
			 * answer it is the stale keep-alive race, as on a plain socket.
			 * After one, it is a truncated answer and raises below. Only this
			 * reason: any other TLS error is not one a new connection fixes.
			 */
			if (staleOk && serr == SSL_ERROR_SSL &&
				ERR_GET_REASON(ERR_peek_error()) == SSL_R_UNEXPECTED_EOF_WHILE_READING)
				return false;	/* EOF before an answer: stale keep-alive */
#endif
			ereport(ERROR,
					(errcode(ERRCODE_CONNECTION_FAILURE),
					 errmsg("columnar: TLS read from \"%s\" failed", h->url)));
		}
	}
#endif

	for (;;)
	{
		ssize_t		got = recv(h->fd, h->rb + h->rb_len,
							   OS_RBUF - h->rb_len, 0);

		if (got > 0)
		{
			h->rb_len += (int) got;
			return true;
		}
		if (got == 0)
			return false;
		if (errno == EAGAIN || errno == EWOULDBLOCK)
		{
			os_wait(h, WL_SOCKET_READABLE, &quiet);
			continue;
		}
		if (errno == EINTR)
			continue;
		if (staleOk && errno == ECONNRESET)
		{
			h->fail_errno = errno;
			return false;		/* reset before an answer: stale keep-alive */
		}
		ereport(ERROR,
				(errcode(ERRCODE_CONNECTION_FAILURE),
				 errmsg("columnar: could not read from \"%s\": %m", h->url)));
	}
}

/* --------------------------------------------------------------- response */

/*
 * True when the header line [line, eol) contains `token`, in any case. The
 * Connection header's tokens are case-insensitive (RFC 9110 section 7.6.1).
 */
static bool
os_line_has_token(const char *line, const char *eol, const char *token)
{
	size_t		tlen = strlen(token);
	const char *p;

	for (p = line; p + tlen <= eol; p++)
		if (pg_strncasecmp(p, token, tlen) == 0)
			return true;
	return false;
}

/*
 * Read and parse one response head. Returns false when the connection died
 * before a single status byte arrived (the stale keep-alive case); raises on
 * everything else.
 *
 * afterInterim says an interim (1xx) head of this response was read already.
 * The server has then begun to answer, so the connection was not stale, and
 * an EOF or reset before the next head raises like one in the middle of a
 * head (#2258). Retrying there sent the request again after the server had
 * started on it.
 */
static bool
os_read_head(PgColumnarObjHandle *h, OsResponse *resp, bool afterInterim)
{
	int			headEnd = -1;
	bool		keepAlive = false;

	memset(resp, 0, sizeof(*resp));
	resp->content_length = -1;
	resp->range_total = -1;

	for (;;)
	{
		int			avail = h->rb_len - h->rb_off;
		const char *p = (const char *) h->rb + h->rb_off;
		int			i;

		for (i = 0; i + 3 < avail; i++)
			if (memcmp(p + i, "\r\n\r\n", 4) == 0)
			{
				headEnd = i + 4;
				break;
			}
		if (headEnd >= 0)
			break;
		if (avail >= OS_MAX_HEAD)
			ereport(ERROR,
					(errcode(ERRCODE_PROTOCOL_VIOLATION),
					 errmsg("columnar: oversized HTTP response header from \"%s\"",
							h->url)));
		if (!os_fill(h, avail == 0 && !afterInterim))
		{
			if (h->rb_len - h->rb_off == 0 && !afterInterim)
				return false;	/* EOF or reset before any byte: stale */
			ereport(ERROR,
					(errcode(ERRCODE_CONNECTION_FAILURE),
					 errmsg("columnar: connection to \"%s\" closed mid-response",
							h->url)));
		}
	}

	{
		const char *head;
		const char *line;
		const char *end;

		/*
		 * NUL-terminate the head (over its final LF) so the strstr calls
		 * below cannot run past the staging buffer: rb is not a C string, and
		 * an unbounded strstr reads whatever follows the allocation until it
		 * happens upon a zero byte.
		 */
		h->rb[h->rb_off + headEnd - 1] = '\0';
		head = (const char *) h->rb + h->rb_off;
		line = head;
		end = head + headEnd;

		if (headEnd < 12 || strncmp(head, "HTTP/1.", 7) != 0)
			ereport(ERROR,
					(errcode(ERRCODE_PROTOCOL_VIOLATION),
					 errmsg("columnar: \"%s\" did not answer HTTP", h->url)));
		resp->status = atoi(head + 9);

		while (line < end)
		{
			const char *eol = memchr(line, '\n', end - line);

			if (eol == NULL)
				break;
			if (pg_strncasecmp(line, "Content-Length:", 15) == 0)
				resp->content_length = strtoll(line + 15, NULL, 10);
			else if (pg_strncasecmp(line, "Transfer-Encoding:", 18) == 0 &&
					 strstr(line, "chunked") != NULL && strstr(line, "chunked") < eol)
				resp->chunked = true;
			else if (pg_strncasecmp(line, "Connection:", 11) == 0)
			{
				if (os_line_has_token(line + 11, eol, "close"))
					resp->conn_close = true;
				if (os_line_has_token(line + 11, eol, "keep-alive"))
					keepAlive = true;
			}
			else if (pg_strncasecmp(line, "ETag:", 5) == 0)
			{
				const char *p = line + 5;
				int			i = 0;

				while (p < eol && (*p == ' ' || *p == '\t'))
					p++;
				while (p < eol && *p != '\r' && *p != '\n' &&
					   i < (int) sizeof(resp->etag) - 1)
					resp->etag[i++] = *p++;
				resp->etag[i] = '\0';
				/* A cut-down ETag would match nothing: keep none instead. */
				if (p < eol && *p != '\r' && *p != '\n')
					resp->etag[0] = '\0';
			}
			else if (pg_strncasecmp(line, "x-amz-version-id:", 17) == 0)
			{
				const char *p = line + 17;
				int			i = 0;

				while (p < eol && (*p == ' ' || *p == '\t'))
					p++;
				while (p < eol && *p != '\r' && *p != '\n' &&
					   i < (int) sizeof(resp->version_id) - 1)
					resp->version_id[i++] = *p++;
				resp->version_id[i] = '\0';
				/* A cut-down id would name no version: keep none instead. */
				if (p < eol && *p != '\r' && *p != '\n')
					resp->version_id[0] = '\0';
			}
			else if (pg_strncasecmp(line, "Content-Range:", 14) == 0)
			{
				/* bytes FIRST-LAST/TOTAL (a 416 puts "*" before the slash); TOTAL may be "*" */
				const char *slash = memchr(line, '/', eol - line);

				if (slash != NULL && slash[1] >= '0' && slash[1] <= '9')
					resp->range_total = strtoll(slash + 1, NULL, 10);
			}
			line = eol + 1;
		}

		/*
		 * An HTTP/1.0 connection does not persist unless the reply says
		 * keep-alive (RFC 9112 section 9.3). Reusing it sent the next request
		 * into a connection the server was closing (#1830).
		 */
		if (head[7] == '0' && !keepAlive)
			resp->conn_close = true;
	}

	h->rb_off += headEnd;
	return true;
}

/*
 * Refuse 101 Switching Protocols. It answers only a request that sent Upgrade
 * (RFC 9110 section 15.2.2), and this client never sends one, so what follows
 * it on the connection is not this request's answer. Both places that read a
 * response head call this: os_read_final_head, and the early answer an export
 * reads during its Expect wait (#2156 review).
 */
static void
os_refuse_switch(PgColumnarObjHandle *h, const OsResponse *resp)
{
	if (resp->status == 101)
		ereport(ERROR,
				(errcode(ERRCODE_PROTOCOL_VIOLATION),
				 errmsg("columnar: \"%s\" switched protocols with HTTP 101",
						h->url),
				 errdetail("This client never asks to switch protocols.")));
}

/*
 * Read the final response head, passing over interim (1xx) ones. RFC 9110
 * section 15.2 says a client must accept one or more 1xx answers before the
 * final one, even when it did not ask for them: a store that answered 100
 * Continue after the Expect wait ran out, or a server or proxy that sends 103
 * Early Hints. An interim answer has no body, so only its head is read. Every
 * request reads its final answer here (#2090); only an export's early answer
 * during its Expect wait is read with os_read_head, and it refuses 101 too.
 * Returns false on the same stale-connection condition as os_read_head, and
 * only before the first head: once an interim head has come, the connection
 * was live, and an EOF after it raises (#2258).
 *
 * 101 Switching Protocols is refused, not passed over (os_refuse_switch).
 */
static bool
os_read_final_head(PgColumnarObjHandle *h, OsResponse *resp)
{
	bool		afterInterim = false;

	do
	{
		if (!os_read_head(h, resp, afterInterim))
			return false;
		os_refuse_switch(h, resp);
		afterInterim = true;
	} while (resp->status >= 100 && resp->status < 200);
	return true;
}

/* Take min(n, buffered) bytes from staging into dst (or discard). */
static int64
os_take(PgColumnarObjHandle *h, uint8 *dst, int64 n)
{
	int64		avail = h->rb_len - h->rb_off;
	int64		take = Min(n, avail);

	if (take > 0 && dst != NULL)
		memcpy(dst, h->rb + h->rb_off, take);
	h->rb_off += (int) take;
	return take;
}

/* Read exactly n body bytes into dst (NULL discards). */
static void
os_read_exact(PgColumnarObjHandle *h, uint8 *dst, int64 n)
{
	while (n > 0)
	{
		int64		got = os_take(h, dst, n);

		if (dst != NULL)
			dst += got;
		n -= got;
		if (n > 0 && !os_fill(h, false))
			ereport(ERROR,
					(errcode(ERRCODE_CONNECTION_FAILURE),
					 errmsg("columnar: connection to \"%s\" closed mid-body",
							h->url)));
	}
}

/* Read one CRLF-terminated line (chunk framing) into buf; bounded. */
static void
os_read_line(PgColumnarObjHandle *h, char *buf, size_t cap)
{
	size_t		used = 0;

	for (;;)
	{
		while (h->rb_off < h->rb_len)
		{
			char		c = (char) h->rb[h->rb_off++];

			if (c == '\n')
			{
				buf[used] = '\0';
				return;
			}
			if (c != '\r')
			{
				if (used + 1 >= cap)
					ereport(ERROR,
							(errcode(ERRCODE_PROTOCOL_VIOLATION),
							 errmsg("columnar: oversized chunk header from \"%s\"",
									h->url)));
				buf[used++] = c;
			}
		}
		if (!os_fill(h, false))
			ereport(ERROR,
					(errcode(ERRCODE_CONNECTION_FAILURE),
					 errmsg("columnar: connection to \"%s\" closed mid-body",
							h->url)));
	}
}

/*
 * Parse a chunk-size line (RFC 9112 section 7.1): hex digits, then an optional
 * chunk extension, which is ignored. The line must start with a hex digit:
 * strtoull would otherwise skip blanks and negate a leading minus sign. A size
 * that does not fit int64 is refused here; each caller still bounds the size
 * by the room it has left, by subtraction, because a sum can wrap.
 */
static int64
os_chunk_size(PgColumnarObjHandle *h, const char *line)
{
	unsigned long long sz;
	char	   *end;

	errno = 0;
	if (line[0] == '\0' || strchr("0123456789abcdefABCDEF", line[0]) == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_PROTOCOL_VIOLATION),
				 errmsg("columnar: bad chunk size from \"%s\"", h->url)));
	sz = strtoull(line, &end, 16);
	if (end == line || errno == ERANGE || sz > (unsigned long long) PG_INT64_MAX)
		ereport(ERROR,
				(errcode(ERRCODE_PROTOCOL_VIOLATION),
				 errmsg("columnar: bad chunk size from \"%s\"", h->url)));
	return (int64) sz;
}

/*
 * Consume a response body. dst != NULL requires the body to be exactly `want`
 * bytes; dst == NULL discards a body of any length (error pages, HEAD has
 * none and must not call this).
 */
static void
os_read_body(PgColumnarObjHandle *h, const OsResponse *resp,
			 uint8 *dst, int64 want)
{
	if (resp->chunked)
	{
		char		line[64];
		int64		total = 0;

		for (;;)
		{
			int64		sz;

			os_read_line(h, line, sizeof(line));
			sz = os_chunk_size(h, line);
			if (sz == 0)
			{
				/* trailers until the empty line */
				do
				{
					os_read_line(h, line, sizeof(line));
				} while (line[0] != '\0');
				break;
			}
			/* total <= want here, so want - total cannot overflow (a sum could) */
			if (dst != NULL && sz > want - total)
				ereport(ERROR,
						(errcode(ERRCODE_PROTOCOL_VIOLATION),
						 errmsg("columnar: \"%s\" sent more bytes than requested",
								h->url)));
			os_read_exact(h, dst ? dst + total : NULL, sz);
			total += sz;
			os_read_line(h, line, sizeof(line));	/* chunk-terminating CRLF */
		}
		if (dst != NULL && total != want)
			ereport(ERROR,
					(errcode(ERRCODE_PROTOCOL_VIOLATION),
					 errmsg("columnar: \"%s\" sent %lld of %lld requested bytes",
							h->url, (long long) total, (long long) want)));
	}
	else
	{
		int64		cl = resp->content_length;

		if (cl < 0)
			ereport(ERROR,
					(errcode(ERRCODE_PROTOCOL_VIOLATION),
					 errmsg("columnar: \"%s\" sent a body with no length", h->url)));
		if (dst != NULL && cl != want)
			ereport(ERROR,
					(errcode(ERRCODE_PROTOCOL_VIOLATION),
					 errmsg("columnar: \"%s\" sent %lld of %lld requested bytes",
							h->url, (long long) cl, (long long) want)));
		os_read_exact(h, dst, cl);
	}
}

static char *os_slurp_body(PgColumnarObjHandle *h, const OsResponse *resp,
						   int64 cap, int64 *outlen);

/* ---------------------------------------------------------------- signing */

static void
os_sha256(const uint8 *data, size_t len, uint8 out[PG_SHA256_DIGEST_LENGTH])
{
	pg_cryptohash_ctx *ctx = pg_cryptohash_create(PG_SHA256);

	if (ctx == NULL ||
		pg_cryptohash_init(ctx) < 0 ||
		pg_cryptohash_update(ctx, data, len) < 0 ||
		pg_cryptohash_final(ctx, out, PG_SHA256_DIGEST_LENGTH) < 0)
		elog(ERROR, "columnar: SHA-256 computation failed");
	pg_cryptohash_free(ctx);
}

static void
os_hmac256(const uint8 *key, size_t klen,
		   const uint8 *data, size_t dlen,
		   uint8 out[PG_SHA256_DIGEST_LENGTH])
{
	pg_hmac_ctx *ctx = pg_hmac_create(PG_SHA256);

	if (ctx == NULL ||
		pg_hmac_init(ctx, key, klen) < 0 ||
		pg_hmac_update(ctx, data, dlen) < 0 ||
		pg_hmac_final(ctx, out, PG_SHA256_DIGEST_LENGTH) < 0)
		elog(ERROR, "columnar: HMAC-SHA-256 computation failed");
	pg_hmac_free(ctx);
}

static void
os_hex(const uint8 *in, size_t n, char *out)	/* out: 2n+1 bytes */
{
	static const char digits[] = "0123456789abcdef";
	size_t		i;

	for (i = 0; i < n; i++)
	{
		out[2 * i] = digits[in[i] >> 4];
		out[2 * i + 1] = digits[in[i] & 0xf];
	}
	out[2 * n] = '\0';
}

/*
 * AWS UriEncode for the path: unreserved bytes and '/' pass, everything else
 * is %XX with UPPERCASE hex. Hand-written per AWS's own recommendation:
 * platform encoders disagree on exactly the bytes that break signatures
 * (space, '+', '=', '~').
 */
static void
os_uriencode_path(StringInfo out, const char *s)
{
	for (; *s != '\0'; s++)
	{
		unsigned char c = (unsigned char) *s;

		if ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') ||
			c == '-' || c == '.' || c == '_' || c == '~' || c == '/')
			appendStringInfoChar(out, (char) c);
		else
			appendStringInfo(out, "%%%02X", c);
	}
}

/*
 * The query-string variant: '/' is NOT exempt (SigV4 canonical-query encoding
 * percent-encodes every reserved byte). Used for a multipart UploadId value,
 * which S3 returns opaque and AWS ids can carry reserved characters; encoding
 * it here means the query the client signs matches AWS's canonicalization
 * regardless of what the server chose (#394 review). Garage/MinIO ids are
 * unreserved, so this is a no-op there and byte-identical to before.
 */
static char *
os_uriencode_query(const char *s)
{
	StringInfoData out;

	initStringInfo(&out);
	for (; *s != '\0'; s++)
	{
		unsigned char c = (unsigned char) *s;

		if ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') ||
			c == '-' || c == '.' || c == '_' || c == '~')
			appendStringInfoChar(&out, (char) c);
		else
			appendStringInfo(&out, "%%%02X", c);
	}
	return out.data;
}

/*
 * Header-splitting guard for the signer (#2410). The region and the access key
 * id go verbatim into the Authorization header and the session token into
 * x-amz-security-token, so a CR or LF in any of them would end the header and
 * put what follows on the wire as a header of its own. Every source refuses
 * them first (the FDW validator, the REST catalog's vended config, the
 * environment read in os_resolve_s3); this covers whatever reaches a handle
 * without passing one, such as an option stored before the validator checked
 * it. The secret only seeds the HMAC and is never written, so it is not
 * checked here. The messages name the field, never the value: these are
 * credentials. Both signers call it before they write a byte.
 */
static void
os_reject_sign_ctl(const PgColumnarObjHandle *h)
{
	const char *fields[3] = {"region", "access key id", "session token"};
	const char *vals[3] = {h->region, h->akid, h->token};
	int			i;

	for (i = 0; i < 3; i++)
		if (vals[i] != NULL && strpbrk(vals[i], "\r\n") != NULL)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("columnar: the S3 %s%s may not contain CR or LF",
							i == 0 ? "signing " : "", fields[i])));
}

static void os_webid_renew(PgColumnarObjHandle *h);

/*
 * Seconds on a clock that never steps back, for the 30 s retry (#2427
 * review). A backward step of the wall clock delayed the next try by the size
 * of the step. Expiries stay on the wall clock: STS gives them as UTC times.
 */
static int64
os_mono_secs(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (int64) ts.tv_sec;
}

/*
 * Above zero while an abort runs (#2123 Part 3, P2). An abort signs with the
 * credentials it has and never asks STS: it must not wait on STS, and a
 * failed renewal must not leave the upload open.
 */
static int	os_no_renew_depth = 0;

/*
 * The handle a cleanup is undoing, while it lists and aborts uploads through
 * handles of its own (#2427 review). Inside os_no_renew_depth those resolve
 * web identity credentials from the cache, or else from this handle, and never
 * from STS.
 */
static PgColumnarObjHandle *os_cleanup_src = NULL;

/*
 * Derive (or reuse) the day's signing key and return the SigV4 headers for one
 * request: x-amz-content-sha256, x-amz-date, optional x-amz-security-token,
 * and Authorization. `rangeVal` is the exact Range header value the request
 * will carry, or NULL for HEAD; the Range header is signed, which leaves no
 * unsigned header a middlebox could rewrite.
 */
static void
os_sign_request(PgColumnarObjHandle *h, const char *method,
				const char *query, const char *rangeVal, StringInfo headers)
{
	char		amzdate[20];	/* YYYYMMDDTHHMMSSZ */
	char		datestamp[9];	/* YYYYMMDD */
	pg_time_t	now = (pg_time_t) time(NULL);
	StringInfoData creq;
	StringInfoData signedlist;
	StringInfoData sts;
	uint8		digest[PG_SHA256_DIGEST_LENGTH];
	char		hexdigest[PG_SHA256_DIGEST_LENGTH * 2 + 1];
	char		signature[PG_SHA256_DIGEST_LENGTH * 2 + 1];

	os_webid_renew(h);
	os_reject_sign_ctl(h);
	pg_strftime(amzdate, sizeof(amzdate), "%Y%m%dT%H%M%SZ", pg_gmtime(&now));
	memcpy(datestamp, amzdate, 8);
	datestamp[8] = '\0';

	/* the four chained HMACs, cached per UTC day */
	if (strcmp(h->sigDate, datestamp) != 0)
	{
		StringInfoData seed;
		uint8		k[PG_SHA256_DIGEST_LENGTH];

		initStringInfo(&seed);
		appendStringInfo(&seed, "AWS4%s", h->secret);
		os_hmac256((uint8 *) seed.data, seed.len,
				   (uint8 *) datestamp, 8, k);
		os_hmac256(k, sizeof(k), (uint8 *) h->region, strlen(h->region), k);
		os_hmac256(k, sizeof(k), (uint8 *) "s3", 2, k);
		os_hmac256(k, sizeof(k), (uint8 *) "aws4_request", 12, k);
		memcpy(h->sigKey, k, sizeof(k));
		strlcpy(h->sigDate, datestamp, sizeof(h->sigDate));
		pfree(seed.data);
	}

	/* signed-headers list, alphabetical by construction */
	initStringInfo(&signedlist);
	appendStringInfoString(&signedlist, "host");
	if (rangeVal != NULL)
		appendStringInfoString(&signedlist, ";range");
	appendStringInfoString(&signedlist, ";x-amz-content-sha256;x-amz-date");
	if (h->token != NULL)
		appendStringInfoString(&signedlist, ";x-amz-security-token");

	/* canonical request */
	initStringInfo(&creq);
	appendStringInfo(&creq, "%s\n%s\n%s\n", method, h->abspath,
					 query != NULL ? query : "");
	appendStringInfo(&creq, "host:%s:%d\n", h->host, h->port);
	if (rangeVal != NULL)
		appendStringInfo(&creq, "range:%s\n", rangeVal);
	appendStringInfo(&creq, "x-amz-content-sha256:%s\n", OS_EMPTY_SHA256);
	appendStringInfo(&creq, "x-amz-date:%s\n", amzdate);
	if (h->token != NULL)
		appendStringInfo(&creq, "x-amz-security-token:%s\n", h->token);
	appendStringInfo(&creq, "\n%s\n%s", signedlist.data, OS_EMPTY_SHA256);

	os_sha256((uint8 *) creq.data, creq.len, digest);
	os_hex(digest, sizeof(digest), hexdigest);

	/* string to sign, then the signature */
	initStringInfo(&sts);
	appendStringInfo(&sts, "AWS4-HMAC-SHA256\n%s\n%s/%s/s3/aws4_request\n%s",
					 amzdate, datestamp, h->region, hexdigest);
	os_hmac256(h->sigKey, sizeof(h->sigKey),
			   (uint8 *) sts.data, sts.len, digest);
	os_hex(digest, sizeof(digest), signature);

	appendStringInfo(headers, "x-amz-content-sha256: %s\r\n", OS_EMPTY_SHA256);
	appendStringInfo(headers, "x-amz-date: %s\r\n", amzdate);
	if (h->token != NULL)
		appendStringInfo(headers, "x-amz-security-token: %s\r\n", h->token);
	appendStringInfo(headers,
					 "Authorization: AWS4-HMAC-SHA256 Credential=%s/%s/%s/s3/aws4_request, "
					 "SignedHeaders=%s, Signature=%s\r\n",
					 h->akid, datestamp, h->region, signedlist.data, signature);

	pfree(creq.data);
	pfree(signedlist.data);
	pfree(sts.data);
}

/* ---------------------------------------------------------------- request */

/*
 * For an error raised when a connection failed before a response: a DETAIL
 * naming the errno of the failed send or reset (#2231), or none after a clean
 * EOF, which has no errno. Call it inside the ereport.
 */
static int
os_fail_detail(const PgColumnarObjHandle *h)
{
	if (h->fail_errno == 0)
		return 0;
	return errdetail("The connection failed: %s.", strerror(h->fail_errno));
}

/*
 * The character that joins a request's own query to the path. An http(s)://
 * path keeps the URL's query string (#1785), so a second parameter joins it
 * with '&', never a second '?' (#1904). An S3 path is percent-encoded and
 * never holds a '?'.
 */
static const char *
os_query_sep(const PgColumnarObjHandle *h)
{
	return strchr(h->abspath, '?') != NULL ? "&" : "?";
}

/*
 * One request/response cycle with a single reconnect on a stale keep-alive
 * connection. `off`/`n` describe the Range for GET; HEAD sends no Range.
 */
static void
os_request(PgColumnarObjHandle *h, const char *method,
		   int64 off, int64 n, OsResponse *resp)
{
	StringInfoData req;
	bool		isGet = (strcmp(method, "GET") == 0);
	/* A ranged GET asks for the version open saw (#1867); the HEAD never. */
	const char *query = isGet ? h->pin_query : NULL;
	int			attempt;

	initStringInfo(&req);
	appendStringInfo(&req, "%s %s%s%s HTTP/1.1\r\nHost: %s:%d\r\n",
					 method, h->abspath, query != NULL ? os_query_sep(h) : "",
					 query != NULL ? query : "", h->host, h->port);
	if (isGet)
		appendStringInfo(&req, "Range: bytes=%lld-%lld\r\n",
						 (long long) off, (long long) (off + n - 1));
	/* Pin the read to the version open saw (#1805); S3 answers 412 if not. */
	if (isGet && h->pin_etag[0] != '\0')
		appendStringInfo(&req, "If-Match: %s\r\n", h->pin_etag);
	if (h->sign)
	{
		char		rangeVal[64];

		if (isGet)
			snprintf(rangeVal, sizeof(rangeVal), "bytes=%lld-%lld",
					 (long long) off, (long long) (off + n - 1));
		os_sign_request(h, method, query, isGet ? rangeVal : NULL, &req);
	}
	appendStringInfoString(&req, "User-Agent: pgcolumnar-objstore/1\r\n\r\n");

	for (attempt = 0;; attempt++)
	{
		bool		fresh = (h->fd < 0);

		if (h->fd < 0)
			os_connect(h);

		if (os_send_all(h, req.data, req.len) && os_read_final_head(h, resp))
			break;

		/*
		 * The connection failed before a status byte. On a connection that
		 * already served a request this is the ordinary keep-alive race and is
		 * retried once on a fresh connection; on a fresh connection it is the
		 * server's answer and is an error.
		 */
		os_disconnect(h);
		if (fresh || attempt > 0)
			ereport(ERROR,
					(errcode(ERRCODE_CONNECTION_FAILURE),
					 errmsg("columnar: connection to \"%s\" failed before a response",
							h->url),
					 os_fail_detail(h)));
	}

	pfree(req.data);
}

/*
 * A 403 means the server rejected our authentication or signature. Read out
 * the XML <Code> element when the body is small and simply framed, so the
 * error names the server's reason; the credential itself never appears
 * anywhere. Raises; does not return.
 */
static void
os_reject_403(PgColumnarObjHandle *h, const OsResponse *resp, bool hasBody)
{
	char		code[64] = "";

	/*
	 * hasBody is false for HEAD: its response advertises a Content-Length but
	 * carries no body bytes, and reading them would wait on a transfer that
	 * never comes.
	 */
	if (hasBody && !resp->chunked && resp->content_length > 0 &&
		resp->content_length < 8192)
	{
		char	   *body = palloc((Size) resp->content_length + 1);
		char	   *codeStart;

		os_read_exact(h, (uint8 *) body, resp->content_length);
		body[resp->content_length] = '\0';
		codeStart = strstr(body, "<Code>");
		if (codeStart != NULL)
		{
			char	   *codeEnd = strstr(codeStart, "</Code>");

			if (codeEnd != NULL &&
				codeEnd - (codeStart + 6) < (ptrdiff_t) sizeof(code))
			{
				memcpy(code, codeStart + 6, codeEnd - (codeStart + 6));
				code[codeEnd - (codeStart + 6)] = '\0';
			}
		}
		pfree(body);
	}

	/*
	 * Only an s3:// or gs:// handle signs (h->sign). An http(s):// request
	 * carries no credential, so pointing its reader at the AWS_* environment
	 * would send them to settings the request never used (#1779).
	 */
	if (!h->sign)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
				 errmsg("columnar: access to \"%s\" was denied (HTTP 403%s%s)",
						h->url, code[0] ? ": " : "", code),
				 errhint("Requests to http:// and https:// URLs are never "
						 "signed. Use an s3:// or gs:// URL for a store that "
						 "needs credentials.")));

	/* the hint names where the refused key was configured (#1796) */
	ereport(ERROR,
			(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
			 errmsg("columnar: access to \"%s\" was denied (HTTP 403%s%s)",
					h->url, code[0] ? ": " : "", code),
			 h->credsrc == OS_CRED_MAPPING ?
			 errhint("Check access_key_id and secret_access_key in the user "
					 "mapping the current role uses for this server.") :
			 h->credsrc == OS_CRED_VENDED ?
			 errhint("The storage credentials the catalog vended for this "
					 "table were refused.") :
			 h->credsrc == OS_CRED_WEBID ?
			 errhint("The credentials STS issued for the web identity role "
					 "were refused.") :
			 errhint("Check the AWS_* credential environment of the server "
					 "process.")));
}

/* -------------------------------------------------------------------- ABI */

static bool
objstore_handles_url(const char *url)
{
	/*
	 * http:// (M1), s3:// (M2), and https:// when this module was built with
	 * OpenSSL (M3). Without OpenSSL, https:// stays unhandled so it reports
	 * "no such URL scheme" rather than silently downgrading to cleartext.
	 */
#ifdef HAVE_OBJSTORE_OPENSSL
	if (pg_strncasecmp(url, "https://", 8) == 0)
		return true;
#endif
	return pg_strncasecmp(url, "http://", 7) == 0 ||
		pg_strncasecmp(url, "s3://", 5) == 0 ||
		pg_strncasecmp(url, "gs://", 5) == 0;	/* GCS via the interop XML API (#621) */
}

/*
 * An AWS_* value read from the postmaster environment, refused when it holds a
 * CR or LF (#2410): the region, key id and token become request headers and
 * the endpoint the request's authority. Names the variable, never the value.
 */
static const char *
os_env_ctl(const char *name, const char *v)
{
	if (v != NULL && strpbrk(v, "\r\n") != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: %s in the server environment may not contain CR or LF",
						name)));
	return v;
}

/* A required credential-environment variable, or the 28000 the design owes. */
static const char *
os_require_env(const char *name, const char *url)
{
	const char *v = getenv(name);

	if (v == NULL || v[0] == '\0')
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
				 errmsg("columnar: reading \"%s\" requires %s in the server "
						"environment", url, name),
				 errhint("Ambient credentials are read from the postmaster's "
						 "environment. Set %s and restart, or use a local "
						 "path.", name)));
	return os_env_ctl(name, v);
}

/*
 * Refuses a string that is not an AWS region before it becomes part of a host
 * name (#2123): the S3 host derived below, and the default STS host of web
 * identity. `service` names the host in the partition refusal, `hint` says
 * what to configure instead, and `badhint` says what to do about a name that
 * is not a region at all.
 */
static void
os_check_aws_region(const char *region, const char *service, const char *hint,
					const char *badhint)
{
	static const char *const other_partitions[] = {
		"us-iso-", "us-isob-", "us-isof-", "eu-isoe-", "eusc-"
	};
	const char *p;
	size_t		len;
	int			nseg = 0;
	bool		ok = true;

	/*
	 * ^[a-z]{2,4}(-[a-z]+)+-[0-9]{1,2}$ : letters segments, then a number of
	 * one or two digits; so "us-east-1a" (a zone) and "US-EAST-1" fail.
	 */
	len = strlen(region);
	if (len > 32)
		ok = false;
	for (p = region; ok && *p != '\0';)
	{
		const char *s = p;

		if (*p >= 'a' && *p <= 'z')
		{
			while (*p >= 'a' && *p <= 'z')
				p++;
			if (nseg == 0 && (p - s < 2 || p - s > 4))
				ok = false;
			if (*p != '-')
				ok = false;
			else
				p++;
		}
		else if (*p >= '0' && *p <= '9' && nseg >= 2)
		{
			while (*p >= '0' && *p <= '9')
				p++;
			if (p - s > 2 || *p != '\0')
				ok = false;
		}
		else
			ok = false;
		nseg++;
	}
	if (ok && (len == 0 || region[len - 1] < '0' || region[len - 1] > '9'))
		ok = false;
	if (!ok)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: \"%s\" is not an AWS region", region),
				 errhint("%s", badhint)));

	for (int i = 0; i < lengthof(other_partitions); i++)
		if (strncmp(region, other_partitions[i], strlen(other_partitions[i])) == 0)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("columnar: no %s endpoint can be derived for region "
							"\"%s\"", service, region),
					 errhint("%s", hint)));
}

/*
 * The S3 endpoint for a region, when neither the server's `endpoint` option nor
 * AWS_ENDPOINT_URL names one (#2123). The region is looked up in the same order
 * the signature scope uses below (server `region`, AWS_REGION,
 * AWS_DEFAULT_REGION), so the host and the scope always name one region.
 *
 * Refused, each before any host is built:
 *   - no region at all: 28000, asking for a region or an endpoint;
 *   - a string that is not a region (grammar below, at most 32 characters):
 *     22023, so "x.evil.example/" or "us-east-1.evil" never becomes a host;
 *   - a region of a partition whose hosts are not s3.<r>.amazonaws.com(.cn):
 *     0A000 naming it. Only these known prefixes are refused, so a NEW region of
 *     the aws partition needs no release.
 * The grammar applies only here: a configured endpoint keeps any region (Garage
 * names its own, R2 uses "auto").
 */
static const char *
os_derive_s3_endpoint(const PgColumnarObjStoreConfig *cfg, const char *url,
					  bool *derived)
{
	const char *region = (cfg != NULL) ? cfg->region : NULL;

	if (region == NULL || region[0] == '\0')
		region = os_env_ctl("AWS_REGION", getenv("AWS_REGION"));
	if (region == NULL || region[0] == '\0')
		region = os_env_ctl("AWS_DEFAULT_REGION", getenv("AWS_DEFAULT_REGION"));
	if (region == NULL || region[0] == '\0')
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
				 errmsg("columnar: reading \"%s\" requires a region or an "
						"endpoint", url),
				 errhint("To read from AWS S3, set the server's region option, "
						 "or AWS_REGION or AWS_DEFAULT_REGION in the server "
						 "environment. For any other S3 service, set its "
						 "endpoint option, or AWS_ENDPOINT_URL.")));

	os_check_aws_region(region, "S3",
						"Set the server's endpoint option to the S3 endpoint of "
						"that partition.",
						"Name a region such as us-east-1, or set the server's "
						"endpoint option.");

	*derived = true;
	return psprintf("https://s3.%s.amazonaws.com%s", region,
					strncmp(region, "cn-", 3) == 0 ? ".cn" : "");
}

/* ------------------------------------------------- web identity (#2123) */

/*
 * S3 credentials from AssumeRoleWithWebIdentity: the role from AWS_ROLE_ARN, or
 * from a superuser-written user mapping's role_arn, assumed with the token in
 * the file AWS_WEB_IDENTITY_TOKEN_FILE names. That is how EKS IRSA delivers
 * them. The design and its attack are on #2123 (12-04 and 12-06). Its rules:
 *
 *   - The token travels only in a POST body, never in a URL: every refusal of
 *     the shared request path names its URL, so a token there would reach the
 *     log and the client.
 *   - STS is HTTPS only and goes through objstore_http_request, so through the
 *     allow-list and the link-local block. AWS_STS_ENDPOINT and the token file
 *     come only from the environment, never from a catalog option.
 *   - The reply is read with a size cap by an extractor that knows four
 *     elements and no XML: there is no DTD to load and no entity to expand. A
 *     value holding '&' or '<' is refused, not decoded.
 *   - Credentials are cached per backend, keyed by everything that could make
 *     two answers differ: role, token file, session name and STS endpoint (a
 *     cn- partition's credentials are not interchangeable with another's). A
 *     reply with no usable Expiration, or one already inside the margin, is
 *     used once and not cached, so it cannot be used forever or loop.
 *   - WHO may use them is decided by the caller before this runs, on every
 *     resolve (allow_ambient). The cache is consulted only after that, so a hit
 *     never stands in for the check.
 */
#define OS_WEBID_MARGIN_SECS	600		/* refresh this long before expiry */
#define OS_WEBID_RETRY_SECS		30		/* least wait between advisory renewals */
#define OS_WEBID_MAX_LIFETIME_SECS (12 * 3600)	/* STS's longest session */
#define OS_WEBID_TOKEN_MAX		16384	/* bytes in AWS_WEB_IDENTITY_TOKEN_FILE */
#define OS_STS_REPLY_MAX		65536	/* bytes in an STS reply */

typedef struct OsWebIdCreds
{
	char	   *key;			/* role, token file, session, STS URL */
	char	   *akid;
	char	   *secret;
	char	   *token;
	int64		expires;		/* seconds since the epoch, 0 when unknown */
	struct OsWebIdCreds *next;
} OsWebIdCreds;

static OsWebIdCreds *os_webid_cache = NULL;

static PgColumnarHttpResult objstore_http_request(const char *url, const char *method,
												  const char *const *header_lines, int nheaders,
												  const char *body, int64 body_len,
												  int64 max_response);

static bool
os_env_set(const char *name)
{
	const char *v = getenv(name);

	return v != NULL && v[0] != '\0';
}

/* STS's own pattern for RoleSessionName: [\w+=,.@-]{2,64} */
static bool
os_valid_session_name(const char *s)
{
	size_t		n = strlen(s);

	if (n < 2 || n > 64)
		return false;
	for (; *s != '\0'; s++)
	{
		unsigned char c = (unsigned char) *s;

		if (!((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
			  (c >= '0' && c <= '9') || strchr("_+=,.@-", c) != NULL))
			return false;
	}
	return true;
}

/*
 * The token, trailing whitespace removed. Every refusal names the variable and
 * never the contents.
 */
static char *
os_read_web_identity_token(void)
{
	const char *path = os_env_ctl("AWS_WEB_IDENTITY_TOKEN_FILE",
								  getenv("AWS_WEB_IDENTITY_TOKEN_FILE"));
	/* room for the cap, a trailing CR LF, and one byte to see a larger file */
	const size_t room = OS_WEBID_TOKEN_MAX + 3;
	char	   *buf = palloc(room + 1);
	size_t		n = 0;
	struct stat st;
	int			fd;

	/*
	 * NOT A BLOCKING OPEN. open(2) on a FIFO with no writer never returns, and
	 * no cancel, timeout or terminate reaches a backend inside it. With
	 * O_NONBLOCK the open returns at once, and anything that is not a regular
	 * file is refused before a byte is read.
	 */
	fd = OpenTransientFile(path, O_RDONLY | O_NONBLOCK | PG_BINARY);
	if (fd < 0)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
				 errmsg("columnar: could not read the web identity token file "
						"that AWS_WEB_IDENTITY_TOKEN_FILE names: %m")));
	if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode))
	{
		CloseTransientFile(fd);
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
				 errmsg("columnar: the web identity token file that "
						"AWS_WEB_IDENTITY_TOKEN_FILE names is not a regular file")));
	}
	while (n < room)
	{
		ssize_t		r = read(fd, buf + n, room - n);

		if (r < 0 && errno == EINTR)
			continue;
		if (r < 0)
		{
			int			save = errno;

			CloseTransientFile(fd);
			errno = save;
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
					 errmsg("columnar: could not read the web identity token file "
							"that AWS_WEB_IDENTITY_TOKEN_FILE names: %m")));
		}
		if (r == 0)
			break;
		n += r;
	}
	CloseTransientFile(fd);

	/* The cap is on the token: a trailing newline is not part of it. */
	if (n < room)
		while (n > 0 && strchr(" \t\r\n", buf[n - 1]) != NULL)
			n--;
	if (n > OS_WEBID_TOKEN_MAX)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
				 errmsg("columnar: the web identity token file that "
						"AWS_WEB_IDENTITY_TOKEN_FILE names is larger than %d bytes",
						OS_WEBID_TOKEN_MAX)));
	buf[n] = '\0';
	if (n == 0)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
				 errmsg("columnar: the web identity token file that "
						"AWS_WEB_IDENTITY_TOKEN_FILE names is empty")));
	if (strlen(buf) != n)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
				 errmsg("columnar: the web identity token file that "
						"AWS_WEB_IDENTITY_TOKEN_FILE names contains a NUL byte")));
	return buf;
}

/*
 * The text of <tag>...</tag> inside `from`, or NULL. Only printable ASCII other
 * than '&', '<' and '>' is accepted, so an entity reference or markup inside a
 * value is refused rather than decoded.
 */
static char *
os_xml_text(const char *from, const char *tag)
{
	char	   *open = psprintf("<%s>", tag);
	char	   *close = psprintf("</%s>", tag);
	const char *s = strstr(from, open);
	const char *e;

	if (s == NULL)
		return NULL;
	s += strlen(open);
	e = strstr(s, close);
	if (e == NULL || e == s || e - s > 4096)
		return NULL;
	for (const char *p = s; p < e; p++)
		if (*p < 0x20 || *p > 0x7e || *p == '&' || *p == '<' || *p == '>')
			return NULL;
	return pnstrdup(s, e - s);
}

/* "YYYY-MM-DDTHH:MM:SS[.fff]Z" as seconds since the epoch, or 0 */
static int64
os_parse_iso8601_utc(const char *s)
{
	int			y, mo, d, hh, mi, ss, n = 0;
	int64		days;

	if (s == NULL ||
		sscanf(s, "%4d-%2d-%2dT%2d:%2d:%2d%n", &y, &mo, &d, &hh, &mi, &ss, &n) != 6 ||
		n != 19)
		return 0;
	s += n;
	if (*s == '.')
		for (s++; *s >= '0' && *s <= '9'; s++)
			;
	if (strcmp(s, "Z") != 0 || y < 1970 || mo < 1 || mo > 12 || d < 1 || d > 31 ||
		hh > 23 || mi > 59 || ss > 60)
		return 0;
	/* days from civil (Howard Hinnant's algorithm) */
	y -= (mo <= 2);
	{
		int64		era = y / 400;
		int64		yoe = y - era * 400;
		int64		doy = (153 * (mo + (mo > 2 ? -3 : 9)) + 2) / 5 + d - 1;
		int64		doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;

		days = era * 146097 + doe - 719468;
	}
	return days * 86400 + hh * 3600 + mi * 60 + ss;
}

/* true when `p` opens the element `name`: "<name" then '>', '/' or a space */
static bool
os_xml_opens(const char *p, const char *name)
{
	size_t		n = strlen(name);

	return p[0] == '<' && strncmp(p + 1, name, n) == 0 &&
		(p[n + 1] == '>' || p[n + 1] == '/' || p[n + 1] == ' ' ||
		 p[n + 1] == '\t' || p[n + 1] == '\r' || p[n + 1] == '\n');
}

/*
 * When `p` starts markup that cannot hold the real credentials, the first byte
 * after it, else NULL: a comment, a CDATA section, a declaration such as a
 * DOCTYPE, a processing instruction, or an <Error> element. One left open runs
 * to the end of the reply.
 */
static const char *
os_xml_skip(const char *p)
{
	static const char *const marks[][2] = {
		{"<!--", "-->"},
		{"<![CDATA[", "]]>"},
		{"<?", "?>"},
		{"<!", ">"},			/* after the two above: a DOCTYPE or the like */
	};
	const char *closer = NULL;
	const char *e;
	size_t		skip = 0;

	for (size_t i = 0; i < lengthof(marks) && closer == NULL; i++)
		if (strncmp(p, marks[i][0], strlen(marks[i][0])) == 0)
		{
			skip = strlen(marks[i][0]);
			closer = marks[i][1];
		}
	if (closer == NULL && os_xml_opens(p, "Error"))
	{
		skip = 6;
		closer = "</Error>";
	}
	if (closer == NULL)
		return NULL;
	e = strstr(p + skip, closer);
	return e != NULL ? e + strlen(closer) : p + strlen(p);
}

/*
 * The credentials in an STS reply (#2420). They are taken from the one
 * <Credentials> element that is outside every comment, CDATA section,
 * declaration and <Error>, and from inside it only: a decoy block ahead of the
 * real one, or values after an empty element, are never used. That element
 * must hold a flat run of <Name>value</Name> children, each of the four at
 * most once; its values pass os_xml_text's character rule, so nothing is
 * decoded. Returns NULL with `c` filled, else why the reply is refused. A
 * missing value is left NULL for the caller to name.
 */
static const char *
os_sts_credentials(const char *reply, OsWebIdCreds *c)
{
	const char *p = reply;
	const char *body = NULL;
	const char *end = NULL;
	int			found = 0;
	char	   *expiration = NULL;

	while ((p = strchr(p, '<')) != NULL)
	{
		const char *skip = os_xml_skip(p);

		if (skip != NULL)
		{
			p = skip;
			continue;
		}
		if (!os_xml_opens(p, "Credentials"))
		{
			p++;
			continue;
		}
		if (++found > 1)
			return "carries more than one Credentials element";
		if (strncmp(p, "<Credentials>", 13) != 0 ||
			(end = strstr(p + 13, "</Credentials>")) == NULL)
			return "carries a malformed Credentials element";
		body = p + 13;
		p = end + 14;
	}
	if (found == 0)
		return "carries no Credentials element";

	for (p = body;;)
	{
		const char *name;
		const char *val;
		const char *vend;
		size_t		nlen;
		char	  **slot;
		char	   *closetag;

		while (p < end && strchr(" \t\r\n", *p) != NULL)
			p++;
		if (p == end)
			break;
		if (*p != '<')
			return "carries a malformed Credentials element";
		name = ++p;
		while (p < end && ((*p >= 'A' && *p <= 'Z') || (*p >= 'a' && *p <= 'z') ||
						   (*p >= '0' && *p <= '9')))
			p++;
		nlen = p - name;
		if (nlen == 0 || p >= end || *p != '>')
			return "carries a malformed Credentials element";
		val = ++p;
		vend = memchr(val, '<', end - val);
		closetag = psprintf("</%.*s>", (int) nlen, name);
		if (vend == NULL || strncmp(vend, closetag, strlen(closetag)) != 0)
			return "carries a malformed Credentials element";
		p = vend + strlen(closetag);

		if (nlen == 11 && strncmp(name, "AccessKeyId", nlen) == 0)
			slot = &c->akid;
		else if (nlen == 15 && strncmp(name, "SecretAccessKey", nlen) == 0)
			slot = &c->secret;
		else if (nlen == 12 && strncmp(name, "SessionToken", nlen) == 0)
			slot = &c->token;
		else if (nlen == 10 && strncmp(name, "Expiration", nlen) == 0)
			slot = &expiration;
		else
			continue;			/* an element STS may add later */
		if (*slot != NULL)
			return psprintf("carries %.*s twice in its Credentials element",
							(int) nlen, name);
		/* os_xml_text reads just this element, and applies the character rule */
		*slot = os_xml_text(name - 1, pnstrdup(name, nlen));
		if (*slot == NULL)
			*slot = "";
	}
	if (c->akid != NULL && c->akid[0] == '\0')
		c->akid = NULL;
	if (c->secret != NULL && c->secret[0] == '\0')
		c->secret = NULL;
	if (c->token != NULL && c->token[0] == '\0')
		c->token = NULL;
	if (expiration != NULL && expiration[0] != '\0')
		c->expires = os_parse_iso8601_utc(expiration);
	return NULL;
}

/*
 * Credentials for `role`. `region` names the default STS host; `url` is the
 * object, for messages. The result lives in the cache (TopMemoryContext) or,
 * when it may not be cached, in the caller's context.
 */
static const OsWebIdCreds *
os_web_identity_credentials(const char *role, const char *region, const char *url)
{
	const char *sts = os_env_ctl("AWS_STS_ENDPOINT", getenv("AWS_STS_ENDPOINT"));
	const char *sess = os_env_ctl("AWS_ROLE_SESSION_NAME",
								  getenv("AWS_ROLE_SESSION_NAME"));
	const char *tokfile = getenv("AWS_WEB_IDENTITY_TOKEN_FILE");
	char	   *stsurl;
	char	   *key;
	char	   *webtok;
	StringInfoData body;
	const char *hdr[] = {"Content-Type: application/x-www-form-urlencoded",
	"Accept: application/xml"};
	PgColumnarHttpResult res;
	char	   *reply;
	const char *why;
	OsWebIdCreds *c;
	int64		now = (int64) time(NULL);

	if (sess == NULL || sess[0] == '\0')
		sess = psprintf("pgcolumnar-%d", MyProcPid);
	else if (!os_valid_session_name(sess))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: AWS_ROLE_SESSION_NAME in the server environment "
						"is not a valid role session name"),
				 errdetail("A role session name is 2 to 64 letters, digits or "
						   "characters from \"_+=,.@-\".")));

	if (sts != NULL && sts[0] != '\0')
	{
		const char *auth;
		const char *slash;

		/*
		 * The endpoint becomes the request line and the Host header, so a
		 * space or a control character in it is refused, not only CR and LF
		 * (#2420). Neither this nor the userinfo refusal below names the
		 * value: a URL's userinfo may hold a password.
		 */
		for (const char *q = sts; *q != '\0'; q++)
			if ((unsigned char) *q <= 0x20 || (unsigned char) *q == 0x7f)
				ereport(ERROR,
						(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						 errmsg("columnar: AWS_STS_ENDPOINT in the server environment "
								"may not contain whitespace or a control character")));
		if (pg_strncasecmp(sts, "https://", 8) != 0)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
					 errmsg("columnar: AWS_STS_ENDPOINT in the server environment "
							"must be an https:// URL"),
					 errdetail("The STS reply carries credentials.")));
		auth = sts + 8;
		slash = strchr(auth, '/');
		if (memchr(auth, '@', slash != NULL ? slash - auth : strlen(auth)) != NULL)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("columnar: AWS_STS_ENDPOINT in the server environment "
							"may not carry userinfo")));
		stsurl = strchr(auth, '/') != NULL ? pstrdup(sts) : psprintf("%s/", sts);
	}
	else
	{
		os_check_aws_region(region, "STS",
							"Set AWS_STS_ENDPOINT to the STS endpoint of that "
							"partition.",
							"Name a region such as us-east-1, or set "
							"AWS_STS_ENDPOINT in the server environment.");
		stsurl = psprintf("https://sts.%s.amazonaws.com%s/", region,
						  strncmp(region, "cn-", 3) == 0 ? ".cn" : "");
	}

	key = psprintf("%s%c%s%c%s%c%s", role, '\x1f', tokfile, '\x1f', sess, '\x1f',
				   stsurl);
	for (c = os_webid_cache; c != NULL; c = c->next)
		if (strcmp(c->key, key) == 0)
			break;
	if (c != NULL && c->expires - now > OS_WEBID_MARGIN_SECS)
		return c;

	/*
	 * Cleanup never calls STS (#2427 review): it runs with interrupts held, or
	 * at exit, where a stalled STS would hold it with no bound. It uses the
	 * cached credential even past the margin, or else the credential of the
	 * handle it is undoing. With neither, it is refused without network I/O.
	 */
	if (os_no_renew_depth > 0)
	{
		const PgColumnarObjHandle *src = os_cleanup_src;

		if (c != NULL)
			return c;
		if (src != NULL && src->webidRole != NULL &&
			strcmp(src->webidRole, role) == 0)
		{
			c = palloc0(sizeof(OsWebIdCreds));
			c->akid = pstrdup(src->akid);
			c->secret = pstrdup(src->secret);
			c->token = pstrdup(src->token);
			c->expires = src->webidExpires;
			return c;
		}
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
				 errmsg("columnar: no web identity credentials for role \"%s\" "
						"are cached, and cleanup does not call STS", role),
				 errhint("Cleaning up \"%s\" needed credentials.", url)));
	}

	webtok = os_read_web_identity_token();
	initStringInfo(&body);
	appendStringInfo(&body,
					 "Action=AssumeRoleWithWebIdentity&Version=2011-06-15"
					 "&RoleArn=%s&RoleSessionName=%s&WebIdentityToken=%s",
					 os_uriencode_query(role), os_uriencode_query(sess),
					 os_uriencode_query(webtok));
	res = objstore_http_request(stsurl, "POST", hdr, lengthof(hdr),
								body.data, body.len, OS_STS_REPLY_MAX);
	/* the token is in no message below; drop the copies now */
	memset(body.data, 0, body.len);
	memset(webtok, 0, strlen(webtok));

	reply = res.body != NULL ? pnstrdup(res.body, res.body_len) : pstrdup("");
	if (res.status != 200)
	{
		char	   *code = os_xml_text(reply, "Code");
		char	   *msg = os_xml_text(reply, "Message");

		ereport(ERROR,
				(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
				 errmsg("columnar: STS refused AssumeRoleWithWebIdentity for "
						"role \"%s\" (HTTP %d%s%s)", role, res.status,
						code ? ": " : "", code ? code : ""),
				 msg ? errdetail("%s", msg) : 0,
				 errhint("Reading \"%s\" needed credentials from %s.", url, stsurl)));
	}

	c = palloc0(sizeof(OsWebIdCreds));
	why = os_sts_credentials(reply, c);
	/*
	 * The values are copied out; the reply holds the secret in plain text.
	 * Zeroing here and in os_webid_renew is partial, not a promise. On the
	 * path that succeeds it covers the request body, the reply, a handle's
	 * replaced secret and its signing key, and the uncached secret a renewal
	 * got. Freed without zeroing: the encoded token, the HTTP layer's
	 * buffers, the parse copy of a reply that is cached, the cache's own
	 * copies, the first resolve's uncached secret, h->secret in
	 * os_free_handle, cleanup's copy of the sink credential, and whatever an
	 * error or a cancel leaves (#2427 review).
	 */
	explicit_bzero(reply, strlen(reply));
	if (res.body != NULL)
		explicit_bzero(res.body, res.body_len);
	if (why != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
				 errmsg("columnar: the STS reply for role \"%s\" %s", role, why),
				 errhint("Reading \"%s\" needed credentials from %s.", url, stsurl)));
	if (c->akid == NULL || c->secret == NULL || c->token == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
				 errmsg("columnar: the STS reply for role \"%s\" carries no usable "
						"%s", role,
						c->akid == NULL ? "AccessKeyId" :
						c->secret == NULL ? "SecretAccessKey" : "SessionToken"),
				 errhint("Reading \"%s\" needed credentials from %s.", url, stsurl)));

	/*
	 * An Expiration already past, as a clock behind ours gives, is no usable
	 * expiry: the credential is used, and a handle renews it only every 30 s,
	 * never on each request. One later than STS's longest session is capped.
	 */
	if (c->expires != 0 && c->expires <= now)
		c->expires = 0;
	else if (c->expires - now > OS_WEBID_MAX_LIFETIME_SECS)
		c->expires = now + OS_WEBID_MAX_LIFETIME_SECS;
	if (c->expires != 0)
		ereport(DEBUG1,
				(errmsg_internal("columnar: web identity credentials for role \"%s\" expire in %lld s",
								 role, (long long) (c->expires - now))));
	else
		ereport(DEBUG1,
				(errmsg_internal("columnar: web identity credentials for role \"%s\" carry no usable expiry",
								 role)));

	/* no usable expiry, or already inside the margin: use once, cache nothing */
	if (c->expires - now <= OS_WEBID_MARGIN_SECS)
		return c;

	{
		MemoryContext old = MemoryContextSwitchTo(TopMemoryContext);
		OsWebIdCreds *n = palloc0(sizeof(OsWebIdCreds));
		OsWebIdCreds **pp;

		n->key = pstrdup(key);
		n->akid = pstrdup(c->akid);
		n->secret = pstrdup(c->secret);
		n->token = pstrdup(c->token);
		n->expires = c->expires;
		MemoryContextSwitchTo(old);
		/* replace a stale entry for the same key */
		for (pp = &os_webid_cache; *pp != NULL; pp = &(*pp)->next)
			if (strcmp((*pp)->key, key) == 0)
			{
				OsWebIdCreds *dead = *pp;

				*pp = dead->next;
				pfree(dead->key);
				pfree(dead->akid);
				pfree(dead->secret);
				pfree(dead->token);
				pfree(dead);
				break;
			}
		n->next = os_webid_cache;
		os_webid_cache = n;
		return n;
	}
}

/*
 * os_webid_renew
 *		Renew a handle's web identity credentials before a request is signed
 *		(#2123 Part 3).
 *
 * Inside the margin a renewal is advisory: one that fails warns, keeps the
 * current credentials and is not tried again for OS_WEBID_RETRY_SECS, nor is
 * one that returned credentials already inside the margin. At or past the
 * real expiry the renewal is mandatory and its failure is the request's
 * error. A request already signed is never signed again; when the secret
 * changes, the cached signing key is dropped.
 */
static void
os_webid_renew(PgColumnarObjHandle *h)
{
	int64		now = (int64) time(NULL);
	bool		mandatory;
	const OsWebIdCreds *c;
	MemoryContext cxt = CurrentMemoryContext;
	MemoryContext tmp;
	MemoryContext old;

	if (h->webidRole == NULL || os_no_renew_depth > 0)
		return;
	if (h->webidExpires != 0 && h->webidExpires - now > OS_WEBID_MARGIN_SECS)
		return;
	mandatory = h->webidExpires != 0 && now >= h->webidExpires;
	if (!mandatory && os_mono_secs() < h->webidRetryAt)
		return;

	/*
	 * The STS call's allocations (the request with the token, the reply, an
	 * uncached credential) go in a context of their own, deleted below, so a
	 * long read that renews every 30 s does not pile them up (#2427 review).
	 */
	tmp = AllocSetContextCreate(cxt, "web identity renewal", ALLOCSET_SMALL_SIZES);
	MemoryContextSwitchTo(tmp);
	if (mandatory)
		c = os_web_identity_credentials(h->webidRole, h->region, h->url);
	else
	{
		/*
		 * errfinish zeroes the holdoff counts before the longjmp. A caller
		 * that signs with interrupts held gets its counts back when the
		 * failure is downgraded, as the sink's cleanup does (#2427 review).
		 */
		uint32		held = InterruptHoldoffCount;
		uint32		cancelHeld = QueryCancelHoldoffCount;

		PG_TRY();
		{
			c = os_web_identity_credentials(h->webidRole, h->region, h->url);
		}
		PG_CATCH();
		{
			ErrorData  *ed;

			MemoryContextSwitchTo(cxt);
			ed = CopyErrorData();

			/*
			 * Only STS's own refusals are downgraded: an authorization
			 * refusal, a reply too large, or a connection failure. A cancel,
			 * a statement_timeout or anything else ends the request, as it
			 * would without the renewal (#2427 review). ProcessInterrupts has
			 * already cleared the pending cancel, so a cancel caught here
			 * would be lost.
			 */
			if (ed->sqlerrcode != ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION &&
				ed->sqlerrcode != ERRCODE_PROGRAM_LIMIT_EXCEEDED &&
				ERRCODE_TO_CATEGORY(ed->sqlerrcode) != ERRCODE_CONNECTION_EXCEPTION)
			{
				FreeErrorData(ed);
				PG_RE_THROW();
			}
			FlushErrorState();
			InterruptHoldoffCount = held;
			QueryCancelHoldoffCount = cancelHeld;
			MemoryContextDelete(tmp);
			h->webidRetryAt = os_mono_secs() + OS_WEBID_RETRY_SECS;
			ereport(WARNING,
					(errcode(ed->sqlerrcode),
					 errmsg("columnar: could not renew the web identity "
							"credentials for \"%s\": %s", h->url, ed->message),
					 errdetail("The current credentials are used until they "
							   "expire, and the renewal is tried again "
							   "within %d seconds.", OS_WEBID_RETRY_SECS)));
			FreeErrorData(ed);
			return;
		}
		PG_END_TRY();
	}

	if (strcmp(c->akid, h->akid) != 0 || strcmp(c->secret, h->secret) != 0 ||
		strcmp(c->token, h->token) != 0)
	{
		old = MemoryContextSwitchTo(TopMemoryContext);
		explicit_bzero(h->secret, strlen(h->secret));
		pfree(h->akid);
		pfree(h->secret);
		pfree(h->token);
		h->akid = pstrdup(c->akid);
		h->secret = pstrdup(c->secret);
		h->token = pstrdup(c->token);
		MemoryContextSwitchTo(old);
		h->sigDate[0] = '\0';	/* the signing key was derived from the old secret */
		explicit_bzero(h->sigKey, sizeof(h->sigKey));
	}
	h->webidExpires = c->expires;
	h->webidRetryAt = c->expires - now <= OS_WEBID_MARGIN_SECS
		? os_mono_secs() + OS_WEBID_RETRY_SECS : 0;
	if (c->key == NULL)			/* not the cache's: this copy dies with tmp */
		explicit_bzero(c->secret, strlen(c->secret));
	MemoryContextSwitchTo(cxt);
	MemoryContextDelete(tmp);
}

/*
 * Resolve an s3://bucket/key URL: endpoint and region from the catalog config
 * when present, else the environment; credentials from the config's mapping
 * triple when present, else the environment IF ambient use is allowed
 * (superuser, credentials_required=false, or a function-path caller), else a
 * 28000 refusal. Path-style request target with the key percent-encoded
 * exactly as it is signed.
 *
 * Its messages name h->url, not `url`. The two are the same except for a
 * bucket-level request, which resolves from a dummy key, "s3://bucket/_", and
 * names the URL the caller gave in h->url (os_write_handle_as). A refusal here
 * used to name that dummy key (#1869).
 */
static void
os_resolve_s3(PgColumnarObjHandle *h, const char *url,
			  const PgColumnarObjStoreConfig *cfg)
{
	const char *bucket = url + 5;	/* both "s3://" and "gs://" are 5 chars */
	const char *slash = strchr(bucket, '/');
	bool		isGs = (pg_strncasecmp(url, "gs://", 5) == 0);
	const char *ep;
	const char *ephost;
	size_t		ephostlen;
	int			epport;
	const char *epsrc;			/* names the endpoint's source in a refusal */
	const char *region;
	const char *token;
	const char *addr;
	char	   *authhost;
	bool		virtualHost;
	bool		derived = false;	/* endpoint derived from the region (#2123) */
	bool		ambientOk = (cfg == NULL || cfg->allow_ambient);
	const OsWebIdCreds *webid = NULL;
	const char *role = NULL;
	StringInfoData path;
	MemoryContext oldcxt;

	if (slash == NULL || slash == bucket || slash[1] == '\0')
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: \"%s\" is not %s://bucket/key", h->url,
						isGs ? "gs" : "s3")));

	/*
	 * Userinfo is refused here, the same as os_open and http_request do for
	 * http(s) (#706). This path never did, and the failure was quiet rather than
	 * open: the '@' is not special to a bucket name, so `s3://u:p@bucket/key`
	 * parsed, the userinfo became part of the BUCKET, and the caller was told the
	 * object does not exist.
	 *
	 * Measured on main with an endpoint configured (#995):
	 *
	 *   path style     HEAD /u%3Ap%40pgc-bucket/vh.parquet, Host untouched
	 *                  -> "does not exist (HTTP 404)"
	 *   virtual host   the bucket is the leftmost Host label, so the whole string
	 *                  goes to the resolver -> "could not resolve
	 *                  \"u:p@pgc-bucket.s3.local\""
	 *   write          export_parquet raised NO ERROR and PUT to
	 *                  /u%3Ap%40pgc-bucket/ui.parquet -- a bucket the caller
	 *                  never named
	 *
	 * So this is a wrong-reason defect and not an SSRF: nothing here splits the
	 * authority at '@', and the userinfo never becomes basic auth or moves the
	 * host. The write row is why it is worth refusing rather than documenting --
	 * acceptance there sends bytes somewhere nobody asked for.
	 *
	 * BEFORE THE ENDPOINT IS RESOLVED, deliberately. Placed after it, the refusal
	 * would be unreachable whenever no endpoint is configured, because the s3
	 * branch demands one first (28000) -- and the arms for this in
	 * test/objstore_userinfo.sh would then need an object-store fixture to say
	 * anything at all.
	 */
	if (memchr(bucket, '@', slash - bucket) != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: userinfo in \"%s\" is not supported", h->url)));

	/*
	 * An empty endpoint or region from the config is no value (#2407 S1): a REST
	 * catalog can vend "s3.region": "", and the derivation already falls back to
	 * the environment for it, so the signature must too, or the host and the
	 * scope name different regions.
	 */
	if (cfg != NULL && cfg->endpoint != NULL && cfg->endpoint[0] != '\0')
	{
		ep = cfg->endpoint;
		epsrc = cfg->vended ? "the catalog's vended \"s3.endpoint\""
			: "the server's \"endpoint\" option";
	}
	else
	{
		ep = os_env_ctl("AWS_ENDPOINT_URL", getenv("AWS_ENDPOINT_URL"));
		epsrc = "AWS_ENDPOINT_URL in the server environment";
		if (ep == NULL || ep[0] == '\0')
		{
			/* GCS has a well-known interop endpoint; S3 requires an explicit
			 * one, since there is no single default S3 authority (#621). */
			epsrc = "the default endpoint";
			if (isGs)
				ep = "https://storage.googleapis.com";
			else
				ep = os_derive_s3_endpoint(cfg, h->url, &derived);
		}
	}
	/*
	 * Userinfo in the ENDPOINT, which #997 left (#995). The bucket guard above
	 * cannot see it: the userinfo is in the endpoint the operator configured,
	 * not in the s3:// URL the caller wrote.
	 *
	 * HERE, AND NOT AT THE AUTHORITY PARSE BELOW. Placed there it sits behind the
	 * region demand, so an endpoint carrying userinfo with no region configured
	 * reports the region instead -- and an arm for it would need a region set for
	 * no reason connected to what it tests. MEASURED: all five endpoint arms in
	 * test/objstore_userinfo.sh returned "requires a region option" until this
	 * moved. That is the same reasoning the bucket guard carries for sitting
	 * before the endpoint is resolved at all, and the trap #995 named.
	 *
	 * The scheme is not yet checked here, so the scan is the whole endpoint
	 * rather than its authority. An '@' cannot occur in "http://" or "https://",
	 * and one in a PATH is still a malformed endpoint, so the wider scan refuses
	 * the same set and costs nothing.
	 *
	 * TWO SHAPES, AND ONLY ONE WAS EVER CAUGHT -- measured on the parse itself:
	 *
	 *   http://u:p@host:30829   -> host "u",          port 0       <- refused
	 *   http://user@host:30829  -> host "user@host",  port 30829   <- port VALID
	 *
	 * The first has a colon INSIDE the userinfo, so the authority split lands
	 * there and the port becomes atoi("p@host:30829") = 0. The second has no such
	 * colon, the real port survives, and the invalid-port refusal never fires at
	 * all. #995 measured the first and concluded "refused as invalid host or
	 * port" -- true of that shape, not of the code.
	 *
	 * The second shape is why this is a guard and not a message change. Its
	 * refusal came from the allow-list, naming the host it could not match, and
	 * the hint then told the operator:
	 *
	 *     ALTER SYSTEM SET pgcolumnar.objstore_allowed_endpoints = 'user@host'
	 *
	 * A diagnostic that invites widening a security boundary to accommodate a
	 * parse bug is worse than a wrong error code.
	 *
	 * The message names the ENDPOINT rather than `url`, because that is the
	 * string carrying the userinfo.
	 */
	/*
	 * Name the endpoint's source, never the endpoint: AWS_ENDPOINT_URL and a
	 * vended endpoint come from places a role that is not a superuser cannot
	 * read, and the userinfo is a password (#2424).
	 */
	if (strchr(ep, '@') != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: the object-store endpoint from %s carries "
						"userinfo, which is not supported", epsrc),
				 errhint("Remove the user:password@ from the endpoint and supply "
						 "credentials through AWS_ACCESS_KEY_ID and "
						 "AWS_SECRET_ACCESS_KEY.")));

	if (pg_strncasecmp(ep, "https://", 8) == 0)
	{
#ifdef HAVE_OBJSTORE_OPENSSL
		h->tls = true;
#else
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("columnar: AWS_ENDPOINT_URL is https, but this "
						"object-store module was built without OpenSSL"),
				 errhint("Rebuild the module with OpenSSL available, or use "
						 "an explicitly configured http endpoint.")));
#endif
	}
	else if (pg_strncasecmp(ep, "http://", 7) != 0)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: AWS_ENDPOINT_URL must be an http:// or "
						"https:// URL")));

	/*
	 * The endpoint's port, read by the one parser (#2412) and refused here,
	 * before the region and the credentials are resolved, so a bad port is
	 * named whatever else is missing. The message names the endpoint's source
	 * and not its value, as #2410's refusals do.
	 */
	ephost = ep + (h->tls ? 8 : 7);
	epport = PgColumnarAuthorityPort(ephost, h->tls ? 443 : 80, &ephostlen);
	if (epport < 0)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: %s has an invalid port", epsrc),
				 errdetail("A port is a decimal number from 1 to 65535, and only "
						   "a \"/\" may follow it.")));

	if (cfg != NULL && cfg->region != NULL && cfg->region[0] != '\0')
		region = cfg->region;
	else
	{
		region = os_env_ctl("AWS_REGION", getenv("AWS_REGION"));
		if (region == NULL || region[0] == '\0')
			region = os_env_ctl("AWS_DEFAULT_REGION", getenv("AWS_DEFAULT_REGION"));
		if (region == NULL || region[0] == '\0')
		{
			/* GCS interop accepts "auto"; S3 needs a real region for the
			 * signature scope (#621). */
			if (isGs)
				region = "auto";
			else
				ereport(ERROR,
						(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
						 errmsg("columnar: reading \"%s\" requires a region option "
								"on the server, or AWS_REGION in the server "
								"environment", h->url)));
		}
	}

	addr = GetConfigOption("pgcolumnar.objstore_s3_addressing", true, false);
	virtualHost = (addr != NULL && pg_strcasecmp(addr, "virtual") == 0);

	/*
	 * A bucket with a dot under virtual-host addressing on a DERIVED endpoint
	 * (#2123): "my.bucket.s3.us-east-1.amazonaws.com" is not covered by AWS's
	 * *.s3.<region>.amazonaws.com certificate, so the read would fail TLS
	 * verification with a reason that names no bucket. The SDKs switch to path
	 * style quietly; this refuses and says so instead. A configured endpoint is
	 * left alone: the operator chose that host and its certificate.
	 *
	 * BEFORE THE SWITCH TO TopMemoryContext below (#2407 N1): raised after it,
	 * every refusal left the bucket name and the host there for good, about
	 * 100 bytes per statement.
	 */
	if (virtualHost && derived && memchr(bucket, '.', slash - bucket) != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: bucket \"%s\" has a dot, which virtual-host "
						"addressing on a derived endpoint cannot verify over TLS",
						pnstrdup(bucket, slash - bucket)),
				 errhint("SET pgcolumnar.objstore_s3_addressing = 'path' to read "
						 "this bucket.")));

	/*
	 * Web identity (#2123), resolved BEFORE the switch to TopMemoryContext, so
	 * a refusal leaves nothing there. The order, after a mapping's own keys: a
	 * mapping's role_arn, then the environment's static keys, then the
	 * environment's web identity. allow_ambient is checked here, on every
	 * resolve, before the credential cache is looked at.
	 */
	if (!isGs && !(cfg != NULL && cfg->akid != NULL))
	{
		if (cfg != NULL && cfg->role_arn != NULL && !ambientOk)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
					 errmsg("columnar: no credentials for \"%s\"", h->url),
					 errdetail("The user mapping's role_arn assumes a role with "
							   "the server's web identity, which this mapping "
							   "may not use."),
					 errhint("A superuser can set credentials_required 'false' "
							 "on the mapping to permit it.")));
		if (cfg != NULL && cfg->role_arn != NULL)
			role = cfg->role_arn;
		else if (ambientOk && !os_env_set("AWS_ACCESS_KEY_ID") &&
				 os_env_set("AWS_WEB_IDENTITY_TOKEN_FILE") &&
				 os_env_set("AWS_ROLE_ARN"))
			role = os_env_ctl("AWS_ROLE_ARN", getenv("AWS_ROLE_ARN"));
		if (role != NULL)
		{
			if (!os_env_set("AWS_WEB_IDENTITY_TOKEN_FILE"))
				ereport(ERROR,
						(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
						 errmsg("columnar: reading \"%s\" with role_arn requires "
								"AWS_WEB_IDENTITY_TOKEN_FILE in the server "
								"environment", h->url)));
			webid = os_web_identity_credentials(role, region, h->url);
		}
	}

	oldcxt = MemoryContextSwitchTo(TopMemoryContext);
	if (cfg != NULL && cfg->akid != NULL)
	{
		/* the mapping's credential triple; the validator required the pair */
		h->credsrc = cfg->vended ? OS_CRED_VENDED : OS_CRED_MAPPING;
		h->akid = pstrdup(cfg->akid);
		h->secret = pstrdup(cfg->secret);
		h->token = (cfg->token != NULL && cfg->token[0] != '\0')
			? pstrdup(cfg->token) : NULL;
	}
	else if (webid != NULL)
	{
		h->credsrc = OS_CRED_WEBID;
		h->akid = pstrdup(webid->akid);
		h->secret = pstrdup(webid->secret);
		h->token = pstrdup(webid->token);
		h->webidRole = pstrdup(role);
		h->webidExpires = webid->expires;
		/* born inside the margin: a renewal now would get the same answer */
		h->webidRetryAt = webid->expires - (int64) time(NULL) <= OS_WEBID_MARGIN_SECS
			? os_mono_secs() + OS_WEBID_RETRY_SECS : 0;
	}
	else if (ambientOk)
	{
		h->credsrc = OS_CRED_ENV;
		h->akid = pstrdup(os_require_env("AWS_ACCESS_KEY_ID", h->url));
		h->secret = pstrdup(os_require_env("AWS_SECRET_ACCESS_KEY", h->url));
		token = os_env_ctl("AWS_SESSION_TOKEN", getenv("AWS_SESSION_TOKEN"));
		h->token = (token != NULL && token[0] != '\0') ? pstrdup(token) : NULL;
	}
	else
	{
		MemoryContextSwitchTo(oldcxt);
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
				 errmsg("columnar: no credentials for \"%s\"", h->url),
				 errdetail("No user mapping for this server carries "
						   "access_key_id and secret_access_key for the "
						   "current role."),
				 errhint("Create a user mapping with credentials, or have a "
						 "superuser set credentials_required 'false' on the "
						 "mapping to permit the server environment's ambient "
						 "identity.")));
	}
	h->region = pstrdup(region);

	/* endpoint authority, its port parsed above */
	authhost = pnstrdup(ephost, ephostlen);
	h->port = epport;

	/*
	 * Addressing style (#621). Path-style (the default, byte-identical to
	 * before) sends every request to the endpoint authority with the bucket as
	 * the first path segment. Virtual-host addressing puts the bucket in the
	 * host (bucket.s3.region.amazonaws.com) and the key alone in the path, which
	 * is what AWS now prefers and what the cert is verified against. The
	 * endpoint allow-list still authorizes the endpoint authority, so auth_host
	 * carries it under virtual-host.
	 */

	initStringInfo(&path);
	appendStringInfoChar(&path, '/');
	if (virtualHost)
	{
		char	   *bname = pnstrdup(bucket, slash - bucket);

		h->host = psprintf("%s.%s", bname, authhost);
		h->auth_host = authhost;
		os_uriencode_path(&path, slash + 1);	/* the key alone */
	}
	else
	{
		h->host = authhost;
		h->auth_host = NULL;
		os_uriencode_path(&path, bucket);	/* bucket/key together; '/' passes */
	}
	h->abspath = path.data;
	MemoryContextSwitchTo(oldcxt);

	h->sign = true;
}

static PgColumnarObjHandle *
objstore_open(const char *url, const PgColumnarObjStoreConfig *cfg, int64 *len)
{
	PgColumnarObjHandle *h;
	OsResponse	resp;
	bool		isS3 = (pg_strncasecmp(url, "s3://", 5) == 0 ||
						pg_strncasecmp(url, "gs://", 5) == 0);	/* #621: GCS interop */
	MemoryContext oldcxt;

	if (!os_callback_registered)
	{
		RegisterResourceReleaseCallback(os_resource_release, NULL);
		os_callback_registered = true;
	}

	/*
	 * The handle and its buffers live in TopMemoryContext and are freed
	 * explicitly (close, or the release callback on abort): the per-scan
	 * context this open runs in dies during an abort BEFORE the callback
	 * walks the list, and a handle in that context would be freed memory by
	 * the time the callback closes its socket.
	 */
	oldcxt = MemoryContextSwitchTo(TopMemoryContext);
	h = (PgColumnarObjHandle *) palloc0(sizeof(PgColumnarObjHandle));
	h->fd = -1;
	h->url = pstrdup(url);
	h->rb = (uint8 *) palloc(OS_RBUF);
	h->owner = CurrentResourceOwner;
	MemoryContextSwitchTo(oldcxt);
	dlist_push_head(&os_open_handles, &h->node);

	if (isS3)
		os_resolve_s3(h, url, cfg);
	else
	{
		bool		isHttps = (pg_strncasecmp(url, "https://", 8) == 0);
		const char *authority = url + (isHttps ? 8 : 7);
		const char *slash = strchr(authority, '/');
		size_t		hostlen;

		if (slash == NULL || slash == authority)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("columnar: \"%s\" has no object path", url)));
		if (memchr(authority, '@', slash - authority) != NULL)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("columnar: userinfo in \"%s\" is not supported", url)));

		oldcxt = MemoryContextSwitchTo(TopMemoryContext);
		h->abspath = pstrdup(slash);
		h->port = PgColumnarAuthorityPort(authority, isHttps ? 443 : 80, &hostlen);
		h->host = pnstrdup(authority, hostlen);
		MemoryContextSwitchTo(oldcxt);
		h->tls = isHttps;
	}

	if (h->port < 0)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: \"%s\" has an invalid port", url),
				 errdetail("A port is a decimal number from 1 to 65535, and only "
						   "a \"/\" may follow it.")));
	if (h->host == NULL || h->host[0] == '\0')
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: \"%s\" has an invalid host", url)));

	os_request(h, "HEAD", 0, 0, &resp);
	if (resp.status == 403)
		os_reject_403(h, &resp, false);
	if (resp.status == 404)
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_FILE),
				 errmsg("columnar: \"%s\" does not exist (HTTP 404)", url)));
	if (resp.status != 200)
		ereport(ERROR,
				(errcode(ERRCODE_PROTOCOL_VIOLATION),
				 errmsg("columnar: unexpected HTTP status %d for \"%s\"",
						resp.status, url)));
	if (resp.content_length < 0)
		ereport(ERROR,
				(errcode(ERRCODE_PROTOCOL_VIOLATION),
				 errmsg("columnar: \"%s\" reported no length", url)));
	/* HEAD carries no body, whatever its headers say about one. */
	if (resp.conn_close)
		os_disconnect(h);
	else
		h->served++;

	h->len = resp.content_length;
	*len = h->len;

	/*
	 * pgcolumnar.objstore_pin_reads = off leaves the read unpinned (#1866),
	 * for a server whose ETag changes from one request to the next.
	 */
	{
		const char *pin = GetConfigOption("pgcolumnar.objstore_pin_reads",
										  true, false);

		if (pin != NULL && strcmp(pin, "off") == 0)
			return h;
	}

	/*
	 * If-Match compares strongly (RFC 9110 13.1.1), so a weak ETag would make
	 * every ranged GET fail. Such a server's reads stay unpinned.
	 */
	if (strncmp(resp.etag, "W/", 2) != 0)
		strlcpy(h->pin_etag, resp.etag, sizeof(h->pin_etag));

	/*
	 * A versioned store names the version (#1867): ask for it on every ranged
	 * GET, so an overwrite mid-read leaves this read on the version it
	 * opened. "null" is the id S3 gives an object written while versioning
	 * was off; that version is overwritten in place, so it pins nothing that
	 * If-Match does not.
	 */
	if (resp.version_id[0] != '\0' && strcmp(resp.version_id, "null") != 0)
	{
		char	   *enc = os_uriencode_query(resp.version_id);

		h->pin_query = MemoryContextAlloc(TopMemoryContext,
										  strlen(enc) + sizeof("versionId="));
		sprintf(h->pin_query, "versionId=%s", enc);
		pfree(enc);
	}

	/*
	 * One statement reads one version of a URL (#1894). The first read
	 * keeps its pin for the statement. A later read asks for the version the
	 * first one read, when the store named one. Otherwise it must see the
	 * same ETag and length, or the object changed between the two reads.
	 */
	{
		char	   *key = os_stmt_pin_key(h);
		OsStmtPin  *p = os_stmt_pin_find(key);

		if (p == NULL)
		{
			p = os_stmt_pin_add(key);
			p->len = h->len;
			strlcpy(p->etag, h->pin_etag, sizeof(p->etag));
			if (h->pin_query)
				p->query = MemoryContextStrdup(os_stmt_pin_cxt, h->pin_query);
		}
		else if (p->query != NULL)
		{
			if (h->pin_query)
				pfree(h->pin_query);
			h->pin_query = MemoryContextStrdup(TopMemoryContext, p->query);
			strlcpy(h->pin_etag, p->etag, sizeof(h->pin_etag));
			h->len = p->len;
			*len = h->len;
		}
		else if (p->len != h->len ||
				 (p->etag[0] != '\0' && strcmp(p->etag, h->pin_etag) != 0))
			ereport(ERROR,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("columnar: \"%s\" changed while it was being read", url),
					 errdetail("An earlier read of the object in this statement "
							   "saw ETag %s and %lld bytes; this read sees ETag %s "
							   "and %lld bytes.",
							   p->etag[0] ? p->etag : "(none)", (long long) p->len,
							   h->pin_etag[0] ? h->pin_etag : "(none)",
							   (long long) h->len),
					 errhint("Run the statement again to read the new version.")));
		pfree(key);
	}
	return h;
}

static void
objstore_read(PgColumnarObjHandle *h, int64 off, void *buf, size_t n)
{
	OsResponse	resp;

	Assert(h != NULL && n > 0);

	os_request(h, "GET", off, (int64) n, &resp);

	if (resp.status == 200)
	{
		/*
		 * The server ignored the Range header. Refuse rather than read: the
		 * caller asked for n bytes and a whole-object body silently desyncs
		 * every later read on this connection.
		 */
		os_disconnect(h);
		ereport(ERROR,
				(errcode(ERRCODE_PROTOCOL_VIOLATION),
				 errmsg("columnar: \"%s\" ignored a Range request", h->url),
				 errdetail("The server answered 200 with the whole object "
						   "instead of 206 with the requested bytes.")));
	}
	/*
	 * A GET that names a version needs s3:GetObjectVersion, and a policy that
	 * grants only s3:GetObject answers it 403. Drop the version for the rest
	 * of this read and ask again: If-Match still pins it, as before #1867. A
	 * 403 for any other reason comes back on the retry and is reported then.
	 */
	if (resp.status == 403 && h->pin_query != NULL)
	{
		os_disconnect(h);
		pfree(h->pin_query);
		h->pin_query = NULL;
		ereport(DEBUG1,
				(errmsg_internal("columnar: \"%s\" refused a GET that names a version (HTTP 403); "
								 "reading without the version", h->url)));
		objstore_read(h, off, buf, n);
		return;
	}
	if (resp.status == 403)
		os_reject_403(h, &resp, true);
	if (resp.status == 404)
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_FILE),
				 errmsg("columnar: \"%s\" does not exist (HTTP 404)", h->url)));
	if (resp.status == 412 && h->pin_etag[0] != '\0')
	{
		/* The body is the server's, not ours; drop the connection with it. */
		os_disconnect(h);
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("columnar: \"%s\" changed while it was being read", h->url),
				 errdetail("The object no longer has ETag %s, which it had when "
						   "the read began, so the server refused the rest of "
						   "the read (HTTP 412).", h->pin_etag),
				 errhint("Run the statement again to read the new version.")));
	}
	/*
	 * The read asks only for bytes inside the length the HEAD gave. A 416
	 * says the object no longer has them: it shrank under the read.
	 */
	if (resp.status == 416 && off + (int64) n <= h->len)
	{
		os_disconnect(h);
		if (resp.range_total >= 0)
			ereport(ERROR,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("columnar: \"%s\" changed while it was being read", h->url),
					 errdetail("The object is now %lld bytes long; it was %lld bytes "
							   "when the read began (HTTP 416 Content-Range).",
							   (long long) resp.range_total, (long long) h->len),
					 errhint("Run the statement again to read the new version.")));
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("columnar: \"%s\" changed while it was being read", h->url),
				 errdetail("The server has no bytes %lld-%lld, which were inside the "
						   "%lld bytes the object had when the read began (HTTP 416).",
						   (long long) off, (long long) (off + (int64) n - 1),
						   (long long) h->len),
				 errhint("Run the statement again to read the new version.")));
	}
	if (resp.status != 206)
		ereport(ERROR,
				(errcode(ERRCODE_PROTOCOL_VIOLATION),
				 errmsg("columnar: unexpected HTTP status %d for \"%s\"",
						resp.status, h->url)));

	/*
	 * The 206 states the object's whole length (#1867). A length other than
	 * the HEAD's means another writer replaced the object, even on a server
	 * with no ETag to pin: refuse the rest of the read.
	 */
	if (resp.range_total >= 0 && resp.range_total != h->len)
	{
		os_disconnect(h);
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("columnar: \"%s\" changed while it was being read", h->url),
				 errdetail("The object is now %lld bytes long; it was %lld bytes "
						   "when the read began (HTTP 206 Content-Range).",
						   (long long) resp.range_total, (long long) h->len),
				 errhint("Run the statement again to read the new version.")));
	}

	os_read_body(h, &resp, (uint8 *) buf, (int64) n);

	if (resp.conn_close)
		os_disconnect(h);
	else
		h->served++;
}

static void
objstore_close(PgColumnarObjHandle *h)
{
	if (h != NULL)
		os_free_handle(h);
}

/* ------------------------------------------------------------- write side */

/* One staged part is 8 MiB, comfortably above S3's 5 MiB non-final minimum.
 * A dev GUC lowers it so a small fixture exercises the multipart path without
 * generating tens of MiB (the same shape as pgcolumnar.sink_fail_after). */
#define OS_PART_SIZE_DEFAULT	(8 * 1024 * 1024)

static int
os_part_size(void)
{
	const char *v =
		GetConfigOption("pgcolumnar.objstore_part_size", true, false);
	int			n = (v != NULL && v[0] != '\0') ? atoi(v) : 0;

	return n > 0 ? n : OS_PART_SIZE_DEFAULT;
}

struct PgColumnarObjSink
{
	PgColumnarObjHandle *h;		/* the resolved connection + credentials */
	StringInfoData buf;			/* bytes not yet flushed as a part */
	char	   *uploadId;		/* NULL until a multipart upload begins */
	bool		createSent;		/* POST ?uploads was sent (#1810) */
	PgColumnarObjStoreConfig *cfg;	/* a copy of create's cfg, or NULL */
	StringInfoData completeXml; /* <Part> list built as parts complete */
	int			partNo;			/* next part number (1-based) */
	int			partSize;		/* frozen at create from the GUC */
	int64		total;			/* bytes handed to sink_write */
};

static PgColumnarObjHandle *os_write_handle_as(const char *url, const char *name,
											   const PgColumnarObjStoreConfig *cfg);

/*
 * Resolve a write target into a connection handle exactly as the read path
 * does (endpoint, credentials, path-style key, allow-list and link-local
 * enforced at connect), minus the HEAD. Shares os_resolve_s3 for s3:// and
 * the plain authority parse for http(s)://.
 */
static PgColumnarObjHandle *
os_write_handle(const char *url, const PgColumnarObjStoreConfig *cfg)
{
	return os_write_handle_as(url, url, cfg);
}

/*
 * os_write_handle, resolved from `url` and named `name` in every message. A
 * bucket-level request (a LIST, the endpoint check) resolves from a dummy key
 * in the bucket and names the URL the caller gave, so no error, from the
 * resolve or from any later request, names "s3://bucket/_" (#1781, #1869).
 * h->url is read only by messages: signing, host and path come from `url`.
 */
static PgColumnarObjHandle *
os_write_handle_as(const char *url, const char *name,
				   const PgColumnarObjStoreConfig *cfg)
{
	PgColumnarObjHandle *h;
	bool		isS3 = (pg_strncasecmp(url, "s3://", 5) == 0 ||
						pg_strncasecmp(url, "gs://", 5) == 0);	/* #621: GCS interop */
	MemoryContext oldcxt;

	if (!os_callback_registered)
	{
		RegisterResourceReleaseCallback(os_resource_release, NULL);
		os_callback_registered = true;
	}

	oldcxt = MemoryContextSwitchTo(TopMemoryContext);
	h = (PgColumnarObjHandle *) palloc0(sizeof(PgColumnarObjHandle));
	h->fd = -1;
	h->url = pstrdup(name);
	h->rb = (uint8 *) palloc(OS_RBUF);
	h->owner = CurrentResourceOwner;
	MemoryContextSwitchTo(oldcxt);
	dlist_push_head(&os_open_handles, &h->node);

	if (isS3)
		os_resolve_s3(h, url, cfg);
	else
	{
		bool		isHttps = (pg_strncasecmp(url, "https://", 8) == 0);
		const char *authority = url + (isHttps ? 8 : 7);
		const char *slash = strchr(authority, '/');
		size_t		hostlen;

		if (slash == NULL || slash == authority)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("columnar: \"%s\" has no object path", url)));

		/*
		 * Same userinfo refusal as os_open and http_request (#706). Without
		 * it a `user@host` write target parsed with the '@' embedded in the
		 * host (or, with `user:pass@`, split at the userinfo colon into a
		 * garbage port). Both shapes still failed closed downstream -- the
		 * allow-list cannot match an '@'-carrying host, and port 0 is
		 * refused -- but by accident and with the wrong diagnostic, and the
		 * userinfo bytes rode along in the handle's url.
		 */
		if (memchr(authority, '@', slash - authority) != NULL)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("columnar: userinfo in \"%s\" is not supported", url)));

		oldcxt = MemoryContextSwitchTo(TopMemoryContext);
		h->abspath = pstrdup(slash);
		h->port = PgColumnarAuthorityPort(authority, isHttps ? 443 : 80, &hostlen);
		h->host = pnstrdup(authority, hostlen);
		MemoryContextSwitchTo(oldcxt);
		h->tls = isHttps;
	}
	if (h->port < 0)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: \"%s\" has an invalid port", url),
				 errdetail("A port is a decimal number from 1 to 65535, and only "
						   "a \"/\" may follow it.")));
	if (h->host == NULL || h->host[0] == '\0')
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: \"%s\" has an invalid host", url)));
	return h;
}

/*
 * Sign a write request. Unlike the read signer this carries a canonical QUERY
 * string (multipart uses ?uploads, ?partNumber=&uploadId=, ?uploadId=) and a
 * REAL payload hash (the SHA-256 of the body), both of which SigV4 folds into
 * the canonical request. Caller passes the already-canonicalized query (sorted,
 * UriEncoded) and the payload hash hex.
 */
static void
os_sign_write(PgColumnarObjHandle *h, const char *method, const char *canonPath,
			  const char *canonQuery, const char *payloadHex, StringInfo headers)
{
	char		amzdate[20];
	char		datestamp[9];
	pg_time_t	now = (pg_time_t) time(NULL);
	StringInfoData creq;
	StringInfoData sts;
	StringInfoData signedlist;
	uint8		digest[PG_SHA256_DIGEST_LENGTH];
	char		hexdigest[PG_SHA256_DIGEST_LENGTH * 2 + 1];
	char		signature[PG_SHA256_DIGEST_LENGTH * 2 + 1];

	os_webid_renew(h);
	os_reject_sign_ctl(h);
	pg_strftime(amzdate, sizeof(amzdate), "%Y%m%dT%H%M%SZ", pg_gmtime(&now));
	memcpy(datestamp, amzdate, 8);
	datestamp[8] = '\0';

	if (strcmp(h->sigDate, datestamp) != 0)
	{
		StringInfoData seed;
		uint8		k[PG_SHA256_DIGEST_LENGTH];

		initStringInfo(&seed);
		appendStringInfo(&seed, "AWS4%s", h->secret);
		os_hmac256((uint8 *) seed.data, seed.len, (uint8 *) datestamp, 8, k);
		os_hmac256(k, sizeof(k), (uint8 *) h->region, strlen(h->region), k);
		os_hmac256(k, sizeof(k), (uint8 *) "s3", 2, k);
		os_hmac256(k, sizeof(k), (uint8 *) "aws4_request", 12, k);
		memcpy(h->sigKey, k, sizeof(k));
		strlcpy(h->sigDate, datestamp, sizeof(h->sigDate));
		pfree(seed.data);
	}

	initStringInfo(&signedlist);
	appendStringInfoString(&signedlist,
						   "host;x-amz-content-sha256;x-amz-date");
	if (h->token != NULL)
		appendStringInfoString(&signedlist, ";x-amz-security-token");

	initStringInfo(&creq);
	appendStringInfo(&creq, "%s\n%s\n%s\n", method, canonPath, canonQuery);
	appendStringInfo(&creq, "host:%s:%d\n", h->host, h->port);
	appendStringInfo(&creq, "x-amz-content-sha256:%s\n", payloadHex);
	appendStringInfo(&creq, "x-amz-date:%s\n", amzdate);
	if (h->token != NULL)
		appendStringInfo(&creq, "x-amz-security-token:%s\n", h->token);
	appendStringInfo(&creq, "\n%s\n%s", signedlist.data, payloadHex);

	os_sha256((uint8 *) creq.data, creq.len, digest);
	os_hex(digest, sizeof(digest), hexdigest);

	initStringInfo(&sts);
	appendStringInfo(&sts, "AWS4-HMAC-SHA256\n%s\n%s/%s/s3/aws4_request\n%s",
					 amzdate, datestamp, h->region, hexdigest);
	os_hmac256(h->sigKey, sizeof(h->sigKey),
			   (uint8 *) sts.data, sts.len, digest);
	os_hex(digest, sizeof(digest), signature);

	appendStringInfo(headers, "x-amz-content-sha256: %s\r\n", payloadHex);
	appendStringInfo(headers, "x-amz-date: %s\r\n", amzdate);
	if (h->token != NULL)
		appendStringInfo(headers, "x-amz-security-token: %s\r\n", h->token);
	appendStringInfo(headers,
					 "Authorization: AWS4-HMAC-SHA256 Credential=%s/%s/%s/s3/aws4_request, "
					 "SignedHeaders=%s, Signature=%s\r\n",
					 h->akid, datestamp, h->region, signedlist.data, signature);
	pfree(creq.data);
	pfree(sts.data);
	pfree(signedlist.data);
}

/*
 * Did the server answer a request we failed to finish sending (#1796 D)? A
 * store may refuse a PUT from its headers alone, answer 403 or 404, and close
 * with the body unread. A body larger than the socket buffers then fails to
 * send (EPIPE or ECONNRESET) although the answer has arrived, and treating the
 * failed send as no response lost the status. The answer is already in the
 * receive queue when the send fails, so this only peeks, never waits: an empty
 * queue keeps the stale keep-alive handling as it was. The store closes the
 * connection it answered early, so a later request on this handle fails its
 * send and takes the one reconnect a stale keep-alive takes.
 *
 * Plain sockets only. On TLS a failed SSL_write leaves the session unusable
 * for SSL_read. A body large enough to fail its send is above
 * OS_EXPECT_MIN_BODY, so a TLS store gets the chance to answer the headers
 * before the body goes out (Expect: 100-continue, #1902), and only a store
 * that ignores Expect and refuses after the wait still reads as no response.
 */
static bool
os_answered_early(PgColumnarObjHandle *h)
{
	char		c;

	if (h->rb_len > h->rb_off)
		return true;
	if (h->tls || h->fd < 0)
		return false;
	return recv(h->fd, &c, 1, MSG_PEEK | MSG_DONTWAIT) > 0;
}

/*
 * Wait up to `ms` for the store to start answering the headers of a request
 * sent with Expect: 100-continue (#1902), without sending its body. True when
 * response bytes are staged in h->rb for os_read_head; false when nothing came
 * in time (*timedOut set), or the connection ended first, which ends the wait
 * at once (*timedOut left false). Over TLS the socket can turn readable with
 * a record that holds no application data (a TLS 1.3 session ticket), so
 * readiness alone is not an answer: only bytes that SSL_read returns are. Interrupts are serviced, since nothing has
 * been committed yet.
 */
static bool
os_await_answer(PgColumnarObjHandle *h, int ms, bool *timedOut)
{
	TimestampTz until = TimestampTzPlusMilliseconds(GetCurrentTimestamp(), ms);

	if (h->rb_off == h->rb_len)
		h->rb_off = h->rb_len = 0;
	for (;;)
	{
		long		left;
		int			rc;

		if (h->rb_len > h->rb_off)
			return true;
#ifdef HAVE_OBJSTORE_OPENSSL
		if (h->tls)
		{
			int			got;
			int			serr;

			ERR_clear_error();
			got = SSL_read(h->ssl, h->rb + h->rb_len, OS_RBUF - h->rb_len);
			if (got > 0)
			{
				h->rb_len += got;
				return true;
			}
			serr = SSL_get_error(h->ssl, got);
			if (serr != SSL_ERROR_WANT_READ && serr != SSL_ERROR_WANT_WRITE &&
				!(serr == SSL_ERROR_SYSCALL && errno == EINTR))
				return false;
		}
		else
#endif
		{
			ssize_t		got = recv(h->fd, h->rb + h->rb_len,
								   OS_RBUF - h->rb_len, MSG_DONTWAIT);

			if (got > 0)
			{
				h->rb_len += (int) got;
				return true;
			}
			if (got == 0 ||
				(errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR))
				return false;
		}

		left = TimestampDifferenceMilliseconds(GetCurrentTimestamp(), until);
		if (left <= 0)
		{
			*timedOut = true;
			return false;
		}
		rc = WaitLatchOrSocket(MyLatch,
							   WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH |
							   WL_SOCKET_READABLE,
							   h->fd, left, PG_WAIT_EXTENSION);
		if (rc & WL_LATCH_SET)
			ResetLatch(MyLatch);
		CHECK_FOR_INTERRUPTS();
	}
}

/*
 * True when a reply has no body whatever its headers say: a 1xx, 204 or 304
 * (RFC 9112 section 6.3).
 */
static bool
os_reply_bodiless(const OsResponse *resp)
{
	return (resp->status >= 100 && resp->status < 200) ||
		resp->status == 204 || resp->status == 304;
}

/*
 * True when a reply's body ends where the server closes the connection: it
 * has a body but neither a Content-Length nor chunked framing (RFC 9112
 * section 6.3).
 */
static bool
os_reply_until_close(const OsResponse *resp)
{
	return !os_reply_bodiless(resp) && !resp->chunked &&
		resp->content_length < 0;
}

/*
 * One write request (PUT/POST/DELETE), signed when the handle is an S3 one,
 * with an optional body and a single reconnect on a stale keep-alive.
 * `rawQuery` is the query as it goes on the wire AND the canonical query the
 * signature covers: the caller builds it with keys already sorted (partNumber
 * < uploadId; single-key queries are trivially sorted) and any UploadId value
 * already percent-encoded through os_uriencode_query, so wire and canonical
 * are byte-identical. The response body, if any, is captured into *outBody
 * (palloc'd) for the caller.
 */
#define OS_WRITE_MAX_REPLY	(1024 * 1024)

static void
os_write_request(PgColumnarObjHandle *h, const char *method, const char *rawQuery,
				 const uint8 *body, int64 bodylen, OsResponse *resp,
				 char **outBody)
{
	uint8		phash[PG_SHA256_DIGEST_LENGTH];
	char		payloadHex[PG_SHA256_DIGEST_LENGTH * 2 + 1];
	int			attempt;
	bool		held = false;
	bool		expect = (bodylen > OS_EXPECT_MIN_BODY && !h->expectIgnored);

	os_sha256(body, (size_t) bodylen, phash);
	os_hex(phash, sizeof(phash), payloadHex);

	for (attempt = 0;; attempt++)
	{
		StringInfoData req;
		bool		fresh;
		bool		sent;
		bool		early;
		bool		answered = false;
		bool		early2xx = false;
		bool		timedOut = false;

		if (h->fd < 0)
			os_connect(h);
		fresh = (attempt == 0 && h->served == 0);

		initStringInfo(&req);
		appendStringInfo(&req, "%s %s%s%s HTTP/1.1\r\nHost: %s:%d\r\n",
						 method, h->abspath, rawQuery[0] ? os_query_sep(h) : "", rawQuery,
						 h->host, h->port);
		appendStringInfo(&req, "Content-Length: %lld\r\n", (long long) bodylen);

		/*
		 * Sign only an S3 handle, as os_request does (#1779). An http(s)://
		 * target has no region or credentials, so signing it read a NULL
		 * region and crashed the backend; its write goes unsigned, like its
		 * read.
		 */
		if (h->sign)
			os_sign_write(h, method, h->abspath, rawQuery, payloadHex, &req);
		if (expect)
			appendStringInfoString(&req, "Expect: 100-continue\r\n");
		appendStringInfoString(&req, "User-Agent: pgcolumnar-objstore/1\r\n\r\n");

		sent = os_send_all(h, req.data, req.len);

		/*
		 * With Expect, the store may answer the headers before the body is
		 * sent (#1902). 100 Continue, or no answer within the wait (a store
		 * that ignores Expect), sends the body; so does a connection that
		 * ended, whose body send then fails and takes the stale keep-alive
		 * path as before. A wait that runs out marks the handle, so its later
		 * writes go without Expect and the wait is paid once (#1903 review).
		 * 417 refuses the expectation itself, so the request goes again
		 * without it.
		 *
		 * An answer of 300 or more is the answer to this request, and the
		 * body is never sent. The writes this large (a single PUT, a part)
		 * fail on any answer but 200, which drops the connection the store
		 * may still expect the body on.
		 *
		 * A 2xx before the body (#1903 review) is still the request's one
		 * final answer: HTTP gives a request exactly one, so no second answer
		 * follows the body, and waiting for one would hang. But it cannot
		 * mean the object was written, since none of the body was sent, and
		 * a store that stays on the connection is still reading the body the
		 * Content-Length promised. So the body is sent, and the 2xx stands as
		 * the answer once the whole body has gone. A 2xx that closes the
		 * connection will read no body: the write is not taken as done, and
		 * goes the failed-send way (one retry on a stale keep-alive, else
		 * "failed before a response"). A 2xx whose own body ends at
		 * connection close closes it too (#1880), so it goes the same way.
		 * A 100 Continue read here is not an answer: the body goes, and
		 * os_read_final_head reads the final answer after it. Another 1xx
		 * goes the same way, except 101, which is refused here as it is
		 * everywhere (#2156 review).
		 */
		if (sent && expect)
		{
			if (os_await_answer(h, OS_EXPECT_WAIT_MS, &timedOut))
			{
				/* bytes are staged, so this reads a head or raises */
				(void) os_read_head(h, resp, false);
				os_refuse_switch(h, resp);
				if (resp->status == 417)
				{
					pfree(req.data);
					os_disconnect(h);
					expect = false;
					attempt--;	/* a fresh request, not a stale retry */
					continue;
				}
				else if (resp->status >= 300)
					answered = true;
				else if (resp->status >= 200)
					early2xx = true;
			}
			else if (timedOut)
				h->expectIgnored = true;
		}
		if (early2xx && (resp->conn_close || os_reply_until_close(resp)))
			sent = false;
		else if (sent && !answered && bodylen > 0)
			sent = os_send_all(h, (const char *) body, bodylen);
		early = !sent && !early2xx && os_answered_early(h);
		if (answered || (early2xx && sent))
		{
			pfree(req.data);
			break;
		}
		if (sent || early)
		{
			/*
			 * The store has the whole request and may apply it. From here a
			 * cancel waits for the answer, so the caller learns the outcome
			 * (#1813). The wait stays bounded by the quiet-slice timeout and
			 * any deadline, which os_wait checks with interrupts held.
			 */
			if (sent && h->holdForAnswer && !held)
			{
				HOLD_INTERRUPTS();
				held = true;
			}
			if (os_read_final_head(h, resp))
			{
				pfree(req.data);
				break;
			}
		}
		pfree(req.data);
		os_disconnect(h);

		/*
		 * The store had the whole commit request when the connection closed,
		 * so it may have applied it (#1846). With a cancel or terminate
		 * pending, do not send it again: the retry would let the interrupt
		 * end the statement with no word of the write. Say instead that the
		 * object may be written.
		 */
		if (held)
		{
			bool		interrupted = (QueryCancelPending || ProcDiePending);

			RESUME_INTERRUPTS();
			held = false;
			if (interrupted || fresh || attempt > 0)
				ereport(ERROR,
						(errcode(ERRCODE_CONNECTION_FAILURE),
						 errmsg("columnar: lost the connection to \"%s\" after sending the request that commits the object",
								h->url),
						 errdetail("The store may have written the object at that key.")));
		}
		if (!fresh && attempt == 0)
			continue;			/* stale keep-alive: one reconnect */
		ereport(ERROR,
				(errcode(ERRCODE_CONNECTION_FAILURE),
				 errmsg("columnar: %s to \"%s\" failed before a response",
						method, h->url),
				 os_fail_detail(h)));
	}

	if (resp->status == 403)
		os_reject_403(h, resp, true);

	/*
	 * Read the reply body with the same reader as the listing (#1830). It
	 * handles a Content-Length, chunked framing, and a body that ends when the
	 * server closes the connection, which HTTP/1.1 allows. The old code read
	 * only the first two, so it dropped a close-delimited UploadId and left
	 * the body's bytes on the handle for the next request to read as its
	 * reply. A 1xx, 204 or 304 reply has no body whatever its headers say
	 * (RFC 9112 section 6.3). Garage answers a DELETE with a 204 that has no
	 * Content-Length and keeps the connection open, so reading that reply
	 * until close would wait until Garage drops the idle connection, about
	 * 60 s. A body with a length of 1 MiB or more is an error page nobody
	 * reads, so it is drained.
	 *
	 * Any other reply with neither a length nor chunked framing ends at
	 * connection close (RFC 9112 section 6.3). A store that sends such a
	 * reply and keeps the connection open makes this read wait for the
	 * quiet-slice timeout. A chunked or close-delimited body over 1 MiB
	 * raises os_slurp_body's size error, even on a 200 to
	 * CompleteMultipartUpload, after the store has written the object. A
	 * real S3 reply is far smaller; docs/sql-reference.md states the limit.
	 */
	{
		char	   *b = NULL;
		bool		untilClose = false;

		if (os_reply_bodiless(resp))
			;
		else if (!resp->chunked && resp->content_length >= OS_WRITE_MAX_REPLY)
			os_read_body(h, resp, NULL, 0);		/* drain */
		else if (resp->chunked || resp->content_length != 0)
		{
			untilClose = os_reply_until_close(resp);
			b = os_slurp_body(h, resp, OS_WRITE_MAX_REPLY, NULL);
		}
		if (outBody != NULL)
			*outBody = b;
		else if (b != NULL)
			pfree(b);

		/* a close-delimited body leaves the connection at end of stream */
		if (untilClose)
			resp->conn_close = true;
	}

	if (resp->conn_close)
		os_disconnect(h);
	else
		h->served++;
	if (held)
		RESUME_INTERRUPTS();
}

/*
 * S3 multipart limits (#1857). An upload holds parts 1 to 10000, and AWS S3
 * and GCS refuse a part under 5 MiB unless it is the last. The store checks
 * the part size only when the upload completes, after every part went up.
 */
#define OS_MAX_PARTS		10000
#define OS_MIN_PART_SIZE	(5 * 1024 * 1024)

/* True when `host` is `domain` or a name under it, in any case. */
static bool
os_host_in_domain(const char *host, const char *domain)
{
	size_t		hl = strlen(host);
	size_t		dl = strlen(domain);

	if (hl > 0 && host[hl - 1] == '.')
		hl--;					/* a fully qualified name's trailing dot */
	if (hl == dl)
		return pg_strncasecmp(host, domain, dl) == 0;
	return hl > dl && host[hl - dl - 1] == '.' &&
		pg_strncasecmp(host + hl - dl, domain, dl) == 0;
}

/*
 * True when the write goes to AWS S3, Google Cloud Storage or Cloudflare R2,
 * the stores known to refuse a part under 5 MiB. Other stores are not checked:
 * some accept smaller parts, and the test servers rely on that.
 */
static bool
os_store_needs_part_minimum(const PgColumnarObjHandle *h)
{
	const char *host = h->auth_host != NULL ? h->auth_host : h->host;

	if (!h->sign || host == NULL)
		return false;
	return os_host_in_domain(host, "amazonaws.com") ||
		os_host_in_domain(host, "amazonaws.com.cn") ||
		os_host_in_domain(host, "storage.googleapis.com") ||
		os_host_in_domain(host, "r2.cloudflarestorage.com");
}

/* Upload the buffered bytes as the next multipart part; record its ETag. */
static void
os_flush_part(PgColumnarObjSink *s)
{
	OsResponse	resp;
	char	   *body = NULL;
	char	   *encId;
	char	   *query;
	const char *etag;

	/* refuse part 10001 before sending it; the abort then ends the upload */
	if (s->partNo > OS_MAX_PARTS)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("columnar: \"%s\" needs more than %d parts at a part size of %d bytes",
						s->h->url, OS_MAX_PARTS, s->partSize),
				 errdetail("A multipart upload holds at most %d parts. The export had produced %lld bytes.",
						   OS_MAX_PARTS, (long long) s->total),
				 errhint("Raise pgcolumnar.objstore_part_size so the object fits in %d parts.",
						 OS_MAX_PARTS)));
	encId = os_uriencode_query(s->uploadId);
	query = psprintf("partNumber=%d&uploadId=%s", s->partNo, encId);

	os_write_request(s->h, "PUT", query, (uint8 *) s->buf.data, s->buf.len,
					 &resp, &body);
	pfree(query);
	pfree(encId);
	if (resp.status != 200)
		ereport(ERROR,
				(errcode(ERRCODE_IO_ERROR),
				 errmsg("columnar: uploading a part of \"%s\" failed (HTTP %d)",
						s->h->url, resp.status)));
	/* The part's ETag is the server's word for its bytes; CompleteMultipart
	 * validates the list against it on a real S3, so echo it verbatim (already
	 * quoted by the server). The fixture checks it the same way and assembles
	 * the listed parts, so both are satisfied. */
	etag = resp.etag[0] ? resp.etag : "\"\"";
	appendStringInfo(&s->completeXml,
					 "<Part><PartNumber>%d</PartNumber><ETag>%s</ETag></Part>",
					 s->partNo, etag);
	if (body != NULL)
		pfree(body);
	resetStringInfo(&s->buf);
	s->partNo++;
}

static void
os_begin_multipart(PgColumnarObjSink *s)
{
	OsResponse	resp;
	char	   *body = NULL;
	char	   *idStart;
	char	   *idEnd;
	MemoryContext oldcxt;

	/*
	 * A part under 5 MiB that is not the last makes AWS S3 and GCS refuse the
	 * complete step (#1857). The upload starts when the buffer holds a whole
	 * part, so the object will almost always need more than one part. Refuse
	 * now, before the store holds anything. An object of exactly one part is
	 * refused too, although the store would accept it; that edge is rare.
	 */
	if (s->partSize < OS_MIN_PART_SIZE && os_store_needs_part_minimum(s->h))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: a part size of %d bytes is below the 5 MiB minimum that \"%s\" requires",
						s->partSize, s->h->url),
				 errdetail("AWS S3 and Google Cloud Storage refuse a multipart upload whose parts, except the last, are under 5 MiB (%d bytes).",
						   OS_MIN_PART_SIZE),
				 errhint("Set pgcolumnar.objstore_part_size to %d or more, or to 0 for the 8 MiB default.",
						 OS_MIN_PART_SIZE)));

	/* from here the store may hold an upload this sink has no id for */
	s->createSent = true;
	os_write_request(s->h, "POST", "uploads=", NULL, 0, &resp, &body);
	if (resp.status != 200 || body == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_IO_ERROR),
				 errmsg("columnar: could not start a multipart upload for \"%s\" (HTTP %d)",
						s->h->url, resp.status)));
	idStart = strstr(body, "<UploadId>");
	idEnd = idStart ? strstr(idStart, "</UploadId>") : NULL;
	if (idStart == NULL || idEnd == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_IO_ERROR),
				 errmsg("columnar: multipart upload for \"%s\" returned no UploadId",
						s->h->url)));
	oldcxt = MemoryContextSwitchTo(TopMemoryContext);
	s->uploadId = pnstrdup(idStart + 10, idEnd - (idStart + 10));
	MemoryContextSwitchTo(oldcxt);
	s->partNo = 1;
	pfree(body);
}

/*
 * Free the sink and its TopMemoryContext-resident buffers (#394 review): the
 * handle is freed by the caller (finish/abort) before this. Called at every
 * terminal point so a long-lived session running many exports does not
 * accumulate them.
 */
static void
os_sink_free(PgColumnarObjSink *s)
{
	if (s->buf.data != NULL)
		pfree(s->buf.data);
	if (s->completeXml.data != NULL)
		pfree(s->completeXml.data);
	if (s->uploadId != NULL)
		pfree(s->uploadId);
	if (s->cfg != NULL)
	{
		const char *strs[] = {s->cfg->endpoint, s->cfg->region, s->cfg->akid,
		s->cfg->secret, s->cfg->token, s->cfg->role_arn};
		int			i;

		for (i = 0; i < lengthof(strs); i++)
			if (strs[i] != NULL)
				pfree((char *) strs[i]);
		pfree(s->cfg);
	}
	pfree(s);
}

static const char *
os_strdup_or_null(const char *v)
{
	return v != NULL ? pstrdup(v) : NULL;
}

static PgColumnarObjSink *
objstore_sink_create(const char *url, const PgColumnarObjStoreConfig *cfg)
{
	PgColumnarObjSink *s;
	PgColumnarObjHandle *h;
	MemoryContext oldcxt;

	/*
	 * Resolve the handle first (#2414). Its refusals (userinfo, no object
	 * path, a bad port, no region or endpoint) raise here, before anything is
	 * allocated in TopMemoryContext. The sink used to be allocated first, and
	 * a refusal left it there for the life of the session, with its copies of
	 * the credentials. The handle needs no such care: it is on
	 * os_open_handles, and os_resource_release frees it at abort.
	 */
	h = os_write_handle(url, cfg);

	oldcxt = MemoryContextSwitchTo(TopMemoryContext);
	s = (PgColumnarObjSink *) palloc0(sizeof(PgColumnarObjSink));
	initStringInfo(&s->buf);
	initStringInfo(&s->completeXml);

	/*
	 * Keep the cfg: an abort with no upload id lists and aborts with it, so
	 * it must use the same endpoint and credentials as the upload (#1846).
	 */
	if (cfg != NULL)
	{
		s->cfg = (PgColumnarObjStoreConfig *) palloc(sizeof(*cfg));
		*s->cfg = *cfg;
		s->cfg->endpoint = os_strdup_or_null(cfg->endpoint);
		s->cfg->region = os_strdup_or_null(cfg->region);
		s->cfg->akid = os_strdup_or_null(cfg->akid);
		s->cfg->secret = os_strdup_or_null(cfg->secret);
		s->cfg->token = os_strdup_or_null(cfg->token);
		s->cfg->role_arn = os_strdup_or_null(cfg->role_arn);
	}
	MemoryContextSwitchTo(oldcxt);
	s->partSize = os_part_size();
	s->h = h;
	return s;
}

/*
 * Stage the chunk a part at a time (#1812). The whole chunk used to be
 * appended first, so the buffer held up to one part plus one chunk, and a
 * writer's chunk is a whole Parquet page or Arrow batch: 500 MB staged plus a
 * 600 MB page passed the 1 GiB allocation cap. Now the buffer is filled to the
 * part size, uploaded, and filled again, so it never holds more than one part.
 */
static void
objstore_sink_write(PgColumnarObjSink *s, const void *buf, size_t n)
{
	const char *p = (const char *) buf;

	s->total += (int64) n;
	while (n > 0)
	{
		size_t		room = (size_t) (s->partSize - s->buf.len);
		size_t		take = Min(n, room);
		MemoryContext oldcxt = MemoryContextSwitchTo(TopMemoryContext);

		appendBinaryStringInfo(&s->buf, p, (int) take);
		MemoryContextSwitchTo(oldcxt);
		p += take;
		n -= take;

		if (s->buf.len >= s->partSize)
		{
			if (s->uploadId == NULL)
				os_begin_multipart(s);
			os_flush_part(s);	/* uploads the part and empties the buffer */
		}
	}
}

/*
 * After the commit request succeeded: a cancel or terminate that arrived while
 * its answer was awaited is still pending, and it ends the statement at the
 * next interrupt check. Say first that the object is written, so the error
 * that follows does not read as "nothing was written" (#1813). A committed
 * object cannot be taken back: it may have replaced an earlier one. The detail
 * does not say the object stays: a parallel_export_parquet worker runs this
 * too, and its dispatcher deletes the worker's object when the export fails.
 */
static void
os_sink_report_late_interrupt(PgColumnarObjSink *s)
{
	if (QueryCancelPending || ProcDiePending)
		ereport(WARNING,
				(errmsg("columnar: the export wrote \"%s\" before the interrupt took effect",
						s->h->url),
				 errdetail("The store accepted the object before the cancel or terminate took effect.")));
}

static void
objstore_sink_finish(PgColumnarObjSink *s)
{
	OsResponse	resp;

	/* the commit request: the PUT or the CompleteMultipartUpload (#1813) */
	if (s->uploadId == NULL)
	{
		/* small object: a single PUT is the whole story */
		s->h->holdForAnswer = true;
		os_write_request(s->h, "PUT", "", (uint8 *) s->buf.data, s->buf.len,
						 &resp, NULL);
		s->h->holdForAnswer = false;
		if (resp.status != 200)
			ereport(ERROR,
					(errcode(ERRCODE_IO_ERROR),
					 errmsg("columnar: writing \"%s\" failed (HTTP %d)",
							s->h->url, resp.status)));
	}
	else
	{
		StringInfoData xml;
		char	   *encId = os_uriencode_query(s->uploadId);
		char	   *query = psprintf("uploadId=%s", encId);

		if (s->buf.len > 0)			/* the final (short) part */
			os_flush_part(s);
		initStringInfo(&xml);
		appendStringInfo(&xml, "<CompleteMultipartUpload>%s</CompleteMultipartUpload>",
						 s->completeXml.data);
		s->h->holdForAnswer = true;
		os_write_request(s->h, "POST", query, (uint8 *) xml.data, xml.len,
						 &resp, NULL);
		s->h->holdForAnswer = false;
		pfree(xml.data);
		pfree(query);
		pfree(encId);
		if (resp.status != 200)
			ereport(ERROR,
					(errcode(ERRCODE_IO_ERROR),
					 errmsg("columnar: completing the upload of \"%s\" failed (HTTP %d)",
							s->h->url, resp.status)));
	}
	os_sink_report_late_interrupt(s);

	/* This statement wrote the object: a later read in it reads the new one. */
	{
		char	   *key = os_stmt_pin_key(s->h);
		OsStmtPin  *p = os_stmt_pin_find(key);

		if (p != NULL)
			os_stmt_pin_free(p);
		pfree(key);
	}
	os_free_handle(s->h);
	s->h = NULL;
	os_sink_free(s);
}

/*
 * How long the abort of an upload whose id never arrived may take, from the
 * listing's start to the last abort (#1810): the same bound the parallel
 * dispatcher uses for its own cleanup (#1743).
 */
#define OS_SINK_CLEANUP_MS	10000

static char **objstore_list_uploads(const char *url, const PgColumnarObjStoreConfig *cfg,
									int timeout_ms, char ***upload_ids, int *nuploads);
static char **os_list_uploads_norenew(const char *url, const PgColumnarObjStoreConfig *cfg,
									  int timeout_ms, char ***upload_ids, int *nuploads);
static int	objstore_abort_upload(const char *url, const char *upload_id,
								  const PgColumnarObjStoreConfig *cfg, int timeout_ms);

/*
 * The sink sent POST ?uploads but has no UploadId (#1810): a cancel or
 * terminate landed while it waited for the answer, or the answer was lost.
 * The store may hold the upload anyway. List the uploads for this exact key
 * and abort each one. A listing by the key as a prefix also returns longer
 * keys (key.old); those belong to someone else and stay open. An upload that
 * another writer started at this same key cannot be told apart, and is
 * aborted too.
 *
 * This runs for s3:// and gs:// (#1854): the GCS XML API lists multipart
 * uploads the same way. The listing and the aborts use the cfg the sink was
 * created with, so they reach the same endpoint with the same credentials as
 * the upload. Raises on failure; the caller holds interrupts and catches.
 */
static void
os_sink_abort_unanswered(PgColumnarObjSink *s)
{
	const char *url = s->h->url;
	TimestampTz start = GetCurrentTimestamp();
	char	  **keys;
	char	  **ids = NULL;
	int			n = 0;
	int			i;

	if (pg_strncasecmp(url, "s3://", 5) != 0 &&
		pg_strncasecmp(url, "gs://", 5) != 0)
		return;

	/*
	 * The listing's and the aborts' handles take the sink's credential when
	 * the cache has none: a credential born inside the margin is never cached
	 * (#2427 review).
	 */
	os_cleanup_src = s->h;
	PG_TRY();
	{
		keys = os_list_uploads_norenew(url, s->cfg, OS_SINK_CLEANUP_MS, &ids, &n);
		for (i = 0; i < n; i++)
		{
			long		left;

			/* the listing names keys s3:// or gs://bucket/key; compare past it */
			if (strlen(keys[i]) < 5 || strcmp(keys[i] + 5, url + 5) != 0)
				continue;
			left = OS_SINK_CLEANUP_MS -
				TimestampDifferenceMilliseconds(start, GetCurrentTimestamp());
			if (left <= 0)
				break;
			(void) objstore_abort_upload(url, ids[i], s->cfg, (int) left);
		}
	}
	PG_FINALLY();
	{
		os_cleanup_src = NULL;
	}
	PG_END_TRY();
}

static void
objstore_sink_abort(PgColumnarObjSink *s)
{
	MemoryContext cxt;
	volatile uint32 held = 0;
	volatile uint32 cancelHeld = 0;

	if (s == NULL)
		return;
	if (s->h == NULL)			/* finish already ran; just reclaim */
	{
		os_sink_free(s);
		return;
	}
	cxt = CurrentMemoryContext;

	/*
	 * A commit request that raised leaves holdForAnswer set (finish clears it
	 * only on success). The DELETE below is not a commit request.
	 */
	s->h->holdForAnswer = false;
	os_no_renew_depth++;
	/* best effort, never raises: an ABORT that itself failed must not mask
	 * the error that triggered it */
	PG_TRY();
	{
		if (s->uploadId != NULL)
		{
			OsResponse	resp;
			char	   *encId = os_uriencode_query(s->uploadId);
			char	   *query = psprintf("uploadId=%s", encId);

			/*
			 * The abort can land mid-request (a cancel or a SIGTERM inside
			 * os_wait), with a part's body still on this connection: the
			 * DELETE would be read as more of that body, or its answer
			 * confused with the part's. A fresh connection makes it a request
			 * of its own (#1722).
			 */
			os_disconnect(s->h);
			os_write_request(s->h, "DELETE", query, NULL, 0, &resp, NULL);
			pfree(query);
			pfree(encId);
		}
		else if (s->createSent)
		{
			/*
			 * Interrupts held, so a second cancel cannot cut the cleanup
			 * short; every wait is bounded by OS_SINK_CLEANUP_MS instead.
			 */
			HOLD_INTERRUPTS();
			held = InterruptHoldoffCount;
			cancelHeld = QueryCancelHoldoffCount;
			os_sink_abort_unanswered(s);
			RESUME_INTERRUPTS();
			held = 0;
		}
	}
	PG_CATCH();
	{
		/*
		 * errfinish zeroed the holdoff counts before the longjmp. Put back
		 * what the branch above held, then balance it.
		 */
		if (held != 0)
		{
			InterruptHoldoffCount = held;
			QueryCancelHoldoffCount = cancelHeld;
			RESUME_INTERRUPTS();
		}
		MemoryContextSwitchTo(cxt);
		FlushErrorState();
	}
	PG_END_TRY();
	os_no_renew_depth--;
	os_free_handle(s->h);
	s->h = NULL;
	os_sink_free(s);
}

/* -------------------------------------------------------- ListObjectsV2 (#619)
 *
 * A ListObjectsV2 response is XML from the endpoint. The endpoint is allow-listed
 * (the operator authorized it), but an authorized endpoint can still be hostile,
 * so the response is attacker-influenceable input and the parser wears the
 * columnar_thrift.c discipline: a {buf, len, pos} scan, every bound written as
 * subtract-not-add so a crafted length cannot wrap, and anything unrecognized is
 * end-of-input, never a read past the buffer. It is a targeted extractor for the
 * three elements a listing carries that we use, not a general XML parser.
 */

/* Caps so a hostile endpoint cannot exhaust memory or spin the backend forever. */
#define OS_LIST_MAX_BODY	(16 * 1024 * 1024)
#define OS_LIST_MAX_KEYS	1000000
#define OS_LIST_MAX_PAGES	100000

/*
 * Byte offset just past the next occurrence of `needle` at or after `from` in
 * [buf, buf+len). Returns -1 when absent. The loop bound `i <= len - nlen` is
 * the overflow-safe form (never `i + nlen <= len`, which wraps).
 */
static int64
os_xml_find(const char *buf, int64 len, int64 from, const char *needle)
{
	int64		nlen = (int64) strlen(needle);
	int64		i;

	if (nlen == 0 || from < 0 || nlen > len)
		return -1;
	for (i = from; i <= len - nlen; i++)
		if (memcmp(buf + i, needle, (size_t) nlen) == 0)
			return i + nlen;
	return -1;
}

/*
 * Append the XML-decoded content of [buf+start, buf+end) to `out`, resolving the
 * five predefined entities and single-byte numeric character references. An
 * unrecognized ampersand sequence is copied literally. Every scan is bounded by
 * `end`, and a numeric reference is bounded to a short window.
 */
static void
os_xml_decode_append(StringInfo out, const char *buf, int64 start, int64 end)
{
	int64		i = start;

	while (i < end)
	{
		int64		semi = -1;
		int64		j;

		if (buf[i] != '&')
		{
			appendStringInfoChar(out, buf[i]);
			i++;
			continue;
		}
		for (j = i + 1; j < end && j < i + 12; j++)
			if (buf[j] == ';')
			{
				semi = j;
				break;
			}
		if (semi < 0)
		{
			appendStringInfoChar(out, '&');
			i++;
			continue;
		}
		if (semi - (i + 1) >= 2 && buf[i + 1] == '#')
		{
			char		numbuf[12];
			int64		nlen = semi - (i + 2);
			long		code;

			if (nlen <= 0 || nlen >= (int64) sizeof(numbuf))
			{
				appendStringInfoChar(out, '&');
				i++;
				continue;
			}
			memcpy(numbuf, buf + i + 2, (size_t) nlen);
			numbuf[nlen] = '\0';
			code = (numbuf[0] == 'x' || numbuf[0] == 'X')
				? strtol(numbuf + 1, NULL, 16) : strtol(numbuf, NULL, 10);
			if (code > 0 && code < 128)
			{
				appendStringInfoChar(out, (char) code);
				i = semi + 1;
				continue;
			}
			appendStringInfoChar(out, '&');
			i++;
		}
		else
		{
			int64		nlen = semi - (i + 1);
			const char *e = buf + i + 1;

			if (nlen == 3 && memcmp(e, "amp", 3) == 0)
				appendStringInfoChar(out, '&');
			else if (nlen == 2 && memcmp(e, "lt", 2) == 0)
				appendStringInfoChar(out, '<');
			else if (nlen == 2 && memcmp(e, "gt", 2) == 0)
				appendStringInfoChar(out, '>');
			else if (nlen == 4 && memcmp(e, "quot", 4) == 0)
				appendStringInfoChar(out, '"');
			else if (nlen == 4 && memcmp(e, "apos", 4) == 0)
				appendStringInfoChar(out, '\'');
			else
			{
				appendStringInfoChar(out, '&');
				i++;
				continue;
			}
			i = semi + 1;
		}
	}
}

/* The literal content span of a single <tag>...</tag>, XML-decoded into `out`.
 * Returns true when both tags were found in order. Bounded. */
static bool
os_xml_element(const char *buf, int64 len, const char *open, const char *close,
			   StringInfo out)
{
	int64		s = os_xml_find(buf, len, 0, open);
	int64		e;

	if (s < 0)
		return false;
	e = os_xml_find(buf, len, s, close);
	if (e < 0)
		return false;
	os_xml_decode_append(out, buf, s, e - (int64) strlen(close));
	return true;
}

/*
 * Parse one ListObjectsV2 page: append each <Key> (XML-decoded, as a full
 * s3://bucket/<key> URL) to `keys`, and report truncation and the next token.
 * No delimiter is sent, so there are no CommonPrefixes and every <Key> is an
 * object key.
 */
static void
os_list_parse_page(const char *body, int64 blen, const char *bucket,
				   List **keys, bool *truncated, char **nextToken)
{
	StringInfoData v;
	StringInfoData kbuf;
	int64		pos = 0;

	*truncated = false;
	*nextToken = NULL;

	initStringInfo(&v);
	if (os_xml_element(body, blen, "<IsTruncated>", "</IsTruncated>", &v))
		*truncated = (v.len == 4 && pg_strncasecmp(v.data, "true", 4) == 0);

	resetStringInfo(&v);
	if (os_xml_element(body, blen, "<NextContinuationToken>",
					   "</NextContinuationToken>", &v) && v.len > 0)
		*nextToken = pstrdup(v.data);
	pfree(v.data);

	initStringInfo(&kbuf);
	for (;;)
	{
		int64		ks = os_xml_find(body, blen, pos, "<Key>");
		int64		ke;

		if (ks < 0)
			break;
		ke = os_xml_find(body, blen, ks, "</Key>");
		if (ke < 0)
			break;
		resetStringInfo(&kbuf);
		appendStringInfo(&kbuf, "s3://%s/", bucket);
		os_xml_decode_append(&kbuf, body, ks, ke - (int64) strlen("</Key>"));
		*keys = lappend(*keys, pstrdup(kbuf.data));
		pos = ke;
		if (list_length(*keys) > OS_LIST_MAX_KEYS)
			ereport(ERROR,
					(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					 errmsg("columnar: object listing exceeded %d keys",
							OS_LIST_MAX_KEYS)));
	}
	pfree(kbuf.data);
}

/* Read the whole response body into a palloc'd NUL-terminated buffer, bounded by
 * cap; handles chunked, content-length and close-delimited framing. */
static char *
os_slurp_body(PgColumnarObjHandle *h, const OsResponse *resp, int64 cap,
			  int64 *outlen)
{
	StringInfoData s;

	initStringInfo(&s);
	if (resp->chunked)
	{
		char		line[64];

		for (;;)
		{
			int64		sz;

			os_read_line(h, line, sizeof(line));
			sz = os_chunk_size(h, line);
			if (sz == 0)
			{
				do
				{
					os_read_line(h, line, sizeof(line));
				} while (line[0] != '\0');
				break;
			}
			/* s.len <= cap here, so cap - s.len cannot overflow (a sum could) */
			if (sz > cap - (int64) s.len)
				ereport(ERROR,
						(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						 errmsg("columnar: response from \"%s\" exceeded %lld bytes",
								h->url, (long long) cap)));
			enlargeStringInfo(&s, (int) sz);
			os_read_exact(h, (uint8 *) s.data + s.len, sz);
			s.len += (int) sz;
			s.data[s.len] = '\0';
			os_read_line(h, line, sizeof(line));	/* chunk-terminating CRLF */
		}
	}
	else if (resp->content_length < 0)
	{
		/*
		 * Neither chunked nor a length: the body ends when the server closes
		 * the connection (RFC 9112 section 6.3, rule 8). Every request on the
		 * generic HTTP path sends Connection: close, and the Apache Iceberg
		 * REST catalog answers a reply over about 32 KB this way (#1787).
		 * Over plain TCP, os_fill returns false only on an orderly close (FIN)
		 * and raises on a read error, so a reset connection is refused rather
		 * than read as a short body. Over TLS, os_fill also returns false on
		 * EOF without close_notify, so a body cut off that way is accepted as
		 * complete; that is existing behaviour and is not changed here.
		 */
		for (;;)
		{
			int64		avail = h->rb_len - h->rb_off;

			if ((int64) s.len + avail > cap)
				ereport(ERROR,
						(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						 errmsg("columnar: response from \"%s\" exceeded %lld bytes",
								h->url, (long long) cap)));
			if (avail > 0)
			{
				enlargeStringInfo(&s, (int) avail);
				s.len += (int) os_take(h, (uint8 *) s.data + s.len, avail);
				s.data[s.len] = '\0';
			}
			if (!os_fill(h, false))
				break;
		}
	}
	else
	{
		int64		cl = resp->content_length;

		if (cl > cap)
			ereport(ERROR,
					(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					 errmsg("columnar: response from \"%s\" exceeded %lld bytes",
							h->url, (long long) cap)));
		enlargeStringInfo(&s, (int) cl);
		os_read_exact(h, (uint8 *) s.data, cl);
		s.len = (int) cl;
		s.data[s.len] = '\0';
	}
	if (outlen != NULL)
		*outlen = s.len;
	return s.data;
}

/* Issue a signed GET for `rawQuery` and return the full response body. rawQuery
 * is wire and canonical both, keys already sorted and values already encoded. */
static char *
os_list_request(PgColumnarObjHandle *h, const char *rawQuery, int64 *outlen)
{
	/* SHA-256 of the empty payload, the GET body */
	static const char emptyHash[] =
		"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
	OsResponse	resp;
	int			attempt;

	for (attempt = 0;; attempt++)
	{
		StringInfoData req;
		bool		fresh;

		if (h->fd < 0)
			os_connect(h);
		fresh = (attempt == 0 && h->served == 0);

		initStringInfo(&req);
		appendStringInfo(&req, "GET %s%s%s HTTP/1.1\r\nHost: %s:%d\r\n",
						 h->abspath, rawQuery[0] ? "?" : "", rawQuery,
						 h->host, h->port);
		os_sign_write(h, "GET", h->abspath, rawQuery, emptyHash, &req);
		appendStringInfoString(&req, "User-Agent: pgcolumnar-objstore/1\r\n\r\n");

		if (os_send_all(h, req.data, req.len) && os_read_final_head(h, &resp))
		{
			pfree(req.data);
			break;
		}
		pfree(req.data);
		os_disconnect(h);
		if (!fresh && attempt == 0)
			continue;			/* stale keep-alive: one reconnect */
		ereport(ERROR,
				(errcode(ERRCODE_CONNECTION_FAILURE),
				 errmsg("columnar: LIST to \"%s\" failed before a response",
						h->url),
				 os_fail_detail(h)));
	}

	if (resp.status == 403)
		os_reject_403(h, &resp, true);
	if (resp.status < 200 || resp.status >= 300)
	{
		if (resp.content_length > 0 || resp.chunked)
			os_read_body(h, &resp, NULL, 0);
		ereport(ERROR,
				(errcode(ERRCODE_CONNECTION_FAILURE),
				 errmsg("columnar: LIST to \"%s\" returned HTTP %d",
						h->url, resp.status)));
	}

	{
		char	   *body = os_slurp_body(h, &resp, OS_LIST_MAX_BODY, outlen);

		/* a close-delimited body leaves the connection at end of stream */
		if (resp.conn_close || (!resp.chunked && resp.content_length < 0))
			os_disconnect(h);
		else
			h->served++;
		return body;
	}
}

/*
 * os_target_bucket_root
 *		Point a handle resolved from a key in `bucket` at the bucket itself, the
 *		target of a bucket-level request such as a LIST. Path-style addressing
 *		names the bucket in the path, "/bucket". Virtual-host addressing has
 *		already put the bucket in the host name (os_resolve_s3 sets auth_host),
 *		so the path is the bucket root, "/": "/bucket" there would name the key
 *		"bucket", and S3 answers that as a GetObject of it (#1783).
 */
static void
os_target_bucket_root(PgColumnarObjHandle *h, const char *bucket)
{
	MemoryContext oldcxt = MemoryContextSwitchTo(TopMemoryContext);
	StringInfoData bp;

	initStringInfo(&bp);
	appendStringInfoChar(&bp, '/');
	if (h->auth_host == NULL)
		os_uriencode_path(&bp, bucket);
	if (h->abspath != NULL)
		pfree(h->abspath);
	h->abspath = bp.data;
	MemoryContextSwitchTo(oldcxt);
}

static char **
objstore_list_objects(const char *url, const PgColumnarObjStoreConfig *cfg,
					  int *nkeys)
{
	const char *bstart;
	const char *slash;
	char	   *bucket;
	char	   *prefix;
	char	   *encPrefix;
	char	   *dummyUrl;
	char	   *token = NULL;
	PgColumnarObjHandle *h;
	List	   *keys = NIL;
	char	  **out;
	ListCell   *lc;
	int			pages = 0;
	int			i;

	if (pg_strncasecmp(url, "s3://", 5) != 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("columnar: listing a prefix is only supported for s3:// URLs, not \"%s\"",
						url)));
	bstart = url + 5;
	slash = strchr(bstart, '/');
	if (slash == NULL || slash == bstart)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: \"%s\" is not s3://bucket/prefix", url)));
	bucket = pnstrdup(bstart, slash - bstart);
	prefix = pstrdup(slash + 1);	/* may be "" (list the whole bucket) */

	/*
	 * Resolve host/region/credentials from a dummy key, then point the request
	 * target at the bucket root and carry the prefix in the signed query. The
	 * handle is named for the prefix being listed, so a refusal, of the
	 * listing or of the resolve, names it and not "s3://bucket/_" (#1781,
	 * #1869).
	 */
	dummyUrl = psprintf("s3://%s/_", bucket);
	h = os_write_handle_as(dummyUrl, url, cfg);
	os_target_bucket_root(h, bucket);
	encPrefix = os_uriencode_query(prefix);

	PG_TRY();
	{
		for (;;)
		{
			StringInfoData q;
			char	   *body;
			int64		blen = 0;
			bool		truncated = false;
			char	   *next = NULL;
			int			before = list_length(keys);

			if (++pages > OS_LIST_MAX_PAGES)
				ereport(ERROR,
						(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						 errmsg("columnar: object listing of \"%s\" exceeded %d pages",
								url, OS_LIST_MAX_PAGES)));

			/* canonical query: keys sorted, continuation-token < list-type < prefix */
			initStringInfo(&q);
			if (token != NULL)
			{
				char	   *encTok = os_uriencode_query(token);

				appendStringInfo(&q, "continuation-token=%s&", encTok);
				pfree(encTok);
			}
			appendStringInfo(&q, "list-type=2&prefix=%s", encPrefix);

			body = os_list_request(h, q.data, &blen);
			pfree(q.data);

			os_list_parse_page(body, blen, bucket, &keys, &truncated, &next);
			pfree(body);

			if (!truncated || next == NULL)
			{
				if (next != NULL)
					pfree(next);
				break;
			}
			/*
			 * A truncated page must make progress. ListObjectsV2 returns at least
			 * one key on every truncated page (there is more to come, so this page
			 * was full), so a truncated page that added nothing is a broken or
			 * hostile endpoint. Refusing here bounds the paging loop for ANY token
			 * pattern, including a short cycle of alternating tokens that the
			 * next-token check below cannot catch: a cycle that returns no new
			 * keys is stopped on its first empty page rather than running to the
			 * OS_LIST_MAX_PAGES backstop. The fuzzer (fuzz_listing.sh) finds it.
			 */
			if (list_length(keys) == before)
			{
				pfree(next);
				ereport(ERROR,
						(errcode(ERRCODE_PROTOCOL_VIOLATION),
						 errmsg("columnar: listing of \"%s\" returned a truncated page with no keys",
								url)));
			}
			/*
			 * A continuation token that repeats the one we just sent is the other
			 * non-advancing shape (the endpoint replays a page that does carry
			 * keys); refuse it too rather than accumulate duplicates toward the
			 * OS_LIST_MAX_KEYS backstop.
			 */
			if (token != NULL && strcmp(next, token) == 0)
			{
				pfree(next);
				ereport(ERROR,
						(errcode(ERRCODE_PROTOCOL_VIOLATION),
						 errmsg("columnar: listing of \"%s\" returned a non-advancing continuation token",
								url)));
			}
			if (token != NULL)
				pfree(token);
			token = next;
		}
	}
	PG_CATCH();
	{
		os_free_handle(h);
		PG_RE_THROW();
	}
	PG_END_TRY();
	os_free_handle(h);

	*nkeys = list_length(keys);
	out = (char **) palloc(sizeof(char *) * Max(*nkeys, 1));
	i = 0;
	foreach(lc, keys)
		out[i++] = (char *) lfirst(lc);
	return out;
}

/* --------------------------------------------- ListMultipartUploads (#1743)
 *
 * The response is endpoint XML like a ListObjectsV2 page, read with the same
 * bounded extractor. Each <Upload> element carries a <Key> and an <UploadId>;
 * a truncated page names the next page by NextKeyMarker and
 * NextUploadIdMarker.
 */
static void
os_uploads_parse_page(const char *body, int64 blen, const char *scheme,
					  const char *bucket, List **keys, List **ids,
					  bool *truncated, char **nextKey, char **nextId)
{
	StringInfoData v;
	StringInfoData kbuf;
	int64		pos = 0;

	*truncated = false;
	*nextKey = NULL;
	*nextId = NULL;

	initStringInfo(&v);
	if (os_xml_element(body, blen, "<IsTruncated>", "</IsTruncated>", &v))
		*truncated = (v.len == 4 && pg_strncasecmp(v.data, "true", 4) == 0);
	resetStringInfo(&v);
	if (os_xml_element(body, blen, "<NextKeyMarker>", "</NextKeyMarker>", &v) &&
		v.len > 0)
		*nextKey = pstrdup(v.data);
	resetStringInfo(&v);
	if (os_xml_element(body, blen, "<NextUploadIdMarker>",
					   "</NextUploadIdMarker>", &v))
		*nextId = pstrdup(v.data);

	initStringInfo(&kbuf);
	for (;;)
	{
		int64		us = os_xml_find(body, blen, pos, "<Upload>");
		int64		ue;

		if (us < 0)
			break;
		ue = os_xml_find(body, blen, us, "</Upload>");
		if (ue < 0)
			break;
		resetStringInfo(&kbuf);
		appendStringInfo(&kbuf, "%s://%s/", scheme, bucket);
		resetStringInfo(&v);
		if (os_xml_element(body + us, ue - us, "<Key>", "</Key>", &kbuf) &&
			os_xml_element(body + us, ue - us, "<UploadId>", "</UploadId>", &v) &&
			v.len > 0)
		{
			*keys = lappend(*keys, pstrdup(kbuf.data));
			*ids = lappend(*ids, pstrdup(v.data));
		}
		pos = ue;
		if (list_length(*keys) > OS_LIST_MAX_KEYS)
			ereport(ERROR,
					(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					 errmsg("columnar: upload listing exceeded %d uploads",
							OS_LIST_MAX_KEYS)));
	}
	pfree(kbuf.data);
	pfree(v.data);
}

static void
os_set_deadline(PgColumnarObjHandle *h, int timeout_ms)
{
	if (timeout_ms > 0)
	{
		h->deadline = TimestampTzPlusMilliseconds(GetCurrentTimestamp(),
												  timeout_ms);
		h->deadline_ms = timeout_ms;
	}
}

static char **
os_list_uploads(const char *url, const PgColumnarObjStoreConfig *cfg,
				int timeout_ms, char ***upload_ids, int *nuploads)
{
	const char *bstart;
	const char *slash;
	char	   *bucket;
	char	   *encPrefix;
	char	   *keyMarker = NULL;
	char	   *idMarker = NULL;
	PgColumnarObjHandle *h;
	List	   *keys = NIL;
	List	   *ids = NIL;
	char	  **outKeys;
	char	  **outIds;
	int			pages = 0;
	int			i;
	const char *scheme;

	/*
	 * s3:// and, through the GCS XML API, gs:// (#1854). Keys come back in
	 * the URL's scheme, lowercase.
	 */
	if (pg_strncasecmp(url, "s3://", 5) == 0)
		scheme = "s3";
	else if (pg_strncasecmp(url, "gs://", 5) == 0)
		scheme = "gs";
	else
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("columnar: listing uploads is only supported for s3:// and gs:// URLs, not \"%s\"",
						url)));
	bstart = url + 5;
	slash = strchr(bstart, '/');
	if (slash == NULL || slash == bstart)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: \"%s\" is not %s://bucket/prefix", url, scheme)));
	bucket = pnstrdup(bstart, slash - bstart);
	encPrefix = os_uriencode_query(slash + 1);

	/*
	 * As objstore_list_objects: resolve from a dummy key, request the bucket,
	 * and name the prefix being listed in every message (#1869).
	 */
	h = os_write_handle_as(psprintf("%s://%s/_", scheme, bucket), url, cfg);
	os_set_deadline(h, timeout_ms);
	os_target_bucket_root(h, bucket);

	PG_TRY();
	{
		for (;;)
		{
			StringInfoData q;
			char	   *body;
			int64		blen = 0;
			bool		truncated = false;
			char	   *nextKey = NULL;
			char	   *nextId = NULL;
			int			before = list_length(keys);

			if (++pages > OS_LIST_MAX_PAGES)
				ereport(ERROR,
						(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						 errmsg("columnar: upload listing of \"%s\" exceeded %d pages",
								url, OS_LIST_MAX_PAGES)));

			/* canonical query: key-marker < prefix < upload-id-marker < uploads */
			initStringInfo(&q);
			if (keyMarker != NULL)
			{
				char	   *enc = os_uriencode_query(keyMarker);

				appendStringInfo(&q, "key-marker=%s&", enc);
				pfree(enc);
			}
			appendStringInfo(&q, "prefix=%s&", encPrefix);
			if (keyMarker != NULL && idMarker != NULL)
			{
				char	   *enc = os_uriencode_query(idMarker);

				appendStringInfo(&q, "upload-id-marker=%s&", enc);
				pfree(enc);
			}
			appendStringInfoString(&q, "uploads=");

			body = os_list_request(h, q.data, &blen);
			pfree(q.data);
			os_uploads_parse_page(body, blen, scheme, bucket, &keys, &ids,
								  &truncated, &nextKey, &nextId);
			pfree(body);

			if (!truncated || nextKey == NULL)
				break;

			/*
			 * A truncated page must add uploads and move the markers on, or a
			 * broken or hostile endpoint could keep the loop going (the same
			 * two guards as objstore_list_objects).
			 */
			if (list_length(keys) == before ||
				(keyMarker != NULL && strcmp(nextKey, keyMarker) == 0 &&
				 strcmp(nextId ? nextId : "", idMarker ? idMarker : "") == 0))
				ereport(ERROR,
						(errcode(ERRCODE_PROTOCOL_VIOLATION),
						 errmsg("columnar: upload listing of \"%s\" did not advance",
								url)));
			keyMarker = nextKey;
			idMarker = nextId;
		}
	}
	PG_CATCH();
	{
		os_free_handle(h);
		PG_RE_THROW();
	}
	PG_END_TRY();
	os_free_handle(h);

	*nuploads = list_length(keys);
	outKeys = (char **) palloc(sizeof(char *) * Max(*nuploads, 1));
	outIds = (char **) palloc(sizeof(char *) * Max(*nuploads, 1));
	for (i = 0; i < *nuploads; i++)
	{
		outKeys[i] = (char *) list_nth(keys, i);
		outIds[i] = (char *) list_nth(ids, i);
	}
	*upload_ids = outIds;
	return outKeys;
}

/*
 * The listing is cleanup, so it never calls STS either (#2427 review). The
 * parallel export's dispatcher calls it with interrupts held and no sink.
 */
static char **
os_list_uploads_norenew(const char *url, const PgColumnarObjStoreConfig *cfg,
						int timeout_ms, char ***upload_ids, int *nuploads)
{
	char	  **keys;

	os_no_renew_depth++;
	PG_TRY();
	{
		keys = os_list_uploads(url, cfg, timeout_ms, upload_ids, nuploads);
	}
	PG_FINALLY();
	{
		os_no_renew_depth--;
	}
	PG_END_TRY();
	return keys;
}

/*
 * The API's listing, which the parallel export's dispatcher calls. It has no
 * sink, so no cleanup source may be set: one left set by an earlier cleanup
 * would point at a handle that cleanup freed (#2427 review S1). The sink's
 * own cleanup lists through os_list_uploads_norenew, with its source set.
 */
static char **
objstore_list_uploads(const char *url, const PgColumnarObjStoreConfig *cfg,
					  int timeout_ms, char ***upload_ids, int *nuploads)
{
	Assert(os_cleanup_src == NULL);
	return os_list_uploads_norenew(url, cfg, timeout_ms, upload_ids, nuploads);
}

static int
objstore_abort_upload(const char *url, const char *upload_id,
					  const PgColumnarObjStoreConfig *cfg, int timeout_ms)
{
	PgColumnarObjHandle *volatile h = NULL;
	OsResponse	resp;
	char	   *encId = os_uriencode_query(upload_id);
	char	   *query = psprintf("uploadId=%s", encId);

	os_no_renew_depth++;
	PG_TRY();
	{
		h = os_write_handle(url, cfg);
		os_set_deadline(h, timeout_ms);
		os_write_request(h, "DELETE", query, NULL, 0, &resp, NULL);
	}
	PG_CATCH();
	{
		os_no_renew_depth--;
		if (h != NULL)
			os_free_handle(h);
		PG_RE_THROW();
	}
	PG_END_TRY();
	os_no_renew_depth--;
	os_free_handle(h);
	pfree(query);
	pfree(encId);
	return resp.status;
}

static void
objstore_delete_object(const char *url, const PgColumnarObjStoreConfig *cfg)
{
	PgColumnarObjHandle *h = os_write_handle(url, cfg);
	OsResponse	resp;

	PG_TRY();
	{
		os_write_request(h, "DELETE", "", NULL, 0, &resp, NULL);
	}
	PG_CATCH();
	{
		FlushErrorState();		/* best effort, like the local unlink */
	}
	PG_END_TRY();
	os_free_handle(h);
}

/* objstore_http_request's request, on the registered handle h */
static PgColumnarHttpResult
os_http_request_on(PgColumnarObjHandle *h, const char *url, const char *method,
				   const char *const *header_lines, int nheaders,
				   const char *body, int64 body_len, int64 max_response,
				   bool isHttps)
{
	OsResponse	resp;
	PgColumnarHttpResult result;
	StringInfoData req;
	MemoryContext oldcxt;
	const char *authority;
	const char *slash;
	size_t		hostlen;
	int			i;

	authority = url + (isHttps ? 8 : 7);
	slash = strchr(authority, '/');
	if (slash == NULL || slash == authority)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: \"%s\" has no request path", url)));
	if (memchr(authority, '@', slash - authority) != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: userinfo in \"%s\" is not supported", url)));

	oldcxt = MemoryContextSwitchTo(TopMemoryContext);
	h->abspath = pstrdup(slash);
	h->port = PgColumnarAuthorityPort(authority, isHttps ? 443 : 80, &hostlen);
	h->host = pnstrdup(authority, hostlen);
	h->tls = isHttps;
	MemoryContextSwitchTo(oldcxt);

	if (h->port < 0)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: \"%s\" has an invalid port", url),
				 errdetail("A port is a decimal number from 1 to 65535, and only "
						   "a \"/\" may follow it.")));
	if (h->host[0] == '\0')
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: \"%s\" has an invalid host", url)));

	initStringInfo(&req);
	appendStringInfo(&req, "%s %s HTTP/1.1\r\n", method, h->abspath);
	appendStringInfo(&req, "Host: %s:%d\r\n", h->host, h->port);
	appendStringInfoString(&req, "User-Agent: pgcolumnar-objstore/1\r\n");
	appendStringInfoString(&req, "Connection: close\r\n");
	for (i = 0; i < nheaders; i++)
		appendStringInfo(&req, "%s\r\n", header_lines[i]);
	if (body != NULL && body_len > 0)
		appendStringInfo(&req, "Content-Length: %lld\r\n", (long long) body_len);
	appendStringInfoString(&req, "\r\n");
	if (body != NULL && body_len > 0)
		appendBinaryStringInfo(&req, body, (int) body_len);

	os_connect(h);				/* allow-list + link-local + TLS handshake */
	if (!os_send_all(h, req.data, req.len) || !os_read_final_head(h, &resp))
	{
		os_disconnect(h);
		ereport(ERROR,
				(errcode(ERRCODE_CONNECTION_FAILURE),
				 errmsg("columnar: connection to \"%s\" failed before a response",
						url),
				 os_fail_detail(h)));
	}
	pfree(req.data);

	result.status = resp.status;
	/*
	 * A 204 or 304 has no body whatever its headers say (RFC 9112 section
	 * 6.3). Reading one until close made an STS 204 a connection failure
	 * instead of a refusal naming the status (#2420).
	 */
	if (strcmp(method, "HEAD") == 0 || os_reply_bodiless(&resp))
	{
		result.body = NULL;
		result.body_len = 0;
	}
	else
		result.body = os_slurp_body(h, &resp, max_response, &result.body_len);

	return result;
}

/*
 * A one-shot HTTP(S) request (#388 phase 7). See columnar_objstore.h. The
 * handle lives in TopMemoryContext and is freed here on the normal path (by the
 * resource-release callback on abort), like every other handle; the response
 * body is returned in the caller's context. No signing: authentication is
 * whatever the caller placed in header_lines.
 */
static PgColumnarHttpResult
objstore_http_request(const char *url, const char *method,
					  const char *const *header_lines, int nheaders,
					  const char *body, int64 body_len, int64 max_response)
{
	PgColumnarObjHandle *h;
	PgColumnarHttpResult result;
	MemoryContext oldcxt;
	bool		isHttps = (pg_strncasecmp(url, "https://", 8) == 0);
	int			i;

	if (!isHttps && pg_strncasecmp(url, "http://", 7) != 0)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: HTTP request URL \"%s\" is not http(s)://", url)));
#ifndef HAVE_OBJSTORE_OPENSSL
	if (isHttps)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("columnar: https requires the object-store module built with OpenSSL")));
#endif

	/* request-splitting guard: a header line may not carry CR or LF */
	for (i = 0; i < nheaders; i++)
		if (strpbrk(header_lines[i], "\r\n") != NULL)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("columnar: an HTTP header line may not contain CR or LF")));

	if (!os_callback_registered)
	{
		RegisterResourceReleaseCallback(os_resource_release, NULL);
		os_callback_registered = true;
	}

	oldcxt = MemoryContextSwitchTo(TopMemoryContext);
	h = (PgColumnarObjHandle *) palloc0(sizeof(PgColumnarObjHandle));
	h->fd = -1;
	h->url = pstrdup(url);
	h->rb = (uint8 *) palloc(OS_RBUF);
	h->owner = CurrentResourceOwner;
	MemoryContextSwitchTo(oldcxt);
	dlist_push_head(&os_open_handles, &h->node);	/* before any raise */

	/*
	 * The handle is freed on an error too, not left to the abort's release
	 * callback (#2427 review): a caller that downgrades the error, as an
	 * advisory renewal does, never aborts, and the handle leaked to commit.
	 */
	PG_TRY();
	{
		result = os_http_request_on(h, url, method, header_lines, nheaders,
									body, body_len, max_response, isHttps);
	}
	PG_CATCH();
	{
		os_free_handle(h);
		PG_RE_THROW();
	}
	PG_END_TRY();
	os_free_handle(h);
	return result;
}

/*
 * The allow-list check with no request (#1780). See columnar_objstore.h. An
 * s3:// or gs:// URL resolves from a dummy key in its bucket, as
 * objstore_list_objects does, so a bare or empty prefix resolves too.
 */
static void
objstore_check_endpoint(const char *url, const PgColumnarObjStoreConfig *cfg)
{
	PgColumnarObjHandle *h;
	char	   *target = (char *) url;

	if (pg_strncasecmp(url, "s3://", 5) == 0 || pg_strncasecmp(url, "gs://", 5) == 0)
	{
		const char *bstart = url + 5;
		const char *slash = strchr(bstart, '/');
		int			blen = (slash != NULL) ? (int) (slash - bstart) : (int) strlen(bstart);

		if (blen == 0)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("columnar: \"%s\" names no bucket", url)));
		target = psprintf("%.5s%.*s/_", url, blen, bstart);
	}
	h = os_write_handle_as(target, url, cfg);	/* messages name `url` (#1869) */
	os_check_endpoint_allowed(h);
	os_free_handle(h);
	if (target != url)
		pfree(target);
}

static const PgColumnarObjStoreApi objstore_api = {
	.abi_version = PGCOLUMNAR_OBJSTORE_ABI,
	.handles_url = objstore_handles_url,
	.open = objstore_open,
	.read = objstore_read,
	.close = objstore_close,
	.sink_create = objstore_sink_create,
	.sink_write = objstore_sink_write,
	.sink_finish = objstore_sink_finish,
	.sink_abort = objstore_sink_abort,
	.delete_object = objstore_delete_object,
	.list_objects = objstore_list_objects,
	.http_request = objstore_http_request,
	.list_uploads = objstore_list_uploads,
	.abort_upload = objstore_abort_upload,
	.check_endpoint = objstore_check_endpoint,
};

const PgColumnarObjStoreApi *
pgcolumnar_objstore_init(void)
{
	return &objstore_api;
}

/*
 * A top-level statement ended (#1907 second review): drop its pins, so the
 * next statement reads the object as it is now. pgColumnar finds this symbol
 * by name, outside the API struct, so it does not change the ABI: a main
 * library that lacks the call leaves the pins to the statement-time and
 * transaction-end resets. It never raises.
 */
void
pgcolumnar_objstore_statement_end(void)
{
	os_stmt_pins_reset();
}
