/*-------------------------------------------------------------------------
 *
 * columnar.h
 *		Shared declarations for the pgColumnar table access method.
 *
 * pgColumnar is an independent MIT implementation built solely from
 * design/NATIVE_FORMAT_AND_INTERFACE_SPEC.md and the public PostgreSQL API. It
 * reads and writes the native format (PGCN v1) described in that specification.
 *
 *-------------------------------------------------------------------------
 */
#ifndef PGCOLUMNAR_H
#define PGCOLUMNAR_H

#include "postgres.h"
#include "port/pg_bitutils.h"

#include "columnar_compat.h"

#include "access/skey.h"
#include "access/tableam.h"
#include "port/atomics.h"
#include "lib/stringinfo.h"
#include "nodes/bitmapset.h"
#include "utils/array.h"
#include "nodes/pg_list.h"
#include "nodes/extensible.h"
#include "storage/bufpage.h"
#include "storage/lock.h"
#include "utils/rel.h"
#include "utils/snapshot.h"

/* Physical storage-layer version stamped on the metapage (block 0). This is the
 * shared logical-storage version, independent of the data format; the data
 * format is the native format identified below and in pgcolumnar.storage. */
#define COLUMNAR_VERSION_MAJOR 2
#define COLUMNAR_VERSION_MINOR 2

/*
 * Native format (PGCN v1). The on-disk data format, designed from public
 * research and the open Arrow/Parquet/ORC specs; see
 * design/NATIVE_FORMAT_AND_INTERFACE_SPEC.md. It is identified by its own magic
 * and major version, recorded in the pgcolumnar.storage catalog row. The row
 * group holds per-column chunks encoded in fixed-length vectors, with zone maps
 * and per-chunk bloom filters for skipping.
 */
#define COLUMNAR_NATIVE_MAGIC "PGCN"		/* native format magic tag */
/*
 * The native format stamp, pgcolumnar.storage.format_version (#1137). A build
 * WRITES COLUMNAR_NATIVE_FORMAT_VERSION and READS every version from
 * COLUMNAR_NATIVE_FORMAT_MIN_READABLE up to it; anything else is refused at
 * every decode entry point before a byte is read.
 *
 *   1   through 1.0-alpha4
 *   2   1.0-alpha6: a chunk with no nulls stores no validity bitmap (#1130).
 *       A version-1 reader would take the chunk's first bytes for a bitmap and
 *       return NULL for some rows that hold a value; stamped 2, it refuses.
 */
#define COLUMNAR_NATIVE_FORMAT_VERSION 2
#define COLUMNAR_NATIVE_FORMAT_MIN_READABLE 1
#define COLUMNAR_NATIVE_VECTOR_LENGTH 1024	/* values per vector (fixed) */

/*
 * Native column-chunk encoding descriptor (D4). A column chunk's
 * pgcolumnar.column_chunk.encoding_descriptor is either the D2b baseline (a
 * single 0 byte: raw present values, no per-vector encoding, block_codec 0) or a
 * D4 descriptor with this leading version byte, recording the lightweight
 * encoding chosen per 1024-value vector so the reader reconstructs the exact raw
 * value stream. The layout is: uint8 version, uint8 flags, uint32 vectorCount,
 * then per vector { uint8 encodingType, uint32 valueCount, uint32 rawLen,
 * uint32 encLen }. Integers are host-endian (little-endian hosts assumed, spec 3).
 * Byte 1 was a reserved zero until version 3 spent it on flags.
 *
 * Version 2 (E3b) appends one trailing region after the per-vector entries:
 * { uint32 sharedTableLen, sharedTableLen bytes }. It holds a chunk-shared FSST
 * symbol table (0 when the chunk has none); FSST vectors in a version-2 chunk
 * store a bare code stream decoded against this one table instead of embedding
 * their own, so the costly table build is paid once per chunk, not per vector.
 * It is appended (not inserted after the header) so every per-vector entry offset
 * is unchanged from version 1.
 *
 * Version 3 (#1130) spends the header's reserved byte on flags, whose only bit
 * today says the chunk stored no validity bitmap because it holds no null. No
 * field moves, nothing is added per vector, and a version-2 descriptor is a
 * version-3 one whose flags are clear.
 */
#define COLUMNAR_NATIVE_ENCDESC_BASELINE 0
#define COLUMNAR_NATIVE_ENCDESC_VERSION 3

/*
 * The oldest descriptor a reader accepts. Version 3 (#1130) spends the header's
 * previously-reserved byte on flags, so a version-2 descriptor is a version-3
 * one whose flags are all clear -- every field keeps its offset and the reader
 * needs no second parse. Writers emit VERSION; readers accept anything from
 * MIN_READABLE to VERSION, because tables written by an older build must keep
 * reading.
 *
 * AN OLD BINARY READING A VERSION-3 TABLE IS MOSTLY LOUD AND NOT ALWAYS, and the
 * difference is measured rather than argued. Run on 2026-09-18 against an alpha4
 * build (descriptor v2) reading tables this code wrote:
 *
 *   sequential scan      ERROR "unrecognized native encoding descriptor", every
 *                        time, from the guard in pgcolumnar_native_decode_chunk.
 *   index fetch, narrow  ERROR "columnar chunk for column N has a validity bitmap
 *     chunk              longer than the chunk" -- the elided chunk is smaller
 *                        than the bitmap the old reader expects, so its own
 *                        bound refuses it.
 *   index fetch, wide    40 single-row fetches: 24 raised "unrecognized native
 *     chunk              encoding descriptor" and 16 RETURNED NULL for a row that
 *                        holds a value. The old reader takes the chunk's first
 *                        ceil(rowCount / 8) encoded bytes for a bitmap and tests
 *                        one bit; a zero bit answers "null" before any version
 *                        check is reached.
 *
 * That was the shape of the failure before #1137. A table this build writes, or
 * appends to, is now stamped COLUMNAR_NATIVE_FORMAT_VERSION 2, and an alpha4
 * binary refuses it at every decode entry point before reading a chunk byte.
 * The table above is what remains for a binary older than the stamp itself,
 * which no change here can reach.
 */
#define COLUMNAR_NATIVE_ENCDESC_MIN_READABLE 2

/*
 * Header flags, at byte 1, which version 2 wrote as a zero reserved byte.
 *
 * NO_VALIDITY says the column chunk holds no nulls and its validity bitmap was
 * therefore NOT written: the page is [encoded] rather than [validity][encoded].
 * The bitmap is one bit per row, written raw ahead of the block codec, which
 * never sees it -- measured at 16.80% of a 1,000,000-row ClickBench table where
 * no column has a null, and 99.5% of the page on a column that encodes well.
 */
#define COLUMNAR_ENCDESC_FLAG_NO_VALIDITY 0x01
#define COLUMNAR_NATIVE_ENCDESC_HEADER_LEN 6	/* version + reserved + vectorCount */
#define COLUMNAR_NATIVE_ENCDESC_ENTRY_LEN 13	/* encodingType + 3 * uint32 */
#define COLUMNAR_NATIVE_ENCDESC_SHARED_LEN_BYTES 4	/* trailing uint32 sharedTableLen */

/* first row number is 1 (spec 3) */
#define COLUMNAR_FIRST_ROW_NUMBER 1

/*
 * Logical/physical mapping constants (spec 2, 2.1).
 *
 * BYTES_PER_PAGE is the number of logical data bytes carried by one physical
 * page. The first logical byte lives at the start of block 2.
 */
#define COLUMNAR_BYTES_PER_PAGE ((uint64) (BLCKSZ - SizeOfPageHeaderData))
#define COLUMNAR_FIRST_LOGICAL_OFFSET (2 * COLUMNAR_BYTES_PER_PAGE)

/*
 * Round a logical byte length up to a whole number of pages. Every reservation
 * (PgColumnarReserveOffset) starts on a page boundary and the next one starts on
 * the next page boundary, so a group's on-disk footprint is its data length
 * rounded up to a page. Physical reclaim keeps free ranges page-aligned in both
 * offset and length by working in these footprints.
 */
#define COLUMNAR_PAGE_ROUND_UP(n) \
	(((((uint64) (n)) + COLUMNAR_BYTES_PER_PAGE - 1) / COLUMNAR_BYTES_PER_PAGE) \
	 * COLUMNAR_BYTES_PER_PAGE)

/*
 * Row-number <-> item-pointer mapping (spec 6).
 *
 * VALID_ITEMPOINTER_OFFSETS is the count of item-pointer offsets we use per
 * synthetic block. The spec only requires it to be bounded by MaxOffsetNumber
 * and to yield a reversible mapping; we use MaxHeapTuplesPerPage, which is
 * comfortably below MaxOffsetNumber. These TIDs are synthetic row addresses;
 * they are never used to locate bytes in the data file. (Implementation
 * choice, noted per PROVENANCE clean-room rules.)
 */
#define COLUMNAR_VALID_ITEMPOINTER_OFFSETS ((uint64) MaxHeapTuplesPerPage)

/*
 * One past the largest row number an item pointer can address (#2073). A block
 * number holds 32 bits and MaxBlockNumber is the largest valid one, so the last
 * usable row number is the last offset of block MaxBlockNumber. A row number at
 * or above this limit would wrap the block number and give the row the item
 * pointer of a different row. PgColumnarReserveRowNumbers refuses to reserve
 * past it, and pgcolumnar.row_tid refuses such a row number from SQL.
 */
#define COLUMNAR_ROW_NUMBER_LIMIT \
	(((uint64) MaxBlockNumber + 1) * COLUMNAR_VALID_ITEMPOINTER_OFFSETS)

/* compression codes (spec 5) */
#define COLUMNAR_COMPRESSION_NONE 0
#define COLUMNAR_COMPRESSION_PGLZ 1
#define COLUMNAR_COMPRESSION_LZ4 2
#define COLUMNAR_COMPRESSION_ZSTD 3

/*
 * Value-stream encoding codes (I1, format 2.1). An encoding is a reversible
 * transform of the raw value-stream bytes, applied before block compression on
 * write and reversed after decompression on read (pgcolumnar_encoding.c).
 */
#define COLUMNAR_ENCODING_NONE 0
#define COLUMNAR_ENCODING_RLE 1		/* run-length of a fixed-width value */
#define COLUMNAR_ENCODING_FOR 2		/* frame-of-reference + bit-packing */
#define COLUMNAR_ENCODING_DELTA 3	/* delta + zigzag + bit-packing */
#define COLUMNAR_ENCODING_GORILLA 4 /* Gorilla XOR for float4/float8 */
#define COLUMNAR_ENCODING_DOD 5		/* delta-of-delta + zigzag + bit-packing */
#define COLUMNAR_ENCODING_DICT 6	/* dictionary of distinct values + codes */
#define COLUMNAR_ENCODING_ALP 7		/* ALP decimal scheme for float4/float8 (E1) */
#define COLUMNAR_ENCODING_FSST 8	/* FSST symbol-table string compression (E2) */

/* schema that holds the metadata catalog */
#define COLUMNAR_SCHEMA_NAME "pgcolumnar"

/* -------------------------------------------------------------------------
 * Per-table options (spec 7.4). A "set" flag distinguishes an explicitly
 * stored per-table value from the instance-wide GUC default.
 * ------------------------------------------------------------------------- */
/*
 * How much work the writer spends choosing an encoding (issue #155).
 *
 * FULL is what this format has always done. FAST skips the FSST substring
 * search -- the symbol-table build, the whole-corpus "does it help" decision,
 * and the per-vector encode -- which is where the write cost of a text column
 * overwhelmingly is. Nothing else changes: dictionary, RLE, the numeric schemes
 * and the block codec all still run, and a chunk written either way is read
 * back by the same code.
 */
#define COLUMNAR_ENCODE_EFFORT_FULL 0
#define COLUMNAR_ENCODE_EFFORT_FAST 1

/*
 * #1309: a row group's distinct-count sketch is HyperLogLog with 2^11 one-byte
 * registers. Fixed, so every sketch merges with every other.
 */
#define PGC_SKETCH_LOG2M 11
#define PGC_SKETCH_REGISTERS (1 << PGC_SKETCH_LOG2M)

/*
 * Add one value's 64-bit hash to a sketch: the low PGC_SKETCH_LOG2M bits pick
 * the register, and its value is one more than the trailing zeros of the other
 * 53 bits (54 when they are all zero), kept as a max. The ONE copy of the rule,
 * used by the writer's per-row-group sketches and by approx_count_distinct, so
 * the two can be merged (phase 3) and cannot drift.
 */
static inline void
pgc_sketch_add(uint8 *regs, uint64 h)
{
	uint64		w = h >> PGC_SKETCH_LOG2M;
	uint8		rank = (w == 0) ? (uint8) (64 - PGC_SKETCH_LOG2M + 1)
		: (uint8) (pg_rightmost_one_pos64(w) + 1);
	uint8	   *reg = &regs[h & (PGC_SKETCH_REGISTERS - 1)];

	if (rank > *reg)
		*reg = rank;
}

extern double pgc_sketch_estimate(const uint8 *regs);

typedef struct PgColumnarOptions
{
	bool		chunkGroupRowLimitSet;
	int			chunkGroupRowLimit;
	bool		stripeRowLimitSet;
	int			stripeRowLimit;
	bool		compressionSet;
	int			compressionType;	/* one of COLUMNAR_COMPRESSION_* */
	bool		compressionLevelSet;
	int			compressionLevel;
	bool		encodeEffortSet;
	int			encodeEffort;		/* one of COLUMNAR_ENCODE_EFFORT_* */
} PgColumnarOptions;

/* GUC-backed instance defaults (spec 8.3) */
extern int pgcolumnar_stripe_row_limit;
extern int pgcolumnar_fetch_cache_keep;
extern int pgcolumnar_chunk_group_row_limit;
extern int pgcolumnar_encoding_sample_rows;
extern int pgcolumnar_compression;		/* one of COLUMNAR_COMPRESSION_* */
extern int pgcolumnar_compression_level;	/* zstd level */
extern int pgcolumnar_fsst_min_gain_percent;	/* min compressed FSST win to keep it (#155) */
/*
 * How many row groups may reuse a column's FSST keep/drop verdict before it is
 * taken again (#472). 0 never reuses, which is the behaviour before that issue
 * and what the byte-identical test arm compares against.
 *
 * Asking the question costs a whole-corpus FSST encode plus a compression pass,
 * once per column per row group, because the answer cannot be sampled: on a
 * training prefix FSST can look 24% worse while over the whole column it is 23%
 * better. Measured at 41 to 47 percent of a text load, re-deriving a verdict
 * that did not change across 20 row groups.
 */
extern int	pgcolumnar_fsst_verdict_reuse;

/* a column's cached FSST verdict (#472) */
#define COLUMNAR_FSST_UNKNOWN	0
#define COLUMNAR_FSST_HELPS		1
#define COLUMNAR_FSST_HURTS		2
extern bool pgcolumnar_enable_qual_pushdown;
extern bool pgcolumnar_enable_post_codec_encoding_choice;
extern int	pgcolumnar_qual_skipvec_min_payload_cols;	/* #595 width gate */
extern bool pgcolumnar_enable_late_materialization;
extern bool pgcolumnar_enable_column_projection;
extern bool pgcolumnar_enable_custom_scan;
extern bool pgcolumnar_enable_bloom_filter;	/* bloom equality skipping (I7) */
extern bool pgcolumnar_objstore_buffered;	/* chunk-granular remote reads (#393) */
extern bool pgcolumnar_objstore_pin_reads;	/* pin remote reads to one version (#1866) */
extern char *pgcolumnar_objstore_allowed_endpoints; /* #393 allow-list, SUSET */
extern bool pgcolumnar_iceberg_rest_allow_local_metadata;	/* #2435, SUSET */
extern int	pgcolumnar_objstore_part_size;	/* #394 remote multipart part size */
/* pgcolumnar.objstore_s3_addressing (#621); an enum since #2091 */
#define COLUMNAR_S3_ADDRESSING_PATH		0
#define COLUMNAR_S3_ADDRESSING_VIRTUAL	1
extern int	pgcolumnar_objstore_s3_addressing;
/* #415 autovacuum daemon */
extern bool pgcolumnar_autovacuum;
extern int	pgcolumnar_autovacuum_naptime;
extern double pgcolumnar_autovacuum_compact_threshold;
extern double pgcolumnar_autovacuum_recluster_threshold;
extern bool pgcolumnar_autovacuum_expire;
extern void PgColumnarAutovacuumRegister(void);
extern int	pgcolumnar_maintenance_hold_ms;	/* dev/test: hold SUEL this long in a maintenance verb */
extern int	pgcolumnar_rewrite_lock_timeout;	/* ms a rewrite may spend taking its locks (#2074) */
extern int	pgcolumnar_vm_set_hold_ms;	/* dev/test: pause lazy VACUUM between VM compute and set */
extern int	pgcolumnar_flush_hold_ms;	/* dev/test: pause a flush before its row_group row */
extern int	pgcolumnar_merge_hold_ms;	/* dev/test: pause merge_small_groups before its locks */
extern int	pgcolumnar_vm_set_release_hold_ms;	/* dev/test: pause lazy VACUUM after a set (#2268) */
extern int	pgcolumnar_delete_flush_hold_ms;	/* dev/test: pause a delete flush holding its group locks (#2268) */
extern int	pgcolumnar_validate_hold_ms;	/* dev/test: pause a concurrent build's validate before its first group (#2099) */

/*
 * The most bytes one row's values may take, uncompressed (#2178): 16 MiB under
 * MaxAllocSize. columnar_write_state.c says why. pgcolumnar.row_bytes_limit_test
 * may lower it, never raise it, so a test can reach both sides of the limit
 * without a row of 1 GB.
 */
#define PGC_WRITE_ROW_BYTES_MAX	((uint64) (1024 - 16) * 1024 * 1024)
extern int	pgcolumnar_row_bytes_limit_test;	/* dev/test: lower PGC_WRITE_ROW_BYTES_MAX */

/* Phase 6 GUCs (spec 8.3) */
extern bool pgcolumnar_enable_vectorization;	/* vectorized aggregate path */
extern bool pgcolumnar_enable_group_vectorization;	/* GROUP BY vectorized agg (#289) */
extern bool pgcolumnar_enable_ungrouped_vector_agg;	/* filtered/extended ungrouped agg (#289) */
extern bool pgcolumnar_enable_parallel_vector_agg;	/* parallel-aware ungrouped batch fold (#289 phase 5/6) */
extern int pgcolumnar_groupagg_max_groups;	/* execution-time group-count cap; over it the query ERRORS rather than falling back (#289) */
extern bool pgcolumnar_enable_read_stream;	/* stream/prefetch block reads (PG17+) */
extern bool pgcolumnar_enable_index_only_scan;	/* allow index-only scans (gap 28) */
extern bool pgcolumnar_bulk_parallel_writer;	/* internal: parallel_copy loader skips the storage-row creation lock (#300) */
extern Oid pgcolumnar_parallel_copy_target;	/* internal: a single-table parallel_copy loader's target, whose absent storage rows it refuses (#2161) */
extern int pgcolumnar_parallel_copy_open_hold_ms;	/* dev/test: parallel_copy loaders after the first wait before opening the target (#2187) */
extern bool pgcolumnar_parallel_flush;	/* dispatch the per-column stripe flush across bgworkers (#445 slice 3) */
extern bool pgcolumnar_enable_projection_scan;	/* scan a covering projection (gap 26) */
extern bool pgcolumnar_enable_sorted_pathkeys;	/* advertise a sorted run's order (#751) */
extern bool pgcolumnar_enable_index_fetch_penalty;	/* price a columnar index scan's per-row fetch (#355) */

/*
 * Statement-scoped by-row-number fetch cache cap (pgcolumnar_reader.c). Named here
 * so the index-fetch cost model (#355) can tell when a stripe is too wide to be
 * retained across fetches and must be treated as re-decoded per row.
 */
#define COLUMNAR_FETCH_CACHE_MAX_BYTES	(32 * 1024 * 1024)

/* issue #5: concurrent unique-key insert serialization */
extern bool pgcolumnar_enable_unique_lock;	/* serialize same-key inserters */
extern int pgcolumnar_unique_lock_buckets;	/* advisory-lock buckets per index */
extern int	pgcolumnar_unique_lock_hold_ms;	/* dev/test: pause between a key's two locks (#2377) */

/* -------------------------------------------------------------------------
 * Metapage (spec 3)
 * ------------------------------------------------------------------------- */
typedef struct PgColumnarMetapage
{
	uint32		versionMajor;
	uint32		versionMinor;
	uint64		storageId;
	uint64		reservedStripeId;
	uint64		reservedRowNumber;
	uint64		reservedOffset;
	/*
	 * Set only in an unlogged relation's init fork, so a main fork has it
	 * after crash recovery copied the init fork over it (#2105). The init fork
	 * names storage id 0, so the reset table reads empty; the first writer
	 * moves it to a fresh id and, once that has committed, clears the flag.
	 * See PgColumnarPrepareUnloggedWrite.
	 */
	bool		unloggedReset;

	/*
	 * The transaction that wrote this storage as a whole-table rewrite, as a
	 * FullTransactionId (U64FromFullTransactionId), or 0 (#2298). Set by
	 * pgcolumnar.vacuum, vacuum_sorted, cluster and cluster_hilbert, which move
	 * the table to a new relfilenode. A snapshot taken before that transaction
	 * committed cannot see the rows it wrote, and the old storage is gone, so
	 * PgColumnarStorageIdForSnapshot refuses such a snapshot instead of letting
	 * it read an empty table. A metapage written before this field existed
	 * reads 0 here: PageInit zeroed the page past the struct.
	 */
	uint64		rewriteFullXid;
} PgColumnarMetapage;


/* -------------------------------------------------------------------------
 * Native format catalog row shapes (re-origination line, PGCN v1). These map
 * to pgcolumnar.storage / row_group / column_chunk (native spec section 11).
 * ------------------------------------------------------------------------- */
typedef struct NativeStorageMetadata
{
	uint64		storageId;
	Oid			relationOid;
	int			formatVersion;
	int			vectorLength;
	int			rowGroupLimit;
} NativeStorageMetadata;

typedef struct NativeRowGroupMetadata
{
	uint64		storageId;
	uint64		groupNumber;
	uint64		fileOffset;
	uint64		rowCount;
	uint64		byteLength;
	uint64		firstRowNumber;

	/*
	 * Read under a dirty snapshot only, and Invalid otherwise: the transaction
	 * still inserting this catalog row, and the one still deleting it, as
	 * HeapTupleSatisfiesDirty reported them for this tuple (#2390).
	 */
	TransactionId dirtyXmin;
	TransactionId dirtyXmax;

	ItemPointerData tid;		/* where the catalog row is, to ask for it again */

	/*
	 * This transaction wrote the group, so no other one can see it before the
	 * commit (#2694). A row_group row is inserted and deleted, never updated.
	 */
	bool		own;
} NativeRowGroupMetadata;

typedef struct NativeColumnChunkMetadata
{
	uint64		storageId;
	uint64		groupNumber;
	int			columnIndex;
	uint64		valueCount;
	const char *encodingDescriptor;	/* bytea payload */
	uint32		encodingDescriptorLen;
	int			blockCodec;			/* 0 = none */
	uint64		pageOffset;
	uint64		pageLength;
} NativeColumnChunkMetadata;

/*
 * One pgcolumnar.zone_map row (native spec 7.1, Phase D5): a Small Materialized
 * Aggregate for one vector of a column chunk (vectorIndex 0-based) or for the
 * whole column chunk (vectorIndex -1). minimum and maximum are the column's
 * value serialized with PgColumnarEncodeValue (NULL when the type has no btree
 * ordering); sum is a numeric Datum (D5a leaves it unset, hasSum false; the
 * zone-map-only aggregate that consumes it lands in D5b). value_count and
 * null_count are always present.
 */
typedef struct NativeZoneMapMetadata
{
	uint64		storageId;
	uint64		groupNumber;
	int			columnIndex;
	int			vectorIndex;		/* 0-based vector; -1 for the whole chunk */
	bool		hasMinMax;
	const char *minimum;			/* PgColumnarEncodeValue bytes, when hasMinMax */
	uint32		minimumLen;
	const char *maximum;
	uint32		maximumLen;
	bool		hasSum;				/* D5a: false; sum computed in D5b */
	Datum		sum;				/* numeric Datum when hasSum */
	uint64		valueCount;
	uint64		nullCount;

	/*
	 * The greatest upper bound of a RANGE column's values in this unit (#1144),
	 * which is the statistic overlap and containment need. minimum/maximum are
	 * recorded under the range type's own btree ordering, which sorts by lower
	 * bound and then upper bound -- an ordering that does not bound overlap,
	 * because the lexicographically largest range is not the one reaching
	 * furthest right.
	 *
	 * THREE STATES, NOT TWO, and the third is the one a first implementation
	 * gets wrong. `max(upper(x))` in SQL SKIPS NULLs, and upper() is NULL for an
	 * unbounded-above range, so a unit holding [2020-01-03,) beside
	 * [2020-01-01,2020-01-02) would record 2020-01-02 and prune away a row that
	 * matches 2099. upper() is also NULL for an EMPTY range, which needs the
	 * opposite treatment: it must not raise the bound. The writer therefore asks
	 * upper_inf() and isempty() and never tests the bound for NULL.
	 *
	 *     hasMaxUpper = false                    no summary: never prune above
	 *     hasMaxUpper && upperUnbounded          some value has no upper bound:
	 *                                            never prune above
	 *     hasMaxUpper && !upperUnbounded         maxUpper is the bound
	 *
	 * maxUpper is a value of the range's SUBTYPE (a timestamptz for a tstzrange
	 * column), not of the column type, so it is encoded and decoded with the
	 * element type's byval/len rather than the attribute's.
	 */
	bool		hasMaxUpper;
	bool		upperUnbounded;
	const char *maxUpper;		/* PgColumnarEncodeValueByLen bytes of the subtype */
	uint32		maxUpperLen;
} NativeZoneMapMetadata;

/*
 * One pgcolumnar.bloom row (native spec 7.2, Phase D5b): a per-column-chunk bloom
 * filter over the chunk's hashable values, for equality skipping on unsorted
 * columns. filter is the PgColumnarBloomBuild byte image.
 */
typedef struct NativeBloomMetadata
{
	uint64		storageId;
	uint64		groupNumber;
	int			columnIndex;
	const char *filter;
	uint32		filterLen;
} NativeBloomMetadata;

/*
 * One columnar.delete_vector row (spec 7.5): one row per chunk group, keyed by
 * (storage_id, group_number). A set bit in the bitmap marks a deleted row; bit i
 * (0-based) corresponds to the group's i-th row (row number
 * row_group.first_row_number + i) and is stored LSB-first in byte i/8. The group
 * origin comes from the row_group, so it is not stored here.
 */
typedef struct DeleteVectorMetadata
{
	uint64		groupNumber;
	int			deletedCount;
	char	   *bitmap;			/* bitmapLen bytes, in the caller's context */
	uint32		bitmapLen;
	/* bitmapLen bytes each, or NULL: an UPDATE's or a move's deletes (#2095) */
	char	   *updated;
	char	   *moved;
	char	   *key_updated;
	/* under a dirty snapshot: the transaction still writing this version (#2390) */
	TransactionId dirtyXmin;
	bool		ownGroup;		/* a mark to write: NativeRowGroupMetadata.own of its group */
} DeleteVectorMetadata;

/*
 * Is `row` (a 0-based index within a chunk group) marked deleted in a delete
 * vector bitmap of maskLen bytes? The single source of the delete-vector bit
 * test: the seqscan, index fetch, index-only scan, per-row fetch, and buffered
 * delete-vector paths all consult it, so the bounds check and the bit math stay
 * in one place. A NULL or too-short mask means "not deleted" (the row is beyond
 * what the mask covers), which is the conservative, correct answer.
 */
static inline bool
dv_row_deleted(const char *mask, uint32 maskLen, uint64 row)
{
	return mask != NULL &&
		(row >> 3) < maskLen &&
		(mask[row >> 3] & (1 << (row & 7))) != 0;
}

/*
 * The first marked row at or after `row`, or PG_UINT64_MAX. A group's mask has a
 * bit for each of its rows, and a one-row DELETE sets one of them, so the walk
 * passes over eight unmarked bytes at a time (#2651).
 */
static inline uint64
dv_next_marked(const char *mask, uint32 maskLen, uint64 row)
{
	uint64		byte = row >> 3;
	uint8		bits;

	if (mask == NULL || byte >= maskLen)
		return PG_UINT64_MAX;
	bits = (uint8) mask[byte] & (uint8) (0xFF << (row & 7));
	while (bits == 0)
	{
		uint64		word;

		byte++;
		while (byte + sizeof(word) <= maskLen &&
			   (memcpy(&word, mask + byte, sizeof(word)), word == 0))
			byte += sizeof(word);
		if (byte >= maskLen)
			return PG_UINT64_MAX;
		bits = (uint8) mask[byte];
	}
	return (byte << 3) + pg_rightmost_one_pos32(bits);
}

/*
 * One columnar.projection row (gap 26, format 2.2). A projection is a named,
 * ordered column subset stored as its own columnar storage (projStorageId),
 * sorted on sortKey, sharing the table's row-number identity space.
 * projectionId 0 is the implicit base projection. attnums are 1-based; sortKey
 * attnums are a subset of columns.
 */
typedef struct PgColumnarProjection
{
	uint64		storageId;			/* the table's base storage id */
	int			projectionId;		/* 0 = base, 1..N additional */
	char	   *name;				/* projection name (caller's context) */
	uint64		projStorageId;		/* this projection's own storage id */
	int16	   *sortKey;			/* attnums in sort order, sortKeyLen entries */
	int			sortKeyLen;
	int16	   *columns;			/* stored attnums, columnsLen entries */
	int			columnsLen;

	/*
	 * xmin of this catalog row, as PgColumnarListProjections read it (#2291).
	 * Every path that builds a projection's storage from scratch inserts a new
	 * row for it under a new proj_storage_id (add_projection,
	 * rebuild_projections, the re-record after a rewrite, and the vacuum and
	 * cluster rewrites), so this is the transaction that wrote the storage the
	 * row names. Later writes only append row groups, each with its own xmin.
	 * The planner compares it with TransactionXmin, as it compares pg_index's
	 * xmin when indcheckxmin is set. Not filled in by callers that build a
	 * PgColumnarProjection to insert.
	 */
	TransactionId writerXmin;
} PgColumnarProjection;


/* -------------------------------------------------------------------------
 * storage layer (pgcolumnar_storage.c)
 * ------------------------------------------------------------------------- */
struct SMgrRelationData;

extern void PgColumnarReadMetapage(Relation rel, PgColumnarMetapage *meta);
extern uint64 PgColumnarStorageId(Relation rel);
extern uint64 PgColumnarStorageIdForSnapshot(Relation rel, Snapshot snapshot);
extern void PgColumnarCheckRewriteSnapshot(Relation rel, Snapshot snapshot);
extern void PgColumnarSetRewriteXid(Relation rel);

/* row number <-> item pointer (spec 6) */
extern void PgColumnarRowNumberToItemPointer(uint64 rowNumber, ItemPointer tid);
extern uint64 PgColumnarItemPointerToRowNumber(ItemPointer tid);

/* -------------------------------------------------------------------------
 * visibility map for index-only scans (pgcolumnar_visibilitymap.c, gap 28)
 * ------------------------------------------------------------------------- */
extern void PgColumnarVMClearForRow(Relation rel, uint64 rowNumber);
extern void PgColumnarVMClearForRowRange(Relation rel, uint64 firstRowNumber,
										 uint64 rowCount);
extern uint64 PgColumnarVMSetVisibleForRelation(Relation rel, BlockNumber *truncateTo);
extern void PgColumnarTruncateVMFork(Relation rel, BlockNumber limitPages);

/*
 * index maintenance for a rewrite, which inserts rows that already satisfied
 * every constraint and checks nothing (#153); the importers use
 * PgColumnarImportBegin below
 */
typedef struct PgColumnarIndexInsertState
{
	EState	   *estate;
	TupleTableSlot *slot;

	/*
	 * The executor has no "insert without checking" mode, so this path opens
	 * the indexes itself.
	 */
	int			n;
	Relation   *rels;
	IndexInfo **infos;
	ExprState **predicates;		/* partial-index predicate, or NULL */
} PgColumnarIndexInsertState;

extern PgColumnarIndexInsertState *PgColumnarIndexInsertBegin(Relation rel);
extern void PgColumnarIndexInsertRow(PgColumnarIndexInsertState *st, Relation rel,
								   Datum *values, bool *isnull,
								   uint64 rowNumber);
extern void PgColumnarIndexInsertEnd(PgColumnarIndexInsertState *st);

/*
 * The INSERT path of the importers, as COPY FROM does it (#2364, #2367): the
 * statement and row triggers, the stored generated columns, NOT NULL and CHECK,
 * the partition constraint, the index entries, unique and exclusion
 * constraints and the foreign keys, by the executor on a ResultRelInfo of the
 * target. Begin returns NULL for a relation with none of these, and Row and
 * End accept that NULL. Row returns false for a row a BEFORE trigger skipped.
 */
struct TransitionCaptureState;
typedef struct PgColumnarImportState
{
	EState	   *estate;
	ResultRelInfo *rri;
	struct TransitionCaptureState *transition;	/* REFERENCING NEW TABLE */
	bool		beforeRow;		/* has a BEFORE ROW INSERT trigger */
	bool		generated;		/* has a stored generated column */
	bool		constraints;	/* has a constraint, as CopyFrom tests it */
	bool		partition;		/* is a partition */
}			PgColumnarImportState;

extern PgColumnarImportState *PgColumnarImportBegin(Relation rel);
extern bool PgColumnarImportRow(PgColumnarImportState *st, Relation rel,
								TupleTableSlot *slot, CommandId cid);
extern void PgColumnarImportEnd(PgColumnarImportState *st);

/*
 * Virtual generated column evaluator for direct-storage exporters (#2491).
 * On PostgreSQL 18+, virtual generated columns ('v') have no stored column
 * chunks and are normally expanded by the rewriter on SELECT; export_parquet,
 * parallel_export_parquet and export_arrow bypass the rewriter and call this
 * per row after PgColumnarReadNextRow. Begin returns NULL when the relation
 * has no virtual generated columns (or on PG < 18), and Eval/End accept NULL.
 */
typedef struct PgColumnarVirtualGen PgColumnarVirtualGen;
extern PgColumnarVirtualGen *PgColumnarVirtualGenBegin(Relation rel);
extern void PgColumnarVirtualGenEval(PgColumnarVirtualGen *vg,
									 Datum *values, bool *nulls);
extern void PgColumnarVirtualGenEnd(PgColumnarVirtualGen *vg);


/* a contiguous run of all-visible row numbers (gap 28 phase 3), and the row
 * group that holds it, whose chunk-group lock VACUUM takes to set it (#2268) */
typedef struct PgColumnarRowRange
{
	uint64		firstRowNumber;
	uint64		rowCount;
	uint64		groupNumber;
}			PgColumnarRowRange;

/* row groups every one of whose rows is deleted as-of oldestXmin. Returns a
 * List of palloc'd uint64 group numbers. */
extern int64 PgColumnarRetireFullyDeletedGroups(Relation rel);
/* all-visible chunk-group row ranges: stripe committed past the horizon and no
 * deletes (committed or in-progress). Returns a List of PgColumnarRowRange *. */

/* physical reclaim: split freed ranges on allocate and coalesce on free (GUC) */
extern bool pgcolumnar_reclaim_coalesce;
extern int	pgcolumnar_index_min_blocks;

/* physical end-truncation opt-in (GUC) */
extern bool pgcolumnar_enable_end_truncation;

/* error unless the current user owns the relation (maintenance/DDL gate) */
extern void PgColumnarRequireTableOwner(Relation rel);
extern void PgColumnarRequireTableOwnerByOid(Oid relid);
extern void PgColumnarRequireTableOwnerAfterLock(Relation rel, LOCKMODE lockmode);
extern void PgColumnarRefusePartitioned(Oid relid);
extern void PgColumnarRefusePartitionedImport(Oid relid);
extern void PgColumnarCopyForCluster(Relation OldTable, Relation NewTable,
									 Relation OldIndex, double *num_tuples,
									 double *tups_vacuumed);
extern void PgColumnarRequireNoRowSecurity(Oid relid);
/* refuse when this transaction holds a lock its workers would wait on (#2183) */
extern void PgColumnarRefuseOwnLockConflict(const char *funcname, Oid relid,
											LOCKMODE workerlock);
/* does this transaction hold the storage-row lock of storageId? (#2211) */
extern bool PgColumnarStorageRowLockHeldByMe(uint64 storageId);
/* raise an older storage row before a delete flush takes a group lock (#2184) */
extern void PgColumnarRaiseStorageRowBeforeDelete(uint64 storageId);

/*
 * Assert-only invariant: a storage's live row-group footprints and its
 * free_space ranges tile the file page-aligned with no overlap. Compiled and
 * called only in assert builds (the version matrix builds with asserts).
 */
#ifdef USE_ASSERT_CHECKING
extern void PgColumnarCheckFreeSpaceNoOverlap(uint64 storageId);
#define COLUMNAR_ASSERT_NO_OVERLAP(sid) PgColumnarCheckFreeSpaceNoOverlap(sid)
#else
#define COLUMNAR_ASSERT_NO_OVERLAP(sid) ((void) 0)
#endif

/* -------------------------------------------------------------------------
 * metadata layer (pgcolumnar_metadata.c)
 * ------------------------------------------------------------------------- */
extern uint64 PgColumnarNextStorageId(void);

/* projection: needed attnos (pull_varattnos form) -> the reader's 0-based set */

extern void PgColumnarCheckNativeFormatVersion(uint64 storageId, const char *relName);
extern List *PgColumnarReadRowGroupList(uint64 storageId, Snapshot snapshot);
extern uint64 PgColumnarRowLookupSteps;	/* for a DEBUG2 line (#2664) */
extern NativeRowGroupMetadata *PgColumnarRowGroupAmong(List *groups,
													   uint64 rowNumber);
extern List *PgColumnarRowGroupAdd(List *groups, NativeRowGroupMetadata *rg);
extern List *PgColumnarReadOneRowGroup(uint64 storageId, uint64 groupNumber,
									  Snapshot snapshot);

/*
 * How many groups one caller takes one at a time through PgColumnarFindRowGroup
 * before it reads the storage's whole list instead (#2599).
 */
#define PGCOLUMNAR_FIND_GROUPS_MAX 8

/*
 * May a caller that took n groups one at a time take one more that way? At
 * SERIALIZABLE always: the list reports to SSI every writer of the table that the
 * snapshot does not see, and one group only its own (#2766).
 */
#define PgColumnarFindOneMoreGroup(n) \
	((n) < PGCOLUMNAR_FIND_GROUPS_MAX || IsolationIsSerializable())
extern bool PgColumnarRowGroupStillThere(const NativeRowGroupMetadata *rg);
extern NativeRowGroupMetadata *PgColumnarFindRowGroup(uint64 storageId, uint64 rowNumber,
													  Snapshot snapshot);
extern TransactionId PgColumnarRowGroupXmin(uint64 storageId, uint64 rowNumber);
/* #2101: a visible row group's row range, and the xmin its rows report */
typedef struct PgColumnarGroupXmin
{
	uint64		firstRow;
	uint64		rowCount;
	TransactionId xmin;
} PgColumnarGroupXmin;
extern const TupleTableSlotOps *PgColumnarSlotCallbacks(void);
extern void PgColumnarSlotNoteScan(TupleTableSlot *slot, Relation rel, Snapshot snapshot);
extern int	PgColumnarRowGroupXmins(uint64 storageId, Snapshot snapshot, bool ownOnly,
									MemoryContext cxt, PgColumnarGroupXmin **out);
extern bool PgColumnarRowGroupMoveInfo(uint64 storageId, uint64 rowNumber, TransactionId *xmin,
									   bool *hasSource, FullTransactionId *sourceXmin);
extern FullTransactionId PgColumnarGroupsSourceXmin(uint64 storageId, const uint64 *groups, int nGroups);
extern FullTransactionId PgColumnarFullXid(TransactionId xid);
extern void PgColumnarSetRewriteStamp(uint64 storageId, FullTransactionId sourceXmin);
extern void PgColumnarClearRewriteStamp(void);
extern List *PgColumnarReadZoneMapList(uint64 storageId, uint64 groupNumber,
									 Snapshot snapshot);
/*
 * #744: one scan's handle on pgcolumnar.zone_map.
 *
 * The skip loop probes zone_map once per chunk group per predicate column, and
 * each probe used to open the relation and resolve two names. This holds them
 * for the scan instead. It lives in the scan's own read state rather than in a
 * static, deliberately: a scan that ereports never runs its end hook, and a
 * shared static would then carry a Relation the resource owner has already
 * released into the NEXT scan. Per-scan, the pointer dies with the scan, and on
 * abort the resource owner releases the relation silently (resowner.c prints
 * leak warnings only when isCommit).
 *
 * probes and opens are the pair that makes the saving measurable rather than
 * asserted: without the cache they are equal, with it opens is 1.
 */
typedef struct PgColumnarZoneMapSession
{
	Relation	rel;
	Oid			idxOid;
	uint64		probes;
	uint64		opens;
	/*
	 * What this session was opened for, used only in the DEBUG1 report. The
	 * planner's survival estimate holds a session of its own, and its report has
	 * to be told apart from a scan's: they interleave in one backend's log, and
	 * native_zonemap_session counts scan reports to prove a scan around an
	 * aborted one opens for itself. NULL reads as "read", so an executor scan's
	 * line is byte-identical to what #744 shipped.
	 */
	const char *what;
} PgColumnarZoneMapSession;

/* sess may be NULL, which is the old open-per-probe behaviour. */
extern NativeZoneMapMetadata *PgColumnarReadZoneMapForColumn(uint64 storageId,
									 uint64 groupNumber, int columnIndex,
									 Snapshot snapshot,
									 PgColumnarZoneMapSession *sess);
extern void PgColumnarCloseZoneMapSession(PgColumnarZoneMapSession *sess);
extern List *PgColumnarReadWholeChunkZoneMapsForColumn(uint64 storageId, int columnIndex,
													   Snapshot snapshot);
extern void PgColumnarDeleteMetadata(uint64 storageId);
extern void PgColumnarRecordRetention(uint64 storageId, uint64 groupNumber,
									  uint64 deletedCount);

/* pgcolumnar.column_extent (#1304 option 5): columnar_metadata.c */
typedef struct NativeExtentRow
{
	ItemPointerData tid;
	bool		complete;
	bool		hasValues;		/* false: the row's writer saw only NULLs */
	char	   *minimum;
	int			minimumLen;
	char	   *maximum;
	int			maximumLen;
} NativeExtentRow;
extern bool PgColumnarExtentCatalogPresent(void);
extern void PgColumnarInsertExtentRow(uint64 storageId, int columnIndex, bool complete,
									  const char *minimum, int minimumLen,
									  const char *maximum, int maximumLen);
extern List *PgColumnarReadExtentRows(uint64 storageId, int columnIndex, Snapshot snapshot);
extern void PgColumnarDeleteExtentRow(ItemPointer tid);
extern void PgColumnarForgetColumnOrdering(uint64 storageId, int columnIndex);
extern Oid	PgColumnarStorageRelationOid(uint64 storageId, Snapshot snapshot);

/* unlogged tables after a crash (#2105) */
typedef enum PgColumnarStorageRowStateKind
{
	PGCOLUMNAR_STORAGE_ROW_ABSENT,
	PGCOLUMNAR_STORAGE_ROW_OWN,
	PGCOLUMNAR_STORAGE_ROW_COMMITTED
} PgColumnarStorageRowStateKind;
extern List *PgColumnarStorageIdsOfRelation(Oid relid);
extern PgColumnarStorageRowStateKind PgColumnarStorageRowState(uint64 storageId);
extern void PgColumnarDeleteLoadFingerprints(Oid relid);
extern bool PgColumnarPrepareUnloggedWrite(Relation rel);
extern void PgColumnarMaterializeDeclaredProjections(Relation rel);

/* the extent's lifecycle: columnar_extent.c */
extern void PgColumnarExtentNote(Oid relid, uint64 storageId, int columnIndex,
								 const NativeZoneMapMetadata *z);
extern void PgColumnarExtentMarkRecompute(uint64 storageId);
extern void PgColumnarExtentPreCommit(void);
extern void PgColumnarExtentAtXactEnd(void);
extern bool PgColumnarExtentBound(Relation rel, int columnIndex, Snapshot snapshot,
								  Datum *minimum, Datum *maximum, bool *hasValues);

/* declared retention, read by pgcolumnar.expire (#403 item 5a) */
extern bool PgColumnarReadTtl(Oid relid, char **column, Interval **interval);

/* per-table options catalog (spec 7.4) */
extern bool PgColumnarReadOptions(Oid relid, PgColumnarOptions *opts);
extern int pgcolumnar_effective_stripe_row_limit(Oid relid);
extern int pgcolumnar_written_stripe_row_limit(Oid relid);
extern uint64 PgColumnarGroupsWritten(Oid relid);

/* declared physical sort key (#288); List of pstrdup'd column names, NIL if
 * none is declared. Names (not attnums) so the value survives dump/restore. */

/* projection catalog (gap 26, format 2.2). List entries are PgColumnarProjection*
 * palloc'd in the current context, ordered by projection_id. */
extern List *PgColumnarListProjections(uint64 storageId);
/*
 * A declared projection, as pgcolumnar.projection_declaration holds it: by
 * relation and by column NAME. Distinct from PgColumnarProjection, which is the
 * materialised row keyed by storage id and holding attnums (#876, #887).
 */
typedef struct PgColumnarProjectionDeclaration
{
	Oid			relid;
	char	   *name;
	ArrayType  *columns;
	ArrayType  *sortKey;
} PgColumnarProjectionDeclaration;

extern void PgColumnarRerecordProjectionsAfterRewrite(Oid relid);
extern void PgColumnarRetargetStorageRelation(Oid relid);
extern void PgColumnarSetStorageRelation(uint64 storageId, Oid relid);
extern void PgColumnarInsertProjectionRow(const PgColumnarProjection *proj);
/* The dumpable declaration behind a projection, keyed by regclass and stored as
 * column names so a dump and restore can carry it (#266). */
/* Every declaration for a relation, for the drop hook: a dropped table must not
 * leave rows behind whose regclass no longer resolves (#304). */
extern void PgColumnarDeleteProjectionRow(uint64 storageId, int projectionId);

/* whether a relation uses the columnar table access method */
extern bool PgColumnarIsColumnarRelation(Oid relid);
extern Oid	PgColumnarAmOid(void);
extern void PgColumnarAmOidCacheInit(void);

/*
 * A snapshot suitable for reading the columnar metadata catalog during a scan
 * or a DML operation. It is the given base snapshot with its command id
 * advanced so that catalog rows written earlier in this same transaction (even
 * in the current command, e.g. flushed at scan start) are visible, giving
 * same-transaction read-your-writes while preserving isolation from other
 * transactions (spec 9). Returns the base snapshot unchanged when it is not an
 * MVCC snapshot. The result is palloc'd in the current context and shares the
 * base snapshot's arrays, so the base must outlive it.
 */
extern Snapshot PgColumnarCatalogSnapshot(Snapshot base);

/* delete_vector catalog access (spec 7.5) */
extern void PgColumnarDvOwnForget(void);
extern List *PgColumnarReadDeleteVectorList(uint64 storageId, uint64 stripeId,
									 Snapshot snapshot);
/* the newest version of a group's marks (#2724) */
typedef struct PgColumnarMarksVersion
{
	ItemPointerData tid;
	TransactionId xmin;
} PgColumnarMarksVersion;
extern bool PgColumnarMarksNewest(uint64 storageId, uint64 groupNumber,
								  PgColumnarMarksVersion *newest, bool *any);
extern bool PgColumnarMarksUnchanged(const PgColumnarMarksVersion *newest);

/* this backend's local transaction id */
#if PG_VERSION_NUM >= 170000
#define PGC_MY_LXID (MyProc->vxid.lxid)
#else
#define PGC_MY_LXID (MyProc->lxid)
#endif

/* a version of a group's marks that a snapshot does not see (#2724) */
typedef struct PgColumnarUnseenVersion
{
	PgColumnarMarksVersion at;
	TransactionId xid;			/* the top transaction that wrote it */
	int32		count;			/* the marks it holds */
	DeleteVectorMetadata *marks;	/* read when a row needs it, and perhaps kept */
} PgColumnarUnseenVersion;
typedef struct PgColumnarUnseenMarks
{
	MemoryContext cx;			/* what follows is here */
	int			nversions;
	PgColumnarUnseenVersion *versions;	/* by count */
	DeleteVectorMetadata *seen; /* the marks that the snapshot sees, or NULL */
	Size		kept;			/* bytes of marks kept in versions */
	List	   *everyRow;		/* xids, as OIDs, that concern every row */
} PgColumnarUnseenMarks;
extern void PgColumnarMarksUnseen(uint64 storageId, uint64 groupNumber, Snapshot snapshot,
								  PgColumnarUnseenMarks *out);
#define PGCOLUMNAR_EVERY_ROW PG_UINT64_MAX
extern void PgColumnarReportUnseenMark(Relation rel, PgColumnarUnseenMarks *unseen,
									   uint64 bit, Snapshot snapshot);
extern bool PgColumnarCatalogQuiet(bool quiet);
extern List *PgColumnarReadDeleteVectorListQuiet(uint64 storageId, uint64 groupNumber,
												 Snapshot snapshot);
extern List *PgColumnarReadForEstimate(uint64 storageId, Snapshot snapshot, uint64 *deleted);
extern List *PgColumnarReadDeleteVectorListEx(uint64 storageId, uint64 stripeId,
											  Snapshot snapshot, bool *sawEntry);
extern void PgColumnarUpsertDeleteVector(uint64 storageId, DeleteVectorMetadata *rm);
extern uint8 PgColumnarDeleteVectorRowKind(uint64 storageId, uint64 groupNumber,
										   uint64 bitIndex, Snapshot snapshot);
extern uint64 PgColumnarGroupDeletedCount(uint64 storageId, NativeRowGroupMetadata *rg,
									  Snapshot snapshot);

/* -------------------------------------------------------------------------
 * writer (pgcolumnar_write_state.c)
 * ------------------------------------------------------------------------- */
typedef struct PgColumnarWriteState PgColumnarWriteState;

extern PgColumnarWriteState *PgColumnarGetWriteState(Relation rel);
extern uint64 PgColumnarWriteRow(PgColumnarWriteState *writeState, Relation rel,
							   Datum *values, bool *nulls);
extern uint64 PgColumnarWriteRowCid(PgColumnarWriteState *writeState, Relation rel,
								  Datum *values, bool *nulls, CommandId cid);
extern void PgColumnarProjectionFanoutRow(Relation rel, PgColumnarWriteState *baseWs,
										uint64 rowNumber, Datum *values,
										bool *nulls);
extern void PgColumnarFlushWriteStateForRelation(Oid relid);
extern void PgColumnarResetProjectionWritersForRelation(Oid relid);
extern void PgColumnarDropProjectionsOnColumn(Relation rel, AttrNumber attnum,
											  const char *attname);

/* -------------------------------------------------------------------------
 * delete vector / delete tracking (pgcolumnar_delete_vector.c, spec 7.5, 9)
 * ------------------------------------------------------------------------- */
extern void PgColumnarFlushDeleteVectorForRelation(Relation rel);
extern void PgColumnarFlushDeleteVectorForRelid(Oid relid);
extern void PgColumnarFlushDeleteVectorsForRoom(void);

/* -------------------------------------------------------------------------
 * reader (pgcolumnar_reader.c)
 * ------------------------------------------------------------------------- */
typedef struct PgColumnarReadState PgColumnarReadState;

extern PgColumnarReadState *PgColumnarBeginRead(Relation rel, Snapshot snapshot,
											ParallelTableScanDesc parallelScan,
											Bitmapset *projectedColumns,
											int nkeys, ScanKey keys);
/* like PgColumnarBeginRead but reads an explicit storage id with an explicit
 * tuple descriptor -- used to read a projection's storage (gap 26) */
extern PgColumnarReadState *PgColumnarBeginReadWithStorage(Relation rel,
													   Snapshot snapshot,
													   uint64 storageId,
													   TupleDesc tupdesc,
													   ParallelTableScanDesc parallelScan,
													   Bitmapset *projectedColumns,
													   int nkeys, ScanKey keys);
extern bool PgColumnarReadNextRow(PgColumnarReadState *readState,
								Datum *values, bool *nulls,
								uint64 *rowNumber);

/*
 * Late materialization (#452 Phase 1a). The filter is asked whether a row can
 * survive once the columns it reads are decoded, and returns true to keep it.
 * It must read only the columns the caller marked in qualCols.
 */
typedef bool (*PgColumnarRowFilter) (void *arg);

extern void PgColumnarRescanRead(PgColumnarReadState *readState);

/*
 * The sample scan's two entry points (#2104): the row groups the reader reads,
 * and a restart of a started serial reader at one of them, ending after it.
 */
extern List *PgColumnarReadGroupList(PgColumnarReadState *readState);
extern void PgColumnarReadRestartAtGroup(PgColumnarReadState *readState,
										 int listIndex);
extern void PgColumnarReadSkipTo(PgColumnarReadState *readState, uint64 rowNumber);
extern void PgColumnarEndRead(PgColumnarReadState *readState);

/*
 * Batch-fold accessors (#289): expose the current loaded group's decoded buffer
 * so an ungrouped aggregate can fold it column-at-a-time instead of one Datum
 * tuple per row. See the block comment in pgcolumnar_reader.c for the contract.
 */

/*
 * Restrict a scan to a set of row groups (issue #149). Groups outside the set
 * are skipped without their bytes being read. Must be called before the first
 * PgColumnarReadNextRow; ngroups == 0 makes the scan return no rows.
 */
extern void PgColumnarReadRestrictToGroups(PgColumnarReadState *readState,
										 const uint64 *groupNumbers,
										 int ngroups);

/*
 * How the Parquet writer encodes its pages (#2116): the column-chunk codec (a
 * parquet.thrift CompressionCodec), the codec's level or 0 for its default, and
 * whether a column chunk may be dictionary-encoded.
 */
typedef struct PgColumnarParquetWriteOptions
{
	int			codec;
	int			level;
	bool		dictionary;
} PgColumnarParquetWriteOptions;

/* the defaults: snappy, which every build writes and reads, with dictionaries */
extern void PgColumnarParquetWriteOptionsInit(PgColumnarParquetWriteOptions *opts);
/*
 * Fill opts from the SQL arguments, refusing an unknown codec, a level out of
 * range and a level for a codec that has none (22023), and a codec this build
 * does not carry (0A000). levelIsNull means the codec's default level.
 */
extern void PgColumnarParquetParseWriteOptions(const char *codec, bool levelIsNull,
											   int32 level, bool dictionary,
											   PgColumnarParquetWriteOptions *opts);
/*
 * The same, from a call's (compression, compression_level, dictionary)
 * arguments at argument `first` onward; the defaults when the call has none.
 */
extern void PgColumnarParquetOptionsFromArgs(FunctionCallInfo fcinfo, int first,
											 PgColumnarParquetWriteOptions *opts);

/* Parquet export helpers, shared by the serial and parallel exporters
 * (src/pgcolumnar_parquet.c). A NULL opts writes with the defaults. */
extern int64 PgColumnarWriteParquetFile(Relation rel, Snapshot snapshot,
									  const char *filepath,
									  const uint64 *restrictGroups,
									  int nRestrictGroups,
									  const PgColumnarParquetWriteOptions *opts);
struct PgColumnarObjStoreConfig;
/* The same, writing a remote path with cfg (#1795); NULL is the environment. */
extern int64 PgColumnarWriteParquetFileWith(Relation rel, Snapshot snapshot,
											const char *filepath,
											const uint64 *restrictGroups,
											int nRestrictGroups,
											const struct PgColumnarObjStoreConfig *cfg,
											const PgColumnarParquetWriteOptions *opts);
/*
 * The object-store configuration a pgcolumnar_parquet server gives the current
 * user (#393 M4, #1795): endpoint and region from the server, the credential
 * triple from the user's mapping or the PUBLIC one. Reads and writes share it.
 */
extern void PgColumnarObjStoreConfigForServer(Oid serverid,
											  struct PgColumnarObjStoreConfig *cfg);
extern void PgColumnarParquetCheckExportable(Relation rel);

/*
 * Column projection on an already-opened reader (#413). The table-AM scan
 * interface has nowhere to carry a projection, so a reader obtained through it
 * reads every column; a caller that knows better narrows it here, before the
 * first read. PgColumnarReadProjectedCount reports what the reader WILL decode,
 * read off colWanted, so a caller reporting a projection cannot report one it
 * failed to apply.
 */

/*
 * Parallel scan (gap 23): point the read state at a shared atomic that hands out
 * stripe indices, so several workers scanning the same relation each claim
 * distinct stripes. Set by the custom scan's DSM init callbacks.
 */
extern void PgColumnarReadSetParallelCounter(PgColumnarReadState *readState,
										   pg_atomic_uint32 *counter);

/*
 * Chunk-group skip counters for the current scan (spec 9), used by the custom
 * scan's EXPLAIN output to show how many chunk groups the min/max skip lists
 * removed. total = read + skipped over the groups the scan has reached.
 */
extern bool PgColumnarReadSetRuntimeRange(PgColumnarReadState *readState,
										AttrNumber attno, Oid subtype,
										Datum minimum, Datum maximum);
extern void PgColumnarReadClearRuntimeRange(PgColumnarReadState *readState);
extern void PgColumnarReadSetScanKeys(PgColumnarReadState *readState,
									  int nkeys, ScanKey keys);
extern uint64 PgColumnarRuntimeGroupsRemoved(PgColumnarReadState *readState);
extern void PgColumnarReadStats(PgColumnarReadState *readState,
							  uint64 *groupsRead, uint64 *groupsSkipped,
							  uint64 *groupsTotal);
extern uint64 PgColumnarVectorsSkipped(PgColumnarReadState *readState);
extern uint64 PgColumnarVectorsDecoded(PgColumnarReadState *readState);
extern uint64 PgColumnarVectorDecodes(PgColumnarReadState *readState);
extern uint64 PgColumnarVectorsRuledOutByValue(PgColumnarReadState *readState);
extern uint64 PgColumnarZoneMapProbes(PgColumnarReadState *readState);

/* pgcolumnar.parallel_copy load dedup (#403 item 7) */
extern bool PgColumnarLoadFingerprintSeen(Oid relationOid,
										  const uint8 *fingerprint,
										  int fingerprintLen,
										  Snapshot snapshot);
extern void PgColumnarRecordLoadFingerprint(Oid relationOid,
											const uint8 *fingerprint,
											int fingerprintLen, int64 rows);
/* TRUNCATE and DROP: relid's and its partition ancestors' (#2318) */
extern void PgColumnarForgetLoadFingerprints(Oid relid);
/* a pgcolumnar rewrite's new storage, keeping the fingerprints: columnar_tableam.c */
extern void PgColumnarSetNewStorageKeepingRows(Relation rel);

/*
 * How many of the scan keys the reader was handed became skip predicates it can
 * actually exclude a chunk group with (#479). Never larger than the scan-key
 * count EXPLAIN reports as "Columnar Pushed-Down Filters", and smaller whenever
 * pgcolumnar_make_predicates dropped a key -- a cross-type pair the opfamily has
 * no ordering proc for, a strategy outside BTLess..BTGreater, a null-test or
 * row-comparison key. Those keys are still counted as pushed down, and skip
 * nothing.
 */
extern int	PgColumnarReadUsablePredicates(PgColumnarReadState *readState);

/* cached base-liveness for a projection scan (gap 26): build once per scan,
 * probe per row with a binary search instead of a per-row catalog scan */
typedef struct PgColumnarLivenessCache PgColumnarLivenessCache;
/*
 * Fetch a single row by its 1-based row number (spec 6), for the table AM's
 * fetch-by-tid callback used by UPDATE. Fills values/nulls (by-reference values
 * are allocated in the current memory context) and returns true when the row
 * exists and is not marked deleted in the delete vector.
 */
extern bool PgColumnarReadRowByNumber(Relation rel, Snapshot snapshot,
									uint64 rowNumber, Datum *values, bool *nulls);

/*
 * Decode exactly the columns in `needed` (0-based attnums); every other column
 * reads as null. An empty or NULL set decodes nothing, which is what it says:
 * this deliberately has no "NULL means all" convention, because a Bitmapset
 * cannot distinguish empty from NULL, so a caller whose computed set came out
 * empty would silently get the opposite of what it asked for. For every column
 * call PgColumnarReadRowByNumber, which takes no set.
 *
 * Decoding every column regardless makes a wide table exceed the fetch cache's
 * size cap, so the entry is dropped after every fetch and the group is decoded
 * again for the next row (issue #157).
 */
extern bool PgColumnarReadRowByNumberCols(Relation rel, Snapshot snapshot,
										uint64 rowNumber, Datum *values,
										bool *nulls, Bitmapset *needed);

/* Is the row visible? Decodes nothing. */
/*
 * The delete_vector rows of the last row group a bitmap scan's blocks were in
 * (#2108), so the blocks of one group read them once. Zeroed by the caller.
 */
typedef struct PgColumnarGroupMarks
{
	MemoryContext parent;		/* the caller's: outlives every block */
	MemoryContext cx;			/* holds marks; NULL until first used */
	bool		valid;
	uint64		storageId;
	uint64		groupNumber;
	uint64		firstRowNumber;
	uint64		rowCount;
	List	   *marks;			/* DeleteVectorMetadata *, in cx */

	/*
	 * No row group holds a row in [gapFrom, gapBelow) of the storage (#2717), as
	 * found when the registry of this transaction's writes was at gapVersion.
	 */
	uint64		gapStorageId;	/* 0: no gap is known */
	uint64		gapFrom;
	uint64		gapBelow;
	uint64		gapVersion;
} PgColumnarGroupMarks;

extern bool PgColumnarRowDeadToAll(Relation rel, uint64 rowNumber);
extern void PgColumnarNoteDeadHorizon(TransactionId horizon);
extern TransactionId PgColumnarNewestDeadHorizon(void);
extern void PgColumnarDeadHorizonShmemRegister(void);
extern void PgColumnarForgetGoneRows(Relation rel);
extern bool PgColumnarRowKnownGone(Relation rel, uint64 rowNumber);
extern bool PgColumnarRowGone(Relation rel, uint64 rowNumber, Snapshot horizon);
extern bool PgColumnarRowsInGap(Relation rel, uint64 storageId, uint64 firstRow,
								uint64 lastRow, const PgColumnarGroupMarks *memo);
extern void PgColumnarRowsLive(Relation rel, Snapshot snapshot, uint64 storageId,
							   const uint64 *rows, int nrows, bool *live,
							   PgColumnarGroupMarks *memo);
extern bool PgColumnarReadOpenRowCols(Relation rel, TransactionId openWriter,
									  uint64 rowNumber, Datum *values, bool *nulls,
									  Bitmapset *needed);
extern bool PgColumnarDecodeLiveRowCols(Relation rel, Snapshot snapshot,
										uint64 storageId, uint64 rowNumber,
										Datum *values, bool *nulls,
										Bitmapset *needed);
extern bool PgColumnarRowIsLive(Relation rel, Snapshot snapshot,
							  uint64 rowNumber);
extern bool PgColumnarRowIsLiveDirty(Relation rel, Snapshot snapshot,
									 uint64 rowNumber, bool *noGroup);

/* -------------------------------------------------------------------------
 * Decoded chunk group (pgcolumnar_vector.c aggregate path)
 *
 * A PgColumnarVector is one decoded chunk group: for each projected column, the
 * whole group's values and null flags as flat arrays, plus the per-row deleted
 * flag resolved from the delete vector. The vectorized aggregate builds a selection
 * vector over it; the scan itself is the scalar per-row
 * reader (PgColumnarReadNextRow).
 * ------------------------------------------------------------------------- */
typedef struct PgColumnarVector
{
	uint64		nrows;			/* rows in this chunk group */
	uint64		firstRowNumber; /* row number of local row 0 */
	Datum	  **values;			/* [natts]; values[c] is Datum[nrows] or NULL */
	bool	  **isnull;			/* [natts]; isnull[c] is bool[nrows] or NULL */
	bool	   *deleted;		/* [nrows]; true when row-mask-deleted */
} PgColumnarVector;

/* value stream encode/decode shared by writer and reader */
/*
 * A range predicate's shape (#1144), and the private ScanKey flag that carries
 * it from PgColumnarBuildScanKeys to here. These ScanKeys never reach an index
 * AM -- they are built by this extension and consumed by this file -- so a
 * private high bit is safe, and it is what keeps a range key from being read as
 * a btree strategy number: RTOverlapStrategyNumber is 3, which is also
 * BTEqualStrategyNumber.
 */
#define PGC_SK_RANGE		0x8000
/*
 * Numbered ABOVE the btree strategies on purpose. 1 and 2 are BTLess and
 * BTLessEqual, and a range predicate travels through code that switches on
 * `strategy`; two meanings sharing a number is how one of them gets read as the
 * other. Nothing here is a btree strategy, so nothing may collide with one.
 */
#define PGC_RANGE_OVERLAP		101
#define PGC_RANGE_CONTAINS_ELEM	102

extern void PgColumnarEncodeValue(StringInfo buf, Form_pg_attribute att,
								Datum value);
extern void PgColumnarEncodeValueByLen(StringInfo buf, bool byval, int16 len,
									   Datum value);
extern Datum PgColumnarDecodeValueByLen(bool byval, int16 len, char **cursor,
										const char *end,
										MemoryContext targetContext);
extern Datum PgColumnarDecodeValue(Form_pg_attribute att, char **cursor,
								 const char *end, MemoryContext targetContext);

/* -------------------------------------------------------------------------
 * lightweight value-stream encodings (pgcolumnar_encoding.c, I1)
 * ------------------------------------------------------------------------- */
extern int PgColumnarEncodeChunk(const char *raw, uint32 rawLen,
							   Form_pg_attribute att, uint64 valueCount,
							   const char *fsstTable, uint32 fsstTableLen,
							   char **out, uint32 *outLen);
extern char *PgColumnarDecodeChunk(const char *enc, uint32 encLen,
								 int encodingType, Form_pg_attribute att,
								 uint64 valueCount, uint32 rawLen,
								 const char *fsstTable, uint32 fsstTableLen,
								 MemoryContext cx);
extern const char *PgColumnarEncodingName(int encodingType);

/*
 * Build one FSST symbol table for a whole column chunk from a sample of its
 * concatenated varlena value streams (E3b). Returns true and sets *tableOut /
 * *tableLenOut (palloc'd, serialized as [uint8 nSym][ nSym x (uint8 len, bytes)])
 * when a table was built; false for non-varlena columns or when no useful table
 * exists. The table is passed back into PgColumnarEncodeChunk / PgColumnarDecodeChunk
 * as fsstTable so the per-vector build cost is paid once per chunk.
 */
extern bool PgColumnarFsstBuildChunkTable(const char *corpus, uint32 corpusLen,
										Form_pg_attribute att,
										char **tableOut, uint32 *tableLenOut);
/* Cheap distinct-count pre-check: true when dictionary encoding wins outright, so
 * the costly FSST table build can be skipped with byte-identical output (#155). */
extern bool PgColumnarFsstDictWins(const char *corpus, uint32 corpusLen);

/*
 * True when encoding the chunk with the table just built is still a win after
 * the block compressor runs over the result, judged on the same sample the
 * table was trained on. The per-vector test inside PgColumnarEncodeChunk compares
 * uncompressed lengths, which is the wrong objective when a codec is configured:
 * FSST codes are smaller than repetitive text but much less compressible, so
 * FSST can win every vector and still enlarge the chunk. Callers pass NULL for
 * fsstTable when this returns false.
 */
extern bool PgColumnarFsstHelpsCompressed(const char *corpus, uint32 corpusLen,
										const char *table, uint32 tableLen,
										int compressionType,
										int compressionLevel);

/* -------------------------------------------------------------------------
 * per-chunk bloom filters (pgcolumnar_bloom.c, I7)
 * ------------------------------------------------------------------------- */
extern bool PgColumnarBloomBuild(const uint32 *hashes, uint32 n,
							   char **out, uint32 *outLen);
extern bool PgColumnarBloomProbe(const char *bloom, uint32 bloomLen, uint32 hash);

/*
 * True when a column of the given collation can carry a bloom filter (I7/gap 25):
 * a non-collatable type (InvalidOid), or a deterministic collation, so equal
 * values are byte-identical and hash consistently between build and probe.
 * Nondeterministic collations return false and are left unbloomed.
 */
extern bool PgColumnarCollationIsDeterministic(Oid collid);

/* a composite, or a type that contains one: its stored statistics go stale (#2631) */
extern bool PgColumnarTypeHasComposite(Oid typid);

/* -------------------------------------------------------------------------
 * compression-block run iterator (pgcolumnar_encoding.c, I2)
 *
 * Exposes a column chunk's (non-null) values as a sequence of (value, run
 * length) pairs so operators run once per run instead of once per row (I3
 * compressed execution). It iterates the decoded raw value stream and coalesces
 * adjacent equal fixed-width values, so a repetitive or run-length-encoded
 * column yields long runs. Fixed-width columns only.
 * ------------------------------------------------------------------------- */
typedef struct PgColumnarBlockReader
{
	const char *raw;			/* raw value stream (packed fixed-width values) */
	uint64		valueCount;		/* number of values in the stream */
	int			width;			/* bytes per value (attlen) */
	uint64		pos;			/* next value index */
} PgColumnarBlockReader;

extern void PgColumnarBlockReaderInit(PgColumnarBlockReader *br, const char *raw,
									uint64 valueCount, int width);

/*
 * Yield the next run: *valBytes points at the run's value (width bytes, valid
 * while the underlying stream is), *runLen is how many consecutive values equal
 * it. Returns false at end of stream.
 */
extern bool PgColumnarBlockNextRun(PgColumnarBlockReader *br,
								 const char **valBytes, uint64 *runLen);

/* -------------------------------------------------------------------------
 * compression (pgcolumnar_compression.c, spec 5)
 * ------------------------------------------------------------------------- */
extern bool PgColumnarCompressValueStreamBelow(const char *raw, uint32 rawLen,
											   int requestedType, int level,
											   uint32 limit,
											   char **outData, uint32 *outLen,
											   int *usedType, int *usedLevel);
extern void PgColumnarCompressValueStream(const char *raw, uint32 rawLen,
										int requestedType, int level,
										char **outData, uint32 *outLen,
										int *usedType, int *usedLevel);
extern char *PgColumnarDecompressValueStream(const char *comp, uint32 compLen,
										   int compressionType, uint32 rawLen,
										   MemoryContext targetContext);


/* -------------------------------------------------------------------------
 * advisory-lock classes (issue #430)
 *
 * locktag_field4 discriminates advisory lock spaces, and PostgreSQL's own
 * SQL-callable functions already own two values. From lockfuncs.c:
 *
 *     field4: 1 if using an int8 key, 2 if using 2 int4 keys
 *
 * so pg_advisory_lock(bigint) is class 1 and pg_advisory_lock(int4, int4) is
 * class 2, and NOTHING ELSE reachable from SQL sets this field. We used to use
 * 1 and 2, which made our internal locks bit-identical to a user's: the
 * unique-key lock was exactly pg_advisory_lock(indexOid, bucket). An
 * application holding that tag blocked our inserts, and we blocked it, silently
 * and with no bad query to point at.
 *
 * Any value above 2 is unreachable from SQL, so these three cannot be taken by
 * an application at all. They are distinct from each other as well, which is
 * what the previous comment in pgcolumnar_unique.c wanted and did not achieve:
 * there were three uses across two classes, and the storage-row lock shared
 * class 2 with the unique-key lock.
 *
 * These values are part of the on-the-wire lock protocol between backends, so
 * two backends running different builds would not exclude each other. That is a
 * restart rather than a rolling upgrade, which this extension already requires
 * because it loads through shared_preload_libraries.
 * ------------------------------------------------------------------------- */
#define PGCOLUMNAR_LOCKCLASS_DELETE_VECTOR	101
#define PGCOLUMNAR_LOCKCLASS_STORAGE_ROW	102
#define PGCOLUMNAR_LOCKCLASS_UNIQUE_KEY		103
#define PGCOLUMNAR_LOCKCLASS_ROW_IDENTITY	104
#define PGCOLUMNAR_LOCKCLASS_EXTENT			105
/*
 * parallel_copy loader i holds this from just before it requests its lock on
 * the target until it has that lock, so a sibling that waits for it does so in
 * the lock manager, where the deadlock detector can see the wait (#2187).
 */
#define PGCOLUMNAR_LOCKCLASS_PCOPY_OPEN		106
/*
 * The parallel_copy coordinator, and each loader, holds this from just after it
 * connects, so the calling backend waits for it in the lock manager rather than
 * on a latch, and the deadlock detector sees that wait (#2229).
 */
#define PGCOLUMNAR_LOCKCLASS_PCOPY_RUN		107
/*
 * The rewrite turnstile of one storage (#2185). recluster and compact_rewrite
 * take it before their row-group locks and keep it to commit; a DELETE or
 * UPDATE planned in a transaction that holds no row-group or storage-row lock
 * yet waits a bounded time for it to come free (see
 * PgColumnarRewriteTurnstileBeforeWrite in columnar_metadata.c). 108 is
 * taken by #2245.
 */
#define PGCOLUMNAR_LOCKCLASS_REWRITE_TURNSTILE	109

/*
 * Each parallel_export_parquet worker holds this from just after it connects,
 * so the calling backend waits for it in the lock manager rather than on a
 * latch, and the deadlock detector sees that wait (#2245).
 */
#define PGCOLUMNAR_LOCKCLASS_PEXPORT_RUN	108

/*
 * Each parallel_flush worker holds this from just before it connects, so the
 * inserting backend waits for it in the lock manager rather than on a latch,
 * and the deadlock detector sees that wait (#2256). 109 is kept for the rewrite
 * turnstile (#2253).
 */
#define PGCOLUMNAR_LOCKCLASS_PFLUSH_RUN		110

/*
 * A reset unlogged table's move to a fresh storage id, keyed by the relation's
 * oid rather than a storage id: the storage id is what is being replaced. Taken
 * by PgColumnarPrepareUnloggedWrite and held to transaction end (#2105).
 */
#define PGCOLUMNAR_LOCKCLASS_UNLOGGED_RESET	111

/*
 * The row-identity lock of a whole storage (#2371), for a transaction that has
 * already taken pgcolumnar.row_lock_buckets class-104 buckets. It holds this in
 * ShareLock to transaction end in place of further buckets; a same-row probe
 * takes it in RowExclusiveLock and releases it at once, so it waits for every
 * such transaction and for no other probe. See columnar_row_lock.c.
 */
#define PGCOLUMNAR_LOCKCLASS_ROW_STORAGE	112

/*
 * The unique-key lock of a whole index (#2377). Past its transaction's budget of
 * class-103 buckets, an insert holds it in ExclusiveLock to transaction end instead
 * of a new bucket, and probes the key's bucket. Inside the budget an insert holds the
 * bucket and probes this in RowShareLock, as does a waiter for a key. See
 * columnar_unique.c.
 */
#define PGCOLUMNAR_LOCKCLASS_UNIQUE_INDEX	113

/*
 * Row locks (#2095; design/ISSUE_2095_ROW_LOCKING.md). ROW_TAG is one row's tag,
 * keyed by (storage id, row number), held to transaction end in heap's mapping of
 * the four row-lock modes. ROW_GATE is a storage's gate, keyed by (storage id, 0):
 * below the budget a locker holds it only across a grant that does not wait, and
 * past the budget it holds it in its mode to commit. GROUP_PIN and STORAGE_PIN keep
 * online rewrites off a locked row's group (section 8).
 */
#define PGCOLUMNAR_LOCKCLASS_ROW_TAG		114
#define PGCOLUMNAR_LOCKCLASS_ROW_GATE		115
#define PGCOLUMNAR_LOCKCLASS_GROUP_PIN		116
#define PGCOLUMNAR_LOCKCLASS_STORAGE_PIN	117

/* -------------------------------------------------------------------------
 * concurrent unique-key insert serialization (pgcolumnar_unique.c, issue #5)
 *
 * Before an inserted row is handed to the executor's index maintenance, the
 * table AM insert paths call PgColumnarLockUniqueKeys to take a transaction-
 * scoped advisory lock per applicable unique index key, so a concurrent
 * inserter of an equal key serializes behind this transaction until it commits
 * (and has therefore flushed its row), at which point the ordinary btree
 * uniqueness check catches the duplicate. See pgcolumnar_unique.c.
 * ------------------------------------------------------------------------- */
extern void PgColumnarLockUniqueKeys(Relation rel, TupleTableSlot *slot);
extern void PgColumnarUniqueAttemptStart(void);
extern void PgColumnarUniqueAttemptRow(uint64 rowNumber);
extern void PgColumnarUniqueAttemptWithdraw(uint64 rowNumber);
extern void PgColumnarWaitUniqueKey(Relation rel, Oid indexOid, TupleTableSlot *slot);
extern void PgColumnarUniqueInit(void);

/* -------------------------------------------------------------------------
 * concurrent same-row UPDATE/DELETE serialization (pgcolumnar_row_lock.c,
 * issue #5, the UPDATE facet). The write paths call PgColumnarRowWriteConflict
 * before marking the old row deleted, to serialize on the row identity and turn
 * a lost update into a retryable serialization_failure. See columnar_row_lock.c.
 * ------------------------------------------------------------------------- */
extern bool pgcolumnar_enable_row_update_lock;
extern int	pgcolumnar_row_lock_buckets;
extern int	pgcolumnar_row_lock_hold_ms;	/* dev/test: pause inside a same-row probe (#2376) */
extern bool PgColumnarRowWriteConflict(Relation rel, ItemPointer otid,
									   CommandId cid, bool wait,
									   TM_FailureData *tmfd, TM_Result *result);
extern void PgColumnarSerializeFlushRows(uint64 storageId, const uint64 *rows,
										 int nrows);
extern bool PgColumnarSerializeRowNow(Relation rel, uint64 rowNumber, bool *taken);
extern bool PgColumnarWriteRowLive(Relation rel, uint64 storageId, uint64 rowNumber);
extern void PgColumnarSerializeRowGiveBack(Relation rel, uint64 rowNumber);
extern void PgColumnarRowLockHold(void);

/* dev/test: where step 4d pauses for pgcolumnar.row_lock_hold_ms (#2095) */
#define PGCOLUMNAR_COUNT_HOLD_NONE		0
#define PGCOLUMNAR_COUNT_HOLD_PUBLISH	1	/* a writer, before its publish hold */
#define PGCOLUMNAR_COUNT_HOLD_POINTER	2	/* a writer, between publish and pointer */
#define PGCOLUMNAR_COUNT_HOLD_LOCKER	3	/* a locker, after its tag, before the marks */
#define PGCOLUMNAR_COUNT_HOLD_PIN		4	/* a locker, after its tag, before its pin (step 5) */
#define PGCOLUMNAR_COUNT_HOLD_TEST		5	/* a writer, between publish and tag test (#2461) */
#define PGCOLUMNAR_COUNT_HOLD_GATE		6	/* a writer, holding its own mode's gate in its tag test */
#define PGCOLUMNAR_COUNT_HOLD_REWRITTEN	7	/* a follow, once it read that a rewrite moved its row */
#define PGCOLUMNAR_COUNT_HOLD_RETAKE	8	/* a follow, after its wait, before it takes the tag again */
#define PGCOLUMNAR_COUNT_HOLD_REFUSED	9	/* a writer, after a refused publish, before its lookup */
#define PGCOLUMNAR_COUNT_HOLD_PREMARK	10	/* a writer, after its check, before its mark's pin (#2543) */
#define PGCOLUMNAR_COUNT_HOLD_PRETAG	12	/* a locker, before it takes the row's tag (#2520) */
#define PGCOLUMNAR_COUNT_HOLD_CAPTURE	13	/* a non-key UPDATE, reading the old row's tag holders (#2545) */
#define PGCOLUMNAR_COUNT_HOLD_LIVE		14	/* a locker, once its row is found live, before it reads the row (#2719) */
#define PGCOLUMNAR_COUNT_HOLD_MARKS		15	/* a dirty read, between a row's group and its delete marks (#2721) */
#define PGCOLUMNAR_COUNT_HOLD_MARKROW	16	/* a dirty read, between a marks row's index entry and the row (#2721) */
#define PGCOLUMNAR_COUNT_HOLD_ENTRY		17	/* a dirty read, between an index entry and its row (#2723) */
#define PGCOLUMNAR_COUNT_HOLD_DECODE	18	/* a dirty read, between finding a row and decoding it (#2727) */
extern int	pgcolumnar_row_lock_count_hold;
extern void PgColumnarRowCountHold(int point);
extern int	PgColumnarRowTagHolders(Relation rel, uint64 rowNumber,
									TransactionId **xids);
extern void PgColumnarRowTagTestWrite(Relation rel, uint64 rowNumber,
									  LockTupleMode mode);
extern bool PgColumnarRowTagTestWriteTry(Relation rel, uint64 rowNumber,
										 LockTupleMode mode);
extern bool PgColumnarRowTagHeldAgainst(Relation rel, uint64 rowNumber, uint8 kind);
/*
 * flags for *fresh returned by PgColumnarRowTagLock (#2095, #2474 review).
 * The gate bits record every acquisition taken by this call (LOCKACQUIRE_OK or
 * LOCKACQUIRE_ALREADY_HELD) so releasing one count on skip balances exactly
 * this call without dropping any gate count held before this call.
 */
#define PGCOLUMNAR_ROW_FRESH_TAG		0x01	/* below-budget row tag newly taken */
#define PGCOLUMNAR_ROW_FRESH_ESC_GATE	0x02	/* escalators' gate count taken by this call */
#define PGCOLUMNAR_ROW_FRESH_MODE_GATE	0x04	/* mode gate count taken by this call */

extern TM_Result PgColumnarRowTagLock(Relation rel, uint64 rowNumber,
									  LockTupleMode mode,
									  LockWaitPolicy waitPolicy, uint8 *fresh);
extern bool PgColumnarRowLockHeldByMe(Relation rel, uint64 rowNumber);
extern void PgColumnarRowTagRelease(Relation rel, uint64 rowNumber,
									LockTupleMode mode, uint8 fresh);
extern TM_Result PgColumnarRowGroupPin(Relation rel, uint64 rowNumber,
									   LockTupleMode mode,
									   LockWaitPolicy waitPolicy, uint8 *fresh);
/* the one pin acquisition a call made, to give back (#2425) */
typedef struct PgColumnarPinTaken
{
	bool		held;			/* the call took tag once more */
	bool		counted;		/* ... newly, counted against the budget */
	LOCKTAG		tag;
} PgColumnarPinTaken;
extern TM_Result PgColumnarRowGroupPinTaken(Relation rel, uint64 rowNumber,
											LockTupleMode mode,
											LockWaitPolicy waitPolicy, uint8 *fresh,
											PgColumnarPinTaken *taken);
extern void PgColumnarRowGroupPinGiveBack(PgColumnarPinTaken *taken);
extern void PgColumnarRowGroupPinPass(uint64 storageId, uint64 groupNumber);
extern void PgColumnarRowGroupPinHold(uint64 storageId, uint64 groupNumber);
extern bool PgColumnarRewriteTryStoragePin(uint64 storageId);
extern bool PgColumnarRewriteTryGroupPin(uint64 storageId, uint64 groupNumber);
extern void PgColumnarRewriteUnpinGroup(uint64 storageId, uint64 groupNumber);
extern void PgColumnarUpdateMemoStatementStart(void);
extern void PgColumnarUpdateMemoNote(uint64 newStorageId, uint64 newRowNumber,
									 uint64 oldStorageId, uint64 oldRowNumber);
extern void PgColumnarUpdateMemoMoveDelete(uint64 oldStorageId, uint64 oldRowNumber,
										   CommandId cid);
extern void PgColumnarUpdateMemoMoveInsert(Relation rel, uint64 newRowNumber,
										   CommandId cid);
extern void PgColumnarUpdateMemoSubXactAbort(SubTransactionId mySubid);
extern void PgColumnarUpdateMemoXactEnd(void);
extern void PgColumnarUpdateMemoCheckSelf(Relation rel, uint64 rowNumber);
extern bool PgColumnarHasUniqueIndex(Relation rel);
extern NativeRowGroupMetadata *PgColumnarLookupRowGroup(uint64 storageId,
														 Snapshot metaSnapshot,
														 uint64 rowNumber);

/* -------------------------------------------------------------------------
 * planner integration (pgcolumnar_customscan.c, spec 8.3, 9)
 * ------------------------------------------------------------------------- */

/*
 * The single registered CustomScanMethods, shared by the base custom scan and
 * the vectorized aggregate. The create-state callback dispatches on scanrelid:
 * a scanrelid==0 upper node is the vectorized aggregate.
 */
extern const CustomScanMethods pgcolumnar_scan_methods;
extern bool pgcolumnar_enable_join_runtime_filter;
extern void PgColumnarRuntimeFilterInit(void);
extern void PgColumnarAttachRuntimeBloom(PlanState *scanState,
										 void *filter, AttrNumber attno);
extern bool PgColumnarRuntimeBloomMatch(void *filter, Datum value, bool isNull);
extern bool PgColumnarAttachRuntimeRange(PlanState *scanState,
										 AttrNumber attno, Oid subtype,
										 Datum minimum, Datum maximum);
extern void PgColumnarDetachRuntimeRange(PlanState *scanState);
extern Node *PgColumnarCreateAggScanState(CustomScan *cscan);
extern Node *PgColumnarCreateGroupAggScanState(CustomScan *cscan);

/*
 * Build the chunk-group skip scan keys from a plan's restriction clauses.
 * Shared by the base custom scan and the vectorized aggregate (spec 9). Clauses
 * that are not simple "column op const" comparisons are ignored.
 */
/*
 * The chunk-group statistics every scan node reports, and the one place they are
 * printed (#495).
 *
 * Three nodes emit these lines -- the scalar custom scan and both vectorized
 * aggregates -- and each used to print its own copy. #484 had to add
 * "Usable Skip Predicates" in three places for exactly that reason, and said why
 * it could not do fewer: fixing one would leave a line of plan text meaning two
 * different things depending on which node ran. That invariant was held by
 * discipline; this holds it by structure, and pushdown_report.sh fails if a
 * fourth emitter appears.
 *
 * Two functions rather than one because the nodes interleave: the aggregate node
 * prints "Columnar Batch Fold" between the filter count and the group counters,
 * so combining them would reorder its plan output.
 */
typedef struct PgColumnarGroupStats
{
	int64		usableSkipPredicates;
	uint64		groupsTotal;
	uint64		groupsRead;
	uint64		groupsRemoved;
	uint64		vectorsSkipped;

	/*
	 * Vectors actually decoded (#452 phase 1b-i). Separate from vectorsSkipped
	 * because the two answered the same question only by accident: decode ran
	 * before the skip vector existed, so a skipped vector was decoded in full
	 * and merely not turned into Datums. "Skipped" therefore never implied "not
	 * decoded", and no counter could tell those apart until this one.
	 */
	uint64		vectorsDecoded;

	/*
	 * Vector decodes as (vector, column) PAIRS, where vectorsDecoded above counts
	 * vector POSITIONS. Two quantities, two labels (#493). Positions cannot see
	 * #452 phase 1b-ii at all: exact selection leaves the qual column decoded at
	 * every position and saves the payload columns, so the max across columns
	 * does not move while the work done falls by a factor of the column count.
	 */
	uint64		vectorDecodes;

	/*
	 * Zone-map catalog probes (#403 item 4). One index scan per (group, column)
	 * a predicate touches, so a conjunction whose EXCLUDING predicate is tried
	 * last probes every other predicate's column first, on every group it then
	 * throws away. This is the number predicate ordering moves; groups removed
	 * cannot see it, because the same groups are removed either way.
	 */
	uint64		zoneMapProbes;

	/*
	 * The subset of vectorsSkipped that exact selection ruled out (#452 phase
	 * 1b-ii), as opposed to the zone maps. Separate because "Vectors Skipped"
	 * alone stopped being one quantity the moment a second mechanism could set
	 * a bit in the same mask, and a reader cannot tell a zone map win from an
	 * exact-selection win without it (#493).
	 */
	uint64		vectorsRuledOutByValue;
} PgColumnarGroupStats;


extern ScanKey PgColumnarBuildScanKeys(List *qual, Index scanrelid,
									 TupleDesc tupdesc, int *nkeys);
extern bool PgColumnarQualsExactlyKeyed(List *qual, Index scanrelid,
									  TupleDesc tupdesc);

/*
 * How many chunk groups the planner samples when estimating how much a
 * restriction prunes (#461). Constant work per plan whatever the table's size:
 * evaluating every group is O(groups) catalog reads on every plan, including
 * plans that are discarded. Costing compares two plans, so it does not need
 * three digits of precision.
 */
#define PGCOLUMNAR_PRUNE_SAMPLE_GROUPS 32


/* -------------------------------------------------------------------------
 * vectorized aggregation and filtering (pgcolumnar_vector.c, spec 9)
 * ------------------------------------------------------------------------- */
extern void PgColumnarVectorInit(void);

/*
 * The vectorized predicate machinery that used to be declared here is private to
 * pgcolumnar_vector.c. PgColumnarVecRowPasses and PgColumnarVecSelect were exported
 * with no call site anywhere in the tree and are gone; see issue #200. What
 * remains of it is a convertibility probe the planner uses, and it has no
 * business outside that file.
 */

/* -------------------------------------------------------------------------
 * Reading a varlena header out of a packed value buffer
 * ------------------------------------------------------------------------- */

/*
 * VARSIZE_ANY for a pointer that may not be aligned.
 *
 * Values in a chunk's raw buffer are packed end to end with no alignment
 * padding, so a four-byte varlena header starts wherever the previous value
 * ended. VARSIZE_ANY reads that header by casting to varattrib_4b and loading a
 * uint32, which is undefined behaviour on an unaligned address: it happens to
 * work on x86_64 and is a SIGBUS on a strict-alignment target; unaligned reads
 * are covered by the sanitizer gate, though non-x86_64 architectures are
 * untested (docs/limitations.md).
 *
 * This is not a crafted-input problem. An ordinary INSERT of low-cardinality
 * text reports it six times under UBSAN, because encode_dict walks exactly such
 * a buffer. It was found by the #214 fuzzer only in the sense that the fuzzer is
 * why there was a sanitizer build to see it with.
 *
 * A one-byte header carries its length in the first byte, so it needs no
 * alignment and goes through the ordinary macro.
 *
 * The four-byte case decodes the copied header itself rather than handing an
 * aligned local back to VARSIZE_4B. That was the first attempt and it is also
 * undefined: VARSIZE_4B casts its argument to varattrib_4b, and a uint32 local
 * is not large enough for that type, which UBSAN reports as "insufficient space
 * for an object of type 'varattrib_4b'". Trading an alignment fault for a
 * type-size fault is not a fix. The shift and mask below mirror varatt.h
 * exactly, including its endianness split, which is the only part worth
 * duplicating.
 */
static inline uint32
PgColumnarVarSizeAnyUnaligned(const char *p)
{
	uint32		hdr;

	if (VARATT_IS_1B(p) || VARATT_IS_1B_E(p))
		return (uint32) VARSIZE_ANY(p);

	memcpy(&hdr, p, sizeof(hdr));
#ifdef WORDS_BIGENDIAN
	return hdr & 0x3FFFFFFF;
#else
	return (hdr >> 2) & 0x3FFFFFFF;
#endif
}

/*
 * Bounded variant, for a varlena decoded from native storage. The value's length
 * prefix is stored, not computed, so a corrupt native chunk (bit rot, or a
 * hand-written stripe) can declare a value that runs past its decoded buffer --
 * an out-of-bounds read -- and if the prefix carries the external-TOAST tag, the
 * value is later detoasted through a pointer that points at nothing. `end` is one
 * past the last valid byte of the value stream. This refuses a value that starts
 * at or past `end`, a 4-byte header whose bytes are not all in range, an external
 * TOAST tag (native storage stores only inline, detoasted values), or a length
 * that would read past `end`. A valid inline value is unaffected: its stored
 * length always fits. Returns the value's total size in bytes.
 */
static inline uint32
PgColumnarVarSizeAnyUnalignedBounded(const char *p, const char *end)
{
	uint32		len;

	if (p >= end)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("pgcolumnar: varlena value starts at or past the value stream end")));
	if (VARATT_IS_EXTERNAL(p))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("pgcolumnar: external TOAST pointer in a native value stream")));
	if (!VARATT_IS_1B(p) && (Size) (end - p) < sizeof(uint32))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("pgcolumnar: varlena header runs past the value stream end")));
	len = PgColumnarVarSizeAnyUnaligned(p);
	if (len < 1 || (Size) (end - p) < (Size) len)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("pgcolumnar: varlena value length runs past the value stream end")));
	return len;
}

/*
 * Connect a background worker that does a caller's work, and act as that caller
 * (#1585, #1612). The leader records the caller as userid, with its superuser flag
 * and security context (GetUserIdAndSecContext), and GetAuthenticatedUserId() as
 * authid.
 *
 * THE WORKER'S SESSION USER IS THE CALLER on every major, so a RESET ROLE inside the
 * worker (a copy trigger can run one) lands on the caller and not on some other user.
 * On 17 and later the worker connects as the caller, with the login check bypassed,
 * as it always did. Before 17 there is no such bypass and a NOLOGIN caller cannot be
 * connected as, so the worker connects as the authenticated user, which logged in, and
 * then makes the caller its session user. Connecting as the authenticated user and
 * stopping there made it the session user: a trigger's RESET ROLE then became that
 * user, the copy PREPAREd as it, and the leader could not finish the transaction
 * (#1612 review).
 *
 * THE SECURITY CONTEXT TRAVELS TOO, as core's ParallelWorkerMain carries it, so a call
 * made inside a SECURITY DEFINER function or a security-restricted operation keeps its
 * restrictions in the worker: without it, a trigger there could switch to the session
 * user (#1612 review). It is taken inside the transaction; see
 * columnar_worker_take_context below.
 */
#include "miscadmin.h"
#include "postmaster/bgworker.h"

static inline void
columnar_worker_connect_as(Oid dbid, Oid authid, Oid userid, bool userIsSuperuser)
{
#if PG_VERSION_NUM >= 170000
	(void) authid;
	(void) userIsSuperuser;
	BackgroundWorkerInitializeConnectionByOid(dbid, userid,
											  BGWORKER_BYPASS_ALLOWCONN |
											  BGWORKER_BYPASS_ROLELOGINCHECK);
#else
	BackgroundWorkerInitializeConnectionByOid(dbid, authid, BGWORKER_BYPASS_ALLOWCONN);
	SetSessionAuthorization(userid, userIsSuperuser);	/* the current user too */
#endif
}

/*
 * Take the caller's security context, INSIDE the worker's transaction. A top-level
 * transaction must start with none -- StartTransaction asserts it, which is why core's
 * ParallelWorkerMain sets it after its transaction begins -- and commit or abort
 * restores the transaction's starting state. Set before the first transaction, an
 * assert-enabled build aborted the coordinator (#1612 review). Called by the workers
 * that run user code: the copy loader (triggers) and the export worker.
 */
static inline void
columnar_worker_take_context(Oid userid, int sec_context)
{
	SetUserIdAndSecContext(userid, sec_context);
}

#endif							/* PGCOLUMNAR_H */
