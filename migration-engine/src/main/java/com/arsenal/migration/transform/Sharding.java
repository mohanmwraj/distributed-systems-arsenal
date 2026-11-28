package com.arsenal.migration.transform;

import java.util.UUID;

/**
 * Maps a record id to its Cloud SQL partition ({@code shard_id}).
 *
 * <p><b>This function is a storage contract.</b> The table is LIST-partitioned on
 * {@code shard_id}, and the primary key is {@code (shard_id, record_id)}. If the mapping ever
 * changed, a re-migrated record would land in a different partition, the upsert would not see
 * the existing row, and the table would hold a duplicate. The function is therefore pinned by
 * golden-value tests, and it uses a published mixer (the SplitMix64 finalizer) rather than
 * {@code hashCode()}, which carries no stability guarantee.
 *
 * <p>Why compute the partition in the pipeline instead of letting PostgreSQL hash-partition?
 * Because the pipeline can then group writes by partition: each SQL batch touches one partition
 * and one index, which cuts lock contention and index page churn.
 */
public final class Sharding {

    private Sharding() {
    }

    public static int partitionFor(UUID recordId, int partitions) {
        if (partitions <= 0) {
            throw new IllegalArgumentException("partitions must be positive");
        }
        long mixed = mix64(recordId.getMostSignificantBits() ^ recordId.getLeastSignificantBits());
        return (int) Math.floorMod(mixed, (long) partitions);
    }

    /** SplitMix64 finalizer (Steele, Lea and Flood, 2014): every input bit affects every output bit. */
    static long mix64(long z) {
        z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
        z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
        return z ^ (z >>> 31);
    }
}
