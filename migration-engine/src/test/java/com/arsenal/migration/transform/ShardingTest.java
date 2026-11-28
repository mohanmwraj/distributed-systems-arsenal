package com.arsenal.migration.transform;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import org.junit.Test;

public class ShardingTest {

    /**
     * Golden values. If this test fails, the change would move existing rows to different
     * partitions and silently duplicate them on re-migration. Do not update these numbers;
     * revert the change.
     */
    @Test
    public void partitionAssignmentIsAStableContract() {
        assertEquals(18, Sharding.partitionFor(UUID.fromString("00000000-0000-4000-8000-000000000001"), 64));
        assertEquals(13, Sharding.partitionFor(UUID.fromString("123e4567-e89b-42d3-a456-426614174000"), 64));
        assertEquals(16, Sharding.partitionFor(UUID.fromString("f47ac10b-58cc-4372-a567-0e02b2c3d479"), 64));
    }

    @Test
    public void nameBasedUuidsSpreadEvenlyAcrossPartitions() {
        int partitions = 64;
        int perPartition = 2_000;
        int[] counts = new int[partitions];
        for (int i = 0; i < partitions * perPartition; i++) {
            UUID id = UUID.nameUUIDFromBytes(("record-" + i).getBytes(StandardCharsets.UTF_8));
            counts[Sharding.partitionFor(id, partitions)]++;
        }
        for (int count : counts) {
            // A hot partition is a hot index and a hot writer shard; demand within 15% of uniform.
            assertTrue("partition count " + count, Math.abs(count - perPartition) < perPartition * 0.15);
        }
    }

    @Test
    public void rejectsNonPositivePartitionCounts() {
        assertThrows(IllegalArgumentException.class, () -> Sharding.partitionFor(UUID.randomUUID(), 0));
    }
}
