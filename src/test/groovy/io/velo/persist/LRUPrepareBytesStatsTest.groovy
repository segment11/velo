package io.velo.persist


import spock.lang.Specification

class LRUPrepareBytesStatsTest extends Specification {
    def 'test all'() {
        given:
        LRUPrepareBytesStats.list.clear()

        LRUPrepareBytesStats.add(LRUPrepareBytesStats.Type.fd_key_bucket, 'key-bucket-0', 1024 * 1024, true)
        LRUPrepareBytesStats.add(LRUPrepareBytesStats.Type.fd_chunk_data, 'chunk-data-0', 1024 * 1024, true)

        expect:
        LRUPrepareBytesStats.list.size() == 2
        LRUPrepareBytesStats.sum() == 1024 * 1024 * 2
        LRUPrepareBytesStats.sum(LRUPrepareBytesStats.Type.fd_key_bucket) == 1024 * 1024
        LRUPrepareBytesStats.sum(LRUPrepareBytesStats.Type.fd_chunk_data) == 1024 * 1024
        LRUPrepareBytesStats.sum(LRUPrepareBytesStats.Type.big_string) == 0

        when:
        LRUPrepareBytesStats.removeOne(LRUPrepareBytesStats.Type.fd_key_bucket, 'key-bucket-0')
        then:
        LRUPrepareBytesStats.list.size() == 1
    }

    def 'test list is thread safe copy on write array list and remove by slot purges slot entries'() {
        given:
        LRUPrepareBytesStats.list.clear()
        LRUPrepareBytesStats.add(LRUPrepareBytesStats.Type.big_string, '2', 3, false)
        LRUPrepareBytesStats.add(LRUPrepareBytesStats.Type.fd_key_bucket, 'key_bucket_split_0_slot_2', 4, false)
        LRUPrepareBytesStats.add(LRUPrepareBytesStats.Type.fd_chunk_data, 'chunk_data_index_0_slot_2', 5, true)
        LRUPrepareBytesStats.add(LRUPrepareBytesStats.Type.big_string, '12', 9, false)

        when:
        LRUPrepareBytesStats.removeBySlot((short) 2)

        then:
        LRUPrepareBytesStats.list instanceof java.util.concurrent.CopyOnWriteArrayList
        LRUPrepareBytesStats.list.size() == 1
        LRUPrepareBytesStats.sum() == 9
    }
}
