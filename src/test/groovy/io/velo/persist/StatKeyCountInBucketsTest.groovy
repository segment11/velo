package io.velo.persist

import java.io.File

import spock.lang.Specification

class StatKeyCountInBucketsTest extends Specification {
    final short slot = 0

    def 'test set and get'() {
        given:
        def slotDir = new File(Consts.persistDir, 'test-stat-key-count-in-buckets-' + System.nanoTime())
        slotDir.mkdirs()
        def one = new StatKeyCountInBuckets(slot, slotDir)

        expect:
        one.describeKeyCountSkew().contains('key_bucket_skew_ratio_max_to_avg=0.000000')

        when:
        short[] keyCountArray = new short[32]
        keyCountArray[10] = (short) 10
        keyCountArray[20] = (short) 20
        one.setKeyCountBatch(0, 0, keyCountArray)
        then:
        one.getKeyCountForBucketIndex(10) == 10
        one.getKeyCountForBucketIndex(20) == 20
        one.getKeyCountForOneWalGroup(0) == 30
        one.keyCount == 30

        when:
        one.setKeyCountForBucketIndex(10, (short) 11)
        then:
        one.getKeyCountForBucketIndex(10) == 11

        when:
        def one1 = new StatKeyCountInBuckets(slot, slotDir)
        then:
        one1.getKeyCountForBucketIndex(10) == 10
        one1.getKeyCountForBucketIndex(20) == 20
        one1.keyCount == 30

        cleanup:
        one.clear()
        one.cleanUp()
        one1.cleanUp()
        slotDir.deleteDir()
    }

    def 'test describe key count skew'() {
        given:
        def slotDir = new File(Consts.persistDir, 'test-stat-key-count-in-buckets-' + System.nanoTime())
        slotDir.mkdirs()
        def one = new StatKeyCountInBuckets(slot, slotDir)

        when:
        short[] keyCountArray = new short[32]
        keyCountArray[0] = (short) 10
        keyCountArray[1] = (short) 20
        keyCountArray[2] = (short) 30
        one.setKeyCountBatch(0, 0, keyCountArray)
        def str = one.describeKeyCountSkew()

        then:
        str.contains('key_bucket_key_count_total=60')
        str.contains('key_bucket_key_count_max=30')
        str.contains('key_bucket_non_empty_count=3')
        str.contains('key_bucket_skew_ratio_max_to_avg=')
        str.contains('calc_cost_ms=')

        cleanup:
        one.clear()
        one.cleanUp()
        slotDir.deleteDir()
    }
}
