package io.velo.persist

import java.io.File

import spock.lang.Specification

class MetaChunkSegmentIndexTest extends Specification {
    final short slot = 0

    def 'test set and get'() {
        given:
        def slotDir = new File(Consts.persistDir, 'test-meta-chunk-segment-index-' + System.nanoTime())
        slotDir.mkdirs()
        def one = new MetaChunkSegmentIndex(slot, slotDir)

        when:
        one.set(10)
        then:
        one.get() == 10

        when:
        one.set(20)
        then:
        one.get() == 20

        when:
        one.setUpstreamCheckpoint(10L, 4096L)
        then:
        one.get() == 20
        one.upstreamReplId == 10L
        one.upstreamAppliedLsn == 4096L

        when:
        one.clearUpstreamCheckpoint()
        then:
        one.get() == 20
        one.upstreamReplId == 0L
        one.upstreamAppliedLsn == 0L

        when:
        one.setAll(30, 1L, 8192L)
        then:
        one.get() == 30
        one.upstreamReplId == 1L
        one.upstreamAppliedLsn == 8192L

        when:
        one.clear()
        then:
        one.get() == 0
        one.upstreamReplId == 0L
        one.upstreamAppliedLsn == 0L

        cleanup:
        one.cleanUp()
        slotDir.deleteDir()
    }
}
