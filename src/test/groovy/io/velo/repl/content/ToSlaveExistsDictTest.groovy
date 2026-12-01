package io.velo.repl.content

import io.activej.bytebuf.ByteBuf
import io.velo.Dict
import io.velo.DictMap
import io.velo.persist.Consts
import org.apache.commons.io.FileUtils
import spock.lang.Specification

import java.nio.ByteBuffer

class ToSlaveExistsDictTest extends Specification {
    def 'test all'() {
        given:
        HashMap<String, Dict> cacheDict = [:]
        TreeMap<Integer, Dict> cacheDictBySeq = new TreeMap<>()
        ArrayList<Integer> sentDictSeqList = []
        def content = new ToSlaveExistsDict(cacheDict, cacheDictBySeq, sentDictSeqList)

        expect:
        content.encodeLength() == 4

        when:
        def bytes = new byte[content.encodeLength()]
        def buf = ByteBuf.wrapForWriting(bytes)
        content.encodeTo(buf)
        def buffer = ByteBuffer.wrap(bytes)
        then:
        buffer.getInt() == 0

        when:
        def dict1 = new Dict(new byte[10])
        def dict2 = new Dict(new byte[20])
        def dict3 = new Dict(new byte[30])
        def dict4 = new Dict(new byte[40])
        cacheDict.put("1", dict1)
        cacheDict.put("2", dict2)
        cacheDict.put("3", dict3)
        cacheDict.put("4", dict4)
        cacheDictBySeq.put(1, dict1)
        cacheDictBySeq.put(2, dict2)
        cacheDictBySeq.put(3, dict3)
        cacheDictBySeq.put(4, dict4)
        sentDictSeqList << 1
        sentDictSeqList << 2
        def content2 = new ToSlaveExistsDict(cacheDict, cacheDictBySeq, sentDictSeqList)
        def bytes2 = new byte[content2.encodeLength()]
        def buf2 = ByteBuf.wrapForWriting(bytes2)
        content2.encodeTo(buf2)
        def buffer2 = ByteBuffer.wrap(bytes2)
        then:
        buffer2.getInt() == 2
    }

    def 'test superseded dict for re-trained prefix encodes without NPE and orders current dict last (bug 95.3)'() {
        given:
        def tmpDir = new File(Consts.testDir, 'to-slave-exists-dict-95-3')
        tmpDir.deleteDir()
        FileUtils.forceMkdir(tmpDir)

        def dictMap = DictMap.instance
        dictMap.cleanUp()
        dictMap.initDictMap(tmpDir)
        dictMap.clearAll()

        def dict1 = new Dict('dict-v1'.bytes)
        dict1.seq = 900001
        dict1.createdTime = 1000L

        def dict2 = new Dict('dict-v2'.bytes)
        dict2.seq = 100002
        dict2.createdTime = 2000L

        dictMap.putDict('user:', dict1)
        dictMap.putDict('user:', dict2)

        when: 'encode ToSlaveExistsDict while dict1 is in cacheDictBySeq but superseded in cacheDict'
        def content = new ToSlaveExistsDict(dictMap.getCacheDictCopy(), dictMap.getCacheDictBySeqCopy(), new ArrayList<Integer>())
        def encodedLen = content.encodeLength()
        def bytes = new byte[encodedLen]
        def buf = ByteBuf.wrapForWriting(bytes)
        content.encodeTo(buf)

        def buffer = ByteBuffer.wrap(bytes)
        def count = buffer.getInt()
        def decoded = []
        count.times {
            def len = buffer.getInt()
            def itemBytes = new byte[len]
            buffer.get(itemBytes)
            decoded << Dict.decode(new DataInputStream(new ByteArrayInputStream(itemBytes)))
        }

        then: 'both dicts encode cleanly with prefix user:, superseded dict first and current dict last'
        count == 2
        decoded[0].keyPrefixOrSuffix() == 'user:'
        decoded[0].dict().seq == dict1.seq
        decoded[1].keyPrefixOrSuffix() == 'user:'
        decoded[1].dict().seq == dict2.seq

        when: 'reload DictMap from dict-map.dat and encode again'
        dictMap.cleanUp()
        dictMap.initDictMap(tmpDir)
        def contentAfterReload = new ToSlaveExistsDict(dictMap.getCacheDictCopy(), dictMap.getCacheDictBySeqCopy(), new ArrayList<Integer>())
        def reloadBytes = new byte[contentAfterReload.encodeLength()]
        contentAfterReload.encodeTo(ByteBuf.wrapForWriting(reloadBytes))

        then: 'superseded dict loaded from disk still retains its prefix and encodes cleanly'
        ByteBuffer.wrap(reloadBytes).getInt() == 2

        cleanup:
        dictMap.clearAll()
        dictMap.cleanUp()
        tmpDir.deleteDir()
    }
}
