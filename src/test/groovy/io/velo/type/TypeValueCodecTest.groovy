package io.velo.type

import java.lang.reflect.Modifier
import java.nio.ByteBuffer

import spock.lang.Specification

import io.velo.Dict

class TypeValueCodecTest extends Specification {
    def 'runtime-mutable static type limits are volatile'() {
        expect:
        Modifier.isVolatile(RedisHashKeys.getDeclaredField('HASH_MAX_SIZE').modifiers)
        Modifier.isVolatile(RedisHashKeys.getDeclaredField('SET_MEMBER_MAX_LENGTH').modifiers)
        Modifier.isVolatile(RedisList.getDeclaredField('LIST_MAX_SIZE').modifiers)
        Modifier.isVolatile(RedisZSet.getDeclaredField('ZSET_MAX_SIZE').modifiers)
        Modifier.isVolatile(RedisZSet.getDeclaredField('ZSET_MEMBER_MAX_LENGTH').modifiers)
        Modifier.isVolatile(RedisHH.getDeclaredField('PREFER_COMPRESS_RATIO').modifiers)
    }

    def 'decode rejects truncated header, negative size, negative body length, and corrupt zstd body'() {
        given: 'truncated header (< 14 bytes)'
        def truncated = new byte[6]

        and: 'negative size header'
        def negSize = ByteBuffer.allocate(14)
                .putShort((short) -1).putInt(0).putInt(0).putInt(0).array()

        and: 'negative body length header'
        def negBody = ByteBuffer.allocate(14)
                .putShort((short) 1).putInt(0).putInt(-10).putInt(0).array()

        and: 'corrupt compressed payload with SELF_ZSTD_DICT_SEQ'
        def corruptZstd = ByteBuffer.allocate(14 + 8)
                .putShort((short) 1).putInt(Dict.SELF_ZSTD_DICT_SEQ).putInt(32).putInt(0)
                .put([1, 2, 3, 4, 5, 6, 7, 8] as byte[]).array()

        when:
        RedisHH.decode(truncated, false)
        then:
        thrown(IllegalStateException)

        when:
        RedisHashKeys.decode(negSize, false)
        then:
        thrown(IllegalStateException)

        when:
        RedisList.decode(negBody, false)
        then:
        thrown(IllegalStateException)

        when:
        RedisZSet.decode(corruptZstd, false)
        then:
        thrown(IllegalStateException)
    }

    def 'utf8 multibyte and compressed round-trips work across all four types'() {
        given:
        def hh = new RedisHH()
        def hk = new RedisHashKeys()
        def rl = new RedisList()
        def rz = new RedisZSet()
        for (int i = 0; i < 40; i++) {
            String field = "字段_${i}_重复内容重复内容"
            hh.put(field, "值_${i}_padding_padding".bytes)
            hk.add(field)
            rl.addLast("元素_${i}_padding_padding".bytes)
            rz.add((double) i, field)
        }

        when:
        def hhDecoded = RedisHH.decode(hh.encode())
        def hkDecoded = RedisHashKeys.decode(hk.encode())
        def rlDecoded = RedisList.decode(rl.encode())
        def rzDecoded = RedisZSet.decode(rz.encode())

        then:
        hhDecoded.size() == 40
        new String(hhDecoded.get('字段_0_重复内容重复内容')) == '值_0_padding_padding'
        hkDecoded.size() == 40
        hkDecoded.contains('字段_39_重复内容重复内容')
        rlDecoded.size() == 40
        new String(rlDecoded.get(0)) == '元素_0_padding_padding'
        rzDecoded.size() == 40
        rzDecoded.get('字段_15_重复内容重复内容').score() == 15.0d
    }
}
