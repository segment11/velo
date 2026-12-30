package io.velo.command

import java.nio.ByteBuffer
import java.nio.ByteOrder

byte[] bytes = [2, 0, 0, 0]
def buf = ByteBuffer.wrap(bytes)

buf.mark()
println buf.getInt()
buf.reset()

println buf.order(ByteOrder.LITTLE_ENDIAN).getInt()
