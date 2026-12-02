package io.velo.decode

import spock.lang.Specification

class HttpHeaderBodyTest extends Specification {
    def "test feed"() {
        given:
        def h = new HttpHeaderBody()
        def h2 = new HttpHeaderBody()
        def h3 = new HttpHeaderBody()

        when:
        def getHeader = "GET / HTTP/1.1\r\nAccept: text/html\r\n\r\n".bytes
        h.feed(getHeader)
        then:
        h.fullyRead
        h.isFullyRead()
        h.action == "GET / HTTP/1.1"
        h.action() == "GET / HTTP/1.1"
        h.httpVersion == "HTTP/1.1"
        h.httpVersion() == "HTTP/1.1"
        h.requestType == "GET"
        h.requestType() == "GET"
        h.url == "/"
        h.url() == "/"
        h.contentLength() == 0
        h.headers().size() == 1
        h.header('Accept')

        when:
        def b1 = "GET /?1=1 HTTP/1.1\r\nX-Key: X-value\r\n".bytes
        def h1 = new HttpHeaderBody()
        h1.feed(b1)
        then:
        !h1.fullyRead

        when:
        b1 = "GET /?1=1 HTTP/1.1\r\nAccept: text:/html\r\n\r\n".bytes
        h1 = new HttpHeaderBody()
        h1.feed(b1)
        then:
        h1.fullyRead

        when:
        b1 = "POST /?1=1 HTTP/1.1\r\nAccept: text/html\r\nX-key: X-value\r\nContent-Length: 4\r\n\r\n1234".bytes
        h1 = new HttpHeaderBody()
        h1.feed(b1)
        then:
        h1.fullyRead

        when:
        b1 = "GET /?1=1 HTTP/1.1\r\nAccept: text/html\r\n".bytes
        h1 = new HttpHeaderBody()
        h1.feed(b1)
        then:
        !h1.fullyRead

        when:
        b1 = "GET /?1=1\r".bytes
        h1 = new HttpHeaderBody()
        h1.feed(b1)
        then:
        !h1.fullyRead

        when:
        b1 = "GET /?1=1\n\n".bytes
        h1 = new HttpHeaderBody()
        h1.feed(b1)
        then:
        thrown(IllegalArgumentException)

        when:
        b1 = "\n".bytes
        h1 = new HttpHeaderBody()
        h1.feed(b1)
        then:
        thrown(IllegalArgumentException)

        when:
        b1 = "GET /?1=1\r\nAccept: text/htm\r\n".bytes
        h1 = new HttpHeaderBody()
        h1.feed(b1)
        then:
        thrown(IllegalArgumentException)

        when:
        b1 = "GET / HTTP/1.1\r\nHost localhost\r\n\r\n".bytes
        h1 = new HttpHeaderBody()
        h1.feed(b1)
        then:
        thrown(IllegalArgumentException)

        when:
        b1 = "GET / HTTP/1.1\r\n: value\r\n\r\n".bytes
        h1 = new HttpHeaderBody()
        h1.feed(b1)
        then:
        thrown(IllegalArgumentException)

        when:
        b1 = "GET / HTTP/1.1\r\n : value\r\n\r\n".bytes
        h1 = new HttpHeaderBody()
        h1.feed(b1)
        then:
        thrown(IllegalArgumentException)

        when:
        b1 = "GET / HTTP/1.1\r\nHost : value\r\n\r\n".bytes
        h1 = new HttpHeaderBody()
        h1.feed(b1)
        then:
        thrown(IllegalArgumentException)

        when:
        b1 = "GET / HTTP/1.1\r\nHo st: value\r\n\r\n".bytes
        h1 = new HttpHeaderBody()
        h1.feed(b1)
        then:
        thrown(IllegalArgumentException)

        when:
        b1 = "GET /?1=1 HTTP/1.1\r\nAccept: text/html\r\r\r\n".bytes
        h1 = new HttpHeaderBody()
        h1.feed(b1)
        then:
        !h1.fullyRead

        when:
        b1 = "GET /?1=1 HTTP/1.1\r\nAccept: text/html\n\n\r\n".bytes
        h1 = new HttpHeaderBody()
        h1.feed(b1)
        then:
        thrown(IllegalArgumentException)


        when:
        b1 = "GET /?1=1 HTTP/1.1\r\nAccept: text/htmlxx\r\n".bytes
        h1 = new HttpHeaderBody()
        h1.feed(b1)
        then:
        !h1.fullyRead

        when:
        def postHeader = "POST / HTTP/1.1\r\nAccept: text/html\r\nX-key: X-value\r\nContent-Length: 4\r\n\r\n".bytes
        h2.feed(postHeader)
        then:
        !h2.fullyRead
        h2.action == "POST / HTTP/1.1"
        h2.httpVersion == "HTTP/1.1"
        h2.requestType == "POST"
        h2.url == "/"
        h2.contentLength() == 4
        h2.headers().size() == 3

        when:
        def postHeader22 = "POST / HTTP/1.1\r\nAccept: text/html\r\nX-key: X-value\r\nContent-Length: -1\r\n\r\n".bytes
        def h22 = new HttpHeaderBody()
        h22.feed(postHeader22)
        then:
        thrown(IllegalArgumentException)

        when:
        postHeader22 = "POST / HTTP/1.1\r\nAccept: text/html\r\nX-key: X-value\r\nContent-Length: a\r\n\r\n".bytes
        h22 = new HttpHeaderBody()
        h22.feed(postHeader22)
        then:
        thrown(IllegalArgumentException)

        when:
        def fullHttpHeaderWithBody = "POST / HTTP/1.1\r\nContent-Length: 4\r\n\r\n1234".bytes
        h3.feed(fullHttpHeaderWithBody)
        then:
        h3.fullyRead
        h3.action == "POST / HTTP/1.1"
        h3.httpVersion == "HTTP/1.1"
        h3.requestType == "POST"
        h3.url == "/"
        h3.contentLength() == 4
        h3.headers().size() == 1
        '1234' == new String(h3.body())

        when:
        def fullHttpHeaderWithLowercaseContentLength = "POST / HTTP/1.1\r\ncontent-length: 4\r\n\r\n1234".bytes
        def h4 = new HttpHeaderBody()
        h4.feed(fullHttpHeaderWithLowercaseContentLength)
        then:
        h4.fullyRead
        h4.contentLength() == 4
        h4.header('Content-Length') == '4'
        h4.header('content-length') == '4'
        '1234' == new String(h4.body())

        when:
        def getHeader2 = new byte[4097]
        def execption = false
        try {
            h.feed(getHeader2)
        } catch (IllegalArgumentException e) {
            println e.message
            execption = true
        }
        then:
        execption

        when:
        // P0 regression: HTTP body > 4096 bytes with small header must succeed
        def body5000 = ('a' * 5000).bytes
        def postHeader5000 = "POST / HTTP/1.1\r\nContent-Length: 5000\r\n\r\n".bytes
        def full5000 = new byte[postHeader5000.length + body5000.length]
        System.arraycopy(postHeader5000, 0, full5000, 0, postHeader5000.length)
        System.arraycopy(body5000, 0, full5000, postHeader5000.length, body5000.length)
        def hLargeBody = new HttpHeaderBody()
        hLargeBody.feed(full5000)
        then:
        hLargeBody.fullyRead
        hLargeBody.contentLength() == 5000
        hLargeBody.body() == body5000

        when:
        // P0 regression: fragmented header exceeding 4096 bytes must throw IllegalArgumentException (not AIOOBE)
        def hFragOverflow = new HttpHeaderBody()
        hFragOverflow.feed(('X' * 3000).bytes)
        hFragOverflow.feed(('Y' * 2000).bytes)
        then:
        thrown(IllegalArgumentException)

        when:
        // P0 regression: oversized Content-Length (and 32-bit overflow) must be rejected
        def hOverflowLen = new HttpHeaderBody()
        hOverflowLen.feed("POST / HTTP/1.1\r\nContent-Length: 67108865\r\n\r\n".bytes)
        then:
        thrown(IllegalArgumentException)

        when:
        def hMaxIntLen = new HttpHeaderBody()
        hMaxIntLen.feed("POST / HTTP/1.1\r\nContent-Length: 2147483647\r\n\r\n".bytes)
        then:
        thrown(IllegalArgumentException)
    }
}
