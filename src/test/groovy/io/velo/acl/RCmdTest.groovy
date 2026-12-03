package io.velo.acl

import spock.lang.Specification

class RCmdTest extends Specification {
    def 'test all'() {
        given:
        def one = new RCmd()
        one.allow = true
        one.type = RCmd.Type.cmd
        one.cmd = 'acl'

        expect:
        one.literal() == '+acl'
        one.match('acl', null)
        !one.match('acl_x', null)

        when:
        one.allow = false
        then:
        one.literal() == '-acl'
        one.match('acl', null)
        !one.match('acl_x', null)

        when:
        one.allow = true
        one.type = RCmd.Type.cmd_with_first_arg
        one.cmd = 'acl'
        one.firstArg = 'cat'
        then:
        one.literal() == '+acl|cat'
        one.match('acl', 'cat')
        !one.match('acl_x', 'cat')
        !one.match('acl', 'cat_x')
        !one.match('acl_x', 'cat_x')
        !one.match('acl', null)

        when:
        one.allow = false
        then:
        one.literal() == '-acl|cat'
        one.match('acl', 'cat')

        when:
        one.allow = true
        one.type = RCmd.Type.category
        one.category = Category.admin
        then:
        one.literal() == '+@admin'
        one.match('acl', null)
        !one.match('acl_x', null)
        !one.match('bitcount', null)
        !one.match('manage', null)

        when:
        one.allow = false
        then:
        one.literal() == '-@admin'
        one.match('acl', null)

        when:
        one.allow = true
        one.category = Category.read
        then:
        !one.match('manage', null)
        !one.match('acl_x', null)

        when:
        one.allow = true
        one.category = Category.all
        then:
        one.literal() == '+@all'
        one.match('acl', null)

        when:
        one.allow = true
        one.type = RCmd.Type.all
        then:
        one.literal() == '+*'
        one.match('acl', null)

        when:
        one.allow = false
        then:
        one.literal() == '-*'
        one.match('acl', null)
    }

    def 'test from literal'() {
        expect:
        RCmd.isRCmdLiteral('+acl')
        RCmd.isRCmdLiteral('-acl')
        RCmd.isRCmdLiteral('allcommands')
        RCmd.isRCmdLiteral('nocommands')
        !RCmd.isRCmdLiteral('_nocommands')
        RCmd.isAllowLiteral('+acl')
        !RCmd.isAllowLiteral('-acl')
        RCmd.isAllowLiteral('allcommands')
        !RCmd.isAllowLiteral('nocommands')
        RCmd.fromLiteral("allcommands").type == RCmd.Type.category
        RCmd.fromLiteral("nocommands").type == RCmd.Type.category

        when:
        def one = RCmd.fromLiteral('+acl')
        def two = RCmd.fromLiteral('-acl')
        def three = RCmd.fromLiteral('+acl|cat')
        def four = RCmd.fromLiteral('-acl|cat')
        def five = RCmd.fromLiteral('+@admin')
        def six = RCmd.fromLiteral('-@admin')
        def seven = RCmd.fromLiteral('+*')
        def eight = RCmd.fromLiteral('-*')
        then:
        one.allow
        one.type == RCmd.Type.cmd
        one.cmd == 'acl'
        one.firstArg == null
        !two.allow
        two.type == RCmd.Type.cmd
        two.cmd == 'acl'
        two.firstArg == null
        three.allow
        three.type == RCmd.Type.cmd_with_first_arg
        three.cmd == 'acl'
        three.firstArg == 'cat'
        !four.allow
        four.type == RCmd.Type.cmd_with_first_arg
        four.cmd == 'acl'
        four.firstArg == 'cat'
        five.allow
        five.type == RCmd.Type.category
        five.category == Category.admin
        !six.allow
        six.type == RCmd.Type.category
        six.category == Category.admin
        seven.allow
        seven.type == RCmd.Type.all
        !eight.allow
        eight.type == RCmd.Type.all

        when:
        boolean exception = false
        try {
            RCmd.fromLiteral('xxx')
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        try {
            RCmd.fromLiteral('+set*')
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        try {
            RCmd.fromLiteral('-get*')
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        def upperAdmin = RCmd.fromLiteral('+@ADMIN')
        def upperRead = RCmd.fromLiteral('+@READ')
        def mixedAdmin = RCmd.fromLiteral('+@AdMiN')
        def allCategory = RCmd.fromLiteral('+@*')
        then:
        upperAdmin.allow
        upperAdmin.type == RCmd.Type.category
        upperAdmin.category == Category.admin
        upperRead.allow
        upperRead.type == RCmd.Type.category
        upperRead.category == Category.read
        mixedAdmin.allow
        mixedAdmin.type == RCmd.Type.category
        mixedAdmin.category == Category.admin
        allCategory.allow
        allCategory.type == RCmd.Type.category
        allCategory.category == Category.all
    }

    def 'test from literal - malformed subcommand rule must throw IllegalArgumentException'() {
        when:
        RCmd.fromLiteral(literal)

        then:
        thrown(IllegalArgumentException)

        where:
        literal << ['+config|', '-config|', '+|', '+|get', '+config|get|extra']
    }

    def 'test from literal - command name is case insensitive like redis'() {
        expect:
        RCmd.fromLiteral(literal).match(cmd, null)

        where:
        literal    | cmd
        '+GET'     | 'get'
        '+Get'     | 'get'
        '-GET'     | 'get'
        '+hGetDel' | 'hgetdel'
        '-SeT'     | 'set'
    }

    def 'test from literal - uppercase command name is normalized in literal output'() {
        expect:
        RCmd.fromLiteral(literal).literal() == normalized

        where:
        literal    | normalized
        '+GET'     | '+get'
        '-HGETDEL' | '-hgetdel'
        '+SeT'     | '+set'
    }

    def 'test from literal - subcommand is case insensitive and normalized'() {
        expect:
        RCmd.fromLiteral(literal).match(cmd, firstArg)
        RCmd.fromLiteral(literal).literal() == normalized

        where:
        literal            | cmd      | firstArg | normalized
        '+CONFIG|get'      | 'config' | 'get'    | '+config|get'
        '+Config|GET'      | 'config' | 'get'    | '+config|get'
        '-CONFIG|Set'      | 'config' | 'set'    | '-config|set'
    }

    def 'test from literal rejects malformed category and empty command tokens'() {
        when:
        RCmd.fromLiteral(literal)

        then:
        thrown(IllegalArgumentException)

        where:
        literal << ['+@', '-@', '+foo@admin', '-foo@admin', '+@admin@extra', '+', '-']
    }
}
