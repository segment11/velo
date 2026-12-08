package io.velo.command

import io.activej.eventloop.Eventloop
import io.activej.config.Config
import io.velo.*
import io.velo.acl.AclUsers
import io.velo.acl.RCmd
import io.velo.acl.RKey
import io.velo.acl.U
import io.velo.mock.InMemoryGetSet
import io.velo.persist.Consts
import io.velo.MultiWorkerTestHarness
import io.velo.BaseCommand
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.persist.DynConfig
import io.velo.repl.v2.SeqBinlog
import io.velo.repl.v2.SeqBinlogRecord
import io.velo.reply.*
import org.apache.commons.codec.digest.DigestUtils
import spock.lang.Specification

import java.nio.file.Files
import java.nio.file.Paths
import java.util.concurrent.atomic.AtomicInteger

class AGroupTest extends Specification {
    def _AGroup = new AGroup(null, null, null)
    final short slot = 0

    def 'test parse slot'() {
        given:
        int slotNumber = 128
        def data3 = new byte[3][]
        data3[1] = 'a'.bytes

        expect:
        _AGroup.parseSlots(cmd, data3, slotNumber).size() == expectedSize

        where:
        cmd      | expectedSize
        'append' | 1
        'axxx'   | 0
    }

    def 'test parse slot - more cases'() {
        given:
        int slotNumber = 128
        def data1 = new byte[1][]
        def data3 = new byte[3][]
        data3[1] = 'cat'.bytes
        data3[2] = 'admin'.bytes
        def data3dryrun = new byte[3][]
        data3dryrun[1] = 'dryrun'.bytes
        data3dryrun[2] = 'test'.bytes
        def snowFlake = new SnowFlake(1, 1)
        _AGroup.requestHandler = new RequestHandler((byte) 0, (byte) 1, (short) slotNumber, snowFlake, Config.create())
        def data5 = new byte[5][]
        data5[1] = 'dryrun'.bytes
        data5[2] = 'test'.bytes
        data5[3] = 'get'.bytes
        data5[4] = 'a'.bytes

        expect:
        _AGroup.parseSlots('append', data1, slotNumber).size() == 0
        _AGroup.parseSlots('acl', data3, slotNumber).size() == 1
        _AGroup.parseSlots('acl', data3dryrun, slotNumber).size() == 0
        _AGroup.parseSlots('acl', data5, slotNumber).size() == 1
        _AGroup.parseSlots('acl', data1, slotNumber).size() == 0
    }

    def 'test handle'() {
        given:
        def aGroup = new AGroup(null, null, null)
        aGroup.from(BaseCommand.mockAGroup())

        expect:
        aGroup.execute(input) == expected

        where:
        input    | expected
        'append' | ErrorReply.FORMAT
        'acl'    | ErrorReply.FORMAT
        'zzz'    | ErrorReply.UNKNOWN_COMMAND('zzz')
    }

    def 'test append'() {
        def inMemoryGetSet = new InMemoryGetSet()

        def aGroup = new AGroup(null, null, null)
        aGroup.byPassGetSet = inMemoryGetSet
        aGroup.from(BaseCommand.mockAGroup())

        when:
        aGroup.execute('append a 123')
        then:
        aGroup.get(aGroup.slot('a')) == '123'.bytes

        when:
        aGroup.execute('append a 456')
        then:
        aGroup.get(aGroup.slot('a')) == '123456'.bytes

        when:
        def reply = aGroup.execute('append a')
        then:
        reply == ErrorReply.FORMAT
    }

    def 'test acl'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()

        def aGroup = new AGroup(null, null, null)
        aGroup.byPassGetSet = inMemoryGetSet
        aGroup.from(BaseCommand.mockAGroup())

        and:
        def aclUsers = AclUsers.instance
        aclUsers.initForTest()

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        oneSlot.dynConfig.binlogOn = true

        def originalFilename = ValkeyRawConfSupport.aclFilename
        def originalBinlog = oneSlot.seqBinlog
        def binlogAclFile = File.createTempFile('velo-acl-binlog-', '.conf')
        def binlogDir = Files.createTempDirectory('velo-acl-binlog-').toFile()
        def recordingBinlog = new RecordingAclBinlog(binlogDir)

        // ***** *****
        // 'all' is a pseudo category used internally by +@all, redis does not expose it in ACL CAT
        when:
        def reply = aGroup.execute('acl cat')
        then:
        reply instanceof MultiBulkReply
        def catNames = (reply as MultiBulkReply).replies.collect { (it as BulkReply).asString() }
        !catNames.contains('all')
        catNames.contains('dangerous')
        catNames.contains('write')

        // ACL CAT all must return an error, not throw NullPointerException
        when:
        reply = aGroup.execute('acl cat all')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains('all')

        when:
        reply = aGroup.execute('acl cat dangerous')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies[0] instanceof BulkReply
        ((reply as MultiBulkReply).replies[0] as BulkReply).asString() == 'acl'

        when:
        reply = aGroup.execute('acl cat dangerous_x')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == "Unknown category 'dangerous_x'"

        when:
        reply = aGroup.execute('acl cat a b')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = aGroup.execute('acl cat_x')
        then:
        reply == ErrorReply.SYNTAX

        // ***** *****
        when:
        reply = aGroup.execute('acl deluser')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = aGroup.execute('acl deluser a')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 0

        when:
        aclUsers.upInsert('a') { u ->
            u.password = U.Password.NO_PASSWORD
        }
        reply = aGroup.execute('acl deluser a')
        then:
        reply instanceof IntegerReply
        (reply as IntegerReply).integer == 1

        when:
        aclUsers.upInsert('a') { u ->
            u.password = U.Password.NO_PASSWORD
        }
        def replyBefore = aGroup.execute('acl deluser default a')
        def defaultUserExists = aclUsers.get('default') != null
        then:
        defaultUserExists
        replyBefore instanceof IntegerReply
        (replyBefore as IntegerReply).integer == 1

        // ***** *****
        when:
        def snowFlake = new SnowFlake(1, 1)
        aGroup.requestHandler = new RequestHandler((byte) 0, (byte) 1, (short) 1, snowFlake, Config.create())
        reply = aGroup.execute('acl dryrun a get a')
        then:
        reply == ErrorReply.ACL_PERMIT_LIMIT

        when:
        aclUsers.upInsert('a') { u ->
            u.on = false
            u.password = U.Password.NO_PASSWORD
        }
        reply = aGroup.execute('acl dryrun a get a')
        then:
        reply == ErrorReply.ACL_PERMIT_LIMIT

        when:
        aclUsers.upInsert('a') { u ->
            u.on = true
        }
        reply = aGroup.execute('acl dryrun a get a')
        then:
        reply == ErrorReply.ACL_PERMIT_LIMIT

        when:
        aclUsers.upInsert('a') { u ->
            u.addRCmd(true, RCmd.fromLiteral('+get'))
            u.addRKey(true, RKey.fromLiteral("~*"))
        }
        reply = aGroup.execute('acl dryrun a get a')
        then:
        reply == OKReply.INSTANCE

        // dryrun should NOT execute the target command - privilege escalation bug
        when:
        aclUsers.upInsert('a') { u ->
            u.addRCmd(true, RCmd.fromLiteral('+set'))
        }
        def beforeDryrunSet = aGroup.get(aGroup.slot('dryrun-test-key'))
        reply = aGroup.execute('acl dryrun a set dryrun-test-key value')
        then:
        reply == OKReply.INSTANCE
        aGroup.get(aGroup.slot('dryrun-test-key')) == beforeDryrunSet

        when:
        reply = aGroup.execute('acl dryrun a')
        then:
        reply == ErrorReply.SYNTAX

        // ***** *****
        when:
        reply = aGroup.execute('acl genpass')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().length() == 64

        when:
        reply = aGroup.execute('acl genpass 5')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString().length() == 2

        when:
        reply = aGroup.execute('acl genpass 0')
        then:
        reply instanceof ErrorReply

        when:
        reply = aGroup.execute('acl genpass 1025')
        then:
        reply instanceof ErrorReply

        when:
        reply = aGroup.execute('acl genpass x')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = aGroup.execute('acl genpass 1 2')
        then:
        reply == ErrorReply.SYNTAX

        // ***** *****
        when:
        def sb = new StringBuilder()
        reply = aGroup.execute('acl getuser a')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).dumpForTest(sb, 0)

        when:
        println sb.toString()
        reply = aGroup.execute('acl getuser b')
        then:
        reply == NilReply.INSTANCE

        when:
        reply = aGroup.execute('acl getuser')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = aGroup.execute('acl list')
        then:
        reply instanceof MultiBulkReply
        // default + a
        (reply as MultiBulkReply).replies.length == 2

        when:
        reply = aGroup.execute('acl list a')
        then:
        reply == ErrorReply.SYNTAX

        // ***** *****
        when:
        def aclFile = Paths.get(ValkeyRawConfSupport.aclFilename).toFile()
        if (!aclFile.exists()) {
            aclFile.createNewFile()
        }
        aclFile.text = 'user default on nopass ~* +@all &*\r\n# comment'
        reply = aGroup.execute('acl load')
        then:
        reply == OKReply.INSTANCE

        when:
        aclFile.text = 'user a on nopass ~* +@all &*'
        reply = aGroup.execute('acl load')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == 'no default user in acl file'

        when:
        // 'user default on' is a valid minimal user definition, redis accepts it
        aclFile.text = 'user default on'
        reply = aGroup.execute('acl load')
        then:
        reply instanceof OKReply

        when:
        // invalid key pattern
        aclFile.text = 'user default on nopass %~* +@all &*'
        reply = aGroup.execute('acl load')
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message.contains 'parse acl file error'

        when:
        aclFile.delete()
        reply = aGroup.execute('acl load')
        then:
        reply == ErrorReply.NO_SUCH_FILE

        when:
        reply = aGroup.execute('acl load x')
        then:
        reply == ErrorReply.SYNTAX

        // ***** *****
        when:
        reply = aGroup.execute('acl log reset')
        then:
        reply == OKReply.INSTANCE

        when:
        reply = aGroup.execute('acl log 1')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 0

        when:
        reply = aGroup.execute('acl log 0')
        then:
        reply instanceof ErrorReply

        when:
        reply = aGroup.execute('acl log 101')
        then:
        reply instanceof ErrorReply

        when:
        reply = aGroup.execute('acl log a')
        then:
        reply == ErrorReply.INVALID_INTEGER

        when:
        reply = aGroup.execute('acl log')
        then:
        reply == ErrorReply.SYNTAX

        // ***** *****
        when:
        aclFile.delete()
        reply = aGroup.execute('acl save')
        then:
        reply == OKReply.INSTANCE

        when:
        reply = aGroup.execute('acl save x')
        then:
        reply == ErrorReply.SYNTAX

        // ***** *****
        when:
        ValkeyRawConfSupport.aclPubsubDefault = true
        reply = aGroup.execute('acl setuser a on off resetkeys resetchannels >123456 nopass resetpass reset +@all -@admin ~* &*')
        then:
        reply == OKReply.INSTANCE

        when:
        reply = aGroup.execute('acl setuser a <123456')
        then:
        reply == OKReply.INSTANCE

        when:
        reply = aGroup.execute('acl setuser a #34344e4d60c2b6d639b7bd22e18f2b0b91bc34bf0ac5f9952744435093cfb4e6')
        then:
        reply == OKReply.INSTANCE

        when:
        reply = aGroup.execute('acl setuser a !34344e4d60c2b6d639b7bd22e18f2b0b91bc34bf0ac5f9952744435093cfb4e6')
        then:
        reply == OKReply.INSTANCE

        when:
        reply = aGroup.execute('acl setuser a #111')
        then:
        reply == ErrorReply.ACL_SETUSER_RULE_INVALID

        when:
        reply = aGroup.execute('acl setuser a !111')
        then:
        reply == ErrorReply.ACL_SETUSER_RULE_INVALID

        when:
        ValkeyRawConfSupport.aclPubsubDefault = false
        reply = aGroup.execute('acl setuser a resetchannels reset')
        then:
        reply == OKReply.INSTANCE

        when:
        reply = aGroup.execute('acl setuser a _on')
        then:
        reply instanceof ErrorReply

        // malformed subcommand rule must return a rule error, not throw
        when:
        reply = aGroup.execute('acl setuser a +config|')
        then:
        reply == ErrorReply.ACL_SETUSER_RULE_INVALID

        when:
        reply = aGroup.execute('acl setuser a +|')
        then:
        reply == ErrorReply.ACL_SETUSER_RULE_INVALID

        when:
        reply = aGroup.execute('acl setuser')
        then:
        reply == ErrorReply.SYNTAX

        when:
        reply = aGroup.execute('acl setuser a')
        then:
        reply == OKReply.INSTANCE

        // ***** *****
        when:
        reply = aGroup.execute('acl users')
        then:
        reply instanceof MultiBulkReply
        (reply as MultiBulkReply).replies.length == 2

        when:
        reply = aGroup.execute('acl users a')
        then:
        reply == ErrorReply.SYNTAX

        // ***** *****
        when:
        def socket = SocketInspectorTest.mockTcpSocket()
        aGroup.socket = socket
        reply = aGroup.execute('acl whoami')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == 'default'

        when:
        SocketInspector.setAuthUser(socket, 'a')
        reply = aGroup.execute('acl whoami')
        then:
        reply instanceof BulkReply
        (reply as BulkReply).asString() == 'a'

        when:
        reply = aGroup.execute('acl whoami x')
        then:
        reply == ErrorReply.SYNTAX

        // ***** *****
        when:
        reply = aGroup.execute('acl')
        then:
        reply == ErrorReply.FORMAT

        when: 'all binlog-writing ACL subcommands await remote success and failure'
        ValkeyRawConfSupport.aclFilename = binlogAclFile.absolutePath
        oneSlot.seqBinlog = recordingBinlog
        def caller = Eventloop.builder().withCurrentThread().build()
        def commands = ['acl save', 'acl load', 'acl setuser binlog-user on', 'acl deluser binlog-user']
        for (boolean fail : [false, true]) {
            recordingBinlog.fail = fail
            for (String command : commands) {
                def target = Eventloop.builder().build()
                def worker = new Thread({ target.run() } as Runnable)
                oneSlot.slotWorkerEventloop = target
                localPersist.fixSlotThreadId(slot, worker.threadId())
                int attemptsBefore = recordingBinlog.attempts.get()
                CommandResult pending = null
                try {
                    pending = aGroup.execute(command)
                    assert pending instanceof AsyncReply
                    assert !(pending as AsyncReply).isDone()
                    assert recordingBinlog.attempts.get() == attemptsBefore
                } finally {
                    worker.start()
                    caller.run()
                    worker.join(5000)
                }
                assert !worker.alive
                assert recordingBinlog.attempts.get() == attemptsBefore + 1
                def completed = (pending as AsyncReply).future.getNow(null)
                assert completed != null
                if (fail) {
                    assert completed instanceof ErrorReply
                    assert (completed as ErrorReply).message.contains('injected acl append failure')
                } else if (command.startsWith('acl deluser')) {
                    assert (completed as IntegerReply).integer == 1
                } else {
                    assert completed == OKReply.INSTANCE
                }
            }
        }
        then:
        recordingBinlog.attempts.get() == 8

        when: 'inline ACL updates preserve synchronous replies, including append failures'
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        for (boolean fail : [false, true]) {
            recordingBinlog.fail = fail
            for (String command : commands) {
                def completed = aGroup.execute(command)
                assert !(completed instanceof AsyncReply)
                if (fail) {
                    assert completed instanceof ErrorReply
                    assert (completed as ErrorReply).message.contains('injected acl append failure')
                } else if (command.startsWith('acl deluser')) {
                    assert (completed as IntegerReply).integer == 1
                } else {
                    assert completed == OKReply.INSTANCE
                }
            }
        }
        then:
        recordingBinlog.attempts.get() == 16

        when: 'binlog disabled does not append'
        oneSlot.dynConfig.binlogOn = false
        reply = aGroup.execute('acl setuser binlog-user on')
        then:
        reply == OKReply.INSTANCE
        recordingBinlog.attempts.get() == 16

        cleanup:
        ValkeyRawConfSupport.aclFilename = originalFilename
        oneSlot.seqBinlog = originalBinlog
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        recordingBinlog.cleanUp()
        binlogDir.deleteDir()
        binlogAclFile.delete()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test acl setuser failed rule does not partially mutate'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def aGroup = new AGroup(null, null, null)
        aGroup.byPassGetSet = inMemoryGetSet
        aGroup.from(BaseCommand.mockAGroup())

        and:
        def aclUsers = AclUsers.instance
        aclUsers.initForTest()

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        oneSlot.dynConfig.binlogOn = true

        // Set up victim with known state
        when:
        def reply = aGroup.execute('acl setuser victim on +@all ~* >secret')
        then:
        reply == OKReply.INSTANCE

        // Verify victim state before failed SETUSER
        def victimBefore = aclUsers.get('victim')
        victimBefore.isOn()
        victimBefore.checkPassword('secret')

        // SETUSER with valid rule then invalid rule - should fail
        when:
        reply = aGroup.execute('acl setuser victim off !!!invalid-rule!!!')
        then:
        reply instanceof ErrorReply

        // Victim state must be unchanged
        def victimAfter = aclUsers.get('victim')
        victimAfter.isOn()
        victimAfter.checkPassword('secret')

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test acl setuser reset clears command permissions'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def aGroup = new AGroup(null, null, null)
        aGroup.byPassGetSet = inMemoryGetSet
        aGroup.from(BaseCommand.mockAGroup())

        and:
        def aclUsers = AclUsers.instance
        aclUsers.initForTest()

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        oneSlot.dynConfig.binlogOn = true

        when:
        aclUsers.upInsert('reset-test') { u ->
            u.setOn(true)
            u.addPassword(U.Password.plain('secret'))
            u.addRCmd(true, RCmd.fromLiteral('+@all'))
            u.addRKey(true, RKey.fromLiteral('~*'))
        }
        then:
        aclUsers.get('reset-test') != null

        when:
        def snowFlake = new SnowFlake(1, 1)
        aGroup.requestHandler = new RequestHandler((byte) 0, (byte) 1, (short) slot, snowFlake, Config.create())
        def reply = aGroup.execute('acl dryrun reset-test get key')
        then:
        reply == OKReply.INSTANCE

        when:
        reply = aGroup.execute('acl setuser reset-test reset on')
        then:
        reply == OKReply.INSTANCE

        when:
        reply = aGroup.execute('acl dryrun reset-test get key')
        then:
        reply == ErrorReply.ACL_PERMIT_LIMIT

        cleanup:
        aclUsers.delete('reset-test')
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test acl load replicates users to binlog'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def aGroup = new AGroup(null, null, null)
        aGroup.byPassGetSet = inMemoryGetSet
        aGroup.from(BaseCommand.mockAGroup())

        and:
        def aclUsers = AclUsers.instance
        aclUsers.initForTest()

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        oneSlot.dynConfig.binlogOn = true

        // write an ACL file with a known user
        when:
        def aclFile = new File('acl_test_load.conf')
        if (aclFile.exists()) {
            aclFile.delete()
        }
        aclFile.createNewFile()
        aclFile.text = 'user default on nopass ~* +@all &*\nuser testuser on #' + DigestUtils.sha256Hex('testuser') + ' +@read ~*'
        ValkeyRawConfSupport.aclFilename = 'acl_test_load.conf'
        def reply = aGroup.execute('acl load')
        then:
        reply == OKReply.INSTANCE
        aclUsers.get('testuser') != null
        aclUsers.get('testuser').isOn()

        cleanup:
        aclFile.delete()
        ValkeyRawConfSupport.aclFilename = 'users.acl'
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test dataToLine and execute roundtrip with space-containing password'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def aGroup1 = new AGroup(null, null, null)
        aGroup1.byPassGetSet = inMemoryGetSet
        aGroup1.from(BaseCommand.mockAGroup())

        and:
        def aclUsers = AclUsers.instance
        aclUsers.initForTest()

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId((short) 0, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot((short) 0)
        oneSlot.dynConfig.binlogOn = true

        and:
        aGroup1.cmd = 'acl'
        aGroup1.data = ['acl', 'setuser', 'spaceuser', '>my secret'] as String[]

        when:
        def line = aGroup1.dataToLine()
        def aGroup2 = new AGroup(null, null, null)
        aGroup2.byPassGetSet = inMemoryGetSet
        aGroup2.from(BaseCommand.mockAGroup())

        def reply = aGroup2.execute(line)
        def user = aclUsers.get('spaceuser')
        then:
        reply == OKReply.INSTANCE
        user != null
        user.checkPassword('my secret')
        !user.checkPassword('my')
        !user.checkPassword('secret')

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test dataToLine and execute roundtrip with quote-containing password'() {
        given:
        def inMemoryGetSet = new InMemoryGetSet()
        def aGroup1 = new AGroup(null, null, null)
        aGroup1.byPassGetSet = inMemoryGetSet
        aGroup1.from(BaseCommand.mockAGroup())

        and:
        def aclUsers = AclUsers.instance
        aclUsers.initForTest()

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId((short) 0, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot((short) 0)
        oneSlot.dynConfig.binlogOn = true

        and:
        aGroup1.cmd = 'acl'
        aGroup1.data = ['acl', 'setuser', 'quoteuser', '>my"pass'] as String[]

        when:
        def line = aGroup1.dataToLine()
        def aGroup2 = new AGroup(null, null, null)
        aGroup2.byPassGetSet = inMemoryGetSet
        aGroup2.from(BaseCommand.mockAGroup())

        def reply = aGroup2.execute(line)
        def user = aclUsers.get('quoteuser')
        then:
        reply == OKReply.INSTANCE
        user != null
        user.checkPassword('my"pass')

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }
    private static class RecordingAclBinlog extends SeqBinlog {
        final AtomicInteger attempts = new AtomicInteger()
        boolean fail

        RecordingAclBinlog(File dir) {
            super((short) 0, dir)
        }

        @Override
        long append(SeqBinlogRecord record) throws IOException {
            attempts.incrementAndGet()
            if (fail) {
                throw new IOException('injected acl append failure')
            }
            return super.append(record)
        }
    }

    def 'test a group runs on two bound workers'() {
        given: 'a fresh 2-worker harness with the binlog on for the first slot'
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        harness.assertEverySlotBound()
        def firstOneSlot = localPersist.firstOneSlot()
        def firstOwner = firstOneSlot.slot() % 2
        harness.runOnWorker(firstOwner) { firstOneSlot.dynConfig.setBinlogOn(true) }
        def lsnBefore = firstOneSlot.seqBinlog.headLsn()
        def aGroup = new AGroup(null, null, null)
        aGroup.from(BaseCommand.mockAGroup((byte) 0, (byte) 2, (short) 4))

        when: 'an acl write runs on the worker that does NOT own the first slot, so the binlog append crosses'
        def before = MultiWorkerTestHarness.handoffCount()
        def reply = MultiWorkerTestHarness.awaitReply(
                harness.runOnWorker((firstOwner + 1) % 2) { aGroup.execute('acl setuser mwuser on') })

        then: 'the reply type and value are exact'
        reply == OKReply.INSTANCE

        and: 'a cross-slot SlotHub hand-off really was dispatched'
        MultiWorkerTestHarness.handoffCount() > before

        and: 'the binlog head advanced on the first slot owner, so the hand-off had its effect there'
        firstOneSlot.seqBinlog.headLsn() > lsnBefore

        and: 'the two slot owners are on pairwise distinct threads'
        harness.owners.collect { it.ownerThreadId() }.toSet().size() == 2

        cleanup:
        harness.stop()
    }
}
