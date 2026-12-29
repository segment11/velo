package io.velo.tools;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import groovyjarjarasm.asm.ClassReader;
import groovyjarjarasm.asm.Handle;
import groovyjarjarasm.asm.Opcodes;
import groovyjarjarasm.asm.Type;
import groovyjarjarasm.asm.tree.AbstractInsnNode;
import groovyjarjarasm.asm.tree.ClassNode;
import groovyjarjarasm.asm.tree.FieldInsnNode;
import groovyjarjarasm.asm.tree.FieldNode;
import groovyjarjarasm.asm.tree.IincInsnNode;
import groovyjarjarasm.asm.tree.InsnNode;
import groovyjarjarasm.asm.tree.IntInsnNode;
import groovyjarjarasm.asm.tree.InvokeDynamicInsnNode;
import groovyjarjarasm.asm.tree.JumpInsnNode;
import groovyjarjarasm.asm.tree.LabelNode;
import groovyjarjarasm.asm.tree.LdcInsnNode;
import groovyjarjarasm.asm.tree.LookupSwitchInsnNode;
import groovyjarjarasm.asm.tree.MethodInsnNode;
import groovyjarjarasm.asm.tree.MethodNode;
import groovyjarjarasm.asm.tree.MultiANewArrayInsnNode;
import groovyjarjarasm.asm.tree.TableSwitchInsnNode;
import groovyjarjarasm.asm.tree.TryCatchBlockNode;
import groovyjarjarasm.asm.tree.TypeInsnNode;
import groovyjarjarasm.asm.tree.VarInsnNode;
import org.codehaus.groovy.ast.ClassCodeVisitorSupport;
import org.codehaus.groovy.ast.ModuleNode;
import org.codehaus.groovy.ast.Parameter;
import org.codehaus.groovy.ast.expr.ArgumentListExpression;
import org.codehaus.groovy.ast.expr.CastExpression;
import org.codehaus.groovy.ast.expr.ClosureExpression;
import org.codehaus.groovy.ast.expr.ClosureListExpression;
import org.codehaus.groovy.ast.expr.DeclarationExpression;
import org.codehaus.groovy.ast.expr.Expression;
import org.codehaus.groovy.ast.expr.MethodCallExpression;
import org.codehaus.groovy.ast.expr.PropertyExpression;
import org.codehaus.groovy.ast.expr.TupleExpression;
import org.codehaus.groovy.ast.expr.VariableExpression;
import org.codehaus.groovy.ast.stmt.ForStatement;
import org.codehaus.groovy.control.CompilationUnit;
import org.codehaus.groovy.control.CompilerConfiguration;
import org.codehaus.groovy.control.ErrorCollector;
import org.codehaus.groovy.control.Phases;
import org.codehaus.groovy.control.SourceUnit;
import org.jetbrains.annotations.TestOnly;

/**
 * The R1 / R2 capture check for cross-shard hand-offs.
 * <p>
 * <b>R1</b> rejects a hand-off function that captures a {@code BaseCommand} instance (or a
 * {@code RequestHandler}), because that carries the origin worker's services onto the target
 * worker thread. It is decided on <b>bytecode</b> for Java and on the <b>AST</b> for
 * {@code dyn/src} Groovy. Attribution is a hand-rolled <b>worklist dataflow over basic
 * blocks</b> on the shaded {@code groovyjarjarasm.asm.tree} package — {@code tree.analysis} is
 * absent from {@code groovy-5.1.3.jar}, so no {@code Analyzer} / {@code Interpreter} is used and
 * no new dependency is added.
 * <p>
 * <b>R2</b> is a plain source scan counting calls to the four deprecated hand-off helpers.
 * <p>
 * Stated limits: a function value that passes through an <b>array, a list, or a field</b> before
 * reaching a helper is not tracked — the tracker is value-based, not points-to. No such shape
 * exists in this repo today.
 */
public class SlotHubCaptureCheck {

    private static final String BASE_COMMAND = "io/velo/BaseCommand";
    private static final String REQUEST_HANDLER = "io/velo/RequestHandler";

    /** Helper method names whose arguments may cross a shard boundary. */
    private static final Set<String> HELPER_NAMES = Set.of(
            "asyncCall", "asyncRun", "asyncExecute", "doSthInSlots",
            "invoke", "invokeAll", "post", "invokeFuture", "invokeAllFuture");

    /** Owners that own a hand-off helper by default. */
    private static final Set<String> DEFAULT_HELPER_OWNERS = Set.of(
            "io/velo/persist/OneSlot", "io/velo/persist/LocalPersist", "io/velo/SlotHub");

    /** Captured-argument types that are allowed even though they are not worker-owned. */
    private static final Set<String> TYPE_ALLOWLIST = Set.of(
            "io/velo/DictMap", "io/velo/persist/LocalPersist", "org/slf4j/Logger",
            "io/velo/ShardServices", "io/velo/ShardOpts");

    /**
     * Groovy member names that are process-wide statics and therefore never a capture of the enclosing
     * instance.
     * <p>
     * Only {@code log} qualifies: it is {@code protected static final} on {@code BaseCommand}. The two
     * singleton holders {@code dictMap} and {@code localPersist} used to be allowlisted here, which was
     * wrong — they are {@code protected final} <b>instance</b> fields, so reading one inside a hand-off
     * closure dereferences {@code this} on the target worker thread even though the value it yields is
     * process-wide. They are now reported like any other enclosing field, and the production site that
     * read one is hoisted out of the closure.
     */
    private static final Set<String> GROOVY_MEMBER_ALLOWLIST = Set.of("log");

    /** R2: the four deprecated helpers, in either the parenthesised or the Groovy brace form. */
    private static final Pattern R2_CALL = Pattern.compile(
            "\\b(asyncCall|asyncRun|asyncExecute|doSthInSlots)\\s*[({]");

    private static final Pattern BLOCK_COMMENT = Pattern.compile("(?s)/\\*.*?\\*/");

    private static final Pattern LINE_COMMENT = Pattern.compile("//[^\\n]*");

    /** R2: a declaration line, which must not be counted as a call site. */
    private static final Pattern R2_DECL = Pattern.compile(
            "^\\s*(public|protected|private)\\s+[^=;]*\\b(asyncCall|asyncRun|asyncExecute|doSthInSlots)\\s*\\(");

    private static final String LAMBDA_METAFACTORY = "java/lang/invoke/LambdaMetafactory";

    /**
     * One R1 violation.
     *
     * @param fqcn        the declaring class, dot separated
     * @param method      the enclosing method
     * @param helper      the hand-off helper that received the function
     * @param argPosition the 0-based argument position that carried it
     * @param reason      why it is a violation
     */
    public record Violation(String fqcn, String method, String helper, int argPosition, String reason) {
        @Override
        public String toString() {
            return fqcn + "#" + method + " -> " + helper + " arg " + argPosition + " (" + reason + ")";
        }
    }

    /** The result of one scan. */
    public static final class Report {
        /** Creates an empty scan report. */
        public Report() {
        }

        /** Every R1 violation, in scan order. */
        public final List<Violation> r1 = new ArrayList<>();
        /** R2 call-site counts, keyed by the source path relative to the scanned root. */
        public final Map<String, Integer> r2ByFile = new TreeMap<>();

        /**
         * Returns the total R2 violation count.
         *
         * @return the total R2 count
         */
        public int r2() {
            return r2ByFile.values().stream().mapToInt(Integer::intValue).sum();
        }

        /**
         * Returns the R1 violation count per declaring class.
         *
         * @return the R1 count per declaring class
         */
        public Map<String, Integer> r1ByFile() {
            var m = new TreeMap<String, Integer>();
            for (var v : r1) {
                m.merge(v.fqcn(), 1, Integer::sum);
            }
            return m;
        }

        /**
         * Folds another report into this one.
         *
         * @param other the report to absorb
         */
        public void merge(Report other) {
            r1.addAll(other.r1);
            other.r2ByFile.forEach((k, v) -> r2ByFile.merge(k, v, Integer::sum));
        }
    }

    // ------------------------------------------------------------------
    // hierarchy resolution (class files only, never class loading)
    // ------------------------------------------------------------------

    private record ClassInfo(String superName, List<String> fieldTypes) {
    }

    private static final class Hierarchy {
        private final List<Path> roots;
        private final Map<String, ClassInfo> cache = new HashMap<>();

        Hierarchy(List<Path> roots) {
            this.roots = roots;
        }

        ClassInfo info(String internalName) {
            var cached = cache.get(internalName);
            if (cached != null) {
                return cached;
            }
            ClassInfo info = null;
            for (var root : roots) {
                var p = root.resolve(internalName + ".class");
                if (Files.isRegularFile(p)) {
                    try {
                        var cn = new ClassNode();
                        new ClassReader(Files.readAllBytes(p)).accept(cn, 0);
                        var fieldTypes = new ArrayList<String>();
                        for (FieldNode f : cn.fields) {
                            fieldTypes.add(Type.getType(f.desc).getInternalName());
                        }
                        info = new ClassInfo(cn.superName, fieldTypes);
                        break;
                    } catch (IOException | RuntimeException e) {
                        info = null;
                    }
                }
            }
            if (info == null) {
                info = new ClassInfo(null, List.of());
            }
            cache.put(internalName, info);
            return info;
        }

        boolean isBaseCommandSubtype(String internalName) {
            var seen = new HashSet<String>();
            var cur = internalName;
            while (cur != null && seen.add(cur)) {
                if (BASE_COMMAND.equals(cur)) {
                    return true;
                }
                cur = info(cur).superName();
            }
            return false;
        }

        boolean declaresBaseCommandField(String internalName) {
            for (var t : info(internalName).fieldTypes()) {
                if (isBaseCommandSubtype(t)) {
                    return true;
                }
            }
            return false;
        }
    }

    // ------------------------------------------------------------------
    // R1: bytecode
    // ------------------------------------------------------------------

    /** An abstract value: the set of lambda sites that produced it. */
    private static final class Val {
        static final Val EMPTY = new Val(Set.of());

        final Set<Integer> sites;

        Val(Set<Integer> sites) {
            this.sites = sites;
        }

        boolean isEmpty() {
            return sites.isEmpty();
        }

        static Val of(int site) {
            return new Val(Set.of(site));
        }

        Val union(Val other) {
            if (other.sites.isEmpty()) {
                return this;
            }
            if (sites.isEmpty()) {
                return other;
            }
            var s = new LinkedHashSet<Integer>(sites);
            s.addAll(other.sites);
            return new Val(s);
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Val v && v.sites.equals(sites);
        }

        @Override
        public int hashCode() {
            return sites.hashCode();
        }
    }

    /** One lambda / method-reference site inside a method. */
    private record LambdaSite(int insnIndex, String bsmOwner, String bsmName,
                              int implTag, String implOwner, String implName,
                              List<String> capturedTypes) {
    }

    private static final class Frame {
        final List<Val> stack;
        final Map<Integer, Val> locals;
        final int maxStack;
        /** Set when the modelled stack over- or under-flowed; every later value reads as EMPTY. */
        boolean poisoned;

        Frame(List<Val> stack, Map<Integer, Val> locals, int maxStack) {
            this.stack = stack;
            this.locals = locals;
            this.maxStack = maxStack;
        }

        static Frame empty(int maxStack) {
            return new Frame(new ArrayList<>(), new HashMap<>(), maxStack);
        }

        Frame copy() {
            var f = new Frame(new ArrayList<>(stack), new HashMap<>(locals), maxStack);
            f.poisoned = poisoned;
            return f;
        }

        void unionFrom(Frame other) {
            int n = Math.max(stack.size(), other.stack.size());
            var merged = new ArrayList<Val>(n);
            for (int i = 0; i < n; i++) {
                var a = i < stack.size() ? stack.get(i) : Val.EMPTY;
                var b = i < other.stack.size() ? other.stack.get(i) : Val.EMPTY;
                merged.add(a.union(b));
            }
            stack.clear();
            stack.addAll(merged);
            for (var e : other.locals.entrySet()) {
                locals.merge(e.getKey(), e.getValue(), Val::union);
            }
            poisoned |= other.poisoned;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Frame f && f.poisoned == poisoned
                    && f.stack.equals(stack) && f.locals.equals(locals);
        }

        @Override
        public int hashCode() {
            return (stack.hashCode() * 31 + locals.hashCode()) * 31 + (poisoned ? 1 : 0);
        }
    }

    /**
     * The methods of the last {@link #scanClasses} whose worklist did not converge. Public because the
     * ratchet's fail-closed exit code depends on it and a spec asserts it stays empty.
     */
    public static Set<String> LAST_NON_CONVERGED = new LinkedHashSet<>();

    /**
     * The methods of the last {@link #scanClasses} whose modelled operand stack overflowed
     * {@code maxStack} or underflowed below 0, i.e. the model stopped tracking them. Public for the same reason
     * as {@link #LAST_NON_CONVERGED}.
     */
    public static Set<String> LAST_POISONED = new LinkedHashSet<>();

    private final Hierarchy hierarchy;
    private final Set<String> helperOwners;

    private SlotHubCaptureCheck(List<Path> classRoots, List<String> extraHelperOwners) {
        this.hierarchy = new Hierarchy(classRoots);
        this.helperOwners = new LinkedHashSet<>(DEFAULT_HELPER_OWNERS);
        if (extraHelperOwners != null) {
            for (var o : extraHelperOwners) {
                helperOwners.add(o.replace('.', '/'));
            }
        }
    }

    private boolean isHelper(String owner, String name) {
        return HELPER_NAMES.contains(name) && helperOwners.contains(owner);
    }

    /**
     * True when the position is the SlotHub fallback argument (clause 1 does not apply).
     * <p>
     * {@code invokeAll} has two overloads: {@code (slots, fallback, fn)} puts the fallback at
     * position 1, while the convenience overload {@code (fallback, fn)} puts it at position 0 — its
     * crossing function sits at position 1 and must not be mistaken for the fallback, or a clause-1
     * only shape there would be silently accepted.
     */
    private static boolean isFallbackPosition(String helper, int pos, int argc) {
        if (helper.equals("invokeAll")) {
            return argc == 2 ? pos == 0 : pos == 1;
        }
        return pos == 1 && (helper.equals("invoke") || helper.equals("post")
                || helper.equals("invokeFuture") || helper.equals("invokeAllFuture"));
    }

    /** Only doSthInSlots argument position 1 (the aggregator) is exempt. */
    private static boolean isExemptPosition(String helper, int pos) {
        return helper.equals("doSthInSlots") && pos == 1;
    }

    /**
     * Scans compiled classes for R1 violations.
     *
     * @param classRoots          directories holding compiled classes
     * @param onlyFqcnPrefixes    when non-empty, only classes whose FQCN starts with one of these
     * @param extraHelperOwners   additional internal class names that own a hand-off helper
     * @return the report
     * @throws IOException on read failure
     */
    public static Report scanClasses(List<Path> classRoots, List<String> onlyFqcnPrefixes,
                                     List<String> extraHelperOwners) throws IOException {
        var report = new Report();
        var tool = new SlotHubCaptureCheck(classRoots, extraHelperOwners);
        LAST_NON_CONVERGED = tool.nonConverged;
        LAST_POISONED = tool.poisonedMethods;
        for (var root : classRoots) {
            if (!Files.isDirectory(root)) {
                continue;
            }
            try (Stream<Path> walk = Files.walk(root)) {
                List<Path> classFiles = walk.filter(p -> p.toString().endsWith(".class")).toList();
                for (var cf : classFiles) {
                    var rel = root.relativize(cf).toString().replace('\\', '/');
                    var internal = rel.substring(0, rel.length() - ".class".length());
                    var fqcn = internal.replace('/', '.');
                    if (onlyFqcnPrefixes != null && !onlyFqcnPrefixes.isEmpty()
                            && onlyFqcnPrefixes.stream().noneMatch(fqcn::startsWith)) {
                        continue;
                    }
                    tool.scanClass(cf, fqcn, report);
                }
            }
        }
        return report;
    }

    /**
     * Scans one already-parsed method.
     * <p>
     * The fail-closed opcode specs need an opcode no class file can round-trip (ASM rejects a pseudo
     * opcode on read), so they build the method with the tree API instead of writing a class file.
     *
     * @param cn                the owning class node
     * @param mn                the method to scan
     * @param extraHelperOwners additional internal class names that own a hand-off helper
     * @return the report
     */
    @TestOnly
    public static Report scanMethodForTest(ClassNode cn, MethodNode mn, List<String> extraHelperOwners) {
        var report = new Report();
        var tool = new SlotHubCaptureCheck(List.of(), extraHelperOwners);
        LAST_NON_CONVERGED = tool.nonConverged;
        LAST_POISONED = tool.poisonedMethods;
        tool.scanMethod(cn, cn.name, cn.name.replace('/', '.'), mn, report);
        return report;
    }

    private void scanClass(Path classFile, String fqcn, Report report) throws IOException {
        var cn = new ClassNode();
        new ClassReader(Files.readAllBytes(classFile)).accept(cn, 0);
        var internal = cn.name;
        for (var mn : cn.methods) {
            if (mn.instructions == null || mn.instructions.size() == 0) {
                continue;
            }
            scanMethod(cn, internal, fqcn, mn, report);
        }
    }

    private static final int MAX_BLOCK_VISITS = 200_000;
    final Set<String> nonConverged = new LinkedHashSet<>();
    final Set<String> poisonedMethods = new LinkedHashSet<>();

    private void scanMethod(ClassNode cn, String internal, String fqcn, MethodNode mn, Report report) {
        var insns = mn.instructions;
        int n = insns.size();

        // 1. index lambda sites (LambdaMetafactory only) and record their captured-arg types
        var sites = new ArrayList<LambdaSite>();
        var siteIndexByInsn = new HashMap<Integer, Integer>();
        for (int i = 0; i < n; i++) {
            var insn = insns.get(i);
            if (!(insn instanceof InvokeDynamicInsnNode indy)) {
                continue;
            }
            if (!(indy.bsm instanceof Handle bsm)) {
                continue;
            }
            if (!LAMBDA_METAFACTORY.equals(bsm.getOwner())
                    || !(bsm.getName().equals("metafactory") || bsm.getName().equals("altMetafactory"))) {
                continue;
            }
            if (indy.bsmArgs.length < 2 || !(indy.bsmArgs[1] instanceof Handle impl)) {
                continue;
            }
            var captured = new ArrayList<String>();
            for (var t : Type.getArgumentTypes(indy.desc)) {
                captured.add(t.getInternalName());
            }
            siteIndexByInsn.put(i, sites.size());
            sites.add(new LambdaSite(i, bsm.getOwner(), bsm.getName(),
                    impl.getTag(), impl.getOwner(), impl.getName(), captured));
        }
        if (sites.isEmpty()) {
            // no lambda site at all: nothing can be attributed, skip the dataflow
            return;
        }
        boolean hasHelper = false;
        for (int i = 0; i < n; i++) {
            if (insns.get(i) instanceof MethodInsnNode mi && isHelper(mi.owner, mi.name)) {
                hasHelper = true;
                break;
            }
        }
        if (!hasHelper) {
            // no hand-off call in this method: nothing to attribute
            return;
        }
        var indexOfInsn = new java.util.IdentityHashMap<AbstractInsnNode, Integer>(n * 2);
        for (int i = 0; i < n; i++) {
            indexOfInsn.put(insns.get(i), i);
        }

        // 2. basic-block leaders
        var leaders = new TreeMap<Integer, Boolean>();
        leaders.put(0, Boolean.TRUE);
        var handlerLabels = new HashSet<LabelNode>();
        for (var tcb : mn.tryCatchBlocks) {
            handlerLabels.add(tcb.handler);
        }
        for (int i = 0; i < n; i++) {
            var insn = insns.get(i);
            if (insn instanceof JumpInsnNode j) {
                leaders.put(indexOfInsn.get(j.label), Boolean.TRUE);
                if (i + 1 < n) {
                    leaders.put(i + 1, Boolean.TRUE);
                }
            } else if (insn instanceof TableSwitchInsnNode ts) {
                leaders.put(indexOfInsn.get(ts.dflt), Boolean.TRUE);
                for (var l : ts.labels) {
                    leaders.put(indexOfInsn.get(l), Boolean.TRUE);
                }
                if (i + 1 < n) {
                    leaders.put(i + 1, Boolean.TRUE);
                }
            } else if (insn instanceof LookupSwitchInsnNode ls) {
                leaders.put(indexOfInsn.get(ls.dflt), Boolean.TRUE);
                for (var l : ls.labels) {
                    leaders.put(indexOfInsn.get(l), Boolean.TRUE);
                }
                if (i + 1 < n) {
                    leaders.put(i + 1, Boolean.TRUE);
                }
            } else if (insn instanceof LabelNode l && handlerLabels.contains(l)) {
                leaders.put(i, Boolean.TRUE);
            } else if (isTerminator(insn)) {
                if (i + 1 < n) {
                    leaders.put(i + 1, Boolean.TRUE);
                }
            }
        }
        var blockStarts = new ArrayList<>(leaders.keySet());
        var blockIndexByStart = new HashMap<Integer, Integer>();
        for (int i = 0; i < blockStarts.size(); i++) {
            blockIndexByStart.put(blockStarts.get(i), i);
        }

        // 3. predecessors
        var preds = new ArrayList<List<Integer>>();
        for (int i = 0; i < blockStarts.size(); i++) {
            preds.add(new ArrayList<>());
        }
        for (int b = 0; b < blockStarts.size(); b++) {
            int start = blockStarts.get(b);
            int end = (b + 1 < blockStarts.size()) ? blockStarts.get(b + 1) : n;
            for (int i = start; i < end; i++) {
                var insn = insns.get(i);
                if (insn instanceof JumpInsnNode j) {
                    addPred(preds, blockIndexByStart, indexOfInsn.get(j.label), b);
                    if (j.getOpcode() != Opcodes.GOTO && i + 1 < n) {
                        addPred(preds, blockIndexByStart, i + 1, b);
                    }
                } else if (insn instanceof TableSwitchInsnNode ts) {
                    addPred(preds, blockIndexByStart, indexOfInsn.get(ts.dflt), b);
                    for (var l : ts.labels) {
                        addPred(preds, blockIndexByStart, indexOfInsn.get(l), b);
                    }
                } else if (insn instanceof LookupSwitchInsnNode ls) {
                    addPred(preds, blockIndexByStart, indexOfInsn.get(ls.dflt), b);
                    for (var l : ls.labels) {
                        addPred(preds, blockIndexByStart, indexOfInsn.get(l), b);
                    }
                } else if (!isTerminator(insn) && i + 1 < n) {
                    addPred(preds, blockIndexByStart, i + 1, b);
                }
            }
        }
        // exception handlers: every block in the protected range is a predecessor of the handler,
        // and the handler frame carries an EMPTY operand stack
        for (var tcb : mn.tryCatchBlocks) {
            int hStart = indexOfInsn.get(tcb.handler);
            Integer hBlock = blockIndexByStart.get(hStart);
            if (hBlock == null) {
                continue;
            }
            int s = indexOfInsn.get(tcb.start);
            int e = indexOfInsn.get(tcb.end);
            for (int b = 0; b < blockStarts.size(); b++) {
                int bs = blockStarts.get(b);
                if (bs >= s && bs < e && !preds.get(hBlock).contains(b)) {
                    preds.get(hBlock).add(b);
                }
            }
        }

        var succs = new ArrayList<List<Integer>>();
        for (int i = 0; i < blockStarts.size(); i++) {
            succs.add(new ArrayList<>());
        }
        for (int nb = 0; nb < preds.size(); nb++) {
            for (var pb : preds.get(nb)) {
                if (!succs.get(pb).contains(nb)) {
                    succs.get(pb).add(nb);
                }
            }
        }

        // 4. worklist to a fixpoint
        var entry = new Frame[blockStarts.size()];
        var exit = new Frame[blockStarts.size()];
        var isHandlerBlock = new boolean[blockStarts.size()];
        for (int b = 0; b < blockStarts.size(); b++) {
            int start = blockStarts.get(b);
            if (start < n && insns.get(start) instanceof LabelNode l && handlerLabels.contains(l)) {
                isHandlerBlock[b] = true;
            }
            entry[b] = Frame.empty(mn.maxStack);
            exit[b] = Frame.empty(mn.maxStack);
        }
        var inQueue = new boolean[blockStarts.size()];
        var queue = new ArrayDeque<Integer>();
        queue.add(0);
        inQueue[0] = true;
        var reported = new HashSet<String>();
        int visits = 0;

        while (!queue.isEmpty()) {
            int b = queue.poll();
            inQueue[b] = false;

            var in = Frame.empty(mn.maxStack);
            if (b == 0) {
                seedEntryFrame(mn, in);
            }
            for (var pb : preds.get(b)) {
                in.unionFrom(exit[pb]);
            }
            if (isHandlerBlock[b]) {
                // a JVM exception-handler frame carries exactly one entry: the thrown object
                in.stack.clear();
                in.stack.add(Val.EMPTY);
            }
            entry[b] = in;

            var out = in.copy();
            int start = blockStarts.get(b);
            int end = (b + 1 < blockStarts.size()) ? blockStarts.get(b + 1) : n;
            for (int i = start; i < end; i++) {
                step(insns.get(i), i, out, sites, siteIndexByInsn, internal, fqcn, mn.name, report, reported);
            }

            // The transfer is size-sensitive, so `out` is not monotone in `in` (a larger entry
            // frame can produce a shorter exit stack). Union into the stored exit frame instead of
            // replacing it: that keeps exit[b] monotone, which guarantees the worklist converges.
            if (out.poisoned) {
                poisonedMethods.add(fqcn + "#" + mn.name);
            }
            var merged = exit[b].copy();
            merged.unionFrom(out);
            if (!merged.equals(exit[b])) {
                exit[b] = merged;
                for (var nb : succs.get(b)) {
                    if (!inQueue[nb]) {
                        queue.add(nb);
                        inQueue[nb] = true;
                    }
                }
            }
            if (++visits > MAX_BLOCK_VISITS) {
                nonConverged.add(fqcn + "#" + mn.name);
                break;
            }
        }
    }

    private static void addPred(List<List<Integer>> preds, Map<Integer, Integer> blockIndexByStart,
                                int insnIndex, int fromBlock) {
        var b = blockIndexByStart.get(insnIndex);
        if (b != null && !preds.get(b).contains(fromBlock)) {
            preds.get(b).add(fromBlock);
        }
    }

    private static boolean isTerminator(AbstractInsnNode insn) {
        int op = insn.getOpcode();
        return op == Opcodes.RETURN || op == Opcodes.IRETURN || op == Opcodes.LRETURN
                || op == Opcodes.FRETURN || op == Opcodes.DRETURN || op == Opcodes.ARETURN
                || op == Opcodes.ATHROW || op == Opcodes.GOTO;
    }

    private static void seedEntryFrame(MethodNode mn, Frame f) {
        if (mn.maxLocals > 0) {
            for (int i = 0; i < mn.maxLocals; i++) {
                f.locals.put(i, Val.EMPTY);
            }
        }
    }

    private void step(AbstractInsnNode insn, int index, Frame f, List<LambdaSite> sites,
                      Map<Integer, Integer> siteIndexByInsn, String internal, String fqcn,
                      String methodName, Report report, Set<String> reported) {
        int op = insn.getOpcode();

        if (insn instanceof LabelNode || insn instanceof groovyjarjarasm.asm.tree.LineNumberNode
                || insn instanceof groovyjarjarasm.asm.tree.FrameNode) {
            return;
        }
        if (insn instanceof IincInsnNode) {
            return;
        }

        if (insn instanceof VarInsnNode v) {
            if (op == Opcodes.RET) {
                // RET is a VarInsnNode (not a JumpInsnNode) and is stack neutral: modelling it as a
                // store would pop a slot the frame does not have and poison the method.
                return;
            }
            int size = (op == Opcodes.LLOAD || op == Opcodes.DLOAD
                    || op == Opcodes.LSTORE || op == Opcodes.DSTORE) ? 2 : 1;
            if (op >= Opcodes.ILOAD && op <= Opcodes.ALOAD) {
                var val = f.locals.getOrDefault(v.var, Val.EMPTY);
                push(f, val, size);
            } else {
                var val = pop(f, size);
                f.locals.put(v.var, val);
                if (size == 2) {
                    f.locals.put(v.var + 1, Val.EMPTY);
                }
            }
            return;
        }

        if (insn instanceof InvokeDynamicInsnNode indy) {
            var argTypes = Type.getArgumentTypes(indy.desc);
            var argVals = popArgs(f, argTypes);
            var siteIdx = siteIndexByInsn.get(index);
            var produced = siteIdx == null ? Val.EMPTY : Val.of(siteIdx);
            push(f, produced, Type.getReturnType(indy.desc).getSize());
            // an indy is never itself a helper call, but keep argVals referenced for clarity
            if (argVals.length == 0 && produced.isEmpty()) {
                return;
            }
            return;
        }

        if (insn instanceof MethodInsnNode mi) {
            var argTypes = Type.getArgumentTypes(mi.desc);
            var argVals = popArgs(f, argTypes);
            boolean isStatic = mi.getOpcode() == Opcodes.INVOKESTATIC;
            var receiver = isStatic ? Val.EMPTY : pop(f, 1);
            if (isHelper(mi.owner, mi.name)) {
                checkHelperArgs(mi.name, argVals, internal, fqcn, methodName, sites, report, reported);
            }
            if (receiver.isEmpty() && argVals.length == 0) {
                push(f, Val.EMPTY, Type.getReturnType(mi.desc).getSize());
                return;
            }
            push(f, Val.EMPTY, Type.getReturnType(mi.desc).getSize());
            return;
        }

        if (insn instanceof FieldInsnNode fi) {
            switch (fi.getOpcode()) {
                case Opcodes.GETSTATIC -> push(f, Val.EMPTY, Type.getType(fi.desc).getSize());
                case Opcodes.PUTSTATIC -> pop(f, Type.getType(fi.desc).getSize());
                case Opcodes.GETFIELD -> {
                    pop(f, 1);
                    push(f, Val.EMPTY, Type.getType(fi.desc).getSize());
                }
                case Opcodes.PUTFIELD -> {
                    pop(f, Type.getType(fi.desc).getSize());
                    pop(f, 1);
                }
                // GETSTATIC / PUTSTATIC / GETFIELD / PUTFIELD are the only FieldInsnNode opcodes, so the
                // default is unreachable for well-formed bytecode — fail closed on anything else.
                default -> poison(f);
            }
            return;
        }

        if (insn instanceof LdcInsnNode ldc) {
            int size = (ldc.cst instanceof Long || ldc.cst instanceof Double) ? 2 : 1;
            push(f, Val.EMPTY, size);
            return;
        }

        if (insn instanceof TypeInsnNode) {
            switch (op) {
                case Opcodes.NEW -> push(f, Val.EMPTY, 1);
                case Opcodes.CHECKCAST -> {
                    // CHECKCAST only narrows the static type, so the value — and therefore any lambda
                    // attribution it carries — must survive it.
                    var v = pop(f, 1);
                    push(f, v, 1);
                }
                case Opcodes.ANEWARRAY, Opcodes.INSTANCEOF -> {
                    pop(f, 1);
                    push(f, Val.EMPTY, 1);
                }
                // NEW / CHECKCAST / ANEWARRAY / INSTANCEOF are the only TypeInsnNode opcodes.
                default -> poison(f);
            }
            return;
        }

        if (insn instanceof IntInsnNode) {
            switch (op) {
                // BIPUSH / SIPUSH / NEWARRAY are IntInsnNode, a sibling of InsnNode: a model that only
                // inspects InsnNode skips every byte / short constant push and desynchronizes the depth.
                case Opcodes.BIPUSH, Opcodes.SIPUSH -> push(f, Val.EMPTY, 1);
                case Opcodes.NEWARRAY -> {
                    pop(f, 1);
                    push(f, Val.EMPTY, 1);
                }
                // BIPUSH / SIPUSH / NEWARRAY are the only IntInsnNode opcodes.
                default -> poison(f);
            }
            return;
        }

        if (insn instanceof MultiANewArrayInsnNode man) {
            pop(f, man.dims);
            push(f, Val.EMPTY, 1);
            return;
        }

        if (insn instanceof JumpInsnNode) {
            switch (op) {
                case Opcodes.IFEQ, Opcodes.IFNE, Opcodes.IFLT, Opcodes.IFGE,
                     Opcodes.IFGT, Opcodes.IFLE, Opcodes.IFNULL, Opcodes.IFNONNULL -> pop(f, 1);
                case Opcodes.IF_ICMPEQ, Opcodes.IF_ICMPNE, Opcodes.IF_ICMPLT,
                     Opcodes.IF_ICMPGE, Opcodes.IF_ICMPGT, Opcodes.IF_ICMPLE,
                     Opcodes.IF_ACMPEQ, Opcodes.IF_ACMPNE -> pop(f, 2);
                case Opcodes.GOTO -> {
                    // stack neutral: a loop back-edge must not cost the model a slot
                }
                case Opcodes.JSR -> push(f, Val.EMPTY, 1);
                default -> poison(f);
            }
            return;
        }

        if (insn instanceof TableSwitchInsnNode || insn instanceof LookupSwitchInsnNode) {
            pop(f, 1);
            return;
        }

        if (insn instanceof InsnNode) {
            switch (op) {
                case Opcodes.NOP, Opcodes.IINC -> {
                }
                case Opcodes.ACONST_NULL, Opcodes.ICONST_M1, Opcodes.ICONST_0, Opcodes.ICONST_1,
                     Opcodes.ICONST_2, Opcodes.ICONST_3, Opcodes.ICONST_4, Opcodes.ICONST_5,
                     Opcodes.FCONST_0, Opcodes.FCONST_1, Opcodes.FCONST_2 -> push(f, Val.EMPTY, 1);
                case Opcodes.LCONST_0, Opcodes.LCONST_1, Opcodes.DCONST_0, Opcodes.DCONST_1 ->
                        push(f, Val.EMPTY, 2);
                case Opcodes.IALOAD, Opcodes.FALOAD, Opcodes.AALOAD, Opcodes.BALOAD,
                     Opcodes.CALOAD, Opcodes.SALOAD -> {
                    pop(f, 2);
                    push(f, Val.EMPTY, 1);
                }
                case Opcodes.LALOAD, Opcodes.DALOAD -> {
                    pop(f, 2);
                    push(f, Val.EMPTY, 2);
                }
                case Opcodes.IASTORE, Opcodes.FASTORE, Opcodes.AASTORE, Opcodes.BASTORE,
                     Opcodes.CASTORE, Opcodes.SASTORE -> pop(f, 3);
                // arrayref(1) + index(1) + a 2-slot long / double = 4 slots, not 3
                case Opcodes.LASTORE, Opcodes.DASTORE -> pop(f, 4);
                case Opcodes.POP -> pop(f, 1);
                case Opcodes.POP2 -> pop(f, 2);
                case Opcodes.DUP -> {
                    var v = pop(f, 1);
                    push(f, v, 1);
                    push(f, v, 1);
                }
                case Opcodes.DUP_X1 -> {
                    var v1 = pop(f, 1);
                    var v2 = pop(f, 1);
                    push(f, v1, 1);
                    push(f, v2, 1);
                    push(f, v1, 1);
                }
                case Opcodes.DUP_X2 -> {
                    // JVMS 6.5 dup_x2 has two forms, and both are exactly pop 3 / push 4 at 1-slot
                    // granularity, so one model covers both without losing a slot's attribution:
                    //   form 1 (three category-1): ..., v3, v2, v1 -> ..., v1, v3, v2, v1
                    //   form 2 (category-2 v2):   ..., v2, v1     -> ..., v1, v2, v1
                    // Modelling it as pop 1 + pop 2 + push 2 returned the BOTTOM of the pair and pushed
                    // Val.EMPTY for its upper slot, which erased the middle slot's lambda attribution.
                    var v1 = pop(f, 1);
                    var v2 = pop(f, 1);
                    var v3 = pop(f, 1);
                    push(f, v1, 1);
                    push(f, v3, 1);
                    push(f, v2, 1);
                    push(f, v1, 1);
                }
                case Opcodes.DUP2 -> {
                    var v1 = pop(f, 1);
                    var v2 = pop(f, 1);
                    push(f, v2, 1);
                    push(f, v1, 1);
                    push(f, v2, 1);
                    push(f, v1, 1);
                }
                case Opcodes.DUP2_X1 -> {
                    // Form 1 (all category-1 operands): ..., v3, v2, v1 -> ..., v2, v1, v3, v2, v1.
                    // Pop 3 / push 5; the previous model popped 4 and pushed 5 (net +1 instead of +2).
                    var v1 = pop(f, 1);
                    var v2 = pop(f, 1);
                    var v3 = pop(f, 1);
                    push(f, v2, 1);
                    push(f, v1, 1);
                    push(f, v3, 1);
                    push(f, v2, 1);
                    push(f, v1, 1);
                }
                case Opcodes.DUP2_X2 -> {
                    // Form 1 (all category-1 operands): ..., v4, v3, v2, v1 -> ..., v2, v1, v4, v3, v2, v1.
                    // Pop 4 / push 6; the previous model popped 5 and pushed 6 (net +1 instead of +2).
                    var v1 = pop(f, 1);
                    var v2 = pop(f, 1);
                    var v3 = pop(f, 1);
                    var v4 = pop(f, 1);
                    push(f, v2, 1);
                    push(f, v1, 1);
                    push(f, v4, 1);
                    push(f, v3, 1);
                    push(f, v2, 1);
                    push(f, v1, 1);
                }
                case Opcodes.SWAP -> {
                    var v1 = pop(f, 1);
                    var v2 = pop(f, 1);
                    push(f, v1, 1);
                    push(f, v2, 1);
                }
                case Opcodes.IADD, Opcodes.ISUB, Opcodes.IMUL, Opcodes.IDIV, Opcodes.IREM,
                     Opcodes.IAND, Opcodes.IOR, Opcodes.IXOR, Opcodes.ISHL, Opcodes.ISHR,
                     Opcodes.IUSHR, Opcodes.FADD, Opcodes.FSUB, Opcodes.FMUL, Opcodes.FDIV,
                     Opcodes.FREM, Opcodes.FCMPL, Opcodes.FCMPG -> {
                    pop(f, 2);
                    push(f, Val.EMPTY, 1);
                }
                case Opcodes.LADD, Opcodes.LSUB, Opcodes.LMUL, Opcodes.LDIV, Opcodes.LREM,
                     Opcodes.LAND, Opcodes.LOR, Opcodes.LXOR, Opcodes.DADD, Opcodes.DSUB,
                     Opcodes.DMUL, Opcodes.DDIV, Opcodes.DREM -> {
                    pop(f, 4);
                    push(f, Val.EMPTY, 2);
                }
                case Opcodes.DCMPL, Opcodes.DCMPG -> {
                    // two doubles in, an int out: pushing 2 leaves a phantom slot per comparison
                    pop(f, 4);
                    push(f, Val.EMPTY, 1);
                }
                case Opcodes.LSHL, Opcodes.LSHR, Opcodes.LUSHR -> {
                    pop(f, 3);
                    push(f, Val.EMPTY, 2);
                }
                case Opcodes.I2L, Opcodes.I2D, Opcodes.F2L, Opcodes.F2D -> {
                    pop(f, 1);
                    push(f, Val.EMPTY, 2);
                }
                case Opcodes.L2D, Opcodes.D2L -> {
                    // depth-neutral, but must still be modelled so the value it consumes leaves the stack
                    pop(f, 2);
                    push(f, Val.EMPTY, 2);
                }
                case Opcodes.L2I, Opcodes.L2F, Opcodes.D2I, Opcodes.D2F -> {
                    pop(f, 2);
                    push(f, Val.EMPTY, 1);
                }
                case Opcodes.I2F, Opcodes.F2I, Opcodes.I2B, Opcodes.I2C, Opcodes.I2S,
                     Opcodes.INEG, Opcodes.FNEG, Opcodes.ARRAYLENGTH -> {
                    pop(f, 1);
                    push(f, Val.EMPTY, 1);
                }
                case Opcodes.LNEG, Opcodes.DNEG -> {
                    pop(f, 2);
                    push(f, Val.EMPTY, 2);
                }
                case Opcodes.LCMP -> {
                    pop(f, 4);
                    push(f, Val.EMPTY, 1);
                }
                case Opcodes.IRETURN, Opcodes.FRETURN, Opcodes.ARETURN, Opcodes.ATHROW -> pop(f, 1);
                case Opcodes.LRETURN, Opcodes.DRETURN -> pop(f, 2);
                case Opcodes.RETURN -> {
                }
                case Opcodes.MONITORENTER, Opcodes.MONITOREXIT -> pop(f, 1);
                // every zero-operand opcode the JVM defines is modelled above, so the default is only
                // reachable for an opcode the model does not know — fail closed instead of reporting clean
                default -> poison(f);
            }
        }
    }

    /** Stops tracking the method: every later value the model produces would be a guess. */
    private static void poison(Frame f) {
        f.poisoned = true;
        f.stack.clear();
    }

    private static void push(Frame f, Val v, int size) {
        if (f.poisoned || size <= 0) {
            // Type.getSize() is 0 for void: a void call must not push anything
            return;
        }
        if (f.stack.size() + size > f.maxStack) {
            // the modelled stack over-flowed the real maxStack: the model drifted, stop tracking
            f.poisoned = true;
            f.stack.clear();
            return;
        }
        f.stack.add(v);
        for (int i = 1; i < size; i++) {
            f.stack.add(Val.EMPTY);
        }
    }

    private static Val pop(Frame f, int size) {
        if (f.poisoned || size <= 0) {
            return Val.EMPTY;
        }
        if (f.stack.size() < size) {
            // under-flow: the model is out of sync with the real frame, so every later value it produces is
            // a guess. Fail closed exactly like the over-flow branch above — a method the model stopped
            // tracking must poison the scan, never report clean.
            f.poisoned = true;
            f.stack.clear();
            return Val.EMPTY;
        }
        int firstIdx = f.stack.size() - size;
        var v = f.stack.get(firstIdx);
        for (int i = 0; i < size; i++) {
            f.stack.removeLast();
        }
        return v;
    }

    private static Val[] popArgs(Frame f, Type[] argTypes) {
        var out = new Val[argTypes.length];
        for (int i = argTypes.length - 1; i >= 0; i--) {
            out[i] = pop(f, argTypes[i].getSize());
        }
        return out;
    }

    private void checkHelperArgs(String helper, Val[] argVals, String internal, String fqcn,
                                 String methodName, List<LambdaSite> sites, Report report,
                                 Set<String> reported) {
        for (int pos = 0; pos < argVals.length; pos++) {
            if (isExemptPosition(helper, pos)) {
                continue;
            }
            var val = argVals[pos];
            if (val == null || val.isEmpty()) {
                continue;
            }
            boolean fallbackPos = isFallbackPosition(helper, pos, argVals.length);
            for (var siteIdx : val.sites) {
                var site = sites.get(siteIdx);
                String reason = null;
                if (!fallbackPos && isNonStaticInstance(site.implTag())
                        && (hierarchy.isBaseCommandSubtype(site.implOwner())
                            || hierarchy.declaresBaseCommandField(site.implOwner()))) {
                    reason = "non-static impl handle on " + site.implOwner();
                }
                if (reason == null) {
                    for (var ct : site.capturedTypes()) {
                        if (TYPE_ALLOWLIST.contains(ct)) {
                            continue;
                        }
                        if (BASE_COMMAND.equals(ct) || hierarchy.isBaseCommandSubtype(ct)
                                || REQUEST_HANDLER.equals(ct)) {
                            reason = "captured argument of type " + ct;
                            break;
                        }
                    }
                }
                if (reason != null) {
                    var key = fqcn + "#" + methodName + "#" + helper + "#" + pos + "#" + site.insnIndex();
                    if (reported.add(key)) {
                        report.r1.add(new Violation(fqcn, methodName, helper, pos, reason));
                    }
                }
            }
        }
    }

    private static boolean isNonStaticInstance(int tag) {
        return tag == Opcodes.H_INVOKEVIRTUAL || tag == Opcodes.H_INVOKESPECIAL
                || tag == Opcodes.H_INVOKEINTERFACE;
    }

    // ------------------------------------------------------------------
    // R1: Groovy AST
    // ------------------------------------------------------------------

    /**
     * Scans Groovy sources for R1 violations.
     *
     * @param srcDir    the directory to walk for {@code .groovy} files
     * @param onlyFiles when non-empty, only these file names (relative to {@code srcDir})
     * @return the report
     * @throws IOException on read failure
     */
    public static Report scanGroovySources(Path srcDir, List<String> onlyFiles) throws IOException {
        return scanGroovySources(srcDir, onlyFiles, true);
    }

    /**
     * Scans Groovy sources for R1 violations, optionally skipping the semantic-analysis pass.
     * <p>
     * The standalone ratchet runs with only {@code build/classes/java/main} and the Groovy jar on the
     * classpath, so {@code Phases.SEMANTIC_ANALYSIS} cannot resolve every import and the scan falls back
     * to the parsed-only AST — a different code path from a spec running on the full test classpath.
     * Passing {@code false} pins that fallback so both paths stay covered.
     *
     * @param srcDir    the directory to walk for {@code .groovy} files
     * @param onlyFiles when non-empty, only these file names (relative to {@code srcDir})
     * @param resolve   whether to prefer the semantically analysed AST
     * @return the report
     * @throws IOException on read failure
     */
    public static Report scanGroovySources(Path srcDir, List<String> onlyFiles, boolean resolve)
            throws IOException {
        var report = new Report();
        LAST_GROOVY_RESOLVE_FALLBACKS = new LinkedHashSet<>();
        PARSE_COUNT.set(0);
        if (!Files.isDirectory(srcDir)) {
            return report;
        }
        try (Stream<Path> walk = Files.walk(srcDir)) {
            List<Path> files = walk.filter(p -> p.toString().endsWith(".groovy")).toList();
            for (var f : files) {
                var rel = srcDir.relativize(f).toString().replace('\\', '/');
                if (onlyFiles != null && !onlyFiles.isEmpty()
                        && onlyFiles.stream().noneMatch(only -> rel.equals(only) || rel.endsWith("/" + only))) {
                    continue;
                }
                scanGroovyFile(f, rel, report, resolve);
            }
        }
        return report;
    }

    private static void scanGroovyFile(Path file, String rel, Report report, boolean resolve) {
        List<ModuleNode> modules = null;
        if (resolve) {
            // Prefer the semantically analysed AST: it populates VariableExpression.getAccessedVariable(), so a
            // reference to an inherited / declared field resolves to its FieldNode. The pass needs a resolvable
            // classpath, so fall back to the parsed-only module when it fails — recording the fallback so a
            // degraded scan is visible instead of silent. Parsing happens once per file on the happy path and
            // twice (CompilationUnit + parseOnly) when semantic analysis fails; both passes are counted.
            try {
                var cu = new CompilationUnit(new CompilerConfiguration());
                cu.addSource(file.toFile());
                PARSE_COUNT.incrementAndGet();
                cu.compile(Phases.SEMANTIC_ANALYSIS);
                var ast = cu.getAST();
                if (ast != null && !ast.getModules().isEmpty()) {
                    modules = new ArrayList<>(ast.getModules());
                }
            } catch (Exception | LinkageError t) {
                LAST_GROOVY_RESOLVE_FALLBACKS.add(rel);
            }
        }
        if (modules == null) {
            modules = parseOnly(file, rel);
        }
        for (var mn : modules) {
            for (var cn : mn.getClasses()) {
                new GroovyScan(cn, rel, report).run();
            }
        }
    }

    /**
     * Parses {@code file} without semantic analysis.
     * <p>
     * A parse failure is a <b>loud</b> failure: skipping the file would silently drop every hand-off closure it
     * contains from the R1 result.
     *
     * @param file the source file
     * @param rel  the path relative to the scanned root, used in the error message
     * @return the single module of the parsed file
     */
    private static List<ModuleNode> parseOnly(Path file, String rel) {
        var cfg = new CompilerConfiguration();
        var su = new SourceUnit(file.toFile(), cfg, null, new ErrorCollector(cfg));
        try {
            su.parse();
            su.completePhase();
            su.convert();
        } catch (Exception e) {
            throw new IllegalStateException("SlotHubCaptureCheck could not parse " + rel, e);
        }
        if (su.getAST() == null) {
            throw new IllegalStateException("SlotHubCaptureCheck produced no AST for " + rel);
        }
        if (su.getErrorCollector().hasErrors()) {
            throw new IllegalStateException("SlotHubCaptureCheck could not parse " + rel + ": "
                    + su.getErrorCollector().getErrors());
        }
        PARSE_COUNT.incrementAndGet();
        return List.of(su.getAST());
    }

    /**
     * Reads a class file through the class loader's resource stream, never by loading the class.
     * <p>
     * Fails <b>loudly</b> when the resource is absent: the inherited-member set is what makes a closure that
     * calls {@code servicesSnapshot()} or reads {@code snowFlake} visible, so degrading to declared members
     * only would silently turn a real capture into a clean report.
     *
     * @param internalName the internal (slash separated) class name
     * @return the parsed class node
     */
    @TestOnly
    public static ClassNode readClassOrFail(String internalName) {
        try (var in = SlotHubCaptureCheck.class.getClassLoader()
                .getResourceAsStream(internalName + ".class")) {
            if (in == null) {
                throw new IllegalStateException("SlotHubCaptureCheck needs " + internalName
                        + ".class on its classpath; without it the inherited-member set silently degrades "
                        + "to declared members only");
            }
            var cn = new ClassNode();
            new ClassReader(in.readAllBytes()).accept(cn, 0);
            return cn;
        } catch (IOException e) {
            throw new IllegalStateException("SlotHubCaptureCheck could not read " + internalName + ".class", e);
        }
    }

    /**
     * The instance field names and the instance method names declared anywhere up the
     * {@code io.velo.BaseCommand} and {@code io.velo.RequestHandler} hierarchies, kept in <b>separate</b> sets.
     * <p>
     * A Groovy hand-off closure in {@code dyn/src} usually calls a member its own class does not declare —
     * {@code servicesSnapshot()}, {@code snowFlake}, {@code set(...)} — so a declared-members-only scan is
     * blind to the capture. Merging fields and methods into one set let an inherited method name collide with
     * a static overload, so the two kinds are kept apart.
     *
     * @param fields  the inherited instance field names
     * @param methods the inherited instance method names
     */
    @TestOnly
    public record InheritedMembers(Set<String> fields, Set<String> methods) {
    }

    private static InheritedMembers INHERITED_MEMBERS;

    /**
     * Returns the cached inherited-member sets.
     *
     * @return the cached inherited-member sets
     */
    @TestOnly
    public static synchronized InheritedMembers inheritedMembers() {
        if (INHERITED_MEMBERS != null) {
            return INHERITED_MEMBERS;
        }
        var fields = new HashSet<String>();
        var methods = new HashSet<String>();
        for (var internal : new String[]{BASE_COMMAND, REQUEST_HANDLER}) {
            collectInstanceMembers(readClassOrFail(internal), fields, methods, new HashSet<>());
        }
        INHERITED_MEMBERS = new InheritedMembers(Set.copyOf(fields), Set.copyOf(methods));
        return INHERITED_MEMBERS;
    }

    private static void collectInstanceMembers(ClassNode cn, Set<String> fields, Set<String> methods,
                                               Set<String> seen) {
        if (cn == null || !seen.add(cn.name)) {
            return;
        }
        for (FieldNode f : cn.fields) {
            if ((f.access & Opcodes.ACC_STATIC) == 0) {
                fields.add(f.name);
            }
        }
        for (MethodNode m : cn.methods) {
            if ((m.access & Opcodes.ACC_STATIC) == 0 && !m.name.startsWith("<")) {
                methods.add(m.name);
            }
        }
        if (cn.superName != null && !OBJECT_INTERNAL.equals(cn.superName)) {
            collectInstanceMembers(readClassOrFail(cn.superName), fields, methods, seen);
        }
    }

    /**
     * Whether a Groovy class node inherits hand-off members from {@code io.velo.BaseCommand} or
     * {@code io.velo.RequestHandler}.
     * <p>
     * The inherited-member rule only means anything for a class that really is one of those two: applying it
     * unconditionally produced false positives on unrelated Groovy classes (the {@code dyn/src} script classes,
     * for instance). When the chain cannot be decided — an unresolved superclass that is not on the classpath —
     * the rule is applied anyway, because a false positive fails the ratchet loudly while a false negative hides
     * a real capture.
     *
     * @param cn the Groovy class node
     * @return true when the superclass chain reaches a hand-off owner, or cannot be decided
     */
    /**
     * Exposes the superclass-chain walk, whose cycle guard cannot be reached from a {@code .groovy} source
     * fixture: the Groovy semantic phase rejects cyclic inheritance before the walk runs.
     *
     * @param cn the Groovy class node
     * @return the same answer {@link #extendsHandOffOwner} gives
     */
    @TestOnly
    public static boolean extendsHandOffOwnerForTest(org.codehaus.groovy.ast.ClassNode cn) {
        return extendsHandOffOwner(cn);
    }

    private static boolean extendsHandOffOwner(org.codehaus.groovy.ast.ClassNode cn) {
        var seen = new HashSet<String>();
        var cur = cn.getSuperClass();
        while (cur != null) {
            var name = cur.getName();
            if (!seen.add(name)) {
                // Fail closed on a cycle in the superclass chain, matching the undecidable branch below.
                return true;
            }
            if (BASE_COMMAND_DOT.equals(name) || REQUEST_HANDLER_DOT.equals(name)) {
                return true;
            }
            if (OBJECT_DOT.equals(name)) {
                return false;
            }
            if (cur.isResolved()) {
                // a resolved node knows its own superclass, so no class file has to be read
                cur = cur.getSuperClass();
                continue;
            }
            // The parsed-only AST keeps the name exactly as written, so a simple `extends BaseCommand` cannot be
            // qualified here; match the two owner simple names directly.
            if (BASE_COMMAND_SIMPLE.equals(name) || REQUEST_HANDLER_SIMPLE.equals(name)) {
                return true;
            }
            var sup = readClassOrNull(name.replace('.', '/'));
            if (sup == null && name.indexOf('.') < 0 && cn.getPackageName() != null) {
                sup = readClassOrNull(cn.getPackageName().replace('.', '/') + '/' + name);
            }
            if (sup == null) {
                // cannot decide: apply the rule rather than silently assume "not a BaseCommand"
                return true;
            }
            if (sup.superName == null || OBJECT_INTERNAL.equals(sup.superName)) {
                // the chain reached Object without passing through a hand-off owner
                return false;
            }
            cur = new org.codehaus.groovy.ast.ClassNode(sup.superName.replace('/', '.'), 0, null);
        }
        return false;
    }

    /**
     * Reads a class file through the class loader's resource stream, returning null when it is absent.
     * <p>
     * Only used to walk a Groovy superclass chain, where "cannot decide" is handled by the caller.
     *
     * @param internalName the internal (slash separated) class name
     * @return the parsed class node, or null
     */
    private static ClassNode readClassOrNull(String internalName) {
        try (var in = SlotHubCaptureCheck.class.getClassLoader()
                .getResourceAsStream(internalName + ".class")) {
            if (in == null) {
                return null;
            }
            var cn = new ClassNode();
            new ClassReader(in.readAllBytes()).accept(cn, 0);
            return cn;
        } catch (IOException | RuntimeException e) {
            return null;
        }
    }

    private static final String OBJECT_INTERNAL = "java/lang/Object";
    private static final String OBJECT_DOT = "java.lang.Object";
    private static final String BASE_COMMAND_DOT = "io.velo.BaseCommand";
    private static final String REQUEST_HANDLER_DOT = "io.velo.RequestHandler";
    private static final String BASE_COMMAND_SIMPLE = "BaseCommand";
    private static final String REQUEST_HANDLER_SIMPLE = "RequestHandler";

    /**
     * The files of the last {@link #scanGroovySources} (or {@link #run}) whose semantic-analysis pass failed,
     * so the scan fell back to the parsed-only AST. Public so a spec can assert the degraded path is visible
     * rather than silent.
     */
    public static Set<String> LAST_GROOVY_RESOLVE_FALLBACKS = new LinkedHashSet<>();

    /**
     * How many Groovy parse passes the last {@link #scanGroovySources} (or {@link #run}) performed: reset at
     * the start of each scan, incremented once per file on the happy or parsed-only path, and twice when
     * semantic analysis fails and falls back to {@code parseOnly}.
     */
    public static final AtomicInteger PARSE_COUNT = new AtomicInteger();

    private static final class GroovyScan {
        private final org.codehaus.groovy.ast.ClassNode cn;
        private final String rel;
        private final Report report;
        private final Set<String> fieldNames = new HashSet<>();
        private final Set<String> methodNames = new HashSet<>();
        /** Declared static field names, kept separate from static methods so kinds cannot mask each other. */
        private final Set<String> staticFieldNames = new HashSet<>();
        /** Declared static method names, kept separate from static fields so kinds cannot mask each other. */
        private final Set<String> staticMethodNames = new HashSet<>();

        GroovyScan(org.codehaus.groovy.ast.ClassNode cn, String rel, Report report) {
            this.cn = cn;
            this.rel = rel;
            this.report = report;
            for (org.codehaus.groovy.ast.FieldNode f : cn.getFields()) {
                fieldNames.add(f.getName());
                if (f.isStatic()) {
                    staticFieldNames.add(f.getName());
                }
            }
            for (var p : cn.getProperties()) {
                fieldNames.add(p.getName());
                if (p.isStatic()) {
                    staticFieldNames.add(p.getName());
                }
            }
            for (org.codehaus.groovy.ast.MethodNode m : cn.getMethods()) {
                methodNames.add(m.getName());
                if (m.isStatic()) {
                    staticMethodNames.add(m.getName());
                }
            }
            // Inherited BaseCommand / RequestHandler instance members: without these a closure that calls
            // servicesSnapshot() or reads snowFlake reports clean. Scoped to the classes that really do
            // inherit them, and kept apart by kind.
            if (extendsHandOffOwner(cn)) {
                var inherited = inheritedMembers();
                fieldNames.addAll(inherited.fields());
                methodNames.addAll(inherited.methods());
            }
        }

        void run() {
            for (org.codehaus.groovy.ast.MethodNode m : cn.getMethods()) {
                if (m.getCode() == null) {
                    continue;
                }
                var locals = new HashSet<String>();
                for (Parameter p : m.getParameters()) {
                    locals.add(p.getName());
                }
                var localClosures = new HashMap<String, ClosureExpression>();
                collectLocals(m.getCode(), locals, localClosures);
                var v = new Visitor(m.getName(), locals, localClosures);
                m.getCode().visit(v);
            }
        }

        private void collectLocals(org.codehaus.groovy.ast.stmt.Statement st, Set<String> locals,
                                   Map<String, ClosureExpression> localClosures) {
            if (st == null) {
                return;
            }
            st.visit(new org.codehaus.groovy.ast.CodeVisitorSupport() {
                @Override
                public void visitDeclarationExpression(DeclarationExpression de) {
                    locals.add(de.getVariableExpression().getName());
                    var right = de.getRightExpression();
                    if (right instanceof ClosureExpression ce) {
                        localClosures.put(de.getVariableExpression().getName(), ce);
                    }
                    super.visitDeclarationExpression(de);
                }

                @Override
                public void visitForLoop(ForStatement fs) {
                    // Only the loop variable is a local. `for (x in enclosingField)` must NOT add
                    // enclosingField to locals: that suppressed real R1 captures of the collection.
                    var loopVariable = fs.getValueVariable();
                    if (loopVariable != null) {
                        locals.add(loopVariable.getName());
                    }
                    super.visitForLoop(fs);
                }

                @Override
                public void visitClosureExpression(ClosureExpression ce) {
                    var ps = ce.getParameters();
                    if (ps != null) {
                        for (Parameter p : ps) {
                            locals.add(p.getName());
                        }
                    }
                    super.visitClosureExpression(ce);
                }
            });
        }

        private final class Visitor extends ClassCodeVisitorSupport {
            private final String methodName;
            private final Set<String> locals;
            private final Map<String, ClosureExpression> localClosures;

            Visitor(String methodName, Set<String> locals, Map<String, ClosureExpression> localClosures) {
                this.methodName = methodName;
                this.locals = locals;
                this.localClosures = localClosures;
            }

            @Override
            protected org.codehaus.groovy.control.SourceUnit getSourceUnit() {
                return null;
            }

            @Override
            public void visitMethodCallExpression(MethodCallExpression call) {
                var name = call.getMethodAsString();
                if (name != null && HELPER_NAMES.contains(name)) {
                    var args = call.getArguments();
                    var argList = new ArrayList<Expression>();
                    if (args instanceof ArgumentListExpression ale) {
                        argList.addAll(ale.getExpressions());
                    } else if (args instanceof TupleExpression te) {
                        argList.addAll(te.getExpressions());
                    } else if (args != null) {
                        argList.add(args);
                    }
                    for (int pos = 0; pos < argList.size(); pos++) {
                        if (isExemptPosition(name, pos)) {
                            continue;
                        }
                        var reason = reasonForArgument(argList.get(pos), new HashSet<>());
                        if (reason != null) {
                            report.r1.add(new Violation(rel, methodName, name, pos, reason));
                        }
                    }
                }
                super.visitMethodCallExpression(call);
            }

            /** Descends through any Expression wrapper to the closure, then scans its body. */
            private String reasonForArgument(Expression e, Set<String> seenClosures) {
                var cur = e;
                for (int guard = 0; guard < 16 && cur != null; guard++) {
                    if (cur instanceof CastExpression ce) {
                        cur = ce.getExpression();
                        continue;
                    }
                    if (cur instanceof TupleExpression te) {
                        if (te.getExpressions().size() != 1) {
                            return null;
                        }
                        cur = te.getExpressions().get(0);
                        continue;
                    }
                    if (cur instanceof ClosureListExpression cle) {
                        if (cle.getExpressions().size() != 1) {
                            return null;
                        }
                        cur = cle.getExpressions().get(0);
                        continue;
                    }
                    if (cur instanceof MethodCallExpression mce) {
                        var localName = localClosureNameOf(mce);
                        if (localName != null) {
                            if (!seenClosures.add(localName)) {
                                return null;
                            }
                            return reasonForClosureBody(localClosures.get(localName), seenClosures);
                        }
                        var inner = mce.getArguments();
                        if (inner instanceof ArgumentListExpression ale && ale.getExpressions().size() == 1) {
                            cur = ale.getExpressions().get(0);
                            continue;
                        }
                        if (inner instanceof TupleExpression te2 && te2.getExpressions().size() == 1) {
                            cur = te2.getExpressions().get(0);
                            continue;
                        }
                        return null;
                    }
                    if (cur instanceof ClosureExpression ce2) {
                        return reasonForClosureBody(ce2, seenClosures);
                    }
                    if (cur instanceof VariableExpression ve) {
                        if (locals.contains(ve.getName())) {
                            var lc = localClosures.get(ve.getName());
                            if (lc == null || !seenClosures.add(ve.getName())) {
                                return null;
                            }
                            return reasonForClosureBody(lc, seenClosures);
                        }
                        return enclosingMemberReason(ve.getName(), ve.getAccessedVariable());
                    }
                    return null;
                }
                return null;
            }

            private String reasonForClosureBody(ClosureExpression ce, Set<String> seenClosures) {
                var found = new String[1];
                var innerLocals = new HashSet<>(locals);
                var ps = ce.getParameters();
                if (ps != null) {
                    for (Parameter p : ps) {
                        innerLocals.add(p.getName());
                    }
                }
                // Only the `this` that is the receiver of a call or a property access is decided by the method /
                // property rules below; flagging it here as well would report every implicit-this call in the
                // body, including calls on a local Closure variable (Groovy parses those as `this.name()`).
                // A receiver that is NOT `this` must stay visible to visitVariableExpression, or a method call
                // on an enclosing instance field (`snowFlake.nextId()`) would be invisible.
                var receivers = Collections.newSetFromMap(new IdentityHashMap<Expression, Boolean>());
                ce.getCode().visit(new ClassCodeVisitorSupport() {
                    @Override
                    protected org.codehaus.groovy.control.SourceUnit getSourceUnit() {
                        return null;
                    }

                    @Override
                    public void visitVariableExpression(VariableExpression ve) {
                        if (found[0] == null && !receivers.contains(ve)) {
                            if ("this".equals(ve.getName())) {
                                // A bare this inside a hand-off closure runs the origin instance on the
                                // target worker thread — always a capture.
                                found[0] = "closure references enclosing this at line " + ve.getLineNumber();
                            } else if (!innerLocals.contains(ve.getName())) {
                                found[0] = enclosingMemberReason(ve.getName(), ve.getAccessedVariable());
                            }
                        }
                        super.visitVariableExpression(ve);
                    }

                    @Override
                    public void visitPropertyExpression(PropertyExpression pe) {
                        var obj = pe.getObjectExpression();
                        if (isThis(obj)) {
                            receivers.add(obj);
                        }
                        if (found[0] == null) {
                            var prop = pe.getPropertyAsString();
                            if (prop != null && !GROOVY_MEMBER_ALLOWLIST.contains(prop)
                                    && !staticFieldNames.contains(prop)
                                    && isThis(obj)) {
                                found[0] = "closure references enclosing member " + prop;
                            }
                        }
                        super.visitPropertyExpression(pe);
                    }

                    @Override
                    public void visitMethodCallExpression(MethodCallExpression mce) {
                        var obj = mce.getObjectExpression();
                        if (isThis(obj)) {
                            receivers.add(obj);
                        }
                        if (found[0] == null) {
                            var m = mce.getMethodAsString();
                            var localName = localClosureNameOf(mce);
                            if (localName != null) {
                                if (seenClosures.add(localName)) {
                                    // A local Closure invoked from inside another closure body: follow it, or
                                    // a capture one level down stays invisible.
                                    var inner = reasonForClosureBody(localClosures.get(localName), seenClosures);
                                    if (inner != null) {
                                        found[0] = inner;
                                    }
                                }
                            } else if (m != null && !GROOVY_MEMBER_ALLOWLIST.contains(m)
                                    && !staticMethodNames.contains(m)
                                    && (isThis(obj) || obj == null)) {
                                // Any call on `this` runs a method of the enclosing instance on the target
                                // worker thread, including the ones this class does not declare (toString,
                                // getClass, ...). Enclosing-field receivers are visited by visitVariableExpression
                                // with the field's own name rather than the called method's name.
                                found[0] = "closure references enclosing method " + m;
                            }
                        }
                        super.visitMethodCallExpression(mce);
                    }
                });
                return found[0];
            }

            /**
             * @param mce the call to inspect
             * @return the name of the local {@code Closure} variable this call invokes, or null
             */
            private String localClosureNameOf(MethodCallExpression mce) {
                var m = mce.getMethodAsString();
                var obj = mce.getObjectExpression();
                // Groovy parses `applyCutover()` on a Closure variable as `applyCutover.call()`.
                if ("call".equals(m) && obj instanceof VariableExpression ve
                        && localClosures.containsKey(ve.getName())) {
                    return ve.getName();
                }
                if (m != null && localClosures.containsKey(m) && (isThis(obj) || obj == null)) {
                    return m;
                }
                return null;
            }

            private boolean isThis(Expression e) {
                return e instanceof VariableExpression ve && "this".equals(ve.getName());
            }

            private String enclosingMemberReason(String name, org.codehaus.groovy.ast.Variable accessed) {
                if (GROOVY_MEMBER_ALLOWLIST.contains(name)) {
                    return null;
                }
                if (accessed instanceof org.codehaus.groovy.ast.FieldNode fn) {
                    // A static field is process-wide and never carries the enclosing instance.
                    return fn.isStatic() ? null : "closure references enclosing field " + name;
                }
                if (fieldNames.contains(name)) {
                    return staticFieldNames.contains(name) ? null : "closure references enclosing field " + name;
                }
                if (methodNames.contains(name)) {
                    return staticMethodNames.contains(name) ? null : "closure references enclosing method " + name;
                }
                return null;
            }
        }
    }

    // ------------------------------------------------------------------
    // R2: source scan
    // ------------------------------------------------------------------

    /**
     * Counts calls to the four deprecated hand-off helpers. Declarations are excluded and
     * {@code persist/index/} is skipped.
     *
     * @param sourceRoots the source roots to scan
     * @return the report, with {@code r2ByFile} populated
     * @throws IOException on read failure
     */
    public static Report scanHelperCalls(Path... sourceRoots) throws IOException {
        var report = new Report();
        for (var root : sourceRoots) {
            if (!Files.isDirectory(root)) {
                continue;
            }
            try (Stream<Path> walk = Files.walk(root)) {
                List<Path> files = walk.filter(Files::isRegularFile)
                        .filter(p -> p.toString().endsWith(".java") || p.toString().endsWith(".groovy"))
                        .toList();
                for (var f : files) {
                    var rel = root.relativize(f).toString().replace('\\', '/');
                    if (rel.contains("persist/index/")) {
                        continue;
                    }
                    int count = 0;
                    // A commented-out hand-off must not count: strip block comments first (they may span
                    // lines), then line comments, and only then match the call pattern.
                    var stripped = BLOCK_COMMENT.matcher(Files.readString(f, StandardCharsets.UTF_8))
                            .replaceAll(" ");
                    stripped = LINE_COMMENT.matcher(stripped).replaceAll("");
                    for (var line : stripped.split("\\R")) {
                        if (R2_DECL.matcher(line).find()) {
                            continue;
                        }
                        Matcher m = R2_CALL.matcher(line);
                        while (m.find()) {
                            count++;
                        }
                    }
                    if (count > 0) {
                        report.r2ByFile.merge(rel, count, Integer::sum);
                    }
                }
            }
        }
        return report;
    }

    // ------------------------------------------------------------------
    // main
    // ------------------------------------------------------------------

    /**
     * Entry point.
     *
     * @param args CLI arguments
     * @throws IOException on read failure
     */
    public static void main(String[] args) throws IOException {
        System.exit(run(args, System.out));
    }

    /**
     * Runs the check and prints the report.
     *
     * @param args CLI arguments
     * @param out  where to print
     * @return 0 when both rules are clean, 1 otherwise
     * @throws IOException on read failure
     */
    public static int run(String[] args, PrintStream out) throws IOException {
        Path projectDir = Paths.get(".");
        var classRoots = new ArrayList<Path>();
        var groovyRoots = new ArrayList<Path>();
        var sourceRoots = new ArrayList<Path>();
        var onlyPrefixes = new ArrayList<String>();
        var onlyGroovyFiles = new ArrayList<String>();
        var extraOwners = new ArrayList<String>();
        boolean noColor = false;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--dir" -> projectDir = Paths.get(args[++i]);
                case "--no-color" -> noColor = true;
                case "--only" -> onlyPrefixes.add(args[++i]);
                case "--only-groovy-file" -> onlyGroovyFiles.add(args[++i]);
                case "--extra-helper-owner" -> extraOwners.add(args[++i]);
                case "--class-root" -> classRoots.add(Paths.get(args[++i]));
                case "--groovy-src" -> groovyRoots.add(Paths.get(args[++i]));
                case "--source-root" -> sourceRoots.add(Paths.get(args[++i]));
                default -> {
                }
            }
        }
        if (classRoots.isEmpty()) {
            classRoots.add(projectDir.resolve("build/classes/java/main"));
            classRoots.add(projectDir.resolve("build/classes/groovy/main"));
        }
        if (groovyRoots.isEmpty()) {
            groovyRoots.add(projectDir.resolve("dyn/src"));
        }
        if (sourceRoots.isEmpty()) {
            sourceRoots.add(projectDir.resolve("src/main"));
            sourceRoots.add(projectDir.resolve("dyn/src"));
        }

        var report = new Report();
        report.merge(scanClasses(classRoots, onlyPrefixes, extraOwners));
        var groovyFallbacks = new LinkedHashSet<String>();
        int groovyParses = 0;
        for (var g : groovyRoots) {
            report.merge(scanGroovySources(g, onlyGroovyFiles));
            groovyFallbacks.addAll(LAST_GROOVY_RESOLVE_FALLBACKS);
            groovyParses += PARSE_COUNT.get();
        }
        LAST_GROOVY_RESOLVE_FALLBACKS = groovyFallbacks;
        PARSE_COUNT.set(groovyParses);
        report.merge(scanHelperCalls(sourceRoots.toArray(new Path[0])));

        out.println("R1: " + report.r1.size());
        for (var e : report.r1ByFile().entrySet()) {
            out.println("  " + e.getKey() + ": " + e.getValue());
        }
        out.println("R2: " + report.r2());
        for (var e : report.r2ByFile.entrySet()) {
            out.println("  " + e.getKey() + ": " + e.getValue());
        }
        out.println("limits: a function value that passes through an array, a list or a field before "
                + "reaching a helper is not tracked (value-based tracker, not points-to); none exists today; "
                + "an anonymous inner class implementing ShardFn is only seen through its captured arguments, "
                + "never through members it declares itself.");
        out.println("poisoned methods: " + LAST_POISONED.size() + " " + LAST_POISONED);
        out.println("non-converged methods: " + LAST_NON_CONVERGED.size() + " " + LAST_NON_CONVERGED);
        out.println("groovy resolve fallbacks: " + LAST_GROOVY_RESOLVE_FALLBACKS.size()
                + " " + LAST_GROOVY_RESOLVE_FALLBACKS);
        if (!noColor && System.console() != null) {
            out.println("\u001B[0m");
        }
        return exitCode(report, LAST_POISONED, LAST_NON_CONVERGED);
    }

    /**
     * The exit code, failing <b>closed</b>: a poisoned or non-converged method means the model stopped
     * tracking it, so every hand-off after the poison point is invisible — reporting "clean" would be a
     * lie. The check is only green when R1, R2, the poisoned set and the non-converged set are all empty.
     *
     * @param report        the scan result
     * @param poisoned      the methods whose modelled stack overflowed {@code maxStack} or underflowed
     * @param nonConverged  the methods whose worklist did not converge
     * @return 0 when everything is clean, 1 otherwise
     */
    public static int exitCode(Report report, Set<String> poisoned, Set<String> nonConverged) {
        return report.r1.isEmpty() && report.r2() == 0 && poisoned.isEmpty() && nonConverged.isEmpty()
                ? 0 : 1;
    }
}

