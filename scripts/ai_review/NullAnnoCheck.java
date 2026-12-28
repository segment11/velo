import com.sun.source.tree.AnnotatedTypeTree;
import com.sun.source.tree.AnnotationTree;
import com.sun.source.tree.ArrayTypeTree;
import com.sun.source.tree.ClassTree;
import com.sun.source.tree.CompilationUnitTree;
import com.sun.source.tree.IdentifierTree;
import com.sun.source.tree.MemberSelectTree;
import com.sun.source.tree.MethodTree;
import com.sun.source.tree.NewClassTree;
import com.sun.source.tree.ParameterizedTypeTree;
import com.sun.source.tree.Tree;
import com.sun.source.tree.VariableTree;
import com.sun.source.tree.WildcardTree;
import com.sun.source.util.JavacTask;
import com.sun.source.util.SourcePositions;
import com.sun.source.util.TreePathScanner;
import com.sun.source.util.Trees;

import javax.lang.model.element.Modifier;
import javax.tools.JavaCompiler;
import javax.tools.StandardJavaFileManager;
import javax.tools.ToolProvider;
import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Checks that nullability annotations (@NotNull / @NonNull / @Nullable) declared on a
 * parent interface/class are repeated on the overriding member in the child class.
 *
 * Two directions are reported:
 *   1. MISSING  - parent declares @NotNull/@NonNull but the override declares none.
 *   2. NARROWED - parent declares @Nullable but the override declares @NotNull/@NonNull.
 *
 * Usage:
 *   java scripts/ai_review/NullAnnoCheck.java &lt;source-root&gt; [&lt;source-root&gt; ...]
 *
 * Exit code 0: no violation found.  Exit code 1: at least one violation found.
 */
public class NullAnnoCheck {

    private static final Set<String> NON_NULL = Set.of("NotNull", "NonNull");
    private static final Set<String> NULLABLE = Set.of("Nullable");
    private static final boolean DEBUG = Boolean.getBoolean("nullAnno.debug");
    private static final Pattern ANNO_PREFIX =
            Pattern.compile("@[A-Za-z_$][A-Za-z0-9_$]*(\\.[A-Za-z_$][A-Za-z0-9_$]*)*\\s*");

    // ------------------------------------------------------------------ model

    static final class MethodInfo {
        String owner;
        String name;
        List<String> paramTypes = new ArrayList<>();
        String retType = "";
        List<String> methodAnnos = new ArrayList<>();
        List<String> retAnnos = new ArrayList<>();
        List<List<String>> paramAnnos = new ArrayList<>();
        boolean isStatic;
        boolean isPrivate;
        boolean isAbstract;
        boolean hasOverride;
        boolean fromInterface;
        int line;
        String file;

        String key() {
            return name + "(" + String.join(",", paramTypes) + ")";
        }

        boolean hasAnyNullAnno() {
            return !methodAnnos.isEmpty() || !retAnnos.isEmpty()
                    || paramAnnos.stream().anyMatch(p -> !p.isEmpty());
        }
    }

    static final class TypeInfo {
        String qname;
        String simpleName;
        String pkg;
        String kind;              // class | interface | enum | record | annotation
        String superRaw;          // as written in source, null when none
        List<String> ifaceRaw = new ArrayList<>();
        String enclosing;          // qualified name of enclosing type, null for top level
        Map<String, MethodInfo> methods = new LinkedHashMap<>();
        Map<String, String> singleTypeImports = new HashMap<>();
        List<String> wildcardImports = new ArrayList<>();
        List<String> typeVars = new ArrayList<>();
        int line;
        String file;

        List<String> directSupers() {
            List<String> result = new ArrayList<>();
            if (superRaw != null) {
                result.add(superRaw);
            }
            result.addAll(ifaceRaw);
            return result;
        }
    }

    static final class Finding {
        String file;
        int line;
        String text;
    }

    // ------------------------------------------------------------------ state

    final Map<String, TypeInfo> types = new LinkedHashMap<>();
    final Map<String, List<String>> bySimpleName = new HashMap<>();
    final List<Finding> findings = new ArrayList<>();
    int violationCount = 0;
    int overridePairs = 0;
    int annotatedPairs = 0;

    // ------------------------------------------------------------------ main

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            System.err.println("usage: NullAnnoCheck <source-root> [<source-root> ...]");
            System.exit(2);
        }
        List<File> sources = new ArrayList<>();
        for (String root : args) {
            Path p = Paths.get(root);
            if (!Files.exists(p)) {
                System.err.println("skip missing root: " + root);
                continue;
            }
            try (var stream = Files.walk(p)) {
                stream.filter(f -> f.toString().endsWith(".java"))
                        .filter(f -> !f.toString().contains("/build/"))
                        .filter(f -> !f.toString().contains("/src/test/"))
                        .forEach(f -> sources.add(f.toFile()));
            }
        }
        if (sources.isEmpty()) {
            System.err.println("no java sources found");
            System.exit(2);
        }
        sources.sort((a, b) -> a.getPath().compareTo(b.getPath()));

        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        if (compiler == null) {
            System.err.println("no system java compiler; run with a JDK");
            System.exit(2);
        }
        StandardJavaFileManager fm = compiler.getStandardFileManager(null, null, null);
        JavacTask task = (JavacTask) compiler.getTask(null, fm, d -> { /* parse only */ },
                List.of("-proc:none"), null, fm.getJavaFileObjectsFromFiles(sources));
        Iterable<? extends CompilationUnitTree> units = task.parse();

        NullAnnoCheck checker = new NullAnnoCheck();
        checker.collect(units, Trees.instance(task));

        if (Arrays.asList(args).contains("--list-annotated")) {
            for (TypeInfo t : checker.types.values()) {
                boolean has = t.methods.values().stream()
                        .anyMatch(m -> !intersect(concat(m.methodAnnos, m.retAnnos), NON_NULL).isEmpty()
                                || m.paramAnnos.stream().anyMatch(p -> !intersect(new HashSet<>(p), NON_NULL).isEmpty()));
                if (has) {
                    System.out.println(t.qname);
                }
            }
            return;
        }

        if (Arrays.asList(args).contains("--dump-contracts")) {
            for (TypeInfo t : checker.types.values()) {
                for (MethodInfo m : t.methods.values()) {
                    Set<String> ret = concat(m.methodAnnos, m.retAnnos);
                    boolean anyNonNull = !intersect(ret, NON_NULL).isEmpty()
                            || m.paramAnnos.stream().anyMatch(p -> !intersect(new HashSet<>(p), NON_NULL).isEmpty());
                    if (!anyNonNull) {
                        continue;
                    }
                    StringBuilder sb = new StringBuilder();
                    sb.append(t.qname).append('|').append(m.name).append('|')
                            .append(String.join(",", m.paramTypes)).append('|')
                            .append(String.join(";", ret)).append('|');
                    for (List<String> p : m.paramAnnos) {
                        sb.append(String.join(";", p)).append(',');
                    }
                    System.out.println(sb);
                }
            }
            return;
        }

        checker.report();

        for (Finding f : checker.findings) {
            System.out.println(f.text);
        }
        System.out.printf(Locale.ROOT, "%nChecked %d types, %d methods; %d override pair(s) "
                        + "(%d with parent nullability annotations); %d violation(s)%n",
                checker.types.size(), checker.countMethods(), checker.overridePairs,
                checker.annotatedPairs, checker.violationCount);
        System.exit(checker.violationCount == 0 ? 0 : 1);
    }

    int countMethods() {
        int n = 0;
        for (TypeInfo t : types.values()) {
            n += t.methods.size();
        }
        return n;
    }

    // --------------------------------------------------------------- collect

    void collect(Iterable<? extends CompilationUnitTree> units, Trees trees) {
        SourcePositions pos = trees.getSourcePositions();
        for (CompilationUnitTree unit : units) {
            String pkg = unit.getPackageName() == null ? "" : unit.getPackageName().toString();
            String file = unit.getSourceFile() == null ? "?" : unit.getSourceFile().getName();
            Map<String, String> imports = new LinkedHashMap<>();
            List<String> wildcards = new ArrayList<>();
            for (var imp : unit.getImports()) {
                String id = imp.getQualifiedIdentifier().toString();
                if (imp.isStatic()) {
                    continue;
                }
                if (id.endsWith("*")) {
                    wildcards.add(id.substring(0, id.length() - 1));
                } else {
                    imports.put(simpleOf(id), id);
                }
            }
            new TreePathScanner<Void, Void>() {
                final Deque<TypeInfo> typeStack = new ArrayDeque<>();
                int anonCounter = 0;

                private TypeInfo newType(String simpleName, String kind, String qname) {
                    TypeInfo info = new TypeInfo();
                    info.qname = qname;
                    info.simpleName = simpleName;
                    info.pkg = pkg;
                    info.enclosing = typeStack.isEmpty() ? null : typeStack.peek().qname;
                    info.kind = kind;
                    info.file = file;
                    info.singleTypeImports.putAll(imports);
                    info.wildcardImports.addAll(wildcards);
                    types.put(qname, info);
                    if (!simpleName.isEmpty()) {
                        bySimpleName.computeIfAbsent(simpleName, k -> new ArrayList<>()).add(qname);
                    }
                    return info;
                }

                @Override
                public Void visitClass(ClassTree node, Void unused) {
                    String simple = node.getSimpleName().toString();
                    if (simple.isEmpty()) {
                        // anonymous class body: methods belong to the enclosing anonymous type
                        return super.visitClass(node, unused);
                    }
                    String qname = typeStack.isEmpty()
                            ? (pkg.isEmpty() ? simple : pkg + "." + simple)
                            : typeStack.peek().qname + "." + simple;
                    TypeInfo info = newType(simple, kindOf(node), qname);
                    info.line = line(pos, unit, node);
                    var extendsClause = node.getExtendsClause();
                    if (extendsClause != null) {
                        String raw = rawTypeText(extendsClause);
                        if ("class".equals(info.kind)) {
                            info.superRaw = raw;
                        } else {
                            info.ifaceRaw.add(raw);
                        }
                    }
                    if (node.getImplementsClause() != null) {
                        for (var impl : node.getImplementsClause()) {
                            info.ifaceRaw.add(rawTypeText(impl));
                        }
                    }
                    for (var tvar : node.getTypeParameters()) {
                        info.typeVars.add(tvar.getName().toString());
                    }
                    typeStack.push(info);
                    try {
                        super.visitClass(node, unused);
                    } finally {
                        typeStack.pop();
                    }
                    return null;
                }

                @Override
                public Void visitNewClass(NewClassTree node, Void unused) {
                    ClassTree body = node.getClassBody();
                    if (body == null) {
                        return super.visitNewClass(node, unused);
                    }
                    String base = rawTypeText(node.getIdentifier());
                    String qname = (typeStack.isEmpty() ? pkg : typeStack.peek().qname)
                            + ".<anonymous#" + (++anonCounter) + ">";
                    TypeInfo info = newType("", "class", qname);
                    info.line = line(pos, unit, node);
                    info.superRaw = base;
                    typeStack.push(info);
                    try {
                        super.visitNewClass(node, unused);
                    } finally {
                        typeStack.pop();
                    }
                    return null;
                }

                @Override
                public Void visitMethod(MethodTree node, Void unused) {
                    if (!typeStack.isEmpty()) {
                        TypeInfo owner = typeStack.peek();
                        MethodInfo mi = buildMethod(owner, node, pos, unit);
                        owner.methods.putIfAbsent(mi.key(), mi);
                    }
                    return super.visitMethod(node, unused);
                }
            }.scan(unit, null);
        }
    }

    static int line(SourcePositions pos, CompilationUnitTree unit, Tree tree) {
        long start = pos.getStartPosition(unit, tree);
        return start < 0 ? -1 : (int) unit.getLineMap().getLineNumber(start);
    }

    static String kindOf(ClassTree node) {
        switch (node.getKind()) {
            case INTERFACE:
                return "interface";
            case ENUM:
                return "enum";
            case RECORD:
                return "record";
            case ANNOTATION_TYPE:
                return "annotation";
            default:
                return "class";
        }
    }

    MethodInfo buildMethod(TypeInfo owner, MethodTree mt, SourcePositions pos, CompilationUnitTree unit) {
        MethodInfo mi = new MethodInfo();
        mi.owner = owner.qname;
        mi.name = mt.getName().toString();
        mi.isStatic = mt.getModifiers().getFlags().contains(Modifier.STATIC);
        mi.isPrivate = mt.getModifiers().getFlags().contains(Modifier.PRIVATE);
        mi.isAbstract = mt.getModifiers().getFlags().contains(Modifier.ABSTRACT);
        mi.fromInterface = owner.kind.equals("interface");
        mi.hasOverride = mt.getModifiers().getAnnotations().stream()
                .anyMatch(a -> a.getAnnotationType().toString().endsWith("Override"));
        mi.methodAnnos = annoNames(mt.getModifiers().getAnnotations());
        if (mt.getReturnType() != null) {
            mi.retType = simpleTypeName(mt.getReturnType());
            mi.retAnnos = typeAnnos(mt.getReturnType());
        } else {
            mi.retType = "<constructor>";
        }
        for (var p : mt.getParameters()) {
            mi.paramTypes.add(simpleTypeName(p.getType()));
            List<String> annos = new ArrayList<>(annoNames(p.getModifiers().getAnnotations()));
            annos.addAll(typeAnnos(p.getType()));
            mi.paramAnnos.add(annos);
        }
        mi.line = line(pos, unit, mt);
        mi.file = owner.file;
        return mi;
    }

    static List<String> annoNames(List<? extends AnnotationTree> annos) {
        List<String> result = new ArrayList<>();
        for (AnnotationTree a : annos) {
            result.add(a.getAnnotationType().toString());
        }
        return result;
    }

    /** TYPE_USE annotations attached to a type tree. */
    static List<String> typeAnnos(Tree type) {
        List<String> result = new ArrayList<>();
        if (type instanceof AnnotatedTypeTree at) {
            result.addAll(annoNames(at.getAnnotations()));
        }
        return result;
    }

    // ------------------------------------------------------------ resolution

    /** Resolve a raw type name (as written in source) to a qualified name, if possible. */
    String resolve(String raw, TypeInfo context) {
        return resolve(raw, context, true);
    }

    String resolve(String raw, TypeInfo context, boolean deep) {
        if (raw == null) {
            return null;
        }
        String cleaned = stripTypeArgs(raw);
        if (types.containsKey(cleaned)) {
            return cleaned;
        }
        String ctx = context == null ? null : context.qname;
        while (ctx != null) {
            TypeInfo t = findNested(ctx, cleaned);
            if (t != null) {
                return t.qname;
            }
            ctx = enclosingOf(ctx);
        }
        if (context != null) {
            if (deep) {
                for (String supRaw : context.directSupers()) {
                    String sup = resolve(supRaw, context, false);
                    if (sup == null) {
                        continue;
                    }
                    TypeInfo t = findNested(sup, cleaned);
                    if (t != null) {
                        return t.qname;
                    }
                }
            }
            String imported = context.singleTypeImports.get(simpleOf(cleaned));
            if (imported != null && types.containsKey(imported)) {
                return imported;
            }
            for (String w : context.wildcardImports) {
                String candidate = w + "." + cleaned;
                if (types.containsKey(candidate)) {
                    return candidate;
                }
            }
            if (!context.pkg.isEmpty()) {
                String candidate = context.pkg + "." + cleaned;
                if (types.containsKey(candidate)) {
                    return candidate;
                }
            }
            if (cleaned.contains(".")) {
                String head = cleaned.substring(0, cleaned.indexOf('.'));
                String importedHead = context.singleTypeImports.get(head);
                if (importedHead != null) {
                    String candidate = importedHead + cleaned.substring(head.length());
                    if (types.containsKey(candidate)) {
                        return candidate;
                    }
                }
            }
        }
        List<String> cands = bySimpleName.get(simpleOf(cleaned));
        if (cands != null && cands.size() == 1) {
            return cands.get(0);
        }
        List<String> matches = new ArrayList<>();
        for (Map.Entry<String, List<String>> e : bySimpleName.entrySet()) {
            if (cleaned.endsWith("." + e.getKey()) || cleaned.equals(e.getKey())) {
                matches.addAll(e.getValue());
            }
        }
        if (matches.size() == 1) {
            return matches.get(0);
        }
        return null;
    }

    TypeInfo findNested(String ownerQname, String nested) {
        String target = ownerQname + "." + nested;
        for (TypeInfo t : types.values()) {
            if (t.qname.equals(target)) {
                return t;
            }
        }
        return null;
    }

    String enclosingOf(String qname) {
        TypeInfo t = types.get(qname);
        return t == null ? null : t.enclosing;
    }

    /** All ancestors (superclass + interfaces, transitively) of a type, nearest first. */
    List<TypeInfo> ancestors(TypeInfo t) {
        List<TypeInfo> result = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        Deque<String> queue = new ArrayDeque<>();
        if (t != null) {
            for (String raw : t.directSupers()) {
                String q = resolve(raw, t);
                if (q != null) {
                    queue.add(q);
                }
            }
        }
        while (!queue.isEmpty()) {
            String q = queue.poll();
            if (!seen.add(q)) {
                continue;
            }
            TypeInfo a = types.get(q);
            if (a == null) {
                continue;
            }
            result.add(a);
            for (String raw : a.directSupers()) {
                String qq = resolve(raw, a);
                if (qq != null) {
                    queue.add(qq);
                }
            }
        }
        return result;
    }

    // --------------------------------------------------------------- report

    void report() {
        for (TypeInfo child : types.values()) {
            List<TypeInfo> ancestorList = ancestors(child);
            if (ancestorList.isEmpty()) {
                continue;
            }
            for (MethodInfo childMethod : child.methods.values()) {
                if (childMethod.isStatic || childMethod.isPrivate) {
                    continue;
                }
                List<MethodInfo> parentMethods = findOverridden(childMethod, ancestorList);
                if (parentMethods.isEmpty()) {
                    continue;
                }
                overridePairs++;
                if (parentMethods.stream().anyMatch(MethodInfo::hasAnyNullAnno)) {
                    annotatedPairs++;
                }
                if (DEBUG) {
                    for (MethodInfo pm : parentMethods) {
                        if (!pm.hasAnyNullAnno()) {
                            continue;
                        }
                        System.out.println("ANNPAIR " + child.qname + " :: " + childMethod.key()
                                + "\n    parent " + pm.owner + " :: " + pm.key()
                                + " ret=" + pm.methodAnnos + pm.retAnnos + " params=" + pm.paramAnnos
                                + "\n    child  ret=" + childMethod.methodAnnos + childMethod.retAnnos
                                + " params=" + childMethod.paramAnnos);
                    }
                }
                compare(child, childMethod, parentMethods);
            }
        }
        findings.sort(Comparator.comparing((Finding f) -> f.file).thenComparingInt(f -> f.line));
    }

    /** All ancestor methods that the child method overrides (same name, arity and parameter types). */
    List<MethodInfo> findOverridden(MethodInfo childMethod, List<TypeInfo> ancestorList) {
        List<MethodInfo> result = new ArrayList<>();
        Set<String> seen = new LinkedHashSet<>();
        for (TypeInfo ancestor : ancestorList) {
            for (MethodInfo pm : ancestor.methods.values()) {
                if (!pm.name.equals(childMethod.name)) {
                    continue;
                }
                if (pm.paramTypes.size() != childMethod.paramTypes.size()) {
                    continue;
                }
                if (pm.isStatic || pm.isPrivate) {
                    continue;
                }
                if (!sameParams(pm, childMethod, ancestor)) {
                    continue;
                }
                if (seen.add(pm.owner + "::" + pm.key())) {
                    result.add(pm);
                }
            }
        }
        return result;
    }

    boolean sameParams(MethodInfo parent, MethodInfo child, TypeInfo ancestor) {
        for (int i = 0; i < parent.paramTypes.size(); i++) {
            String p = parent.paramTypes.get(i);
            String c = child.paramTypes.get(i);
            if (p.equals(c)) {
                continue;
            }
            if (ancestor.typeVars.contains(p)) {
                continue; // substituted type variable
            }
            return false;
        }
        return true;
    }

    void compare(TypeInfo child, MethodInfo childMethod, List<MethodInfo> parentMethods) {
        Set<String> childRet = concat(childMethod.methodAnnos, childMethod.retAnnos);
        Set<String> childNonNull = intersect(childRet, NON_NULL);
        Set<String> childNullable = intersect(childRet, NULLABLE);
        Set<String> reportedRet = new LinkedHashSet<>();

        for (MethodInfo parentMethod : parentMethods) {
            Set<String> parentRet = concat(parentMethod.methodAnnos, parentMethod.retAnnos);
            Set<String> parentNonNull = intersect(parentRet, NON_NULL);
            Set<String> parentNullable = intersect(parentRet, NULLABLE);

            if (!parentNonNull.isEmpty() && childNonNull.isEmpty()) {
                if (reportedRet.add("missing:" + parentNonNull)) {
                    add(child, childMethod, parentMethod, "return value",
                            String.join("/", parentNonNull), describe(childRet));
                }
            } else if (!parentNullable.isEmpty() && !childNonNull.isEmpty()) {
                if (reportedRet.add("narrowed:" + parentNullable)) {
                    add(child, childMethod, parentMethod, "return value",
                            String.join("/", parentNullable), describe(childRet));
                }
            }
        }

        int n = Math.min(childMethod.paramAnnos.size(), childMethod.paramAnnos.size());
        for (int i = 0; i < n; i++) {
            Set<String> cAnn = new HashSet<>(childMethod.paramAnnos.get(i));
            Set<String> cNonNull = intersect(cAnn, NON_NULL);
            Set<String> cNullable = intersect(cAnn, NULLABLE);
            Set<String> reportedParam = new LinkedHashSet<>();
            for (MethodInfo parentMethod : parentMethods) {
                if (i >= parentMethod.paramAnnos.size()) {
                    continue;
                }
                Set<String> pAnn = new HashSet<>(parentMethod.paramAnnos.get(i));
                Set<String> pNonNull = intersect(pAnn, NON_NULL);
                Set<String> pNullable = intersect(pAnn, NULLABLE);
                if (!pNonNull.isEmpty() && cNonNull.isEmpty()) {
                    if (reportedParam.add("missing:" + pNonNull)) {
                        add(child, childMethod, parentMethod,
                                "parameter #" + (i + 1) + " (" + parentMethod.paramTypes.get(i) + ")",
                                String.join("/", pNonNull), describe(cAnn));
                    }
                } else if (!pNullable.isEmpty() && !cNonNull.isEmpty()) {
                    if (reportedParam.add("narrowed:" + pNullable)) {
                        add(child, childMethod, parentMethod,
                                "parameter #" + (i + 1) + " (" + parentMethod.paramTypes.get(i) + ")",
                                String.join("/", pNullable), describe(cAnn));
                    }
                }
            }
        }
    }

    void add(TypeInfo child, MethodInfo childMethod, MethodInfo parentMethod,
             String target, String parentAnno, String childAnno) {
        violationCount++;
        Finding f = new Finding();
        f.file = childMethod.file;
        f.line = childMethod.line;
        f.text = String.format(Locale.ROOT,
                "%s:%d: %s :: %s -- %s is %s in %s but the override declares %s",
                childMethod.file, childMethod.line, child.qname, childMethod.key(), target,
                parentAnno, parentMethod.owner,
                childAnno.isEmpty() ? "no nullability annotation" : childAnno);
        findings.add(f);
    }

    static String describe(Set<String> annos) {
        List<String> nn = new ArrayList<>();
        for (String a : annos) {
            if (NON_NULL.contains(a) || NULLABLE.contains(a)) {
                nn.add(a);
            }
        }
        return nn.isEmpty() ? "" : String.join("/", nn);
    }

    static Set<String> concat(List<String> a, List<String> b) {
        Set<String> s = new HashSet<>();
        s.addAll(a);
        s.addAll(b);
        return s;
    }

    static Set<String> intersect(Set<String> a, Set<String> b) {
        Set<String> s = new HashSet<>();
        for (String x : a) {
            if (b.contains(x)) {
                s.add(x);
            }
        }
        return s;
    }

    // -------------------------------------------------------------- helpers

    static String rawTypeText(Tree t) {
        if (t == null) {
            return null;
        }
        Tree base = t instanceof ParameterizedTypeTree pt ? pt.getType() : t;
        String text = base.toString();
        while (text.startsWith("@")) {
            text = ANNO_PREFIX.matcher(text).replaceFirst("");
        }
        return text.trim();
    }

    static String stripTypeArgs(String raw) {
        StringBuilder sb = new StringBuilder();
        int depth = 0;
        for (char c : raw.toCharArray()) {
            if (c == '<') {
                depth++;
            } else if (c == '>') {
                depth--;
            } else if (depth == 0) {
                sb.append(c);
            }
        }
        return sb.toString().trim();
    }

    static String simpleOf(String qname) {
        String cleaned = stripTypeArgs(qname);
        int idx = cleaned.lastIndexOf('.');
        return idx < 0 ? cleaned : cleaned.substring(idx + 1);
    }

    static String simpleTypeName(Tree t) {
        if (t == null) {
            return "?";
        }
        if (t instanceof IdentifierTree id) {
            return id.getName().toString();
        }
        if (t instanceof MemberSelectTree ms) {
            return ms.getIdentifier().toString();
        }
        if (t instanceof ParameterizedTypeTree pt) {
            return simpleTypeName(pt.getType());
        }
        if (t instanceof ArrayTypeTree at) {
            return simpleTypeName(at.getType()) + "[]";
        }
        if (t instanceof WildcardTree) {
            return "?";
        }
        return stripTypeArgs(t.toString());
    }
}
