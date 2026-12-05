/*
 * Copyright 2026 Confluent Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.confluent.kafka.schemaregistry.type.logical.statements;

import io.confluent.kafka.schemaregistry.type.logical.LogicalType;
import io.confluent.kafka.schemaregistry.type.logical.LogicalTypeConversion;
import io.confluent.kafka.schemaregistry.type.logical.LogicalTypesParserFactory;
import io.confluent.kafka.schemaregistry.type.logical.Rule;
import io.confluent.kafka.schemaregistry.type.logical.Schema;
import io.confluent.kafka.schemaregistry.type.logical.Schema.Field;
import io.confluent.kafka.schemaregistry.type.logical.constraint.ConstraintToCelTranslator;
import io.confluent.kafka.schemaregistry.type.logical.constraint.ConstraintValidationContext;
import io.confluent.kafka.schemaregistry.type.logical.generated.LogicalTypesParser;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.tree.ParseTree;

/**
 * CHECK constraints of a struct type: compiling their SQL to CEL, the columns they use, renaming
 * those, and the names given to constraints written without one, as PostgreSQL names them.
 */
public final class Constraints {

  // The macros whose second argument names an iteration variable bound in the third.
  private static final Set<String> MACROS = Set.of("EVERY", "ANY", "ONE");

  private Constraints() {
  }

  /** A constraint compiled against the columns in scope. */
  public static Rule compile(String name, String message, String sql,
      ConstraintValidationContext scope) {
    try {
      return new Rule(name, message, ConstraintToCelTranslator.translate(parse(sql), scope),
          sql);
    } catch (RuntimeException e) {
      throw new TypeRefusedException("Invalid CHECK (" + sql + "): " + e.getMessage(), e);
    }
  }

  public static Rule compileTable(Rule rule, List<Field> fields, Map<String, Schema> namedTypes) {
    return compile(rule.getName(), rule.getDoc(), rule.getSql(),
        ConstraintValidationContext.tableLevel(fields).withNamedTypes(namedTypes));
  }

  public static Rule compileColumn(Rule rule, Field field, Map<String, Schema> namedTypes) {
    return compile(rule.getName(), rule.getDoc(), rule.getSql(),
        ConstraintValidationContext.columnLevel(field.getName(), field.getSchema())
          .withNamedTypes(namedTypes));
  }

  /** The columns a constraint uses, by their first name in each column reference. */
  public static Set<String> columns(String sql) {
    Set<String> columns = new LinkedHashSet<>();
    collect(parse(sql), Set.of(), columns, null);
    return columns;
  }

  /** The iteration variables a constraint's macros bind. */
  public static Set<String> variables(String sql) {
    Set<String> variables = new LinkedHashSet<>();
    collectVariables(parse(sql), variables);
    return variables;
  }

  private static void collectVariables(ParseTree tree, Set<String> variables) {
    List<LogicalTypesParser.Check_exprContext> args = macroArgs(tree);
    if (args != null) {
      variables.add(args.get(1).getText());
    }
    for (int i = 0; i < tree.getChildCount(); i++) {
      collectVariables(tree.getChild(i), variables);
    }
  }

  /** A constraint's SQL with a column renamed. */
  public static String rename(String sql, String from, String to) {
    List<Token> refs = new ArrayList<>();
    collect(parse(sql), Set.of(), null, refs);
    String name = bare(to) ? to : TypeScripts.quote(to);
    StringBuilder sb = new StringBuilder(sql);
    // From the end, so that earlier offsets still hold; token indexes count code points.
    for (int i = refs.size() - 1; i >= 0; i--) {
      Token ref = refs.get(i);
      if (unquote(ref.getText()).equals(from)) {
        sb.replace(sql.offsetByCodePoints(0, ref.getStartIndex()),
            sql.offsetByCodePoints(0, ref.getStopIndex() + 1), name);
      }
    }
    return sb.toString();
  }

  /**
   * In a path given to {@link #uses} or {@link #renamePath}: the elements of an ARRAY or MULTISET,
   * the keys and the values of a MAP. Any other part is an attribute's name, whatever it is.
   */
  public static final String ELEMENTS = "\u0000element";
  public static final String KEYS = "\u0000key";
  public static final String VALUES = "\u0000value";

  /**
   * Whether a constraint reads the attribute at a path: the names from a column down, a
   * collection's part as {@link #ELEMENTS}, {@link #KEYS} or {@link #VALUES}, which a reference
   * reaches by a subscript (elements, values) or through a macro's variable (elements, keys). A
   * reference to it or to what is within it reads it.
   */
  public static boolean uses(String sql, List<String> path) {
    for (List<Step> ref : references(sql)) {
      if (reaches(ref, path)) {
        return true;
      }
    }
    return false;
  }

  // A constraint's SQL with the attribute at a path, as uses() names it, renamed.
  public static String renamePath(String sql, List<String> path, String to) {
    String name = bare(to) ? to : TypeScripts.quote(to);
    Map<Integer, Token> renamed = new LinkedHashMap<>();
    for (List<Step> ref : references(sql)) {
      if (reaches(ref, path)) {
        Token token = ref.get(path.size() - 1).token;
        renamed.put(token.getStartIndex(), token);
      }
    }
    List<Token> tokens = new ArrayList<>(renamed.values());
    // From the end, so that earlier offsets still hold; token indexes count code points.
    tokens.sort((x, y) -> Integer.compare(y.getStartIndex(), x.getStartIndex()));
    StringBuilder sb = new StringBuilder(sql);
    for (Token ref : tokens) {
      sb.replace(sql.offsetByCodePoints(0, ref.getStartIndex()),
          sql.offsetByCodePoints(0, ref.getStopIndex() + 1), name);
    }
    return sb.toString();
  }

  // One step of a reference: a name, or a part of a collection it goes into.
  private static final class Step {
    private final Token token;
    // The parts it may be: none for a name; elements or values for a subscript; elements or
    // keys for a macro's variable.
    private final Set<String> parts;

    private Step(Token token, Set<String> parts) {
      this.token = token;
      this.parts = parts;
    }
  }

  private static final Set<String> SUBSCRIPT = Set.of(ELEMENTS, VALUES);
  private static final Set<String> VARIABLE = Set.of(ELEMENTS, KEYS);

  // Whether a reference goes through a path.
  private static boolean reaches(List<Step> ref, List<String> path) {
    if (ref.size() < path.size()) {
      return false;
    }
    for (int i = 0; i < path.size(); i++) {
      Step step = ref.get(i);
      String part = path.get(i);
      boolean collection = part.equals(ELEMENTS) || part.equals(KEYS) || part.equals(VALUES);
      if (collection ? !step.parts.contains(part)
          : step.token == null || !unquote(step.token.getText()).equals(part)) {
        return false;
      }
    }
    return true;
  }

  /**
   * What a constraint reads attributes of through an expression a path is not followed into, a
   * field or a subscript of a ROW or collection it computes, as {@code (COALESCE(r.s, r.s)).a},
   * or a macro's variable over one: the references within that expression, each step as the
   * name it is or the collection parts it may be. What is below one may be read, which is not
   * known.
   */
  public static Set<List<Set<String>>> unfollowed(String sql) {
    Set<List<Set<String>>> refs = new HashSet<>();
    references(parse(sql), Map.of(), new ArrayList<>(), refs);
    return refs;
  }

  /**
   * Whether a path, as {@link #uses} takes one, goes through a reference {@link #unfollowed}
   * gives, below it: each step of the reference one the path has, a part among those it may be.
   */
  public static boolean below(List<String> path, List<Set<String>> read) {
    if (path.size() <= read.size()) {
      return false;
    }
    for (int i = 0; i < read.size(); i++) {
      if (!read.get(i).contains(path.get(i))) {
        return false;
      }
    }
    return true;
  }

  // Each column reference as its steps; one through a macro's variable goes through the
  // collection it ranges over.
  private static List<List<Step>> references(String sql) {
    List<List<Step>> refs = new ArrayList<>();
    references(parse(sql), Map.of(), refs, new HashSet<>());
    return refs;
  }

  // bound: each variable an enclosing macro binds, to the steps it stands for; null where its
  // collection is no column reference. unfollowed: what is read through one that is not.
  private static void references(ParseTree tree, Map<String, List<Step>> bound,
      List<List<Step>> refs, Set<List<Set<String>>> unfollowed) {
    List<LogicalTypesParser.Check_exprContext> args = macroArgs(tree);
    if (args != null) {
      references(args.get(0), bound, refs, unfollowed);
      Map<String, List<Step>> inner = new HashMap<>(bound);
      List<Step> over = steps(args.get(0), bound);
      if (over != null) {
        over = new ArrayList<>(over);
        over.add(new Step(null, VARIABLE));
      } else {
        namesIn(args.get(0), bound, unfollowed);
      }
      inner.put(args.get(1).getText(), over);
      references(args.get(2), inner, refs, unfollowed);
      return;
    }
    if (tree instanceof LogicalTypesParser.ColumnrefContext
        || tree instanceof LogicalTypesParser.CheckParenContext
          && ((LogicalTypesParser.CheckParenContext) tree).indirection() != null) {
      List<Step> steps = steps(tree, bound);
      if (steps != null) {
        refs.add(steps);
      } else if (tree instanceof LogicalTypesParser.CheckParenContext) {
        namesIn(((LogicalTypesParser.CheckParenContext) tree).check_expr(), bound, unfollowed);
      }
    }
    for (int i = 0; i < tree.getChildCount(); i++) {
      references(tree.getChild(i), bound, refs, unfollowed);
    }
  }

  // The references an expression holds, each by its names up to a collection's part: a
  // variable's by the reference it ranges over.
  private static void namesIn(ParseTree tree, Map<String, List<Step>> bound,
      Set<List<Set<String>>> names) {
    // A CASE is one of its results: what its conditions read is read, as by any reference.
    if (tree instanceof LogicalTypesParser.Case_exprContext) {
      LogicalTypesParser.Case_exprContext c = (LogicalTypesParser.Case_exprContext) tree;
      for (LogicalTypesParser.When_clauseContext w : c.when_clause()) {
        namesIn(w.check_expr(1), bound, names);
      }
      if (c.ELSE() != null) {
        namesIn(c.check_expr(c.check_expr().size() - 1), bound, names);
      }
      return;
    }
    if (tree instanceof LogicalTypesParser.ColumnrefContext
        || tree instanceof LogicalTypesParser.CheckParenContext
          && ((LogicalTypesParser.CheckParenContext) tree).indirection() != null) {
      List<Step> steps = steps(tree, bound);
      if (steps != null) {
        // Whole, as (r).s is r.s: not its base too, only what its subscripts read. Through a
        // collection's part, each part it may be.
        names.add(pattern(steps));
        subscriptsIn(tree, bound, names);
        return;
      }
    }
    for (int i = 0; i < tree.getChildCount(); i++) {
      namesIn(tree.getChild(i), bound, names);
    }
  }

  // A reference's steps, each as the names or parts it may be: one name, or a part of a few.
  private static List<Set<String>> pattern(List<Step> steps) {
    List<Set<String>> pattern = new ArrayList<>();
    for (Step s : steps) {
      pattern.add(s.token != null ? Set.of(unquote(s.token.getText())) : s.parts);
    }
    return pattern;
  }

  // The references the subscripts along a reference's own path hold.
  private static void subscriptsIn(ParseTree tree, Map<String, List<Step>> bound,
      Set<List<Set<String>>> names) {
    ParseTree node = tree;
    while (node.getChildCount() == 1 && !(node instanceof LogicalTypesParser.ColumnrefContext)) {
      node = node.getChild(0);
    }
    LogicalTypesParser.IndirectionContext indirection = null;
    if (node instanceof LogicalTypesParser.ColumnrefContext) {
      indirection = ((LogicalTypesParser.ColumnrefContext) node).indirection();
    } else if (node instanceof LogicalTypesParser.CheckParenContext) {
      subscriptsIn(((LogicalTypesParser.CheckParenContext) node).check_expr(), bound, names);
      indirection = ((LogicalTypesParser.CheckParenContext) node).indirection();
    }
    if (indirection != null) {
      namesIn(indirection, bound, names);
    }
  }

  // The steps of an expression that is a column reference, bracketed or not, with what follows
  // it: a variable's, then its own. Null for any other expression, or a variable of no column.
  private static List<Step> steps(ParseTree tree, Map<String, List<Step>> bound) {
    ParseTree node = tree;
    while (node.getChildCount() == 1 && !(node instanceof LogicalTypesParser.ColumnrefContext)) {
      node = node.getChild(0);
    }
    List<Step> steps;
    LogicalTypesParser.IndirectionContext indirection;
    if (node instanceof LogicalTypesParser.ColumnrefContext) {
      LogicalTypesParser.ColumnrefContext ref = (LogicalTypesParser.ColumnrefContext) node;
      String first = unquote(ref.colid().getText());
      if (bound.containsKey(first)) {
        if (bound.get(first) == null) {
          return null;
        }
        steps = new ArrayList<>(bound.get(first));
      } else {
        steps = new ArrayList<>(List.of(new Step(ref.colid().getStart(), Set.of())));
      }
      indirection = ref.indirection();
    } else if (node instanceof LogicalTypesParser.CheckParenContext) {
      LogicalTypesParser.CheckParenContext paren = (LogicalTypesParser.CheckParenContext) node;
      steps = steps(paren.check_expr(), bound);
      if (steps == null) {
        return null;
      }
      indirection = paren.indirection();
    } else {
      return null;
    }
    if (indirection != null) {
      for (LogicalTypesParser.Indirection_elContext el : indirection.indirection_el()) {
        steps.add(el.colid() != null ? new Step(el.colid().getStart(), Set.of())
            : new Step(null, SUBSCRIPT));
      }
    }
    return steps;
  }

  // Whether a name reads back as itself unquoted, which a reserved word such as dec does not.
  private static boolean bare(String name) {
    if (!name.matches("[A-Za-z_][A-Za-z0-9_]*")) {
      return false;
    }
    try {
      return columns(name).equals(Set.of(name));
    } catch (TypeRefusedException e) {
      return false;
    }
  }

  /**
   * A struct type with a name for each constraint of its own or of an attribute written
   * without.
   */
  public static LogicalType named(LogicalType lt, String subject) {
    Set<String> used = new HashSet<>();
    addGiven(lt, used);
    return named(lt, subject, used);
  }

  /**
   * As {@link #named(LogicalType, String)}, making no name in used, those given here and in
   * another type, or made for it, and adding those it makes.
   */
  public static LogicalType named(LogicalType lt, String subject, Set<String> used) {
    Schema root = lt.getRootSchema();
    boolean ref = root.getType() == Schema.Type.NAMED_TYPE_REF;
    Schema struct = ref ? lt.getNamedTypes().get(root.getQualifiedName()) : root;
    if (struct == null || struct.getType() != Schema.Type.STRUCT) {
      return lt;
    }
    String base = base(subject);
    List<Field> fields = new ArrayList<>();
    for (Field f : struct.getFields()) {
      fields.add(withRules(f, namedRules(f.getRules(), base + "_" + f.getName(), used)));
    }
    Schema copy = Schema.createStruct(fields).setNullable(struct.isNullable())
        .setDoc(struct.getDoc()).setTags(struct.getTags()).setParams(struct.getParams())
        .setRules(namedRules(struct.getRules(), base, used));
    if (!ref) {
      return TypeScripts.withRoot(lt, copy, lt.getNamedTypes());
    }
    Map<String, Schema> namedTypes = new LinkedHashMap<>(lt.getNamedTypes());
    namedTypes.put(root.getQualifiedName(), copy);
    return TypeScripts.withRoot(lt, root, namedTypes);
  }

  /** The names of a struct's constraints and its attributes', in lower case. */
  public static Set<String> names(Schema struct) {
    Set<String> names = new LinkedHashSet<>();
    for (Rule r : struct.getRules()) {
      add(names, r);
    }
    for (Field f : struct.getFields()) {
      for (Rule r : f.getRules()) {
        add(names, r);
      }
    }
    return names;
  }

  // Adds the names given to a struct type's constraints and its attributes' to used, in lower
  // case; refused if one is given twice, here or among those added before, as PostgreSQL does.
  public static void addGiven(LogicalType lt, Set<String> used) {
    Schema root = lt.getRootSchema();
    Schema struct = root.getType() == Schema.Type.NAMED_TYPE_REF
        ? lt.getNamedTypes().get(root.getQualifiedName()) : root;
    if (struct == null || struct.getType() != Schema.Type.STRUCT) {
      return;
    }
    List<Rule> rules = new ArrayList<>(struct.getRules());
    struct.getFields().forEach(f -> rules.addAll(f.getRules()));
    for (Rule r : rules) {
      if (r.getName() != null && !used.add(r.getName().toLowerCase(Locale.ROOT))) {
        throw new TypeRefusedException("Constraint " + r.getName() + " is named more than once");
      }
    }
  }

  /** A name not yet used, prefix_check, then prefix_check1, ..., recorded as used. */
  public static String newName(String prefix, Set<String> used) {
    String name = prefix + "_check";
    for (int i = 1; used.contains(name.toLowerCase(Locale.ROOT)); i++) {
      name = prefix + "_check" + i;
    }
    used.add(name.toLowerCase(Locale.ROOT));
    return name;
  }

  /** The prefix of generated names: the subject, without a context, as an identifier. */
  public static String base(String subject) {
    String unqualified = subject.startsWith(":.")
        ? subject.substring(subject.indexOf(':', 2) + 1) : subject;
    return LogicalTypeConversion.rowName(unqualified);
  }

  public static Field withRules(Field f, List<Rule> rules) {
    return new Field(f.getName(), f.getSchema(), f.getPosition(), f.getDefaultValue(),
        f.hasDefaultValue(), f.hasDerivedDefault(), f.getDoc(), f.getTags(), f.getParams(),
        rules);
  }

  private static List<Rule> namedRules(List<Rule> rules, String prefix, Set<String> used) {
    List<Rule> named = new ArrayList<>();
    for (Rule r : rules) {
      named.add(r.getName() != null ? r
          : new Rule(newName(prefix, used), r.getDoc(), r.getExpr(), r.getSql()));
    }
    return named;
  }

  private static void add(Set<String> names, Rule r) {
    if (r.getName() != null) {
      names.add(r.getName().toLowerCase(Locale.ROOT));
    }
  }

  private static LogicalTypesParser.Check_exprContext parse(String sql) {
    LogicalTypesParser parser = LogicalTypesParserFactory.newParser(sql);
    try {
      LogicalTypesParser.Check_exprContext tree = parser.check_expr();
      if (parser.getCurrentToken().getType() != Token.EOF) {
        throw new TypeRefusedException("Invalid CHECK (" + sql + "): unexpected '"
            + parser.getCurrentToken().getText() + "'");
      }
      return tree;
    } catch (TypeRefusedException e) {
      throw e;
    } catch (RuntimeException e) {
      throw new TypeRefusedException("Invalid CHECK (" + sql + "): " + e.getMessage(), e);
    }
  }

  // Each column reference's first name: the column; any further names are fields within it. A
  // name that an enclosing macro binds is its iteration variable, not a column.
  private static void collect(ParseTree tree, Set<String> bound, Set<String> names,
                  List<Token> tokens) {
    List<LogicalTypesParser.Check_exprContext> args = macroArgs(tree);
    if (args != null) {
      collect(args.get(0), bound, names, tokens);
      Set<String> inner = new HashSet<>(bound);
      inner.add(args.get(1).getText());
      collect(args.get(2), inner, names, tokens);
      return;
    }
    if (tree instanceof LogicalTypesParser.ColumnrefContext) {
      LogicalTypesParser.ColidContext colid = ((LogicalTypesParser.ColumnrefContext) tree).colid();
      if (!bound.contains(unquote(colid.getText()))) {
        if (names != null) {
          names.add(unquote(colid.getText()));
        }
        if (tokens != null) {
          tokens.add(colid.getStart());
        }
      }
    }
    for (int i = 0; i < tree.getChildCount(); i++) {
      collect(tree.getChild(i), bound, names, tokens);
    }
  }

  // The arguments of an EVERY, ANY or ONE macro: a list, an iteration variable and a predicate;
  // null for anything else.
  private static List<LogicalTypesParser.Check_exprContext> macroArgs(ParseTree tree) {
    if (!(tree instanceof LogicalTypesParser.Func_applicationContext)) {
      return null;
    }
    LogicalTypesParser.Func_applicationContext f =
        (LogicalTypesParser.Func_applicationContext) tree;
    if (f.check_expr_list() == null
        || !MACROS.contains(f.identifier().getText().toUpperCase(Locale.ROOT))) {
      return null;
    }
    List<LogicalTypesParser.Check_exprContext> args = f.check_expr_list().check_expr();
    return args.size() == 3 ? args : null;
  }

  private static String unquote(String id) {
    return id.length() >= 2 && id.startsWith("`") && id.endsWith("`")
        ? id.substring(1, id.length() - 1).replace("``", "`") : id;
  }
}
