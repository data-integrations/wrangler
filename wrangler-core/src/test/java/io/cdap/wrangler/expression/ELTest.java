/*
 * Copyright © 2017-2019 Cask Data, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package io.cdap.wrangler.expression;

import io.cdap.cdap.api.common.Bytes;
import io.cdap.wrangler.api.DefaultJexlAllowlist;
import io.cdap.wrangler.api.DirectiveConfig;
import io.cdap.wrangler.api.JexlAllowlist;
import io.cdap.wrangler.api.JexlConfiguration;
import io.cdap.wrangler.api.Row;
import io.cdap.wrangler.parser.ConfigDirectiveContext;
import org.apache.commons.jexl3.JexlException;
import org.apache.commons.jexl3.JexlInfo;
import org.apache.commons.jexl3.parser.JexlNode;
import org.junit.Assert;
import org.junit.Test;

import java.math.BigDecimal;
import java.net.URL;
import java.net.URLClassLoader;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Tests {@link EL}
 */
public class ELTest {

  @Test
  public void testBasicFunctionality() throws Exception {
    EL el = EL.compile("a + b");
    ELResult execute = el.execute(new ELContext().add("a", 1).add("b", 2));
    Assert.assertNotNull(execute);
    Assert.assertEquals(new Integer(3), execute.getInteger());
    Assert.assertTrue(el.variables().contains("a"));
    Assert.assertFalse(el.variables().contains("c"));
  }

  @Test(expected = ELException.class)
  public void testUndefinedVariableException() throws Exception {
    EL el = EL.compile("a + b + c");
    el.execute(new ELContext().add("a", 1).add("b", 2));
  }

  @Test
  public void testArrays() throws Exception {
    EL el = EL.compile("runtime['map'] > token['ABC.EDFG']['input'] " +
                         "&& math:max(toDouble(runtime['map']), toDouble(token['ABC.EDFG']['input'])) > 9");

    Map<String, Object> runtime = new HashMap<>();
    runtime.put("map", "10");
    ELContext ctx = new ELContext();
    ctx.add("runtime", runtime);

    Map<String, Map<String, Object>> token = new HashMap<>();
    Map<String, Object> stage1 = new HashMap<>();
    stage1.put("input", "1");
    token.put("ABC.EDFG", stage1);
    ctx.add("token", token);
    ELResult execute = el.execute(ctx);
    Assert.assertEquals(true, execute.getBoolean());
  }

  @Test
  public void testDecimalTransform() throws Exception {
    BigDecimal bd = new BigDecimal("123456789.123456789");
    int n = 2;

    List<String> directives = new ArrayList<>();
    directives.add("precision");
    directives.add("abs");
    directives.add("scale");
    directives.add("unscaled");
    directives.add("negate");
    directives.add("strip_zero");
    directives.add("sign");

    List<String> directives2 = new ArrayList<>();
    directives2.add("pow");
    directives2.add("decimal_left");
    directives2.add("decimal_right");
    directives2.add("add");
    directives2.add("subtract");
    directives2.add("multiply");
    directives2.add("divideq");
    directives2.add("divider");

    for (String directive : directives) {
      EL el = EL.compile(String.format("decimal:%s(a)", directive));
      ELResult execute = el.execute(new ELContext().add("a", bd));

      Assert.assertNotNull(execute);

      switch (directive) {
        case "abs":
          Assert.assertEquals(bd.abs(), execute.getObject());
          break;
        case "scale":
          Assert.assertEquals(bd.scale(), execute.getObject());
          break;
        case "unscaled":
          Assert.assertEquals(bd.unscaledValue(), execute.getObject());
          break;
        case "precision":
          Assert.assertEquals(bd.precision(), execute.getObject());
          break;
        case "negate":
          Assert.assertEquals(bd.negate(), execute.getObject());
          break;
        case "strip_zero":
          Assert.assertEquals(bd.stripTrailingZeros(), execute.getObject());
          break;
        case "sign":
          Assert.assertEquals(bd.signum(), execute.getObject());
          break;
      }
    }

    for (String directive : directives2) {
      EL el = EL.compile(String.format("decimal:%s(a, b)", directive));
      ELResult execute = el.execute(new ELContext().add("a", bd).add("b", n));

      Assert.assertNotNull(execute);

      switch (directive) {
        case "pow":
          Assert.assertEquals(bd.pow(n), execute.getObject());
          break;
        case "decimal_left":
          Assert.assertEquals(new BigDecimal("1234567.89123456789"), execute.getObject());
          break;
        case "decimal_right":
          Assert.assertEquals(new BigDecimal("12345678912.3456789"), execute.getObject());
          break;
        case "add":
          Assert.assertEquals(bd.add(BigDecimal.valueOf(n)), execute.getObject());
          break;
        case "subtract":
          Assert.assertEquals(bd.subtract(BigDecimal.valueOf(n)), execute.getObject());
          break;
        case "multiply":
          Assert.assertEquals(bd.multiply(BigDecimal.valueOf(n)), execute.getObject());
          break;
        case "divideq":
          Assert.assertEquals(bd.divide(BigDecimal.valueOf(n), BigDecimal.ROUND_HALF_EVEN), execute.getObject());
          break;
        case "divider":
          Assert.assertEquals(bd.remainder(BigDecimal.valueOf(n)), execute.getObject());
          break;
      }
    }
  }

  @Test
  public void testArithmeticOperations() throws Exception {
    BigDecimal bd1 = new BigDecimal("123.123");
    BigDecimal bd2 = new BigDecimal("456.456");
    Integer i1 = 123;
    Integer i2 = 456;
    Double d1 = 123.123d;
    Double d2 = 456.456d;
    Float f1 = 123.123f;
    Float f2 = 456.456f;

    EL el = EL.compile("arithmetic:add(a,b)");
    ELResult execute = el.execute(new ELContext().add("a", bd1).add("b", bd2));
    Assert.assertEquals(bd1.add(bd2), execute.getObject());
    el = EL.compile("arithmetic:minus(a,b)");
    execute = el.execute(new ELContext().add("a", f1).add("b", f2));
    Assert.assertEquals(f1 - f2, execute.getObject());
    el = EL.compile("arithmetic:multiply(a,b)");
    execute = el.execute(new ELContext().add("a", d1).add("b", d2));
    Assert.assertEquals(d1 * d2, execute.getObject());
    el = EL.compile("arithmetic:divideq(a,b)");
    execute = el.execute(new ELContext().add("a", bd1).add("b", bd2));
    Assert.assertEquals(bd1.divide(bd2, BigDecimal.ROUND_HALF_EVEN).stripTrailingZeros(), execute.getObject());
    el = EL.compile("arithmetic:divider(a,b)");
    execute = el.execute(new ELContext().add("a", i1).add("b", i2));
    Assert.assertEquals(i1 % i2, execute.getObject());
    el = EL.compile("arithmetic:lcm(a,b)");
    execute = el.execute(new ELContext().add("a", bd1).add("b", bd2));
    Assert.assertEquals(new BigDecimal("18714.696"), execute.getObject());
    el = EL.compile("arithmetic:equal(a,b)");
    execute = el.execute(new ELContext().add("a", i1).add("b", i2));
    Assert.assertEquals(false, execute.getObject());
    el = EL.compile("arithmetic:max(a,b)");
    execute = el.execute(new ELContext().add("a", f1).add("b", f2));
    Assert.assertEquals(f2, execute.getObject());
    el = EL.compile("arithmetic:min(a,b)");
    execute = el.execute(new ELContext().add("a", d1).add("b", d2));
    Assert.assertEquals(d1, execute.getObject());
  }

  @Test
  public void testCheckJexlPermissionViolation() {
    JexlException.Method methodViolation =
        new JexlException.Method(new JexlInfo("body.getClass()", 1, 5), "getClass", null);
    try {
      EL.checkJexlPermissionViolation(methodViolation, "body.getClass()", true);
      Assert.fail("Expected ELPermissionException for JexlException.Method");
    } catch (ELPermissionException e) {
      Assert.assertSame(methodViolation, e.getCause());
      Assert.assertTrue(e.getMessage().contains("body.getClass()"));
      Assert.assertTrue(e.getMessage().contains("line '1' and column '5'"));
    }

    JexlException.Property propertyViolation = new JexlException.Property((JexlNode) null, "secret");
    try {
      EL.checkJexlPermissionViolation(propertyViolation, "bean.secret", true);
      Assert.fail("Expected ELPermissionException for JexlException.Property");
    } catch (ELPermissionException e) {
      Assert.assertSame(propertyViolation, e.getCause());
      Assert.assertTrue(e.getMessage().contains("bean.secret"));
      Assert.assertTrue(e.getMessage().contains("line '0' and column '0'"));
    }

    // Empty method name should omit detail without introducing extra whitespace.
    JexlException.Method emptyMethodViolation =
        new JexlException.Method(new JexlInfo("body.()", 1, 5), "", null);
    try {
      EL.checkJexlPermissionViolation(emptyMethodViolation, "body.()", true);
      Assert.fail("Expected ELPermissionException for empty method violation");
    } catch (ELPermissionException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains("column '5'. Make sure"));
    }

    // No-op when allowlist is disabled or exception is not a method/property violation.
    EL.checkJexlPermissionViolation(methodViolation, "body.getClass()", false);
    EL.checkJexlPermissionViolation(propertyViolation, "bean.secret", false);
    EL.checkJexlPermissionViolation(
        new JexlException(new JexlInfo("a ===", 1, 1), "syntax", null), "a ===", true);
  }

  @Test
  public void testDefaultAllowlistAllowsBuiltInsAndColumnTypes() throws Exception {
    DirectiveConfig config =
        new DirectiveConfig(null, null, new JexlConfiguration(true, DefaultJexlAllowlist.get()));
    EL.initialize(new ConfigDirectiveContext(config, true));
    try {
      Assert.assertEquals("abc",
          EL.compile("bytes:toString(b)").execute(new ELContext().add("b", Bytes.toBytes("abc"))).getObject());
      Assert.assertEquals(10,
          EL.compile("t.getHour()").execute(new ELContext().add("t", LocalTime.of(10, 30))).getObject());
      Assert.assertEquals("x", EL.compile("arr.get(0)")
          .execute(new ELContext().add("arr", new ArrayList<>(Collections.singletonList("x")))).getObject());
      Map<String, Object> map = new HashMap<>();
      map.put("k", "v");
      Assert.assertEquals("v", EL.compile("m['k']").execute(new ELContext().add("m", map)).getObject());
      Map<String, Object> linkedMap = new LinkedHashMap<>();
      linkedMap.put("k", "v");
      Assert.assertEquals("v", EL.compile("m['k']").execute(new ELContext().add("m", linkedMap)).getObject());
      Assert.assertEquals(0.0d, EL.compile("var lookup = { 'Closed Lost' : 0.0d }; lookup[StageName];")
          .execute(new ELContext().add("StageName", "Closed Lost")).getObject());
      ELContext stage = new ELContext().add("ctx", new ELContext.Context("PRODUCTION", "stage1"));
      Assert.assertEquals("stage1", EL.compile("ctx.name").execute(stage).getObject());
      Assert.assertEquals("PRODUCTION", EL.compile("ctx.environment").execute(stage).getObject());
      Assert.assertEquals(1,
          EL.compile("this.getValue('a')").execute(new ELContext().add("this", new Row("a", 1))).getObject());
    } finally {
      EL.reset();
    }
  }

  @Test
  public void testDefaultAllowlistBlocksRestrictedMethods() throws Exception {
    DirectiveConfig config =
        new DirectiveConfig(null, null, new JexlConfiguration(true, DefaultJexlAllowlist.get()));
    EL.initialize(new ConfigDirectiveContext(config, true));
    try {
      ELContext bytes = new ELContext().add("a", Bytes.toBytes("a")).add("b", Bytes.toBytes("b"));
      assertPermissionMessage("bytes:compareTo(a, b)", bytes, "Method or class 'compareTo' is not allowlisted.");
      assertPermissionMessage("bytes:equals(a, b)", bytes, "Method or class 'equals' is not allowlisted.");
      ELContext row = new ELContext().add("this", new Row("a", 1));
      assertPermissionMessage("this.add('b', 2)", row, "Method or class 'add' is not allowlisted.");
      assertPermissionMessage("this.setValue(0, 2)", row, "Method or class 'setValue' is not allowlisted.");
      assertPermissionMessage("this.getFields()", row, "Method or class 'getFields' is not allowlisted.");
      ELContext stage = new ELContext().add("ctx", new ELContext.Context("PRODUCTION", "stage1"));
      assertPermissionMessage("ctx.toString()", stage, "Method or class 'toString' is not allowlisted.");
    } finally {
      EL.reset();
    }
  }

  @Test
  public void testDefaultAllowlistCoversDefaultFunctions() {
    Set<String> allowed = DefaultJexlAllowlist.get().stream()
        .map(JexlAllowlist::getClassName)
        .collect(Collectors.toSet());
    for (Object function : new EL.DefaultFunctions().functions().values()) {
      String className = ((Class<?>) function).getName();
      Assert.assertTrue(className + " is not in DefaultJexlAllowlist", allowed.contains(className));
    }
  }

  @Test
  public void testPermissionErrorReportsBlockedTarget() throws Exception {
    DirectiveConfig emptyConfig =
        new DirectiveConfig(null, null, new JexlConfiguration(true, Collections.emptyList()));
    EL.initialize(new ConfigDirectiveContext(emptyConfig, true));
    try {
      assertPermissionMessage("a.toUpperCase()", new ELContext().add("a", "hello"),
          "Method or class 'toUpperCase' is not allowlisted.");
      assertPermissionMessage("math:abs(-5)", new ELContext(),
          "Method or class 'abs' is not allowlisted.");
      assertPermissionMessage("new('java.lang.ProcessBuilder', 'ls')", new ELContext(),
          "Method or class 'java.lang.ProcessBuilder' is not allowlisted.");
      assertPermissionMessage("m['k']", new ELContext().add("m", new HashMap<>()),
          "Property 'k' is not allowlisted.");
      assertPermissionMessage("var lookup = { 'Closed Lost' : 0.0d }; lookup[StageName];",
          new ELContext().add("StageName", "Closed Lost"),
          "Property 'Closed Lost' is not allowlisted.");
    } finally {
      EL.reset();
    }
  }

  @Test
  public void testDefaultAllowlistBlocksReflectionAndClassAccess() throws Exception {
    DirectiveConfig config =
        new DirectiveConfig(null, null, new JexlConfiguration(true, DefaultJexlAllowlist.get()));
    EL.initialize(new ConfigDirectiveContext(config, true));
    try {
      ELContext ctx = new ELContext()
          .add("s", "hello")
          .add("cls", Class.class)
          .add("strCls", String.class)
          .add("objCls", Object.class)
          .add("loader", ELTest.class.getClassLoader())
          .add("classArr", new Class<?>[] {String.class})
          .add("loaderArr", new ClassLoader[] {ELTest.class.getClassLoader()});

      List<String> blockedMethodExpressions = Arrays.asList(
          "''.getClass()",
          "s.getClass()",
          "(1).getClass()",
          "''.getClass().forName('java.lang.Runtime')",
          "''.getClass().getName()",
          "s.wait()",
          "s.notify()",
          "s.notifyAll()",
          "forName('java.lang.Runtime')",
          "math:forName('java.lang.Runtime')",
          "math:getName()",
          "math:getClassLoader()",
          "math:getResourceAsStream('/etc/passwd')",
          "string:forName('java.lang.ProcessBuilder')",
          "date:newInstance()",
          "arrays:toString()",
          "arrays:getDeclaredMethods()",
          "bytes:toString()",
          "cls.forName('java.lang.Runtime')",
          "strCls.forName('java.lang.Runtime')",
          "strCls.getName()",
          "objCls.getMethods()",
          "loader.loadClass('java.lang.Runtime')"
      );
      for (String expr : blockedMethodExpressions) {
        assertPermissionMessage(expr, ctx, "Method or class '");
      }

      List<String> blockedPropertyExpressions = Arrays.asList(
          "''.class",
          "''.Class",
          "s.class",
          "s.Class",
          "s['class']",
          "s['Class']",
          "s['CLASS']",
          "''['cl' + 'ass']",
          "''['CL' + 'ASS']",
          "s.classLoader",
          "s.ClassLoader",
          "s.contextClassLoader",
          "s.ContextClassLoader",
          "s.declaringClass",
          "s.DeclaringClass",
          "{ : }.class",
          "{ : }.Class",
          "{'a': 1}.class",
          "{'a': 1}.Class",
          "{'Class': 'economy'}.Class",
          "{ : }.class.forName('java.lang.Runtime')",
          "(1).TYPE",
          "true.TYPE",
          "(1)['TYPE']",
          "s.class = null",
          "s.Class = null",
          "s['class'] = null",
          "s['Class'] = null",
          "strCls.classLoader",
          "strCls['classLoader'] = null",
          "s.split(' ').class",
          "s.split(' ').Class",
          "s.split(' ').length",
          "classArr[0]",
          "loaderArr[0]",
          "s.split(' ')[0] = cls"
      );
      for (String expr : blockedPropertyExpressions) {
        assertPermissionMessage(expr, ctx, "Property '");
      }

      List<String> blockedArrayMethods = Arrays.asList(
          "s.split(' ').getClass()",
          "s.split(' ').clone()",
          "s.split(' ').toString()",
          "s.split(' ').subList(0, 1)"
      );
      for (String expr : blockedArrayMethods) {
        assertPermissionMessage(expr, ctx, "Method or class '");
      }
    } finally {
      EL.reset();
    }
  }

  @Test
  public void testCustomAllowlistCannotBypassReflectionBlocking() throws Exception {
    List<JexlAllowlist> customAllowlist = Arrays.asList(
        new JexlAllowlist(Class.class.getName(),
            Collections.singletonList("*"), Collections.singletonList("*")),
        new JexlAllowlist(ClassLoader.class.getName(),
            Collections.singletonList("*"), Collections.singletonList("*")),
        new JexlAllowlist(URLClassLoader.class.getName(),
            Collections.singletonList("*"), Collections.singletonList("*")),
        new JexlAllowlist(String.class.getName(),
            Arrays.asList("getClass", "length"), Collections.singletonList("*")),
        new JexlAllowlist(Integer.class.getName(),
            Collections.singletonList("getClass"), Collections.emptyList()),
        new JexlAllowlist(ReflectionReturningBean.class.getName(),
            Collections.singletonList("*"), Collections.singletonList("*")),
        new JexlAllowlist(DuckReflectionBean.class.getName(),
            Collections.singletonList("*"), Collections.singletonList("*")),
        new JexlAllowlist(StringBuilder.class.getName(),
            Collections.singletonList("*"), Arrays.asList("class", "Class")));
    DirectiveConfig config =
        new DirectiveConfig(null, null, new JexlConfiguration(true, customAllowlist));
    EL.initialize(new ConfigDirectiveContext(config, true));
    try {
      ELContext ctx = new ELContext()
          .add("s", "hello")
          .add("n", 42)
          .add("sb", new StringBuilder("hi"))
          .add("cls", Class.class)
          .add("loader", ELTest.class.getClassLoader())
          .add("bean", new ReflectionReturningBean())
          .add("duck", new DuckReflectionBean());

      Assert.assertEquals(5, EL.compile("s.length()").execute(ctx).getObject());
      assertPermissionMessage("s.getClass()", ctx, "Method or class 'getClass' is not allowlisted.");
      // Explicit rule containing only blocked methods/properties must block all, not allow all.
      assertPermissionMessage("n.toString()", ctx, "Method or class 'toString' is not allowlisted.");
      assertPermissionMessage("sb.Class", ctx, "Property 'Class' is not allowlisted.");
      assertPermissionMessage("sb.capacity", ctx, "Property 'capacity' is not allowlisted.");
      assertPermissionMessage("cls.forName('java.lang.Runtime')", ctx,
          "Method or class 'forName' is not allowlisted.");
      assertPermissionMessage("loader.loadClass('java.lang.Runtime')", ctx,
          "Method or class 'loadClass' is not allowlisted.");
      assertPermissionMessage("bean.targetType()", ctx,
          "Method or class 'targetType' is not allowlisted.");
      assertPermissionMessage("bean.customLoader()", ctx,
          "Method or class 'customLoader' is not allowlisted.");
      assertPermissionMessage("bean.targetTypes()", ctx,
          "Method or class 'targetTypes' is not allowlisted.");
      assertPermissionMessage("bean.targetType", ctx, "Property 'targetType' is not allowlisted.");
      assertPermissionMessage("bean.TargetType", ctx, "Property 'TargetType' is not allowlisted.");
      assertPermissionMessage("bean['targetType']", ctx, "Property 'targetType' is not allowlisted.");
      assertPermissionMessage("bean.customLoader", ctx, "Property 'customLoader' is not allowlisted.");
      assertPermissionMessage("bean.targetTypes", ctx, "Property 'targetTypes' is not allowlisted.");
      assertPermissionMessage("bean.targetTypeField", ctx,
          "Property 'targetTypeField' is not allowlisted.");
      assertPermissionMessage("bean.settableTargetType = null", ctx,
          "Property 'settableTargetType' is not allowlisted.");
      assertPermissionMessage("duck.anything", ctx, "Property 'anything' is not allowlisted.");
    } finally {
      EL.reset();
    }
  }

  @Test
  public void testDefaultAllowlistPreservesSafeOperationsAndArrayIndexing() throws Exception {
    DirectiveConfig config =
        new DirectiveConfig(null, null, new JexlConfiguration(true, DefaultJexlAllowlist.get()));
    EL.initialize(new ConfigDirectiveContext(config, true));
    try {
      Assert.assertEquals("economy",
          EL.compile("{'class': 'economy'}['class']").execute(new ELContext()).getObject());
      Assert.assertEquals("economy",
          EL.compile("{'Class': 'economy'}['Class']").execute(new ELContext()).getObject());
      Assert.assertEquals("json",
          EL.compile("{'type': 'json'}.type").execute(new ELContext()).getObject());
      Assert.assertEquals("json",
          EL.compile("{'type': 'json'}['type']").execute(new ELContext()).getObject());
      Assert.assertNull(
          EL.compile("{'a': 1}['class']").execute(new ELContext()).getObject());
      Assert.assertEquals("first",
          EL.compile("var m = {'a': 1}; m['class'] = 'first'; m['class']").execute(new ELContext()).getObject());
      Assert.assertEquals("first",
          EL.compile("var m = {'a': 1}; m['Class'] = 'first'; m['Class']").execute(new ELContext()).getObject());
      Assert.assertNull(
          EL.compile("var lookup = {'Closed Lost': 0.0d}; lookup[StageName];")
              .execute(new ELContext().add("StageName", "Open")).getObject());
      Assert.assertNull(
          EL.compile("var lookup = {'Closed Lost': 0.0d}; lookup[StageName];")
              .execute(new ELContext().add("StageName", null)).getObject());
      Assert.assertEquals("hello",
          EL.compile("text.split(' ')[0]")
              .execute(new ELContext().add("text", "hello world")).getObject());
      Assert.assertEquals(2,
          EL.compile("text.split(' ').size()")
              .execute(new ELContext().add("text", "hello world")).getObject());
      Assert.assertEquals("world",
          EL.compile("var idx = 1; text.split(' ')[idx]")
              .execute(new ELContext().add("text", "hello world")).getObject());
      Assert.assertEquals("hello",
          EL.compile("string:split(text, ' ')[0]")
              .execute(new ELContext().add("text", "hello world")).getObject());
      Assert.assertEquals((byte) 'a',
          EL.compile("bytes[0]")
              .execute(new ELContext().add("bytes", Bytes.toBytes("abc"))).getObject());
      Assert.assertEquals(1,
          EL.compile("[1, 2, 3][0]").execute(new ELContext()).getObject());
      Assert.assertEquals("b",
          EL.compile("['a', 'b'][1]").execute(new ELContext()).getObject());
      Assert.assertEquals("c",
          EL.compile("[['a', 'b'], ['c', 'd']][1][0]").execute(new ELContext()).getObject());
      Assert.assertEquals("x",
          EL.compile("list[0]")
              .execute(new ELContext().add("list", new ArrayList<>(Collections.singletonList("x")))).getObject());
      Assert.assertEquals("z",
          EL.compile("var a = ['x', 'y']; a[0] = 'z'; a[0]").execute(new ELContext()).getObject());
      Assert.assertEquals("zero",
          EL.compile("{0: 'zero'}[0]").execute(new ELContext()).getObject());
      Assert.assertEquals("helloworld",
          EL.compile("var out = ''; for (var part : text.split(' ')) { out = out + part; } out")
              .execute(new ELContext().add("text", "hello world")).getObject());
      Assert.assertEquals("[a, b]",
          EL.compile("arrays:toString(arr)")
              .execute(new ELContext().add("arr", new Object[] {"a", "b"})).getObject());
      Assert.assertEquals(true,
          EL.compile("dq:isNumber('123')").execute(new ELContext()).getObject());
      Assert.assertEquals(5,
          EL.compile("math:abs(-5)").execute(new ELContext()).getObject());
      Assert.assertEquals(new BigDecimal("12.34"),
          EL.compile("new('java.math.BigDecimal', '12.34')").execute(new ELContext()).getObject());
      assertPermissionMessage("new('java.io.File', '/tmp')", new ELContext(),
          "Method or class 'java.io.File' is not allowlisted.");
    } finally {
      EL.reset();
    }
  }

  /**
   * Test helper exposing methods, getters, setters, and fields with reflection and classloader types.
   */
  public static final class ReflectionReturningBean {
    public final Class<?> targetTypeField = String.class;

    public Class<?> targetType() {
      return String.class;
    }

    public Class<?> getTargetType() {
      return String.class;
    }

    public URLClassLoader customLoader() {
      return new URLClassLoader(new URL[0]);
    }

    public URLClassLoader getCustomLoader() {
      return new URLClassLoader(new URL[0]);
    }

    public Class<?>[] targetTypes() {
      return new Class<?>[] {String.class};
    }

    public Class<?>[] getTargetTypes() {
      return new Class<?>[] {String.class};
    }

    public void setSettableTargetType(Class<?> targetType) {
      // No-op for testing blocked property setter discovery.
    }
  }

  /**
   * Test helper exposing a duck-typed getter returning {@link Class}.
   */
  public static final class DuckReflectionBean {
    public Class<?> get(String name) {
      return String.class;
    }
  }

  private static void assertPermissionMessage(String expr, ELContext ctx, String expectedSubstring)
      throws ELException {
    try {
      EL.compile(expr).execute(ctx);
      Assert.fail("Expected ELPermissionException for: " + expr);
    } catch (ELPermissionException expected) {
      Assert.assertTrue(expected.getMessage(), expected.getMessage().contains(expectedSubstring));
    }
  }
}
