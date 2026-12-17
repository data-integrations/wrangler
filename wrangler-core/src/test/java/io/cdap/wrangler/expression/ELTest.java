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

import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.invoke.MutableCallSite;
import java.lang.invoke.SwitchPoint;
import java.lang.reflect.Array;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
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

    // No-op when allowlist is disabled, exception has a runtime cause, or is not a method/property violation.
    EL.checkJexlPermissionViolation(methodViolation, "body.getClass()", false);
    EL.checkJexlPermissionViolation(propertyViolation, "bean.secret", false);
    EL.checkJexlPermissionViolation(
        new JexlException.Property((JexlNode) null, "1", new ArrayIndexOutOfBoundsException(1)),
        "arr[1]", true);
    EL.checkJexlPermissionViolation(
        new JexlException.Method(new JexlInfo("x.foo()", 1, 1), "foo", new IllegalArgumentException("bad")),
        "x.foo()", true);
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
          .add("strCls", String.class)
          .add("loader", ELTest.class.getClassLoader());

      for (String expr : Arrays.asList(
          "''.getClass().forName('java.lang.Runtime')",
          "s.wait()",
          "new('java.io.File', '/tmp')",
          "math:getName()",
          "arrays:toString()",
          "strCls.getName()",
          "loader.loadClass('java.lang.Runtime')")) {
        assertPermissionMessage(expr, ctx, "Method or class '");
      }

      for (String expr : Arrays.asList(
          "''.class",
          "''.Class",
          "{'a': 1}.class",
          "(1).TYPE",
          "s.class = null",
          "strCls.classLoader",
          "strCls['classLoader'] = null")) {
        assertPermissionMessage(expr, ctx, "Property '");
      }

      // JXLT template literals (including nested templates) must unwrap permission violations.
      assertPermissionMessage("`#{''.getClass()}`", ctx, "Method or class 'getClass' is not allowlisted.");
      assertPermissionMessage("`#{ \\`#{''.Class}\\` }`", ctx, "Property 'Class' is not allowlisted.");

      // Non-permission runtime errors inside JXLT templates must remain ELException.
      try {
        EL.compile("`#{toInteger('abc')}`").execute(ctx);
        Assert.fail("Expected ELException for invalid integer conversion inside JXLT");
      } catch (ELPermissionException e) {
        Assert.fail("Expected non-permission ELException, got ELPermissionException: " + e.getMessage());
      } catch (ELException expected) {
        Assert.assertNotNull(expected.getMessage());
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
        new JexlAllowlist(URLClassLoader.class.getName(),
            Collections.singletonList("*"), Collections.singletonList("*")),
        new JexlAllowlist(Array.class.getName(),
            Collections.singletonList("*"), Collections.singletonList("*")),
        new JexlAllowlist(String.class.getName(),
            Arrays.asList("getClass", "length"), Collections.singletonList("*")),
        new JexlAllowlist(ReflectionReturningBean.class.getName(),
            Collections.singletonList("*"), Collections.singletonList("*")));
    DirectiveConfig config =
        new DirectiveConfig(null, null, new JexlConfiguration(true, customAllowlist));
    EL.initialize(new ConfigDirectiveContext(config, true));
    try (URLClassLoader urlLoader = new URLClassLoader(new URL[0])) {
      ELContext ctx = new ELContext()
          .add("s", "hello")
          .add("cls", Class.class)
          .add("urlLoader", urlLoader)
          .add("arrCls", Array.class)
          .add("byteArr", new byte[] {1, 2})
          .add("bean", new ReflectionReturningBean());

      Assert.assertEquals(5, EL.compile("s.length()").execute(ctx).getObject());
      Assert.assertEquals("order", EL.compile("bean.type").execute(ctx).getObject());
      for (String expr : Arrays.asList(
          "s.getClass()",
          "cls.forName('java.lang.Runtime')",
          "urlLoader.loadClass('java.lang.Runtime')",
          "arrCls.getLength(byteArr)",
          "bean.getTargetTypes()",
          "bean.setContextClassLoader(null)")) {
        assertPermissionMessage(expr, ctx, "Method or class '");
      }
      for (String expr : Arrays.asList(
          "bean.targetTypes",
          "bean.targetField",
          "bean.contextClassLoader = null")) {
        assertPermissionMessage(expr, ctx, "Property '");
      }
    } finally {
      EL.reset();
    }
  }

  @Test
  public void testCachedSettersAndConstructorsBlockDisallowedValuesAcrossRows() throws Exception {
    List<JexlAllowlist> customAllowlist = Arrays.asList(
        new JexlAllowlist(HashMap.class.getName(),
            Collections.singletonList("*"), Collections.singletonList("*")),
        new JexlAllowlist(ValueHolder.class.getName(),
            Collections.singletonList("*"), Collections.singletonList("*")),
        new JexlAllowlist(LoaderHolder.class.getName(),
            Collections.singletonList("*"), Collections.singletonList("*")),
        new JexlAllowlist(CustomDuck.class.getName(),
            Collections.singletonList("*"), Collections.singletonList("*")));
    DirectiveConfig config =
        new DirectiveConfig(null, null, new JexlConfiguration(true, customAllowlist));
    EL.initialize(new ConfigDirectiveContext(config, true));
    try (URLClassLoader urlLoader = new URLClassLoader(new URL[0])) {
      Map<String, Object> map = new HashMap<>();
      ValueHolder holder = new ValueHolder("init");
      CustomDuck duck = new CustomDuck();
      Object[] objArr = new Object[] {"init"};
      Class<?>[] classArr = new Class<?>[] {String.class};

      for (String expr : Arrays.asList(
          "m['k'] = v",
          "b.val = v",
          "b.objField = v",
          "d['k'] = v",
          "arr[0] = v",
          "new('" + ValueHolder.class.getName() + "', v)")) {
        EL compiled = EL.compile(expr);
        ELContext ctx = new ELContext()
            .add("m", map)
            .add("b", holder)
            .add("d", duck)
            .add("arr", objArr);
        // Row 1 primes the AST cache with a safe String value.
        ctx.set("v", "ok");
        compiled.execute(ctx);
        // Row 2 with Class and Class[] must be rejected instead of reusing the cached executor.
        ctx.set("v", String.class);
        assertCompiledPermissionDenied(compiled, ctx, expr);
        ctx.set("v", classArr);
        assertCompiledPermissionDenied(compiled, ctx, expr);
        // Row 3 with a safe value recovers cleanly.
        ctx.set("v", "ok2");
        compiled.execute(ctx);
      }

      // Single-row loop priming must also be blocked on the second iteration.
      assertPermissionMessage(
          "for (var x : ['ok', cls]) { m['k'] = x; }",
          new ELContext().add("m", map).add("cls", String.class),
          "Property 'k' is not allowlisted.");

      // Priming typed ClassLoader setters/constructors with null must not allow URLClassLoader on row 2.
      for (String expr : Arrays.asList(
          "b.customLoader = v",
          "new('" + LoaderHolder.class.getName() + "', v)")) {
        EL compiled = EL.compile(expr);
        ELContext ctx = new ELContext().add("b", holder);
        ctx.set("v", null);
        compiled.execute(ctx);
        ctx.set("v", urlLoader);
        assertCompiledPermissionDenied(compiled, ctx, expr);
        ctx.set("v", null);
        compiled.execute(ctx);
      }
    } finally {
      EL.reset();
    }
  }

  @Test
  public void testCustomAllowlistBlocksReflectionAndInvokeSubtypes() throws Exception {
    CustomInvocationHandler handler = new CustomInvocationHandler();
    Runnable proxy = (Runnable) Proxy.newProxyInstance(
        ELTest.class.getClassLoader(), new Class<?>[] {Runnable.class}, handler);
    CustomCallSite callSite = new CustomCallSite();
    CustomSwitchPoint switchPoint = new CustomSwitchPoint();

    List<JexlAllowlist> customAllowlist = Arrays.asList(
        new JexlAllowlist(proxy.getClass().getName(),
            Collections.singletonList("*"), Collections.singletonList("*")),
        new JexlAllowlist(CustomInvocationHandler.class.getName(),
            Collections.singletonList("*"), Collections.singletonList("*")),
        new JexlAllowlist(CustomCallSite.class.getName(),
            Collections.singletonList("*"), Collections.singletonList("*")),
        new JexlAllowlist(CustomSwitchPoint.class.getName(),
            Collections.singletonList("*"), Collections.singletonList("*")));
    DirectiveConfig config =
        new DirectiveConfig(null, null, new JexlConfiguration(true, customAllowlist));
    EL.initialize(new ConfigDirectiveContext(config, true));
    try {
      ELContext ctx = new ELContext()
          .add("proxy", proxy)
          .add("handler", handler)
          .add("cs", callSite)
          .add("sp", switchPoint);
      for (String expr : Arrays.asList(
          "proxy.run()",
          "handler.invoke(null, null, null)",
          "cs.setTarget(null)",
          "sp.hasBeenInvalidated()")) {
        assertPermissionMessage(expr, ctx, "Method or class '");
      }
      assertPermissionMessage("cs.target = null", ctx, "Property 'target' is not allowlisted.");
    } finally {
      EL.reset();
    }
  }

  @Test
  public void testDefaultAllowlistPreservesSafeOperationsAndMapClassKey() throws Exception {
    DirectiveConfig config =
        new DirectiveConfig(null, null, new JexlConfiguration(true, DefaultJexlAllowlist.get()));
    EL.initialize(new ConfigDirectiveContext(config, true));
    try {
      Assert.assertEquals("economy",
          EL.compile("{'class': 'economy'}['class']").execute(new ELContext()).getObject());
      Assert.assertEquals("first",
          EL.compile("var m = {'a': 1}; m['class'] = 'first'; m['class']").execute(new ELContext()).getObject());
      Assert.assertEquals("[a, b]",
          EL.compile("arrays:toString(arr)")
              .execute(new ELContext().add("arr", new Object[] {"a", "b"})).getObject());
      Assert.assertEquals(5,
          EL.compile("math:abs(-5)").execute(new ELContext()).getObject());
      Assert.assertEquals(new BigDecimal("12.34"),
          EL.compile("new('java.math.BigDecimal', '12.34')").execute(new ELContext()).getObject());
    } finally {
      EL.reset();
    }
  }

  @Test
  public void testDefaultAllowlistAllowsArrayListAndMapIndexing() throws Exception {
    DirectiveConfig config =
        new DirectiveConfig(null, null, new JexlConfiguration(true, DefaultJexlAllowlist.get()));
    EL.initialize(new ConfigDirectiveContext(config, true));
    try {
      List<String> list = new ArrayList<>(Arrays.asList("first", "second"));
      Map<String, Object> lookup = new HashMap<>();
      lookup.put("a", 1);
      ELContext ctx = new ELContext()
          .add("text", "alpha beta")
          .add("bytes", Bytes.toBytes("abc"))
          .add("list", list)
          .add("lookup", lookup)
          .add("nullCol", null);

      Assert.assertEquals("alpha", EL.compile("text.split(' ')[0]").execute(ctx).getObject());
      Assert.assertEquals(true, EL.compile("'a' =~ ['a', 'b']").execute(ctx).getObject());
      Assert.assertEquals(false, EL.compile("'a' !~ ['a', 'b']").execute(ctx).getObject());
      Assert.assertEquals(true, EL.compile("'alpha' =~ text.split(' ')").execute(ctx).getObject());
      Assert.assertEquals(false, EL.compile("'missing' =~ text.split(' ')").execute(ctx).getObject());
      Assert.assertEquals(true, EL.compile("10 =~ [10, 20]").execute(ctx).getObject());
      Assert.assertEquals(true, EL.compile("text.split(' ').contains('alpha')").execute(ctx).getObject());
      Assert.assertEquals(1, EL.compile("text.split(' ').indexOf('beta')").execute(ctx).getObject());
      Assert.assertEquals("alpha", EL.compile("text.split(' ').get(0)").execute(ctx).getObject());
      Assert.assertEquals("z", EL.compile("var a = ['x', 'y']; a.set(0, 'z'); a[0]").execute(ctx).getObject());
      Assert.assertEquals((byte) 'a', EL.compile("bytes[0]").execute(ctx).getObject());
      Assert.assertEquals("c", EL.compile("[['a', 'b'], ['c', 'd']][1][0]").execute(ctx).getObject());
      Assert.assertEquals("z", EL.compile("var a = ['x', 'y']; a[0] = 'z'; a[0]").execute(ctx).getObject());
      Assert.assertEquals("first", EL.compile("list[0]").execute(ctx).getObject());
      Assert.assertEquals("z", EL.compile("list[0] = 'z'; list[0]").execute(ctx).getObject());
      Assert.assertEquals("zero", EL.compile("{0: 'zero'}[0]").execute(ctx).getObject());
      Assert.assertNull(EL.compile("{'0': 'strZero'}[0]").execute(ctx).getObject());
      Assert.assertEquals(true,
          EL.compile("var m = {0: 'a'}; m[0] = 'b'; m.size() == 1 && m[0] == 'b'").execute(ctx).getObject());
      Assert.assertNull(EL.compile("lookup[nullCol]").execute(ctx).getObject());
      Assert.assertEquals("sale", EL.compile("{'TYPE': 'sale'}.TYPE").execute(ctx).getObject());
    } finally {
      EL.reset();
    }
  }

  @Test
  public void testArrayAndIndexingSecurityAndRestrictiveAllowlists() throws Exception {
    DirectiveConfig config =
        new DirectiveConfig(null, null, new JexlConfiguration(true, DefaultJexlAllowlist.get()));
    EL.initialize(new ConfigDirectiveContext(config, true));
    try {
      ELContext ctx = new ELContext()
          .add("text", "alpha beta")
          .add("classArr", new Class<?>[] {String.class})
          .add("methodArr", String.class.getMethods())
          .add("loaderArr", new ClassLoader[] {ELTest.class.getClassLoader()})
          .add("objArr", new Object[] {"ok"})
          .add("strCls", String.class)
          .add("pojo", new IndexedPojo());

      assertPermissionMessage("text.split(' ').clone()", ctx, "Method or class 'clone' is not allowlisted.");
      assertPermissionMessage("classArr.contains(strCls)", ctx, "Method or class 'contains' is not allowlisted.");
      assertPermissionMessage("classArr.get(0)", ctx, "Method or class 'get' is not allowlisted.");
      assertPermissionMessage("objArr.set(0, strCls)", ctx, "Method or class 'set' is not allowlisted.");
      for (String expr : Arrays.asList(
          "text.split(' ').class",
          "text.split(' ')['0']",
          "classArr[0]",
          "methodArr[0]",
          "loaderArr[0]",
          "pojo[0]")) {
        assertPermissionMessage(expr, ctx, "Property '");
      }

      // Verify AST cache transition: row 1 String[] succeeds, row 2 Class<?>[] on same EL fails.
      EL indexedEl = EL.compile("arr[0]");
      Assert.assertEquals("ok",
          indexedEl.execute(new ELContext().add("arr", new String[] {"ok"})).getObject());
      try {
        indexedEl.execute(new ELContext().add("arr", new Class<?>[] {String.class}));
        Assert.fail("Expected ELPermissionException when Class<?>[] replaces String[] on cached AST");
      } catch (ELPermissionException expected) {
        Assert.assertTrue(expected.getMessage(),
            expected.getMessage().contains("Property '0' is not allowlisted."));
      }
    } finally {
      EL.reset();
    }

    // Custom restrictive allowlist blocking list[0] and map[null].
    List<JexlAllowlist> restrictiveAllowlist = Arrays.asList(
        new JexlAllowlist(ArrayList.class.getName(), Collections.singletonList("size"), Collections.emptyList()),
        new JexlAllowlist(HashMap.class.getName(), Collections.emptyList(), Collections.singletonList("allowedKey")));
    DirectiveConfig restrictiveConfig =
        new DirectiveConfig(null, null, new JexlConfiguration(true, restrictiveAllowlist));
    EL.initialize(new ConfigDirectiveContext(restrictiveConfig, true));
    try {
      Map<String, String> restrictedMap = new HashMap<>();
      restrictedMap.put("allowedKey", "ok");
      ELContext ctx = new ELContext()
          .add("list", new ArrayList<>(Collections.singletonList("first")))
          .add("map", restrictedMap)
          .add("nullKey", null);
      Assert.assertEquals(1, EL.compile("list.size()").execute(ctx).getObject());
      Assert.assertEquals("ok", EL.compile("map['allowedKey']").execute(ctx).getObject());
      assertPermissionMessage("list[0]", ctx, "Property '0' is not allowlisted.");
      assertPermissionMessage("map[nullKey]", ctx, "Make sure the JEXL transformation is valid");
      assertPermissionMessage("map[nullKey] = 'x'", ctx, "Make sure the JEXL transformation is valid");
    } finally {
      EL.reset();
    }
  }

  @Test(expected = UnsupportedOperationException.class)
  public void testSharedSandboxedUberspectRejectsSetClassLoader() {
    EL.createJexlBuilder(DefaultJexlAllowlist.get(), true)
        .loader(ELTest.class.getClassLoader())
        .create();
  }

  /**
   * Non-allowlisted POJO exposing a duck-typed {@code get(int)} accessor.
   */
  public static final class IndexedPojo {
    public String get(int index) {
      return "item-" + index;
    }
  }

  /**
   * Test helper exposing methods, getters, setters, and fields involving reflection and classloader types.
   */
  public static final class ReflectionReturningBean {
    public final Class<?> targetField = String.class;

    public Class<?>[] getTargetTypes() {
      return new Class<?>[] {String.class};
    }

    public String getType() {
      return "order";
    }

    public void setContextClassLoader(ClassLoader loader) {
      // no-op test fixture
    }
  }

  /**
   * Test helper with generic setter, public field, and typed ClassLoader setter for cache tests.
   */
  public static final class ValueHolder {
    public Object objField;
    private Object val;
    private ClassLoader customLoader;

    public ValueHolder(Object val) {
      this.val = val;
    }

    public Object getVal() {
      return val;
    }

    public void setVal(Object val) {
      this.val = val;
    }

    public ClassLoader getCustomLoader() {
      return customLoader;
    }

    public void setCustomLoader(ClassLoader customLoader) {
      this.customLoader = customLoader;
    }
  }

  /**
   * Test helper with a typed ClassLoader constructor for cache priming tests.
   */
  public static final class LoaderHolder {
    private final ClassLoader loader;

    public LoaderHolder(ClassLoader loader) {
      this.loader = loader;
    }

    public ClassLoader getLoader() {
      return loader;
    }
  }

  /**
   * Test helper exposing duck-typed {@code set(String, Object)} for cache priming tests.
   */
  public static final class CustomDuck {
    private final Map<String, Object> values = new HashMap<>();

    public Object get(String key) {
      return values.get(key);
    }

    public void set(String key, Object value) {
      values.put(key, value);
    }
  }

  /**
   * Test helper implementing {@link InvocationHandler} outside {@code java.lang.reflect}.
   */
  public static final class CustomInvocationHandler implements InvocationHandler {
    @Override
    public Object invoke(Object proxy, Method method, Object[] args) {
      return null;
    }
  }

  /**
   * Test helper extending {@link MutableCallSite} outside {@code java.lang.invoke}.
   */
  public static final class CustomCallSite extends MutableCallSite {
    public CustomCallSite() {
      super(MethodHandles.empty(MethodType.methodType(void.class)));
    }
  }

  /**
   * Test helper extending {@link SwitchPoint} outside {@code java.lang.invoke}.
   */
  public static final class CustomSwitchPoint extends SwitchPoint {
  }

  private static void assertCompiledPermissionDenied(EL compiled, ELContext ctx, String expr)
      throws ELException {
    try {
      compiled.execute(ctx);
      Assert.fail("Expected ELPermissionException for cached expression: " + expr);
    } catch (ELPermissionException expected) {
      Assert.assertNotNull(expected.getMessage());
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
