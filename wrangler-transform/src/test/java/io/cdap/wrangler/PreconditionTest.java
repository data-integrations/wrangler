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

package io.cdap.wrangler;

import com.google.common.collect.ImmutableList;
import com.google.gson.Gson;
import io.cdap.cdap.api.data.format.StructuredRecord;
import io.cdap.cdap.api.data.schema.Schema;
import io.cdap.cdap.api.exception.ProgramFailureException;
import io.cdap.cdap.etl.api.Arguments;
import io.cdap.cdap.etl.api.StageContext;
import io.cdap.cdap.etl.mock.common.MockArguments;
import io.cdap.cdap.etl.mock.common.MockEmitter;
import io.cdap.cdap.etl.mock.transform.MockTransformContext;
import io.cdap.cdap.features.Feature;
import io.cdap.wrangler.api.DefaultJexlAllowlist;
import io.cdap.wrangler.api.DirectiveConfig;
import io.cdap.wrangler.api.DirectiveContext;
import io.cdap.wrangler.api.JexlAllowlist;
import io.cdap.wrangler.api.JexlConfiguration;
import io.cdap.wrangler.api.Row;
import io.cdap.wrangler.expression.ELPermissionException;
import io.cdap.wrangler.parser.ConfigDirectiveContext;
import org.apache.commons.jexl3.JexlException;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Tests {@link Precondition} and its integration with {@link Wrangler}.
 */
public class PreconditionTest {

  private static final Gson GSON = new Gson();
  private static final Schema SCHEMA = Schema.recordOf(
      "record",
      Schema.Field.of("body", Schema.of(Schema.Type.STRING)));

  @Test
  public void testPrecondition() throws Exception {
    Row row = new Row("a", 1).add("b", "x").add("c", 2.06);
    Assert.assertEquals(true, new Precondition("a == 1 && b == \"x\"").apply(row));
    Assert.assertEquals(true, new Precondition("c > 2.0").apply(row));
    Assert.assertEquals(true, new Precondition("true").apply(row));
    Assert.assertEquals(false, new Precondition("false").apply(row));
  }

  @Test(expected = PreconditionException.class)
  public void testBadCondition() throws Exception {
    Row row = new Row("a", 1).add("b", "x").add("c", 2.06);
    Assert.assertEquals(true, new Precondition("c").apply(row));
  }

  @Test
  public void testAllowlistedExpressionsWithSandboxEnabled() throws Exception {
    DirectiveContext context = createSandboxContext();
    Row row = new Row("a", 1).add("b", "hello").add("c", null);
    Assert.assertTrue(new Precondition("b.startsWith(\"he\") && a == 1", context).apply(row));
    Assert.assertFalse(new Precondition("b.startsWith(\"world\")", context).apply(row));
    Assert.assertTrue(new Precondition("c == null", context).apply(row));
  }

  @Test
  public void testArrayListAndMapIndexingWithSandboxEnabled() throws Exception {
    DirectiveContext context = createSandboxContext();
    Row row = new Row("text", "alpha beta")
        .add("list", new ArrayList<>(Collections.singletonList("first")))
        .add("classArr", new Class<?>[] {String.class});

    Assert.assertTrue(new Precondition("text.split(' ')[0] == 'alpha'", context).apply(row));
    Assert.assertTrue(new Precondition("text.split(' ')[0] =~ ['alpha', 'gamma']", context).apply(row));
    Assert.assertFalse(new Precondition("text.split(' ')[0] !~ ['alpha', 'gamma']", context).apply(row));
    Assert.assertTrue(new Precondition("list[0] == 'first'", context).apply(row));
    Assert.assertTrue(new Precondition("{0: 'zero'}[0] == 'zero'", context).apply(row));
    assertPermissionDenied(
        new Precondition("classArr[0] != null", context), row, JexlException.Property.class);
    assertPermissionDenied(
        new Precondition("classArr.contains('a')", context), row, JexlException.Method.class);
  }

  @Test
  public void testDisallowedMethodBlockedWithSandboxEnabled() throws Exception {
    DirectiveContext context = createSandboxContext();
    Row row = new Row("body", "test");
    Precondition precondition = new Precondition(
        "body.getClass().forName(\"java.lang.Runtime\").getMethod(\"getRuntime\").invoke(null) != null",
        context);
    assertPermissionDenied(precondition, row, JexlException.Method.class);
  }

  @Test
  public void testGetClassAndForNameBlockedWithSandboxEnabled() throws Exception {
    DirectiveContext context = createSandboxContext();
    Row row = new Row("body", "test");

    assertPermissionDenied(
        new Precondition("''.getClass().forName('java.lang.Runtime') != null", context),
        row, JexlException.Method.class);
    assertPermissionDenied(
        new Precondition("''.Class != null", context),
        row, JexlException.Property.class);
    assertPermissionDenied(
        new Precondition("(1).TYPE != null", context),
        row, JexlException.Property.class);
    assertPermissionDenied(
        new Precondition("`#{''.getClass()}` != null", context),
        row, JexlException.Method.class);
  }

  @Test
  public void testDisallowedConstructorBlockedWithSandboxEnabled() throws Exception {
    DirectiveContext context = createSandboxContext();
    Row row = new Row("body", "test");
    Precondition precondition = new Precondition(
        "new('java.net.URL', 'http://169.254.169.254') != null",
        context);
    assertPermissionDenied(precondition, row, JexlException.Method.class);
  }

  @Test
  public void testDisallowedPropertyBlockedWithSandboxEnabled() throws Exception {
    JexlAllowlist rule = new JexlAllowlist(
        SampleBean.class.getName(),
        Collections.emptyList(),
        Collections.singletonList("allowed"));
    DirectiveContext context = createSandboxContext(Collections.singletonList(rule));

    Row row = new Row("bean", new SampleBean());
    Assert.assertTrue(new Precondition("bean.allowed == 'ok'", context).apply(row));
    assertPermissionDenied(new Precondition("bean.secret == 'secret'", context), row, JexlException.Property.class);
  }

  @Test
  public void testSandboxDisabledAllowsNonAllowlistedMethods() throws Exception {
    DirectiveContext context = createUnsandboxedContext();
    Row row = new Row("body", "test");
    Precondition precondition = new Precondition(
        "new('java.lang.Object').getClass().getName() == 'java.lang.Object'", context);
    Assert.assertTrue(precondition.apply(row));
  }

  @Test
  public void testSandboxDisabledUnresolvableMethodThrowsPreconditionException() throws Exception {
    DirectiveContext context = createUnsandboxedContext();
    Row row = new Row("body", "test");
    try {
      new Precondition("body.nonExistentMethod() == true", context).apply(row);
      Assert.fail("Expected PreconditionException when allowlist is disabled");
    } catch (PreconditionException e) {
      Assert.assertTrue(e.getMessage().contains("nonExistentMethod"));
    }
  }

  @Test
  public void testEmptyAllowlistBlocksAllMethods() throws Exception {
    DirectiveContext context = createSandboxContext(Collections.emptyList());
    Row row = new Row("b", "hello");
    assertPermissionDenied(new Precondition("b.length() == 5", context), row, JexlException.Method.class);
  }

  @Test
  public void testSyntaxAndEvaluationErrorsThrowPreconditionException() throws Exception {
    DirectiveContext context = createSandboxContext();
    Row row = new Row("b", "hi");

    try {
      new Precondition("a ===", context);
      Assert.fail("Expected PreconditionException for syntax error");
    } catch (PreconditionException e) {
      Assert.assertNotNull(e.getMessage());
    }

    try {
      new Precondition("a == 99999999999999999999L", context);
      Assert.fail("Expected PreconditionException for out-of-range numeric literal");
    } catch (PreconditionException e) {
      Assert.assertTrue(e.getMessage().contains("99999999999999999999"));
    }

    try {
      new Precondition("missing == 1", context).apply(row);
      Assert.fail("Expected PreconditionException for undefined variable");
    } catch (PreconditionException e) {
      Assert.assertTrue(e.getMessage().contains("missing"));
    }

    try {
      new Precondition("b > 1", context).apply(row);
      Assert.fail("Expected PreconditionException for runtime type conversion error");
    } catch (PreconditionException e) {
      Assert.assertTrue(e.getMessage().contains("hi"));
    }
  }

  @Test
  public void testNullArgumentsThrowNullPointerException() throws Exception {
    DirectiveContext context = createSandboxContext();
    try {
      new Precondition(null, context);
      Assert.fail("Expected NullPointerException for null condition");
    } catch (NullPointerException e) {
      Assert.assertEquals("Precondition expression must not be null.", e.getMessage());
    }

    try {
      new Precondition("true", null);
      Assert.fail("Expected NullPointerException for null context");
    } catch (NullPointerException e) {
      Assert.assertEquals("DirectiveContext must not be null.", e.getMessage());
    }

    Precondition precondition = new Precondition("true", context);
    try {
      precondition.apply(null);
      Assert.fail("Expected NullPointerException for null row");
    } catch (NullPointerException e) {
      Assert.assertEquals("Row must not be null.", e.getMessage());
    }
  }

  @Test
  public void testDisallowedPreconditionFailsPipelineForAllOnErrorStrategies() throws Exception {
    for (String exploit : ImmutableList.of(
        "''.getClass().forName('java.lang.Runtime') != null",
        "`#{''.Class}` != null")) {
      for (String onError : ImmutableList.of("fail-pipeline", "skip-error", "send-to-error-port")) {
        Wrangler wrangler = createAndInitWrangler(
            exploit, onError, /* allowlistConfigEnabled= */ true, /* featureFlagEnabled= */ true);
        MockEmitter<StructuredRecord> emitter = new MockEmitter<>();
        StructuredRecord record = StructuredRecord.builder(SCHEMA).set("body", "hello").build();
        try {
          wrangler.transform(record, emitter);
          Assert.fail("Expected ProgramFailureException for exploit=" + exploit + ", on-error=" + onError);
        } catch (ProgramFailureException e) {
          Assert.assertTrue(
              "Expected ELPermissionException in causal chain for exploit=" + exploit + ", on-error=" + onError,
              WranglerErrorUtil.isCriticalException(e));
          Assert.assertTrue(emitter.getEmitted().isEmpty());
          Assert.assertTrue(emitter.getErrors().isEmpty());
        } finally {
          wrangler.destroy();
        }
      }
    }
  }

  @Test
  public void testAllowlistedPreconditionFiltersRecordsWhenSandboxEnabled() throws Exception {
    Wrangler wrangler = createAndInitWrangler(
        "body.startsWith(\"skip\")", "fail-pipeline",
        /* allowlistConfigEnabled= */ true, /* featureFlagEnabled= */ true);
    MockEmitter<StructuredRecord> emitter = new MockEmitter<>();
    try {
      wrangler.transform(StructuredRecord.builder(SCHEMA).set("body", "skip-me").build(), emitter);
      wrangler.transform(StructuredRecord.builder(SCHEMA).set("body", "keep-me").build(), emitter);
      Assert.assertEquals(1, emitter.getEmitted().size());
      Assert.assertEquals("keep-me", emitter.getEmitted().get(0).get("body"));
    } finally {
      wrangler.destroy();
    }
  }

  @Test
  public void testPreconditionSandboxDisabledWhenFeatureFlagOff() throws Exception {
    Wrangler wrangler = createAndInitWrangler(
        "new('java.lang.Object').getClass().getName() == 'other'", "fail-pipeline",
        /* allowlistConfigEnabled= */ true, /* featureFlagEnabled= */ false);
    MockEmitter<StructuredRecord> emitter = new MockEmitter<>();
    try {
      wrangler.transform(StructuredRecord.builder(SCHEMA).set("body", "hello").build(), emitter);
      Assert.assertEquals(1, emitter.getEmitted().size());
      Assert.assertEquals("hello", emitter.getEmitted().get(0).get("body"));
    } finally {
      wrangler.destroy();
    }
  }

  @Test
  public void testPreconditionSandboxDisabledWhenConfigDisabled() throws Exception {
    Wrangler wrangler = createAndInitWrangler(
        "new('java.lang.Object').getClass().getName() == 'other'", "fail-pipeline",
        /* allowlistConfigEnabled= */ false, /* featureFlagEnabled= */ true);
    MockEmitter<StructuredRecord> emitter = new MockEmitter<>();
    try {
      wrangler.transform(StructuredRecord.builder(SCHEMA).set("body", "hello").build(), emitter);
      Assert.assertEquals(1, emitter.getEmitted().size());
      Assert.assertEquals("hello", emitter.getEmitted().get(0).get("body"));
    } finally {
      wrangler.destroy();
    }
  }

  @Test
  public void testNonPermissionPreconditionErrorHonorsOnErrorStrategies() throws Exception {
    StructuredRecord record = StructuredRecord.builder(SCHEMA).set("body", "hello").build();

    Wrangler skipWrangler = createAndInitWrangler(
        "missingCol == 'x'", "skip-error",
        /* allowlistConfigEnabled= */ true, /* featureFlagEnabled= */ true);
    MockEmitter<StructuredRecord> skipEmitter = new MockEmitter<>();
    try {
      skipWrangler.transform(record, skipEmitter);
      Assert.assertTrue(skipEmitter.getEmitted().isEmpty());
      Assert.assertTrue(skipEmitter.getErrors().isEmpty());
    } finally {
      skipWrangler.destroy();
    }

    Wrangler errorPortWrangler = createAndInitWrangler(
        "missingCol == 'x'", "send-to-error-port",
        /* allowlistConfigEnabled= */ true, /* featureFlagEnabled= */ true);
    MockEmitter<StructuredRecord> errorEmitter = new MockEmitter<>();
    try {
      errorPortWrangler.transform(record, errorEmitter);
      Assert.assertTrue(errorEmitter.getEmitted().isEmpty());
      Assert.assertEquals(1, errorEmitter.getErrors().size());
    } finally {
      errorPortWrangler.destroy();
    }
  }

  @Test
  public void testInitializeDeserializesDirectiveConfigOnce() throws Exception {
    AtomicInteger parseCount = new AtomicInteger();
    Wrangler.Config config = new Wrangler.Config(
        "jexl", "body.startsWith(\"skip\")", "", null, "*", SCHEMA.toString(), "fail-pipeline");
    Wrangler wrangler = new Wrangler(config) {
      @Override
      DirectiveConfig getSystemDirectiveConfigFromRuntimeArgs(StageContext context) {
        parseCount.incrementAndGet();
        return super.getSystemDirectiveConfigFromRuntimeArgs(context);
      }
    };
    DirectiveConfig directiveConfig = new DirectiveConfig(
        null, null, new JexlConfiguration(true, DefaultJexlAllowlist.get()));
    MockArguments arguments = new MockArguments(
        Collections.singletonMap("wrangler.directive.config", GSON.toJson(directiveConfig)));
    try {
      wrangler.initialize(new FeatureFlagTransformContext(arguments, true));
      Assert.assertEquals(1, parseCount.get());
    } finally {
      wrangler.destroy();
    }
  }

  private static Wrangler createAndInitWrangler(
      String precondition,
      String onError,
      boolean allowlistConfigEnabled,
      boolean featureFlagEnabled) throws Exception {
    Wrangler.Config config = new Wrangler.Config(
        "jexl", precondition, "", null, "*", SCHEMA.toString(), onError);
    Wrangler wrangler = new Wrangler(config);
    DirectiveConfig directiveConfig = new DirectiveConfig(
        null, null, new JexlConfiguration(allowlistConfigEnabled, DefaultJexlAllowlist.get()));
    MockArguments arguments = new MockArguments(
        Collections.singletonMap("wrangler.directive.config", GSON.toJson(directiveConfig)));
    wrangler.initialize(new FeatureFlagTransformContext(arguments, featureFlagEnabled));
    return wrangler;
  }

  private static DirectiveContext createSandboxContext() {
    return createSandboxContext(DefaultJexlAllowlist.get());
  }

  private static DirectiveContext createSandboxContext(List<JexlAllowlist> allowlist) {
    return createContext(true, allowlist);
  }

  private static DirectiveContext createUnsandboxedContext() {
    return createContext(false, DefaultJexlAllowlist.get());
  }

  private static DirectiveContext createContext(boolean allowlistEnabled, List<JexlAllowlist> allowlist) {
    JexlConfiguration jexlConfig = new JexlConfiguration(allowlistEnabled, allowlist);
    DirectiveConfig config = new DirectiveConfig(null, null, jexlConfig);
    return new ConfigDirectiveContext(config, allowlistEnabled);
  }

  private static void assertPermissionDenied(
      Precondition precondition, Row row, Class<? extends JexlException> expectedCause)
      throws PreconditionException {
    try {
      precondition.apply(row);
      Assert.fail("Expected ELPermissionException");
    } catch (ELPermissionException e) {
      Assert.assertTrue(
          "Expected cause " + expectedCause.getSimpleName() + ", got " + e.getCause(),
          expectedCause.isInstance(e.getCause()));
      Assert.assertTrue(
          e.getMessage().contains(
              "Make sure the JEXL transformation is valid and uses only allowlisted classes, "
                  + "methods, and properties."));
    }
  }

  /**
   * Minimal bean used to verify property-level allowlist enforcement.
   */
  public static final class SampleBean {
    public String getAllowed() {
      return "ok";
    }

    public String getSecret() {
      return "secret";
    }
  }

  private static final class FeatureFlagTransformContext extends MockTransformContext {
    private final Arguments arguments;
    private final boolean allowlistFeatureEnabled;

    private FeatureFlagTransformContext(Arguments arguments, boolean allowlistFeatureEnabled) {
      super("wrangler");
      this.arguments = arguments;
      this.allowlistFeatureEnabled = allowlistFeatureEnabled;
    }

    @Override
    public String getNamespace() {
      return "default";
    }

    @Override
    public Arguments getArguments() {
      return arguments;
    }

    @Override
    public boolean isFeatureEnabled(String name) {
      return Feature.WRANGLER_JEXL_ALLOWLIST.getFeatureFlagString().equals(name)
          && allowlistFeatureEnabled;
    }
  }
}
