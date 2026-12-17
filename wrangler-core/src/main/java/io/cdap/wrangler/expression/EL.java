/*
 *  Copyright © 2017-2019 Cask Data, Inc.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License"); you may not
 *  use this file except in compliance with the License. You may obtain a copy of
 *  the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 *  WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 *  License for the specific language governing permissions and limitations under
 *  the License.
 */

package io.cdap.wrangler.expression;

import com.google.common.base.Strings;
import io.cdap.cdap.api.common.Bytes;
import io.cdap.functions.DDL;
import io.cdap.functions.DataQuality;
import io.cdap.functions.DateAndTime;
import io.cdap.functions.Dates;
import io.cdap.functions.GeoFences;
import io.cdap.functions.Global;
import io.cdap.functions.JsonFunctions;
import io.cdap.functions.Logical;
import io.cdap.functions.NumberFunctions;
import io.cdap.wrangler.api.DirectiveContext;
import io.cdap.wrangler.api.JexlAllowlist;
import io.cdap.wrangler.utils.ArithmeticOperations;
import io.cdap.wrangler.utils.DecimalTransform;
import org.apache.commons.jexl3.JexlArithmetic;
import org.apache.commons.jexl3.JexlBuilder;
import org.apache.commons.jexl3.JexlEngine;
import org.apache.commons.jexl3.JexlException;
import org.apache.commons.jexl3.JexlInfo;
import org.apache.commons.jexl3.JexlOperator;
import org.apache.commons.jexl3.JexlScript;
import org.apache.commons.jexl3.introspection.JexlMethod;
import org.apache.commons.jexl3.introspection.JexlPropertyGet;
import org.apache.commons.jexl3.introspection.JexlPropertySet;
import org.apache.commons.jexl3.introspection.JexlSandbox;
import org.apache.commons.jexl3.introspection.JexlUberspect;
import org.apache.commons.lang.StringUtils;
import org.apache.commons.lang3.StringEscapeUtils;
import org.apache.commons.logging.Log;

import java.lang.reflect.AccessibleObject;
import java.lang.reflect.Field;
import java.lang.reflect.Member;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

/**
 * This class <code>EL</code> is a Expression Language Handler.
 */
public final class EL {

  private static volatile boolean used;

  private static final Log NULL_LOGGER = new NullLogger();
  private static final JexlUberspect BASE_UBERSPECT =
      new JexlBuilder().logger(NULL_LOGGER).create().getUberspect();

  /**
   * Class names that are never allowed to be registered in the JEXL sandbox.
   */
  private static final Set<String> DISALLOWED_SANDBOX_CLASSES = Collections.unmodifiableSet(
      new HashSet<>(Arrays.asList(
          Class.class.getName(),
          ClassLoader.class.getName())));

  /**
   * Method names that are always blocked when the JEXL allowlist sandbox is enabled, even for
   * wildcard allowlist rules ({@code *}).
   */
  private static final Set<String> BLOCKED_METHODS = Collections.unmodifiableSet(
      new HashSet<>(Arrays.asList(
          "getClass", "forName", "getClassLoader", "getContextClassLoader",
          "newInstance", "wait", "notify", "notifyAll")));

  /**
   * Reflection-related property names matched case-insensitively (using {@link Locale#ROOT})
   * that are blocked on non-map targets and on POJO property lookups when the JEXL allowlist
   * sandbox is enabled.
   */
  private static final Set<String> BLOCKED_LOWERCASE_PROPERTIES = Collections.unmodifiableSet(
      new HashSet<>(Arrays.asList(
          "class", "classloader", "contextclassloader", "declaringclass")));

  /**
   * Exact-case reflection-related property names blocked on non-map targets and on POJO property
   * lookups. Kept case-sensitive so legitimate properties like {@code map.type} continue to work.
   */
  private static final Set<String> BLOCKED_EXACT_PROPERTIES = Collections.unmodifiableSet(
      Collections.singleton("TYPE"));

  /**
   * Options applied to every script compiled by this class, scoped to the thread that
   * set them through {@link #initialize(DirectiveContext)}. Defaults to allowlist disabled.
   */
  private static final ThreadLocal<CompileOptions> COMPILE_OPTIONS =
    ThreadLocal.withInitial(CompileOptions::getDefaultCompileOptions);

  private final Set<String> variables;
  private final JexlScript script;
  private final boolean allowlistEnabled;

  /**
   * Returns {@code true} if this class has been used to execute JEXL script.
   */
  public static boolean isUsed() {
    return used;
  }

  /**
   * Initializes the {@link CompileOptions} used by all subsequent calls to
   * {@link #compile(String)} and {@link #compile(ELRegistration, String)}.
   *
   * <p>This is expected to be called once, before the directives of a recipe are
   * initialized, so that the JEXL allowlist configuration does not have to be
   * propagated to every individual directive.
   *
   * @param context the directive context holding the JEXL allowlist configuration.
   */
  public static void initialize(DirectiveContext context) {
    COMPILE_OPTIONS.set(CompileOptions.fromContext(context));
  }

  /**
   * Resets the {@link CompileOptions} of the current thread back to the defaults.
   *
   * <p>Should be called once a thread is done executing a recipe, so that the options
   * are not leaked to the next recipe executed on the same (pooled) thread.
   */
  public static void reset() {
    COMPILE_OPTIONS.remove();
  }

  /**
   * Same as calling {@link #compile(ELRegistration, String)} using
   * {@link DefaultFunctions}.
   *
   * @param expression to be compiled.
   * @return a compiled {@link EL} object
   * @throws ELException if failed to compile
   * @throws ELPermissionException if the expression violates the JEXL sandbox permission rules
   */
  public static EL compile(String expression) throws ELException {
    return compile(new DefaultFunctions(), expression);
  }

  /**
   * Compiles the expression and returns a executable expression.
   *
   * <p>The expression is compiled using the {@link CompileOptions} set through
   * {@link #initialize(DirectiveContext)}.
   *
   * @param registration to be registered with the JEXL context.
   * @param expression   to be compiled.
   * @return a compiled {@link EL} object
   * @throws ELException if failed to compile
   * @throws ELPermissionException if the expression violates the JEXL sandbox permission rules
   */
  public static EL compile(final ELRegistration registration, final String expression)
      throws ELException {
    used = true;
    CompileOptions options = COMPILE_OPTIONS.get();
    boolean allowlistEnabled = options.isAllowlistEnabled();
    JexlEngine engine = createJexlBuilder(options.getJexlAllowlist(), allowlistEnabled)
      .namespaces(registration.functions())
      .silent(false)
      .cache(1024)
      .strict(true)
      .logger(NULL_LOGGER)
      .create();

    try {
      JexlScript script = engine.createScript(expression);
      Set<String> variables = extractVariables(script);
      return new EL(script, variables, allowlistEnabled);
    } catch (Exception e) {
      throw handleException(e, expression, allowlistEnabled);
    }
  }

  /**
   * Extracts variables from the script.
   *
   * @param script the script
   * @return the variables
   */
  private static Set<String> extractVariables(final JexlScript script) {
    return script.getVariables().stream()
        .map(vars -> String.join(".", vars))
        .collect(Collectors.toSet());
  }

  private static ELException handleException(
      Exception e, String expression, boolean allowlistEnabled) {
    if (e instanceof JexlException) {
      return handleJexlException((JexlException) e, expression, allowlistEnabled);
    }

    if (e instanceof NumberFormatException) {
      return new ELException("Type mismatch. Change type of constant "
          + "or convert to right data type using conversion functions available. Reason : "
          + e.getMessage(), e);
    }

    return e.getCause() != null
        ? new ELException(e.getCause().getMessage(), e)
        : new ELException(e);
  }

  /**
   * Translates a {@link JexlException} into an {@link ELException}, or throws an
   * {@link ELPermissionException} if the exception represents a JEXL sandbox permission violation.
   *
   * @param e                the JEXL exception to handle
   * @param expression       the source expression being evaluated
   * @param allowlistEnabled whether the JEXL allowlist sandbox is enabled
   * @return an {@link ELException} describing the evaluation error
   * @throws ELPermissionException if the exception is caused by a JEXL sandbox permission violation
   */
  private static ELException handleJexlException(
      JexlException e, String expression, boolean allowlistEnabled) {
    checkJexlPermissionViolation(e, expression, allowlistEnabled);
    return new ELException(
        String.format("%s Make sure the JEXL transformation is valid.",
            formatBaseErrorMessage(e, expression)),
        e);
  }

  /**
   * Throws an {@link ELPermissionException} if the given {@link JexlException} represents a JEXL
   * sandbox permission violation while the allowlist is enabled.
   *
   * @param e                the JEXL exception to inspect
   * @param expression       the source expression being evaluated
   * @param allowlistEnabled whether the JEXL allowlist sandbox is enabled
   * @throws ELPermissionException if the exception is caused by a JEXL sandbox permission violation
   */
  public static void checkJexlPermissionViolation(
      JexlException e, String expression, boolean allowlistEnabled) {
    if (isJexlPermissionViolation(e, allowlistEnabled)) {
      String blockedErrorDetail = getBlockedDetail(e).map(detail -> " " + detail).orElse("");
      throw new ELPermissionException(
          String.format(
              "%s%s Make sure the JEXL transformation is valid and uses only allowlisted classes, "
                  + "methods, and properties.",
              formatBaseErrorMessage(e, expression),
              blockedErrorDetail),
          e);
    }
  }

  private static Optional<String> getBlockedDetail(JexlException e) {
    if (e.getCause() != null) {
      return Optional.empty();
    }
    if (e instanceof JexlException.Method) {
      String method = ((JexlException.Method) e).getMethod();
      return Strings.isNullOrEmpty(method)
          ? Optional.empty()
          : Optional.of(String.format("Method or class '%s' is not allowlisted.", method));
    }
    if (e instanceof JexlException.Property) {
      String property = ((JexlException.Property) e).getProperty();
      return Strings.isNullOrEmpty(property)
          ? Optional.empty()
          : Optional.of(String.format("Property '%s' is not allowlisted.", property));
    }
    return Optional.empty();
  }

  private static String formatBaseErrorMessage(JexlException e, String expression) {
    JexlInfo info = e.getInfo();
    Object detail = (info == null || info.getDetail() == null) ? expression : info.getDetail();
    int line = info == null ? 0 : info.getLine();
    int column = info == null ? 0 : info.getColumn();
    return String.format(
        "Error encountered while evaluating '%s', at line '%d' and column '%d'.",
        detail, line, column);
  }

  private static boolean isJexlPermissionViolation(JexlException e, boolean allowlistEnabled) {
    return allowlistEnabled
        && (e instanceof JexlException.Method || e instanceof JexlException.Property);
  }

  /**
   * Creates a {@link JexlBuilder} configured with the JEXL allowlist sandbox and hardened
   * uberspect when allowlisting is enabled.
   *
   * @param allowlist        the allowlist rules
   * @param allowlistEnabled whether the JEXL allowlist sandbox is enabled
   * @return a configured {@link JexlBuilder}
   */
  public static JexlBuilder createJexlBuilder(
      @Nullable List<JexlAllowlist> allowlist, boolean allowlistEnabled) {
    JexlBuilder builder = new JexlBuilder();
    if (allowlistEnabled) {
      JexlSandbox sandbox = createSandbox(allowlist, true);
      builder.uberspect(new SandboxedJexlUberspect(BASE_UBERSPECT, sandbox));
    }
    return builder;
  }

  /**
   * Creates a JEXL sandbox.
   *
   * @param allowlist       the allowlist
   * @return the sandbox
   */
  public static JexlSandbox createSandbox(
      @Nullable List<JexlAllowlist> allowlist, boolean allowlistEnabled) {
    if (!allowlistEnabled) {
      return null;
    }

    JexlSandbox sandbox = new JexlSandbox(false);
    if (allowlist != null && !allowlist.isEmpty()) {
      allowlist.forEach(rule -> applyAllowlistRule(sandbox, rule));
    }

    return sandbox;
  }

  /**
   * Applies an allowlist rule to the sandbox.
   *
   * @param sandbox the sandbox
   * @param rule    the rule
   */
  private static void applyAllowlistRule(JexlSandbox sandbox, JexlAllowlist rule) {
    String className = rule.getClassName();
    if (DISALLOWED_SANDBOX_CLASSES.contains(className)) {
      return;
    }

    boolean allowAllProperties = rule.allowAllProperties();
    boolean blockAllProperties = rule.blockAllProperties();
    boolean allowAllMethods = rule.allowAllMethods();
    boolean blockAllMethods = rule.blockAllMethods();

    List<String> filteredMethods = Collections.emptyList();
    if (!allowAllMethods && !blockAllMethods) {
      filteredMethods = rule.getMethods().stream()
          .filter(method -> !BLOCKED_METHODS.contains(method))
          .collect(Collectors.toList());
      if (filteredMethods.isEmpty()) {
        blockAllMethods = true;
      }
    }

    List<String> filteredProperties = Collections.emptyList();
    if (!allowAllProperties && !blockAllProperties) {
      filteredProperties = rule.getProperties().stream()
          .filter(property -> !isBlockedPropertyName(property))
          .collect(Collectors.toList());
      if (filteredProperties.isEmpty()) {
        blockAllProperties = true;
      }
    }

    // For properties: allowlist (true) when allowAllProperties or explicit list;
    // blocklist (false) with an empty set blocks all properties when blockAllProperties.
    boolean propertyWhite = !blockAllProperties;
    // For methods: blocklist (false) when allowAllMethods (populated with BLOCKED_METHODS)
    // or blockAllMethods (empty set blocks all methods); allowlist (true) for an explicit list.
    boolean methodWhite = !allowAllMethods && !blockAllMethods;

    JexlSandbox.Permissions permissions = sandbox.permissions(
        className,
        propertyWhite,
        propertyWhite,
        methodWhite);

    if (allowAllMethods) {
      BLOCKED_METHODS.forEach(permissions::execute);
    } else if (!blockAllMethods) {
      filteredMethods.forEach(permissions::execute);
    }

    if (!allowAllProperties && !blockAllProperties) {
      filteredProperties.forEach(property -> {
        permissions.read(property);
        permissions.write(property);
      });
    }
  }

  private static boolean isBlockedPropertyName(@Nullable String property) {
    if (property == null) {
      return false;
    }
    return BLOCKED_EXACT_PROPERTIES.contains(property)
        || BLOCKED_LOWERCASE_PROPERTIES.contains(property.toLowerCase(Locale.ROOT));
  }

  private EL(JexlScript script, Set<String> variables, boolean allowlistEnabled) {
    this.script = script;
    this.variables = Collections.unmodifiableSet(variables);
    this.allowlistEnabled = allowlistEnabled;
  }

  public Set<String> variables() {
    return variables;
  }

  public String getScriptParsedText() {
    return script.getParsedText();
  }

  /**
   * Executes the compiled JEXL script against the given {@link ELContext}.
   *
   * @param context the execution context containing variable bindings
   * @return the {@link ELResult} holding the evaluated value
   * @throws ELException         if an error occurs while evaluating the expression
   * @throws ELPermissionException if the expression violates JEXL sandbox permissions
   */
  public ELResult execute(ELContext context) throws ELException {
    try {
      // Null the missing fields
      for (String variable : variables) {
        if (!context.has(variable)) {
          context.add(variable, null);
        }
      }
      Object value = script.execute(context);
      return new ELResult(value);
    } catch (Exception e) {
      throw handleException(e, script.getSourceText(), allowlistEnabled);
    }
  }

  /**
   * @return List of registered functions.
   */
  public static final class DefaultFunctions implements ELRegistration {
    @Override
    public Map<String, Object> functions() {
      Map<String, Object> functions = new HashMap<>();
      functions.put(null, Global.class);
      functions.put("datetime", DateAndTime.class);
      functions.put("date", Dates.class);
      functions.put("json", JsonFunctions.class);
      functions.put("math", Math.class);
      functions.put("decimal", DecimalTransform.class);
      functions.put("arithmetic", ArithmeticOperations.class);
      functions.put("string", StringUtils.class);
      functions.put("strings", Strings.class);
      functions.put("escape", StringEscapeUtils.class);
      functions.put("bytes", Bytes.class);
      functions.put("arrays", Arrays.class);
      functions.put("dq", DataQuality.class);
      functions.put("ddl", DDL.class);
      functions.put("geo", GeoFences.class);
      functions.put("number", NumberFunctions.class);
      functions.put("logical", Logical.class);
      return functions;
    }

  }

  private static final class NullLogger implements Log {
    @Override
    public void debug(Object o) {

    }

    @Override
    public void debug(Object o, Throwable throwable) {

    }

    @Override
    public void error(Object o) {

    }

    @Override
    public void error(Object o, Throwable throwable) {

    }

    @Override
    public void fatal(Object o) {

    }

    @Override
    public void fatal(Object o, Throwable throwable) {

    }

    @Override
    public void info(Object o) {

    }

    @Override
    public void info(Object o, Throwable throwable) {

    }

    @Override
    public boolean isDebugEnabled() {
      return false;
    }

    @Override
    public boolean isErrorEnabled() {
      return false;
    }

    @Override
    public boolean isFatalEnabled() {
      return false;
    }

    @Override
    public boolean isInfoEnabled() {
      return false;
    }

    @Override
    public boolean isTraceEnabled() {
      return false;
    }

    @Override
    public boolean isWarnEnabled() {
      return false;
    }

    @Override
    public void trace(Object o) {

    }

    @Override
    public void trace(Object o, Throwable throwable) {

    }

    @Override
    public void warn(Object o) {

    }

    @Override
    public void warn(Object o, Throwable throwable) {

    }
  }

  /**
   * Hardened {@link JexlUberspect} wrapper that enforces the {@link JexlSandbox} directly (avoiding
   * JEXL 3.1 {@code SandboxUberspect} index stringification), permits safe numeric indexing on
   * non-reflection arrays, blocks {@code Object.getClass()}, reflection-related property access (such
   * as {@code .class}, {@code .Class}, and {@code .TYPE}), {@link Class} reflection methods on
   * allowlisted classes and registered function namespaces, and getters/fields/methods returning
   * {@link Class}, {@link ClassLoader}, or reflection/invoke handles.
   */
  private static final class SandboxedJexlUberspect implements JexlUberspect {
    private static final List<PropertyResolver> MAP_ONLY_RESOLVER =
        Collections.singletonList(JexlResolver.MAP);
    private static final List<PropertyResolver> LIST_ONLY_RESOLVER =
        Collections.singletonList(JexlResolver.LIST);
    private static final String NULL_PROPERTY = "<null>";
    private static final Method[] CLASS_PUBLIC_METHODS = Class.class.getMethods();
    private static final ClassValue<List<Method>> STATIC_METHODS_CACHE =
        new ClassValue<List<Method>>() {
          @Override
          protected List<Method> computeValue(Class<?> type) {
            List<Method> methods = new ArrayList<>();
            for (Method m : type.getMethods()) {
              if (Modifier.isStatic(m.getModifiers())
                  && m.getDeclaringClass() != Class.class
                  && m.getDeclaringClass() != Object.class) {
                methods.add(m);
              }
            }
            return Collections.unmodifiableList(methods);
          }
        };
    private static final ClassValue<PropertySafetyMetadata> PROPERTY_SAFETY_CACHE =
        new ClassValue<PropertySafetyMetadata>() {
          @Override
          protected PropertySafetyMetadata computeValue(Class<?> type) {
            return computePropertySafetyMetadata(type);
          }
        };

    private final JexlUberspect delegate;
    private final JexlSandbox sandbox;

    private SandboxedJexlUberspect(JexlUberspect delegate, JexlSandbox sandbox) {
      this.delegate = delegate;
      this.sandbox = sandbox.copy();
    }

    @Override
    public void setClassLoader(ClassLoader loader) {
      delegate.setClassLoader(loader);
    }

    @Override
    public int getVersion() {
      return delegate.getVersion();
    }

    @Override
    public JexlMethod getConstructor(Object ctorHandle, Object... args) {
      String className;
      if (ctorHandle instanceof Class<?>) {
        className = ((Class<?>) ctorHandle).getName();
      } else if (ctorHandle != null) {
        className = ctorHandle.toString();
      } else {
        return null;
      }
      if (DISALLOWED_SANDBOX_CLASSES.contains(className)
          || sandbox.execute(className, "") == null) {
        return null;
      }
      JexlMethod ctor = delegate.getConstructor(className, args);
      if (ctor != null && isDisallowedReturnType(ctor.getReturnType())) {
        return null;
      }
      return ctor;
    }

    @Override
    public JexlMethod getMethod(Object obj, String method, Object... args) {
      if (obj == null || method == null || obj instanceof ClassLoader || BLOCKED_METHODS.contains(method)) {
        return null;
      }
      int argCount = args == null ? 0 : args.length;
      if (obj instanceof Class<?>
          && (!hasPublicStaticMethod((Class<?>) obj, method, argCount)
              || hasPublicClassMethod(method, argCount))) {
        return null;
      }
      Class<?> targetType = obj instanceof Class<?> ? (Class<?>) obj : obj.getClass();
      String className = targetType.getName();
      if (DISALLOWED_SANDBOX_CLASSES.contains(className) || isDisallowedReturnType(targetType)) {
        return null;
      }
      String actual = sandbox.execute(className, method);
      if (actual == null || BLOCKED_METHODS.contains(actual)) {
        return null;
      }
      JexlMethod jexlMethod = delegate.getMethod(obj, actual, args);
      if (jexlMethod != null && isDisallowedReturnType(jexlMethod.getReturnType())) {
        return null;
      }
      return jexlMethod;
    }

    @Override
    public List<PropertyResolver> getResolvers(JexlOperator op, Object obj) {
      return delegate.getResolvers(op, obj);
    }

    @Override
    public JexlPropertyGet getPropertyGet(Object obj, Object identifier) {
      return getPropertyGet(null, obj, identifier);
    }

    @Override
    public JexlPropertyGet getPropertyGet(List<PropertyResolver> resolvers, Object obj, Object identifier) {
      if (obj == null || obj instanceof Class<?> || obj instanceof ClassLoader
          || isDisallowedReturnType(obj.getClass())) {
        return null;
      }
      if (obj.getClass().isArray()) {
        return isSafeArrayIndexAccess(identifier, resolvers)
            ? delegate.getPropertyGet(LIST_ONLY_RESOLVER, obj, identifier)
            : null;
      }
      if (identifier == null) {
        if (isMapKeyAccess(resolvers, obj)
            && sandbox.read(obj.getClass().getName(), NULL_PROPERTY) != null) {
          return delegate.getPropertyGet(MAP_ONLY_RESOLVER, obj, null);
        }
        return null;
      }
      String property = identifier.toString();
      if (isBlockedPropertyName(property)) {
        if (isMapKeyAccess(resolvers, obj)
            && sandbox.read(obj.getClass().getName(), property) != null) {
          return delegate.getPropertyGet(MAP_ONLY_RESOLVER, obj, identifier);
        }
        return null;
      }
      String actual = sandbox.read(obj.getClass().getName(), property);
      if (actual == null || isBlockedPropertyName(actual)) {
        return null;
      }
      Object resolvedIdentifier = actual.equals(property) ? identifier : actual;
      if (isMapKeyAccess(resolvers, obj)) {
        return delegate.getPropertyGet(MAP_ONLY_RESOLVER, obj, resolvedIdentifier);
      }
      if (PROPERTY_SAFETY_CACHE.get(obj.getClass()).isDisallowedGet(actual)) {
        return null;
      }
      return delegate.getPropertyGet(resolvers, obj, resolvedIdentifier);
    }

    @Override
    public JexlPropertySet getPropertySet(Object obj, Object identifier, Object arg) {
      return getPropertySet(null, obj, identifier, arg);
    }

    @Override
    public JexlPropertySet getPropertySet(
        List<PropertyResolver> resolvers, Object obj, Object identifier, Object arg) {
      if (obj == null || obj instanceof Class<?> || obj instanceof ClassLoader
          || isDisallowedReturnType(obj.getClass()) || isDisallowedValue(arg)) {
        return null;
      }
      if (obj.getClass().isArray()) {
        return isSafeArrayIndexAccess(identifier, resolvers)
            ? delegate.getPropertySet(LIST_ONLY_RESOLVER, obj, identifier, arg)
            : null;
      }
      if (identifier == null) {
        if (isMapKeyAccess(resolvers, obj)
            && sandbox.write(obj.getClass().getName(), NULL_PROPERTY) != null) {
          return delegate.getPropertySet(MAP_ONLY_RESOLVER, obj, null, arg);
        }
        return null;
      }
      String property = identifier.toString();
      if (isBlockedPropertyName(property)) {
        if (isMapKeyAccess(resolvers, obj)
            && sandbox.write(obj.getClass().getName(), property) != null) {
          return delegate.getPropertySet(MAP_ONLY_RESOLVER, obj, identifier, arg);
        }
        return null;
      }
      String actual = sandbox.write(obj.getClass().getName(), property);
      if (actual == null || isBlockedPropertyName(actual)) {
        return null;
      }
      Object resolvedIdentifier = actual.equals(property) ? identifier : actual;
      if (isMapKeyAccess(resolvers, obj)) {
        return delegate.getPropertySet(MAP_ONLY_RESOLVER, obj, resolvedIdentifier, arg);
      }
      if (PROPERTY_SAFETY_CACHE.get(obj.getClass()).isDisallowedSet(actual)) {
        return null;
      }
      return delegate.getPropertySet(resolvers, obj, resolvedIdentifier, arg);
    }

    @Override
    public Iterator<?> getIterator(Object obj) {
      if (obj == null || obj instanceof Class<?> || obj instanceof ClassLoader
          || isDisallowedReturnType(obj.getClass())) {
        return null;
      }
      if (!(obj instanceof Iterator<?>
          || obj instanceof Map<?, ?>
          || obj instanceof Enumeration<?>
          || obj instanceof Iterable<?>
          || obj.getClass().isArray())
          && sandbox.execute(obj.getClass().getName(), "iterator") == null) {
        return null;
      }
      return delegate.getIterator(obj);
    }

    @Override
    public JexlArithmetic.Uberspect getArithmetic(JexlArithmetic arithmetic) {
      return delegate.getArithmetic(arithmetic);
    }

    private static boolean isSafeArrayIndexAccess(
        @Nullable Object identifier, @Nullable List<PropertyResolver> resolvers) {
      return identifier instanceof Number
          && (resolvers == null || resolvers.contains(JexlResolver.LIST));
    }

    private static boolean isMapKeyAccess(@Nullable List<PropertyResolver> resolvers, Object obj) {
      return obj instanceof Map<?, ?>
          && (resolvers == null
              || (!resolvers.isEmpty() && resolvers.get(0) == JexlResolver.MAP));
    }

    private static boolean isDisallowedValue(@Nullable Object value) {
      return value != null && isDisallowedReturnType(value.getClass());
    }

    private static boolean isDisallowedReturnType(@Nullable Class<?> returnType) {
      if (returnType == null) {
        return false;
      }
      Class<?> baseType = returnType;
      while (baseType.isArray()) {
        baseType = baseType.getComponentType();
      }
      if (Class.class.isAssignableFrom(baseType)
          || ClassLoader.class.isAssignableFrom(baseType)
          || Member.class.isAssignableFrom(baseType)
          || AccessibleObject.class.isAssignableFrom(baseType)) {
        return true;
      }
      String name = baseType.getName();
      return name.startsWith("java.lang.reflect.") || name.startsWith("java.lang.invoke.");
    }

    private static boolean hasPublicStaticMethod(Class<?> clazz, String methodName, int argCount) {
      if (clazz == null || clazz == Class.class || clazz == Object.class) {
        return false;
      }
      for (Method m : STATIC_METHODS_CACHE.get(clazz)) {
        if (m.getName().equals(methodName) && matchesArgCount(m, argCount)) {
          return true;
        }
      }
      return false;
    }

    private static boolean hasPublicClassMethod(String methodName, int argCount) {
      for (Method m : CLASS_PUBLIC_METHODS) {
        if (m.getName().equals(methodName) && matchesArgCount(m, argCount)) {
          return true;
        }
      }
      return false;
    }

    private static boolean matchesArgCount(Method method, int argCount) {
      return method.isVarArgs()
          ? argCount >= method.getParameterCount() - 1
          : method.getParameterCount() == argCount;
    }

    private static PropertySafetyMetadata computePropertySafetyMetadata(Class<?> type) {
      Set<String> disallowedGet = new HashSet<>();
      Set<String> disallowedSet = new HashSet<>();
      boolean hasDisallowedDuckGet = false;
      boolean hasDisallowedDuckSet = false;

      for (Method m : type.getMethods()) {
        String name = m.getName();
        int paramCount = m.getParameterCount();
        if (name.startsWith("get") && name.length() > 3 && paramCount <= 1
            && isDisallowedReturnType(m.getReturnType())) {
          addCapitalizationVariants(disallowedGet, name.substring(3));
        } else if ("get".equals(name) && paramCount == 1
            && isDisallowedReturnType(m.getReturnType())) {
          hasDisallowedDuckGet = true;
        } else if (name.startsWith("set") && name.length() > 3
            && (paramCount == 1 || paramCount == 2)) {
          Class<?> valueType = m.getParameterTypes()[paramCount - 1];
          if (isDisallowedReturnType(valueType)) {
            addCapitalizationVariants(disallowedSet, name.substring(3));
          }
        } else if ("set".equals(name) && paramCount == 2
            && isDisallowedReturnType(m.getParameterTypes()[1])) {
          hasDisallowedDuckSet = true;
        }
      }

      for (Field f : type.getFields()) {
        if (isDisallowedReturnType(f.getType())) {
          disallowedGet.add(f.getName());
          disallowedSet.add(f.getName());
        }
      }

      return new PropertySafetyMetadata(
          Collections.unmodifiableSet(disallowedGet),
          Collections.unmodifiableSet(disallowedSet),
          hasDisallowedDuckGet,
          hasDisallowedDuckSet);
    }

    private static void addCapitalizationVariants(Set<String> target, String suffix) {
      char first = suffix.charAt(0);
      String rest = suffix.substring(1);
      target.add(Character.toLowerCase(first) + rest);
      target.add(Character.toUpperCase(first) + rest);
    }

    private static final class PropertySafetyMetadata {
      private final Set<String> disallowedGetProperties;
      private final Set<String> disallowedSetProperties;
      private final boolean hasDisallowedDuckGet;
      private final boolean hasDisallowedDuckSet;

      private PropertySafetyMetadata(
          Set<String> disallowedGetProperties,
          Set<String> disallowedSetProperties,
          boolean hasDisallowedDuckGet,
          boolean hasDisallowedDuckSet) {
        this.disallowedGetProperties = disallowedGetProperties;
        this.disallowedSetProperties = disallowedSetProperties;
        this.hasDisallowedDuckGet = hasDisallowedDuckGet;
        this.hasDisallowedDuckSet = hasDisallowedDuckSet;
      }

      private boolean isDisallowedGet(String property) {
        return hasDisallowedDuckGet || disallowedGetProperties.contains(property);
      }

      private boolean isDisallowedSet(String property) {
        return hasDisallowedDuckSet || disallowedSetProperties.contains(property);
      }
    }
  }
}
