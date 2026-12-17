/*
 *  Copyright © 2026 Cask Data, Inc.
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

import com.google.common.collect.ImmutableSet;
import org.apache.commons.jexl3.JexlArithmetic;
import org.apache.commons.jexl3.JexlOperator;
import org.apache.commons.jexl3.introspection.JexlMethod;
import org.apache.commons.jexl3.introspection.JexlPropertyGet;
import org.apache.commons.jexl3.introspection.JexlPropertySet;
import org.apache.commons.jexl3.introspection.JexlUberspect;

import java.lang.reflect.AccessibleObject;
import java.lang.reflect.Field;
import java.lang.reflect.Member;
import java.util.Iterator;
import java.util.List;
import javax.annotation.Nullable;

/**
 * Hardened {@link JexlUberspect} wrapper that centrally enforces reflection and classloader
 * restrictions using only public JEXL introspection APIs, failing closed on unrecognized
 * property resolvers.
 */
final class SandboxedJexlUberspect implements JexlUberspect {

  /**
   * Method names that are always blocked when the JEXL allowlist sandbox is enabled, even for
   * wildcard allowlist rules ({@code *}).
   */
  private static final ImmutableSet<String> BLOCKED_METHODS = ImmutableSet.of(
      "getClass", "forName", "getClassLoader", "getContextClassLoader",
      "setContextClassLoader", "setClassLoader", "newInstance", "wait", "notify", "notifyAll");

  private static final Object[] EMPTY_ARGS = new Object[0];
  private static final String[] DUCK_GET_METHODS = {"get"};
  private static final String[] DUCK_SET_METHODS = {"set", "put"};

  private final JexlUberspect baseUberspect;

  SandboxedJexlUberspect(JexlUberspect baseUberspect) {
    this.baseUberspect = baseUberspect;
  }

  @Override
  public void setClassLoader(ClassLoader loader) {
    throw new UnsupportedOperationException(
        "Cannot modify ClassLoader on the shared SandboxedJexlUberspect");
  }

  @Override
  public int getVersion() {
    return baseUberspect.getVersion();
  }

  @Override
  public JexlMethod getConstructor(Object ctorHandle, Object... args) {
    if (ctorHandle == null
        || (ctorHandle instanceof Class<?> && isDisallowedType((Class<?>) ctorHandle))
        || hasDisallowedArgument(args)) {
      return null;
    }
    JexlMethod ctor = baseUberspect.getConstructor(ctorHandle, args);
    return (ctor != null && !isDisallowedType(ctor.getReturnType())) ? ctor : null;
  }

  @Override
  public JexlMethod getMethod(Object obj, String method, Object... args) {
    if (obj == null || method == null || BLOCKED_METHODS.contains(method)
        || hasDisallowedArgument(args)) {
      return null;
    }
    Class<?> targetType = obj instanceof Class<?> ? (Class<?>) obj : obj.getClass();
    if (isDisallowedType(targetType)) {
      return null;
    }
    // On Class<?> targets (including registered function namespaces), block any call that
    // resolves to a java.lang.Class or java.lang.Object method before static methods on the
    // target class. Void.class declares no methods, so it matches only Class/Object methods.
    if (obj instanceof Class<?> && baseUberspect.getMethod(Void.class, method, args) != null) {
      return null;
    }
    JexlMethod jexlMethod = baseUberspect.getMethod(obj, method, args);
    return (jexlMethod != null && !isDisallowedType(jexlMethod.getReturnType()))
        ? jexlMethod : null;
  }

  @Override
  public List<PropertyResolver> getResolvers(JexlOperator op, Object obj) {
    return baseUberspect.getResolvers(op, obj);
  }

  @Override
  public JexlPropertyGet getPropertyGet(Object obj, Object identifier) {
    return getPropertyGet(null, obj, identifier);
  }

  @Override
  public JexlPropertyGet getPropertyGet(
      List<PropertyResolver> resolvers, Object obj, Object identifier) {
    if (isDisallowedPropertyTarget(obj)) {
      return null;
    }
    List<PropertyResolver> active =
        (resolvers != null) ? resolvers : baseUberspect.getResolvers(null, obj);
    if (active == null) {
      return null;
    }
    for (PropertyResolver resolver : active) {
      JexlPropertyGet getter = resolver.getPropertyGet(baseUberspect, obj, identifier);
      if (getter != null) {
        return isAllowedPropertyResolver(resolver, obj, identifier, false, null) ? getter : null;
      }
    }
    return null;
  }

  @Override
  public JexlPropertySet getPropertySet(Object obj, Object identifier, Object arg) {
    return getPropertySet(null, obj, identifier, arg);
  }

  @Override
  public JexlPropertySet getPropertySet(
      List<PropertyResolver> resolvers, Object obj, Object identifier, Object arg) {
    if (isDisallowedPropertyTarget(obj) || (arg != null && isDisallowedType(arg.getClass()))) {
      return null;
    }
    List<PropertyResolver> active =
        (resolvers != null) ? resolvers : baseUberspect.getResolvers(null, obj);
    if (active == null) {
      return null;
    }
    for (PropertyResolver resolver : active) {
      JexlPropertySet setter = resolver.getPropertySet(baseUberspect, obj, identifier, arg);
      if (setter != null) {
        return isAllowedPropertyResolver(resolver, obj, identifier, true, arg) ? setter : null;
      }
    }
    return null;
  }

  @Override
  public Iterator<?> getIterator(Object obj) {
    return isDisallowedPropertyTarget(obj) ? null : baseUberspect.getIterator(obj);
  }

  @Override
  public JexlArithmetic.Uberspect getArithmetic(JexlArithmetic arithmetic) {
    return baseUberspect.getArithmetic(arithmetic);
  }

  private boolean isAllowedPropertyResolver(
      PropertyResolver resolver, Object obj, @Nullable Object identifier,
      boolean isSet, @Nullable Object arg) {
    if (resolver == JexlResolver.MAP || resolver == JexlResolver.LIST) {
      return true;
    }
    if (resolver == JexlResolver.PROPERTY) {
      return isAllowedBeanAccessor(obj, identifier, isSet, arg);
    }
    if (resolver == JexlResolver.DUCK) {
      return isAllowedDuckAccessor(obj, identifier, isSet, arg);
    }
    if (resolver == JexlResolver.FIELD) {
      return isAllowedField(obj, identifier);
    }
    // Fail closed on CONTAINER or any unrecognized PropertyResolver.
    return false;
  }

  private boolean isAllowedBeanAccessor(
      Object obj, @Nullable Object identifier, boolean isSet, @Nullable Object arg) {
    Object[] args = isSet ? new Object[] {arg} : EMPTY_ARGS;
    String matched = findAccessorName(obj, isSet ? "set" : "get", identifier, args);
    if (matched != null) {
      return getMethod(obj, matched, args) != null;
    }
    if (!isSet) {
      String isMatched = findAccessorName(obj, "is", identifier, EMPTY_ARGS);
      if (isMatched != null) {
        JexlMethod method = getMethod(obj, isMatched, EMPTY_ARGS);
        return method != null
            && (method.getReturnType() == Boolean.TYPE || method.getReturnType() == Boolean.class);
      }
    }
    return false;
  }

  @Nullable
  private String findAccessorName(
      Object obj, String prefix, @Nullable Object identifier, Object... args) {
    String prop = castPropertyName(identifier);
    if (prop == null || prop.isEmpty()) {
      return null;
    }
    String upper = prefix + Character.toUpperCase(prop.charAt(0)) + prop.substring(1);
    if (baseUberspect.getMethod(obj, upper, args) != null) {
      return upper;
    }
    String lower = prefix + Character.toLowerCase(prop.charAt(0)) + prop.substring(1);
    return (!lower.equals(upper) && baseUberspect.getMethod(obj, lower, args) != null) ? lower : null;
  }

  private boolean isAllowedDuckAccessor(
      Object obj, @Nullable Object identifier, boolean isSet, @Nullable Object arg) {
    String[] methodNames = isSet ? DUCK_SET_METHODS : DUCK_GET_METHODS;
    String prop = castPropertyName(identifier);
    Object[] keys = (prop != null && prop != identifier)
        ? new Object[] {identifier, prop} : new Object[] {identifier};
    for (Object key : keys) {
      Object[] args = isSet ? new Object[] {key, arg} : new Object[] {key};
      for (String name : methodNames) {
        if (baseUberspect.getMethod(obj, name, args) != null) {
          return getMethod(obj, name, args) != null;
        }
      }
    }
    return false;
  }

  private static boolean isAllowedField(Object obj, @Nullable Object identifier) {
    String prop = castPropertyName(identifier);
    if (prop == null || prop.isEmpty()) {
      return false;
    }
    try {
      Field field = obj.getClass().getField(prop);
      return !isDisallowedType(field.getDeclaringClass())
          && !isDisallowedType(field.getType());
    } catch (NoSuchFieldException e) {
      return false;
    }
  }

  private static boolean isDisallowedPropertyTarget(@Nullable Object obj) {
    return obj == null || obj instanceof Class<?> || isDisallowedType(obj.getClass());
  }

  @Nullable
  private static String castPropertyName(@Nullable Object identifier) {
    return (identifier instanceof CharSequence || identifier instanceof Integer)
        ? identifier.toString() : null;
  }

  private static boolean hasDisallowedArgument(@Nullable Object[] args) {
    if (args == null) {
      return false;
    }
    for (Object arg : args) {
      if (arg != null && isDisallowedType(arg.getClass())) {
        return true;
      }
    }
    return false;
  }

  private static boolean isDisallowedType(@Nullable Class<?> type) {
    if (type == null) {
      return false;
    }
    Class<?> baseType = type;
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
}
