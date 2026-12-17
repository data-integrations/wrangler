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

import org.apache.commons.jexl3.JexlEngine;
import org.apache.commons.jexl3.introspection.JexlMethod;

import java.util.function.Predicate;

/**
 * {@link JexlMethod} wrapper for constructors that re-checks arguments during cached
 * {@code tryInvoke} calls and returns {@link JexlEngine#TRY_FAILED} for disallowed arguments.
 */
public final class GuardedConstructor implements JexlMethod {

  private final JexlMethod delegate;
  private final Predicate<Object[]> disallowedArgsPredicate;

  /**
   * Creates a guarded wrapper around a cacheable constructor {@link JexlMethod}.
   *
   * @param delegate                the underlying constructor executor
   * @param disallowedArgsPredicate predicate returning {@code true} when arguments must be rejected
   */
  public GuardedConstructor(JexlMethod delegate, Predicate<Object[]> disallowedArgsPredicate) {
    this.delegate = delegate;
    this.disallowedArgsPredicate = disallowedArgsPredicate;
  }

  @Override
  public Object invoke(Object obj, Object... params) throws Exception {
    return delegate.invoke(obj, params);
  }

  @Override
  public Object tryInvoke(String name, Object obj, Object... params) {
    if (disallowedArgsPredicate.test(params)) {
      return JexlEngine.TRY_FAILED;
    }
    return delegate.tryInvoke(name, obj, params);
  }

  @Override
  public boolean tryFailed(Object rval) {
    return rval == JexlEngine.TRY_FAILED || delegate.tryFailed(rval);
  }

  @Override
  public boolean isCacheable() {
    return delegate.isCacheable();
  }

  @Override
  public Class<?> getReturnType() {
    return delegate.getReturnType();
  }
}
