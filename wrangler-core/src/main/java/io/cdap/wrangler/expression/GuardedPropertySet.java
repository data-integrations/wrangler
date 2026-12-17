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
import org.apache.commons.jexl3.introspection.JexlPropertySet;

import java.util.function.Predicate;

/**
 * {@link JexlPropertySet} wrapper that re-checks assigned values during cached {@code tryInvoke}
 * calls and returns {@link JexlEngine#TRY_FAILED} for disallowed values.
 */
public final class GuardedPropertySet implements JexlPropertySet {

  private final JexlPropertySet delegate;
  private final Predicate<Object> disallowedValuePredicate;

  /**
   * Creates a guarded wrapper around a cacheable {@link JexlPropertySet}.
   *
   * @param delegate                 the underlying property setter executor
   * @param disallowedValuePredicate predicate returning {@code true} when a value must be rejected
   */
  public GuardedPropertySet(JexlPropertySet delegate, Predicate<Object> disallowedValuePredicate) {
    this.delegate = delegate;
    this.disallowedValuePredicate = disallowedValuePredicate;
  }

  @Override
  public Object invoke(Object obj, Object arg) throws Exception {
    return delegate.invoke(obj, arg);
  }

  @Override
  public Object tryInvoke(Object obj, Object key, Object value) {
    if (disallowedValuePredicate.test(value)) {
      return JexlEngine.TRY_FAILED;
    }
    return delegate.tryInvoke(obj, key, value);
  }

  @Override
  public boolean tryFailed(Object rval) {
    return rval == JexlEngine.TRY_FAILED || delegate.tryFailed(rval);
  }

  @Override
  public boolean isCacheable() {
    return delegate.isCacheable();
  }
}
