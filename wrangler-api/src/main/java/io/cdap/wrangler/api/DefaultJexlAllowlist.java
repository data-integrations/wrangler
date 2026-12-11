/*
 * Copyright © 2026 Cask Data, Inc.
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

package io.cdap.wrangler.api;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Defines the set of classes allowed in the JEXL Sandbox by default.
 */
public final class DefaultJexlAllowlist {

  private static final List<String> DEFAULT_CLASSES = Arrays.asList(
      // Data types
      "java.lang.Boolean", "java.lang.Byte", "java.lang.Character", "java.lang.Double", "java.lang.Float",
      "java.lang.Integer", "java.lang.Long", "java.lang.Short",

      // Strings
      "java.lang.String", "java.lang.StringBuilder", "java.util.StringJoiner",

      // Math
      "java.lang.Math", "java.math.BigDecimal", "java.math.BigInteger",

      // Time
      "java.time.ZonedDateTime", "java.time.LocalDate", "java.time.LocalDateTime", "java.time.LocalTime",
      "java.time.Instant", "java.time.Duration", "java.time.format.DateTimeFormatter",

      // Utilities
      "java.util.Arrays", "java.util.Collections", "java.util.UUID",

      // Array and map column values, and JEXL map literals
      "java.util.ArrayList", "java.util.HashMap", "java.util.LinkedHashMap",

      // Commonly used default registered functions in EL
      "io.cdap.functions.Global", "io.cdap.functions.DateAndTime", "io.cdap.functions.Dates",
      "io.cdap.functions.JsonFunctions", "io.cdap.wrangler.utils.DecimalTransform",
      "io.cdap.wrangler.utils.ArithmeticOperations", "org.apache.commons.lang.StringUtils",
      "com.google.common.base.Strings", "org.apache.commons.lang3.StringEscapeUtils",
      "io.cdap.functions.DataQuality", "io.cdap.functions.DDL", "io.cdap.functions.GeoFences",
      "io.cdap.functions.Logical", "io.cdap.functions.NumberFunctions");

  private static final List<JexlAllowlist> RESTRICTED_RULES = Arrays.asList(
      // The bytes: EL namespace, limited to conversion and array helpers.
      new JexlAllowlist("io.cdap.cdap.api.common.Bytes",
          Arrays.asList("toString", "toBytes", "toInt", "toLong", "toShort", "toFloat", "toDouble", "toBoolean",
              "toBigDecimal", "toUUID", "toHexString", "fromHexString", "toStringBinary", "add", "concat", "head",
              "tail", "padHead", "padTail", "split", "hashCode", "hashBytes"),
          Collections.emptyList()),
      // 'this' in EL expressions: read-only access to the current row.
      new JexlAllowlist("io.cdap.wrangler.api.Row",
          Arrays.asList("getValue", "getColumn", "find", "length", "width"), Collections.emptyList()),
      // 'ctx' in EL expressions: the stage environment and name.
      new JexlAllowlist("io.cdap.wrangler.expression.ELContext$Context",
          Collections.emptyList(), Arrays.asList("environment", "name")));

  private static final List<JexlAllowlist> ALLOWLIST = Collections.unmodifiableList(
      Stream.concat(
          DEFAULT_CLASSES.stream()
              .map(className -> {
                return new JexlAllowlist(
                    className,
                    Collections.singletonList(JexlAllowlist.INCLUDE_ALL_WILDCARD),
                    Collections.singletonList(JexlAllowlist.INCLUDE_ALL_WILDCARD));
              }),
          RESTRICTED_RULES.stream())
          .collect(Collectors.toList()));

  private DefaultJexlAllowlist() {
  }

  /**
   * @return the list of default allowed classes.
   */
  public static List<JexlAllowlist> get() {
    return ALLOWLIST;
  }
}
