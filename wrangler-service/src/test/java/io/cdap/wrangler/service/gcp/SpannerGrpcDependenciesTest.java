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

package io.cdap.wrangler.service.gcp;

import com.google.cloud.NoCredentials;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.SpannerOptions;
import com.google.protobuf.Empty;
import io.grpc.LoadBalancerRegistry;
import io.grpc.ManagedChannelProvider;
import io.grpc.protobuf.lite.ProtoLiteUtils;
import io.grpc.util.GracefulSwitchLoadBalancer;
import io.perfmark.PerfMark;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.Set;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;

/**
 * Verifies that the packaged wrangler-service bundle embeds the gRPC, PerfMark, and OpenTelemetry GCP
 * resource jars required by Cloud Spanner in {@code lib/} (without {@code protobuf-javalite}) and
 * initializes Spanner cleanly.
 */
public class SpannerGrpcDependenciesTest {

  @Test
  public void testBundledJarContainsRequiredGrpcLibsAndExcludesProtobufJavaLite() throws IOException {
    String jarPath = System.getProperty("wrangler.service.jar");
    Assert.assertNotNull("Expected system property wrangler.service.jar to be set by surefire", jarPath);
    File bundleJar = new File(jarPath);
    Assert.assertTrue("Expected built bundle jar to exist at " + bundleJar.getAbsolutePath(), bundleJar.isFile());

    Set<String> libJars = new HashSet<>();
    try (JarFile jarFile = new JarFile(bundleJar)) {
      Enumeration<JarEntry> entries = jarFile.entries();
      while (entries.hasMoreElements()) {
        String name = entries.nextElement().getName();
        if (name.startsWith("lib/") && name.endsWith(".jar")) {
          libJars.add(name.substring("lib/".length()));
        }
      }
    }

    Assert.assertTrue("Expected lib/perfmark-api-*.jar in " + bundleJar.getName(),
                      hasJarWithPrefix(libJars, "perfmark-api-"));
    Assert.assertTrue("Expected lib/grpc-protobuf-lite-*.jar in " + bundleJar.getName(),
                      hasJarWithPrefix(libJars, "grpc-protobuf-lite-"));
    Assert.assertTrue("Expected lib/grpc-util-*.jar in " + bundleJar.getName(),
                      hasJarWithPrefix(libJars, "grpc-util-"));
    Assert.assertTrue("Expected lib/detector-resources-support-*.jar in " + bundleJar.getName(),
                      hasJarWithPrefix(libJars, "detector-resources-support-"));
    Assert.assertTrue("Expected lib/shared-resourcemapping-*.jar in " + bundleJar.getName(),
                      hasJarWithPrefix(libJars, "shared-resourcemapping-"));
    Assert.assertTrue("Expected lib/protobuf-java-*.jar in " + bundleJar.getName(),
                      hasJarWithPrefix(libJars, "protobuf-java-"));
    Assert.assertFalse("Expected lib/protobuf-javalite-*.jar to be excluded from " + bundleJar.getName(),
                       hasJarWithPrefix(libJars, "protobuf-javalite-"));
  }

  @Test
  public void testPerfMarkProtoLiteAndGrpcUtilAvailable() {
    Assert.assertNotNull(PerfMark.createTag("wrangler-spanner-test"));
    Assert.assertNotNull(ProtoLiteUtils.marshaller(Empty.getDefaultInstance()));
    Assert.assertNotNull(ManagedChannelProvider.provider());
    Assert.assertNotNull(GracefulSwitchLoadBalancer.class);
    Assert.assertNotNull(LoadBalancerRegistry.getDefaultRegistry().getProvider("round_robin"));
  }

  @Test
  public void testSpannerServiceInitialization() {
    SpannerOptions options = SpannerOptions.newBuilder()
      .setProjectId("test-project")
      .setCredentials(NoCredentials.getInstance())
      .setBuiltInMetricsEnabled(false)
      .build();
    try (Spanner spanner = options.getService()) {
      Assert.assertNotNull(spanner);
    }
  }

  private static boolean hasJarWithPrefix(Set<String> libJars, String prefix) {
    for (String jar : libJars) {
      if (jar.startsWith(prefix)) {
        return true;
      }
    }
    return false;
  }
}
