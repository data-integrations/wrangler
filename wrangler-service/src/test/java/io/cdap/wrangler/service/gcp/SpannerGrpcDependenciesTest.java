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
import io.grpc.ManagedChannelProvider;
import io.grpc.protobuf.lite.ProtoLiteUtils;
import io.perfmark.PerfMark;
import org.junit.Assert;
import org.junit.Test;

/**
 * Verifies compile-scoped gRPC and PerfMark dependencies required by Cloud Spanner in wrangler-service.
 */
public class SpannerGrpcDependenciesTest {

  @Test
  public void testPerfMarkAndProtoLiteAvailable() {
    Assert.assertNotNull(PerfMark.createTag("wrangler-spanner-test"));
    Assert.assertNotNull(ProtoLiteUtils.marshaller(Empty.getDefaultInstance()));
    Assert.assertNotNull(ManagedChannelProvider.provider());
  }

  @Test
  public void testSpannerServiceInitialization() {
    SpannerOptions options = SpannerOptions.newBuilder()
      .setProjectId("test-project")
      .setCredentials(NoCredentials.getInstance())
      .build();
    try (Spanner spanner = options.getService()) {
      Assert.assertNotNull(spanner);
    }
  }
}
