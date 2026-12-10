/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.common.requests;

import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.message.IncrementalAlterConfigsRequestData;
import org.apache.kafka.common.message.IncrementalAlterConfigsRequestData.AlterConfigsResource;
import org.apache.kafka.common.message.IncrementalAlterConfigsRequestData.AlterableConfig;
import org.apache.kafka.common.protocol.ApiKeys;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class IncrementalAlterConfigsRequestTest {

    @Test
    public void testToStringOmitsConfigValues() {
        for (short version : ApiKeys.INCREMENTAL_ALTER_CONFIGS.allVersions()) {
            IncrementalAlterConfigsRequestData data = new IncrementalAlterConfigsRequestData();
            AlterConfigsResource resource = new AlterConfigsResource()
                .setResourceType(ConfigResource.Type.BROKER.id())
                .setResourceName("0");
            resource.configs().add(new AlterableConfig()
                .setName("ssl.keystore.password")
                .setConfigOperation(AlterConfigOp.OpType.SET.id())
                .setValue("first-config-value"));
            resource.configs().add(new AlterableConfig()
                .setName("log.cleaner.threads")
                .setConfigOperation(AlterConfigOp.OpType.SET.id())
                .setValue("second-config-value"));
            data.resources().add(resource);
            IncrementalAlterConfigsRequest request = new IncrementalAlterConfigsRequest.Builder(data).build(version);

            String string = request.toString();
            assertTrue(string.contains("ssl.keystore.password"), string);
            assertTrue(string.contains("log.cleaner.threads"), string);
            assertFalse(string.contains("first-config-value"), string);
            assertFalse(string.contains("second-config-value"), string);
            assertTrue(string.contains("REDACTED"), string);

            AlterConfigsResource sent = request.data().resources().find(ConfigResource.Type.BROKER.id(), "0");
            assertEquals("first-config-value", sent.configs().find("ssl.keystore.password", AlterConfigOp.OpType.SET.id()).value());
        }
    }
}
