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

import java.util.Arrays;
import java.util.Collections;

import org.apache.kafka.common.message.AlterUserScramCredentialsRequestData;
import org.apache.kafka.common.message.AlterUserScramCredentialsRequestData.ScramCredentialDeletion;
import org.apache.kafka.common.message.AlterUserScramCredentialsRequestData.ScramCredentialUpsertion;
import org.apache.kafka.common.protocol.ApiKeys;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class AlterUserScramCredentialsRequestTest {

    private static final byte[] SALT = new byte[] {11, 22, 33, 44, 55, 66, 77, 88};
    private static final byte[] SALTED_PASSWORD = new byte[] {99, 98, 97, 96, 95, 94, 93, 92};

    @Test
    public void testToStringOmitsSaltAndSaltedPassword() {
        for (short version : ApiKeys.ALTER_USER_SCRAM_CREDENTIALS.allVersions()) {
            AlterUserScramCredentialsRequestData data = new AlterUserScramCredentialsRequestData()
                .setDeletions(Collections.singletonList(new ScramCredentialDeletion()
                    .setName("user2").setMechanism((byte) 1)))
                .setUpsertions(Collections.singletonList(new ScramCredentialUpsertion()
                    .setName("user1").setMechanism((byte) 1).setIterations(4096)
                    .setSalt(SALT).setSaltedPassword(SALTED_PASSWORD)));
            AlterUserScramCredentialsRequest request = new AlterUserScramCredentialsRequest.Builder(data).build(version);

            String string = request.toString();
            assertEquals("AlterUserScramCredentialsRequestData(" +
                "deletions=[ScramCredentialDeletion(name='user2', mechanism=1)], " +
                "upsertions=[ScramCredentialUpsertion(name='user1', mechanism=1, " +
                "iterations=4096, salt=[], saltedPassword=[])])", string);
            assertFalse(string.contains(Arrays.toString(SALT)));
            assertFalse(string.contains(Arrays.toString(SALTED_PASSWORD)));
            assertTrue(string.contains("user1"));

            assertArrayEquals(SALT, request.data().upsertions().get(0).salt());
            assertArrayEquals(SALTED_PASSWORD, request.data().upsertions().get(0).saltedPassword());
        }
    }
}
