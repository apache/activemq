/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.store.kahadb;

import static org.junit.Assert.assertEquals;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

import org.apache.activemq.command.XATransactionId;
import org.apache.activemq.store.kahadb.data.KahaCommitCommand;
import org.apache.activemq.store.kahadb.data.KahaPrepareCommand;
import org.apache.activemq.store.kahadb.disk.journal.Location;
import org.junit.Test;
import org.junit.experimental.categories.Category;

@Category(ParallelTest.class)
public class UserIdConversionTest {

    /**
     * An older broker has to be able to read the prepare record, or it does not start on the
     * store. KahaCommitCommand stands in for its reader: it has the one field that
     * KahaPrepareCommand had before user_id was added.
     */
    @Test
    public void testOlderReaderStepsOverOwner() throws Exception {
        for (String owner : owners()) {
            KahaPrepareCommand prepare = prepareRecord(owner);
            ByteArrayOutputStream record = new ByteArrayOutputStream();
            prepare.writeFramed(record);

            KahaCommitCommand older = new KahaCommitCommand();
            try {
                older.mergeFramed(new ByteArrayInputStream(record.toByteArray()));
            } catch (IOException e) {
                throw new AssertionError("record of owner " + owner + " cannot be read", e);
            }
            assertEquals("transaction of owner " + owner, TransactionIdConversion.convert(prepare.getTransactionInfo()),
                    TransactionIdConversion.convert(older.getTransactionInfo()));
        }
    }

    @Test
    public void testOwnerIsReadBack() throws Exception {
        for (String owner : owners()) {
            assertEquals(owner, UserIdConversion.fromJournal(prepareRecord(owner).getUserId()));
        }
    }

    /** The record that the transaction store writes when a branch of the owner is prepared. */
    private static KahaPrepareCommand prepareRecord(String owner) throws IOException {
        List<JournalCommand<?>> written = new ArrayList<>();
        KahaDBStore store = new KahaDBStore() {
            @Override
            Location store(JournalCommand<?> data, boolean sync, IndexAware before, Runnable after) {
                written.add(data);
                return null;
            }
        };
        XATransactionId xid = new XATransactionId();
        xid.setFormatId(55);
        xid.setGlobalTransactionId(new byte[] {4, 5, 6});
        xid.setBranchQualifier(new byte[] {1, 2, 3});
        new KahaDBTransactionStore(store).prepare(xid, owner);
        assertEquals(1, written.size());
        return (KahaPrepareCommand) written.get(0);
    }

    /** Owners as the broker records them, and each hex digit on its own. */
    private static List<String> owners() throws Exception {
        List<String> owners = new ArrayList<>();
        for (char digit : "0123456789abcdef".toCharArray()) {
            owners.add(String.valueOf(digit).repeat(64));
        }
        MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
        for (int i = 0; i < 1000; i++) {
            owners.add(HexFormat.of().formatHex(sha256.digest(("user" + i).getBytes(StandardCharsets.UTF_8))));
        }
        return owners;
    }
}
