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

/**
 * Converts the owner recorded with a prepared XA transaction, a hash of 64 hex digits, to and
 * from the form that is written to the journal.
 * <p>
 * Releases without the user_id field do not skip it. Their generated reader goes on and reads
 * the length and then each byte of the value as a field tag, and it fails on a tag whose low
 * three bits are 4. Nearly every hash has such a digit, and an older broker then cannot start
 * on the store after a rollback or a failover.
 * <p>
 * The journal therefore holds the hash with the two digits that have those bits, 4 and d,
 * replaced by g and h. The length of 64 is harmless as a tag.
 */
final class UserIdConversion {

    private UserIdConversion() {
    }

    static String toJournal(String owner) {
        return owner.replace('4', 'g').replace('d', 'h');
    }

    static String fromJournal(String journalUserId) {
        return journalUserId.replace('g', '4').replace('h', 'd');
    }
}
