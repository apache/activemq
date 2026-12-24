/*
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
package org.apache.activemq.transport.amqp.message;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;

import jakarta.jms.MessageFormatException;

final class AmqpUtf8 {
    private static final VarHandle ASCII_WORD = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.nativeOrder());
    private static final long HIGH_BITS = 0x8080808080808080L;

    private AmqpUtf8() {
    }

    /**
     * Returns null if the slice is already standard UTF-8, or its standard UTF-8 encoding otherwise.
     * Broker-written text can use modified UTF-8; legacy clients can also supply standard UTF-8.
     * Only modified NULs and paired surrogate sequences are rewritten.
     */
    static byte[] normalize(byte[] bytes, int offset, int length) throws MessageFormatException {
        int end = offset + length;
        int i = offset;
        // Skip the common ASCII prefix a word at a time, including standard one-byte NUL.
        while (end - i >= Long.BYTES && ((long) ASCII_WORD.get(bytes, i) & HIGH_BITS) == 0) {
            i += Long.BYTES;
        }

        int firstModified = -1;
        int saved = 0;
        while (i < end) {
            int start = i;
            int lead = bytes[i++] & 0xFF;
            if (lead < 0x80) {
                continue;
            }
            if (lead == 0xC0 && i < end && bytes[i] == (byte) 0x80) {
                if (saved == 0) {
                    firstModified = start;
                }
                saved++;
                i++;
            } else if (lead >= 0xC2 && lead <= 0xDF && i < end && continuation(bytes[i])) {
                i++;
            } else if (lead >= 0xE0 && lead <= 0xEF && end - i >= 2 && continuation(bytes[i + 1])) {
                int second = bytes[i] & 0xFF;
                if (second < (lead == 0xE0 ? 0xA0 : 0x80) || second > 0xBF) {
                    throw malformed();
                }
                i += 2;
                if (lead == 0xED && second >= 0xA0) {
                    // A high surrogate must be followed immediately by a low surrogate.
                    if (second >= 0xB0 || end - i < 3 || bytes[i] != (byte) 0xED
                            || (bytes[i + 1] & 0xF0) != 0xB0 || !continuation(bytes[i + 2])) {
                        throw malformed();
                    }
                    if (saved == 0) {
                        firstModified = start;
                    }
                    saved += 2;
                    i += 3;
                }
            } else if (lead >= 0xF0 && lead <= 0xF4 && end - i >= 3
                    && continuation(bytes[i + 1]) && continuation(bytes[i + 2])) {
                int second = bytes[i] & 0xFF;
                if (second < (lead == 0xF0 ? 0x90 : 0x80) || second > (lead == 0xF4 ? 0x8F : 0xBF)) {
                    throw malformed();
                }
                i += 3;
            } else {
                throw malformed();
            }
        }

        return saved == 0 ? null : transcode(bytes, offset, length, firstModified, saved);
    }

    // The slice has already been validated. Copy unchanged runs in bulk and rewrite only the
    // two encodings that differ, without allocating a UTF-16 buffer or producing a String.
    private static byte[] transcode(byte[] bytes, int offset, int length, int firstModified, int saved) {
        byte[] utf8 = new byte[length - saved];
        int from = offset;
        int out = 0;
        int i = firstModified;
        while (saved > 0) {
            if (bytes[i] == (byte) 0xC0) {
                System.arraycopy(bytes, from, utf8, out, i - from);
                out += i - from;
                utf8[out++] = 0;
                i += 2;
                saved--;
                from = i;
            } else if (bytes[i] == (byte) 0xED && (bytes[i + 1] & 0xFF) >= 0xA0) {
                System.arraycopy(bytes, from, utf8, out, i - from);
                out += i - from;
                int high = ((bytes[i + 1] & 0x0F) << 6) | (bytes[i + 2] & 0x3F);
                int low = ((bytes[i + 4] & 0x0F) << 6) | (bytes[i + 5] & 0x3F);
                int codePoint = Character.MIN_SUPPLEMENTARY_CODE_POINT + (high << 10) + low;
                utf8[out++] = (byte) (0xF0 | (codePoint >>> 18));
                utf8[out++] = (byte) (0x80 | ((codePoint >>> 12) & 0x3F));
                utf8[out++] = (byte) (0x80 | ((codePoint >>> 6) & 0x3F));
                utf8[out++] = (byte) (0x80 | (codePoint & 0x3F));
                i += 6;
                saved -= 2;
                from = i;
            } else {
                i++;
            }
        }
        System.arraycopy(bytes, from, utf8, out, offset + length - from);
        return utf8;
    }

    static byte[] encode(String text) throws MessageFormatException {
        for (int i = 0; i < text.length(); i++) {
            char ch = text.charAt(i);
            if (Character.isSurrogate(ch) && (!Character.isHighSurrogate(ch)
                    || ++i == text.length() || !Character.isLowSurrogate(text.charAt(i)))) {
                throw malformed();
            }
        }
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static boolean continuation(byte value) {
        return (value & 0xC0) == 0x80;
    }

    private static MessageFormatException malformed() {
        return new MessageFormatException("Malformed UTF-8 in AMQP text");
    }
}
