/*
 * MIT License
 *
 * Copyright (c) 2024-2026 Anatoly Gudkov and others.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */
package io.github.green4j.d4m.kv;

import io.github.green4j.d4m.common.AtomicBuffer;
import io.github.green4j.d4m.common.UnsafeBuffer;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for {@link KeyValueSupport} (hash and equals).
 */
class KeyValueSupportTest {

    @Nested
    class HashFunction {
        @Test
        void hashIsAlwaysPositive() {
            final AtomicBuffer buf = new UnsafeBuffer("hello world".getBytes());
            final int h = KeyValueSupport.hash(buf);
            assertTrue(h > 0);
        }

        @Test
        void zeroSizeHashIsOne() {
            final AtomicBuffer buf = new UnsafeBuffer(new byte[0]);
            assertEquals(1, KeyValueSupport.hash(buf, 0, 0));
        }

        @Test
        void sameContentProducesSameHash() {
            final AtomicBuffer buf1 = new UnsafeBuffer("test-key".getBytes());
            final AtomicBuffer buf2 = new UnsafeBuffer("test-key".getBytes());

            assertEquals(
                    KeyValueSupport.hash(buf1, 0, buf1.capacity()),
                    KeyValueSupport.hash(buf2, 0, buf2.capacity())
            );
        }

        @Test
        void differentContentProducesDifferentHash() {
            final AtomicBuffer buf1 = new UnsafeBuffer("alpha".getBytes());
            final AtomicBuffer buf2 = new UnsafeBuffer("bravo".getBytes());

            final int h1 = KeyValueSupport.hash(buf1, 0, buf1.capacity());
            final int h2 = KeyValueSupport.hash(buf2, 0, buf2.capacity());

            assertFalse(h1 == h2, "Different content produced the same hash");
        }

        @Test
        void counterKeysDoNotCollide() {
            final int count = 200_000;
            final AtomicBuffer wide = new UnsafeBuffer(new byte[32]);
            final AtomicBuffer narrow = new UnsafeBuffer(new byte[8]);
            final Set<Integer> wideHashes = new HashSet<>();
            final Set<Integer> narrowHashes = new HashSet<>();
            final int[] lowBits = new int[128];
            for (long i = 0; i < count; i++) {
                wide.putLong(24, i);
                narrow.putLong(0, Long.reverseBytes(i)); // big-endian, as in synthetic list keys
                final int h = KeyValueSupport.hash(wide, 0, 32);
                wideHashes.add(h);
                narrowHashes.add(KeyValueSupport.hash(narrow, 0, 8));
                lowBits[h & 127]++;
            }

            // a random 31-bit hash collides about count^2 / 2^32 ~ 10 times
            assertTrue(wideHashes.size() > count - 100,
                    "Counter keys of 32 bytes collided: " + (count - wideHashes.size()) + " times");
            assertTrue(narrowHashes.size() > count - 100,
                    "Counter keys of 8 bytes collided: " + (count - narrowHashes.size()) + " times");
            for (final int n : lowBits) {
                assertTrue(Math.abs(n - count / 128) < count / 128 / 5,
                        "The low bits picking a segment are skewed: " + n + " keys in one of 128");
            }
        }

        @Test
        void hashDoesNotDependOnAlignment() {
            final byte[] data = new byte[64];
            for (int i = 0; i < data.length; i++) {
                data[i] = (byte) (i * 37 + 11);
            }
            final AtomicBuffer buffer = new UnsafeBuffer(new byte[128]);
            for (int length = 1; length <= 40; length++) {
                final int expected = KeyValueSupport.hash(new UnsafeBuffer(data), 0, length);
                for (int offset = 1; offset < 8; offset++) {
                    buffer.putBytes(offset, data, 0, length);
                    assertEquals(expected, KeyValueSupport.hash(buffer, offset, length),
                            "Hash of " + length + " bytes changed at offset " + offset);
                }
            }
        }

        @Test
        void hashValuesAreTheSameOnEveryPlatform() {
            final AtomicBuffer buffer = new UnsafeBuffer(new byte[32]);
            for (int i = 0; i < 32; i++) {
                buffer.putByte(i, (byte) (i * 37 + 11));
            }

            assertEquals(914518030, KeyValueSupport.hash(buffer, 0, 1));
            assertEquals(959031082, KeyValueSupport.hash(buffer, 0, 7));
            assertEquals(1476503443, KeyValueSupport.hash(buffer, 0, 8));
            assertEquals(1547840933, KeyValueSupport.hash(buffer, 0, 13));
            assertEquals(574378259, KeyValueSupport.hash(buffer, 0, 32));
        }

        @Test
        void lengthIsPartOfTheHash() {
            final AtomicBuffer buffer = new UnsafeBuffer(new byte[16]);
            buffer.putByte(0, (byte) 'a');

            assertFalse(KeyValueSupport.hash(buffer, 0, 1) == KeyValueSupport.hash(buffer, 0, 2),
                    "A trailing zero byte did not change the hash");
        }

        @Test
        void hashOfSubRangeMatchesIsolatedBuffer() {
            final byte[] data = "prefix-key-suffix".getBytes();
            final AtomicBuffer full = new UnsafeBuffer(data);
            final AtomicBuffer sub = new UnsafeBuffer("key".getBytes());

            final int start = "prefix-".length();
            assertEquals(
                    KeyValueSupport.hash(sub, 0, 3),
                    KeyValueSupport.hash(full, start, 3)
            );
        }

        @Test
        void singleByteHashPositive() {
            final AtomicBuffer buf = new UnsafeBuffer(new byte[]{42});
            final int h = KeyValueSupport.hash(buf, 0, 1);
            assertTrue(h > 0);
        }

        @Test
        void wholeBufferHashMatchesRangedHash() {
            final AtomicBuffer buf = new UnsafeBuffer("full-buffer".getBytes());
            assertEquals(
                    KeyValueSupport.hash(buf),
                    KeyValueSupport.hash(buf, 0, buf.capacity())
            );
        }

        @Test
        void largeBufferHashPositive() {
            final byte[] data = new byte[4096];
            for (int i = 0; i < data.length; i++) {
                data[i] = (byte) (i & 0xFF);
            }
            final AtomicBuffer buf = new UnsafeBuffer(data);
            assertTrue(KeyValueSupport.hash(buf) > 0);
        }
    }

    @Nested
    class Equals {
        @Test
        void identicalContentReturnsTrue() {
            final AtomicBuffer a = new UnsafeBuffer("hello".getBytes());
            final AtomicBuffer b = new UnsafeBuffer("hello".getBytes());

            assertTrue(KeyValueSupport.equals(a, 0, 5, b, 0, 5));
        }

        @Test
        void differentContentReturnsFalse() {
            final AtomicBuffer a = new UnsafeBuffer("hello".getBytes());
            final AtomicBuffer b = new UnsafeBuffer("world".getBytes());

            assertFalse(KeyValueSupport.equals(a, 0, 5, b, 0, 5));
        }

        @Test
        void differentSizeReturnsFalse() {
            final AtomicBuffer a = new UnsafeBuffer("hello".getBytes());
            final AtomicBuffer b = new UnsafeBuffer("hell".getBytes());

            assertFalse(KeyValueSupport.equals(a, 0, 5, b, 0, 4));
        }

        @Test
        void emptyBuffersAreEqual() {
            final AtomicBuffer a = new UnsafeBuffer(new byte[0]);
            final AtomicBuffer b = new UnsafeBuffer(new byte[0]);

            assertTrue(KeyValueSupport.equals(a, 0, 0, b, 0, 0));
        }

        @Test
        void subRangesComparedCorrectly() {
            final AtomicBuffer a = new UnsafeBuffer("xxhelloxx".getBytes());
            final AtomicBuffer b = new UnsafeBuffer("yyhelloyy".getBytes());

            assertTrue(KeyValueSupport.equals(a, 2, 5, b, 2, 5));
        }

        @Test
        void singleByteComparison() {
            final AtomicBuffer a = new UnsafeBuffer(new byte[]{0x7F});
            final AtomicBuffer b = new UnsafeBuffer(new byte[]{0x7F});

            assertTrue(KeyValueSupport.equals(a, 0, 1, b, 0, 1));
        }

        @Test
        void singleByteMismatch() {
            final AtomicBuffer a = new UnsafeBuffer(new byte[]{0x01});
            final AtomicBuffer b = new UnsafeBuffer(new byte[]{0x02});

            assertFalse(KeyValueSupport.equals(a, 0, 1, b, 0, 1));
        }

        @Test
        void largeIdenticalBuffersAreEqual() {
            final byte[] data = new byte[64];
            for (int i = 0; i < data.length; i++) {
                data[i] = (byte) i;
            }
            final AtomicBuffer a = new UnsafeBuffer(data.clone());
            final AtomicBuffer b = new UnsafeBuffer(data.clone());

            assertTrue(KeyValueSupport.equals(a, 0, 64, b, 0, 64));
        }

        @Test
        void largeBuffersSingleByteDifferenceFails() {
            final byte[] data = new byte[64];
            for (int i = 0; i < data.length; i++) {
                data[i] = (byte) i;
            }
            final AtomicBuffer a = new UnsafeBuffer(data);
            final byte[] copy = data.clone();
            copy[63] = (byte) 0xFF;
            final AtomicBuffer b = new UnsafeBuffer(copy);

            assertFalse(KeyValueSupport.equals(a, 0, 64, b, 0, 64));
        }

        @Test
        void everyByteIsComparedAtAnyAlignment() {
            final byte[] data = new byte[24];
            for (int i = 0; i < data.length; i++) {
                data[i] = (byte) (i * 37 + 11);
            }
            final AtomicBuffer a = new UnsafeBuffer(data);
            for (int offset = 0; offset < 8; offset++) {
                final AtomicBuffer b = new UnsafeBuffer(new byte[40]);
                b.putBytes(offset, data, 0, data.length);
                for (int length = 1; length <= data.length; length++) {
                    // bytes outside the region differ and must not matter
                    b.putByte(offset + length, (byte) ~b.getByte(offset + length));
                    assertTrue(KeyValueSupport.equals(a, 0, length, b, offset, length));
                    b.putByte(offset + length, (byte) ~b.getByte(offset + length));

                    for (int i = 0; i < length; i++) {
                        b.putByte(offset + i, (byte) ~data[i]);
                        assertFalse(KeyValueSupport.equals(a, 0, length, b, offset, length),
                                "Byte " + i + " of " + length + " was not compared at offset " + offset);
                        b.putByte(offset + i, data[i]);
                    }
                }
            }
        }

        @Test
        void differentOffsetsCompareCorrectContent() {
            final AtomicBuffer a = new UnsafeBuffer("___abc".getBytes());
            final AtomicBuffer b = new UnsafeBuffer("abc___".getBytes());

            assertTrue(KeyValueSupport.equals(a, 3, 3, b, 0, 3));
        }
    }
}
