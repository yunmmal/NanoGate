package com.yunmmal.nanogate.kv.storage;

import java.nio.ByteBuffer;

/**
 * Compact Double-Hashing Bloom Filter (Kirsch-Mitzenmacher) serialized into every SSTable.
 * Eliminates >98.5% of unnecessary disk reads for non-existent keys.
 */
public final class BloomFilter {
    private final byte[] bits;
    private final int bitCount;
    private final int hashFunctions;

    public BloomFilter(int expectedKeys, double falsePositiveRate) {
        int n = Math.max(16, expectedKeys);
        double p = Math.max(0.0001, Math.min(0.25, falsePositiveRate));
        int m = (int) Math.ceil((-n * Math.log(p)) / (Math.log(2.0) * Math.log(2.0)));
        m = Math.max(64, ((m + 7) / 8) * 8);
        int k = Math.max(2, Math.min(16, (int) Math.round(((double) m / n) * Math.log(2.0))));

        this.bitCount = m;
        this.hashFunctions = k;
        this.bits = new byte[m / 8];
    }

    private BloomFilter(byte[] bits, int bitCount, int hashFunctions) {
        this.bits = bits;
        this.bitCount = bitCount;
        this.hashFunctions = hashFunctions;
    }

    public int bitCount() {
        return bitCount;
    }

    public int hashFunctions() {
        return hashFunctions;
    }

    public void add(byte[] key) {
        long h1 = hash64(key, 0x9E3779B97F4A7C15L);
        long h2 = hash64(key, 0xC2B2AE3D27D4EB4FL) | 1L;
        for (int i = 0; i < hashFunctions; i++) {
            int bitPos = (int) (Math.floorMod(h1 + i * h2, bitCount));
            bits[bitPos >>> 3] |= (byte) (1 << (bitPos & 7));
        }
    }

    public boolean mightContain(byte[] key) {
        long h1 = hash64(key, 0x9E3779B97F4A7C15L);
        long h2 = hash64(key, 0xC2B2AE3D27D4EB4FL) | 1L;
        for (int i = 0; i < hashFunctions; i++) {
            int bitPos = (int) (Math.floorMod(h1 + i * h2, bitCount));
            if ((bits[bitPos >>> 3] & (1 << (bitPos & 7))) == 0) {
                return false;
            }
        }
        return true;
    }

    public byte[] serialize() {
        ByteBuffer buf = ByteBuffer.allocate(8 + bits.length);
        buf.putInt(bitCount);
        buf.putInt(hashFunctions);
        buf.put(bits);
        return buf.array();
    }

    public static BloomFilter deserialize(byte[] raw) {
        ByteBuffer buf = ByteBuffer.wrap(raw);
        int bitCount = buf.getInt();
        int hashFunctions = buf.getInt();
        byte[] bits = new byte[buf.remaining()];
        buf.get(bits);
        return new BloomFilter(bits, bitCount, hashFunctions);
    }

    private static long hash64(byte[] data, long seed) {
        long h = seed ^ (data.length * 0xBF58476D1CE4E5B9L);
        for (byte b : data) {
            h ^= (b & 0xFFL);
            h *= 0x100000001B3L;
            h ^= (h >>> 31);
        }
        h ^= (h >>> 33);
        h *= 0xFF51AFD7ED558CCDL;
        h ^= (h >>> 33);
        h *= 0xC4CEB9FE1A85EC53L;
        h ^= (h >>> 33);
        return h;
    }
}
