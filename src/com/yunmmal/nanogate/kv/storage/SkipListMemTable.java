package com.yunmmal.nanogate.kv.storage;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;

/**
 * Hand-written probabilistic SkipList MemTable (O(log N) search/insert, sorted unsigned byte-array order).
 * Guarded by LsmEngine's ReadWriteLock so reads scale concurrently while mutations are serialized cleanly.
 */
public final class SkipListMemTable {
    private static final int MAX_LEVEL = 16;

    public record Entry(byte[] key, ValueEntry value) {}

    private static final class Node {
        final byte[] key;
        ValueEntry value;
        final Node[] forward;

        Node(byte[] key, ValueEntry value, int level) {
            this.key = key;
            this.value = value;
            this.forward = new Node[level];
        }
    }

    private final Node head = new Node(null, null, MAX_LEVEL);
    private final SplittableRandom rng = new SplittableRandom(0x51A17C0DL);
    private int currentLevel = 1;
    private int count = 0;
    private long approxBytes = 0;

    public void put(byte[] key, ValueEntry value) {
        Node[] update = new Node[MAX_LEVEL];
        Node cur = head;

        for (int lvl = currentLevel - 1; lvl >= 0; lvl--) {
            while (cur.forward[lvl] != null && compareKeys(cur.forward[lvl].key, key) < 0) {
                cur = cur.forward[lvl];
            }
            update[lvl] = cur;
        }

        Node next = cur.forward[0];
        if (next != null && compareKeys(next.key, key) == 0) {
            long prevBytes = next.value.estimatedMemoryBytes(key.length);
            next.value = value;
            approxBytes += value.estimatedMemoryBytes(key.length) - prevBytes;
            return;
        }

        int newLevel = randomLevel();
        if (newLevel > currentLevel) {
            for (int lvl = currentLevel; lvl < newLevel; lvl++) {
                update[lvl] = head;
            }
            currentLevel = newLevel;
        }

        Node inserted = new Node(key.clone(), value, newLevel);
        for (int lvl = 0; lvl < newLevel; lvl++) {
            inserted.forward[lvl] = update[lvl].forward[lvl];
            update[lvl].forward[lvl] = inserted;
        }

        count++;
        approxBytes += value.estimatedMemoryBytes(key.length) + (long) newLevel * 8L;
    }

    public ValueEntry get(byte[] key) {
        Node cur = head;
        for (int lvl = currentLevel - 1; lvl >= 0; lvl--) {
            while (cur.forward[lvl] != null && compareKeys(cur.forward[lvl].key, key) < 0) {
                cur = cur.forward[lvl];
            }
        }
        Node candidate = cur.forward[0];
        if (candidate != null && compareKeys(candidate.key, key) == 0) {
            return candidate.value;
        }
        return null;
    }

    public List<Entry> orderedEntries() {
        List<Entry> list = new ArrayList<>(count);
        Node cur = head.forward[0];
        while (cur != null) {
            list.add(new Entry(cur.key, cur.value));
            cur = cur.forward[0];
        }
        return list;
    }

    public List<Entry> scanPrefix(byte[] prefix) {
        List<Entry> result = new ArrayList<>();
        Node cur = head;
        if (prefix != null && prefix.length > 0) {
            for (int lvl = currentLevel - 1; lvl >= 0; lvl--) {
                while (cur.forward[lvl] != null && compareKeys(cur.forward[lvl].key, prefix) < 0) {
                    cur = cur.forward[lvl];
                }
            }
        }
        cur = cur.forward[0];
        while (cur != null) {
            if (prefix != null && prefix.length > 0 && !startsWith(cur.key, prefix)) {
                break;
            }
            result.add(new Entry(cur.key, cur.value));
            cur = cur.forward[0];
        }
        return result;
    }

    public int size() {
        return count;
    }

    public long approximateBytes() {
        return approxBytes;
    }

    private int randomLevel() {
        int lvl = 1;
        while (lvl < MAX_LEVEL && (rng.nextInt() & 1) == 0) {
            lvl++;
        }
        return lvl;
    }

    public static int compareKeys(byte[] a, byte[] b) {
        return Arrays.compareUnsigned(a, b);
    }

    public static boolean startsWith(byte[] key, byte[] prefix) {
        if (prefix == null || prefix.length == 0) return true;
        if (key.length < prefix.length) return false;
        for (int i = 0; i < prefix.length; i++) {
            if (key[i] != prefix[i]) return false;
        }
        return true;
    }
}
