package com.yunmmal.nanogate.kv.storage;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Immutable on-disk Sorted String Table (SSTable) with:
 * - 4 KB sorted Data Blocks
 * - Sparse Index Block (O(log B) binary search to locate the exact single 4 KB disk block)
 * - Per-SSTable Bloom Filter (O(1) RAM negative lookup avoidance)
 * - 32-byte Footer with Magic validation (0x4C4F47494B563031L = "LOGIKV01")
 *
 * Positional FileChannel.read(buf, offset) allows lock-free concurrent multi-threaded reads.
 */
public final class SsTable implements Closeable {
    public static final long MAGIC = 0x4C4F47494B563031L; // "LOGIKV01"
    public static final int TARGET_BLOCK_BYTES = 4096;
    private static final int FOOTER_BYTES = 32;

    public record IndexEntry(byte[] firstKey, long offset, int length) {}

    private final Path path;
    private final int level;
    private final long id;
    private final FileChannel channel;
    private final long fileSize;
    private final List<IndexEntry> index;
    private final BloomFilter bloomFilter;
    private final byte[] minKey;
    private final byte[] maxKey;
    private final int entryCount;

    private final AtomicLong bloomSkips = new AtomicLong();
    private final AtomicLong diskBlockReads = new AtomicLong();

    private SsTable(
            Path path,
            int level,
            long id,
            FileChannel channel,
            long fileSize,
            List<IndexEntry> index,
            BloomFilter bloomFilter,
            byte[] minKey,
            byte[] maxKey,
            int entryCount) {
        this.path = path;
        this.level = level;
        this.id = id;
        this.channel = channel;
        this.fileSize = fileSize;
        this.index = index;
        this.bloomFilter = bloomFilter;
        this.minKey = minKey;
        this.maxKey = maxKey;
        this.entryCount = entryCount;
    }

    public Path path() { return path; }
    public int level() { return level; }
    public long id() { return id; }
    public long fileSize() { return fileSize; }
    public int entryCount() { return entryCount; }
    public byte[] minKey() { return minKey; }
    public byte[] maxKey() { return maxKey; }
    public long bloomSkips() { return bloomSkips.get(); }
    public long diskBlockReads() { return diskBlockReads.get(); }

    public static SsTable writeFromSortedEntries(
            Path path,
            int level,
            long id,
            List<SkipListMemTable.Entry> entries) throws IOException {
        if (entries.isEmpty()) {
            throw new IllegalArgumentException("Cannot write empty SSTable");
        }

        BloomFilter bloom = new BloomFilter(entries.size(), 0.01);
        List<IndexEntry> index = new ArrayList<>();

        try (FileChannel ch = FileChannel.open(
                path,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {

            long offset = 0;
            ByteBuffer blockBuf = ByteBuffer.allocate(TARGET_BLOCK_BYTES * 2);
            byte[] blockFirstKey = null;

            for (SkipListMemTable.Entry e : entries) {
                bloom.add(e.key());
                byte[] val = e.value().value() != null ? e.value().value() : new byte[0];
                int recLen = 1 + 8 + 8 + 4 + 4 + e.key().length + val.length;

                if (blockBuf.position() > 0 && blockBuf.position() + recLen > TARGET_BLOCK_BYTES) {
                    int written = flushBuffer(ch, blockBuf);
                    index.add(new IndexEntry(blockFirstKey, offset, written));
                    offset += written;
                    blockBuf.clear();
                    blockFirstKey = null;
                }

                if (recLen > blockBuf.remaining()) {
                    blockBuf = growBuffer(blockBuf, blockBuf.position() + recLen);
                }
                if (blockFirstKey == null) {
                    blockFirstKey = e.key();
                }

                blockBuf.put((byte) (e.value().tombstone() ? 1 : 0));
                blockBuf.putLong(e.value().seqNo());
                blockBuf.putLong(e.value().expireAtMillis());
                blockBuf.putInt(e.key().length);
                blockBuf.putInt(val.length);
                blockBuf.put(e.key());
                blockBuf.put(val);
            }

            if (blockBuf.position() > 0) {
                int written = flushBuffer(ch, blockBuf);
                index.add(new IndexEntry(blockFirstKey, offset, written));
                offset += written;
            }

            // Write Sparse Index Block + min/max key + entryCount metadata
            long indexOffset = offset;
            ByteBuffer idxBuf = serializeIndex(index, entries.get(0).key(), entries.get(entries.size() - 1).key(), entries.size());
            int indexLen = writeFully(ch, idxBuf);
            offset += indexLen;

            // Write Bloom Filter Block
            long bloomOffset = offset;
            byte[] bloomBytes = bloom.serialize();
            int bloomLen = writeFully(ch, ByteBuffer.wrap(bloomBytes));
            offset += bloomLen;

            // Write 32-byte Footer
            ByteBuffer footer = ByteBuffer.allocate(FOOTER_BYTES);
            footer.putLong(indexOffset);
            footer.putInt(indexLen);
            footer.putLong(bloomOffset);
            footer.putInt(bloomLen);
            footer.putLong(MAGIC);
            footer.flip();
            writeFully(ch, footer);
            ch.force(true);
        }

        return open(path, level, id);
    }

    public static SsTable open(Path path, int level, long id) throws IOException {
        long size = Files.size(path);
        if (size < FOOTER_BYTES) {
            throw new IOException("Corrupted SSTable (too small): " + path);
        }

        FileChannel ch = FileChannel.open(path, StandardOpenOption.READ);
        try {
            ByteBuffer footer = ByteBuffer.allocate(FOOTER_BYTES);
            readFullyAt(ch, footer, size - FOOTER_BYTES);
            footer.flip();
            long indexOffset = footer.getLong();
            int indexLen = footer.getInt();
            long bloomOffset = footer.getLong();
            int bloomLen = footer.getInt();
            long magic = footer.getLong();
            if (magic != MAGIC) {
                throw new IOException("Invalid SSTable magic in " + path);
            }

            ByteBuffer idxBuf = ByteBuffer.allocate(indexLen);
            readFullyAt(ch, idxBuf, indexOffset);
            idxBuf.flip();

            int entryCount = idxBuf.getInt();
            int minLen = idxBuf.getInt();
            byte[] minKey = new byte[minLen];
            idxBuf.get(minKey);
            int maxLen = idxBuf.getInt();
            byte[] maxKey = new byte[maxLen];
            idxBuf.get(maxKey);

            int blockCount = idxBuf.getInt();
            List<IndexEntry> index = new ArrayList<>(blockCount);
            for (int i = 0; i < blockCount; i++) {
                int fkLen = idxBuf.getInt();
                byte[] fk = new byte[fkLen];
                idxBuf.get(fk);
                long off = idxBuf.getLong();
                int len = idxBuf.getInt();
                index.add(new IndexEntry(fk, off, len));
            }

            ByteBuffer bloomBuf = ByteBuffer.allocate(bloomLen);
            readFullyAt(ch, bloomBuf, bloomOffset);
            BloomFilter bloom = BloomFilter.deserialize(bloomBuf.array());

            return new SsTable(path, level, id, ch, size, index, bloom, minKey, maxKey, entryCount);
        } catch (IOException | RuntimeException ex) {
            try { ch.close(); } catch (IOException ignored) {}
            throw ex;
        }
    }

    public ValueEntry get(byte[] key) throws IOException {
        if (SkipListMemTable.compareKeys(key, minKey) < 0 || SkipListMemTable.compareKeys(key, maxKey) > 0) {
            bloomSkips.incrementAndGet();
            return null;
        }
        if (!bloomFilter.mightContain(key)) {
            bloomSkips.incrementAndGet();
            return null;
        }

        // Binary search sparse index for largest block firstKey <= key
        int lo = 0;
        int hi = index.size() - 1;
        int target = -1;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            int cmp = SkipListMemTable.compareKeys(index.get(mid).firstKey(), key);
            if (cmp <= 0) {
                target = mid;
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        if (target < 0) return null;

        IndexEntry blk = index.get(target);
        diskBlockReads.incrementAndGet();
        ByteBuffer buf = ByteBuffer.allocate(blk.length());
        readFullyAt(channel, buf, blk.offset());
        buf.flip();

        while (buf.hasRemaining()) {
            boolean tomb = buf.get() != 0;
            long seq = buf.getLong();
            long exp = buf.getLong();
            int kLen = buf.getInt();
            int vLen = buf.getInt();
            byte[] k = new byte[kLen];
            buf.get(k);
            int cmp = SkipListMemTable.compareKeys(k, key);
            if (cmp == 0) {
                byte[] v = new byte[vLen];
                buf.get(v);
                return new ValueEntry(tomb ? null : v, tomb, exp, seq);
            }
            buf.position(buf.position() + vLen);
            if (cmp > 0) {
                return null;
            }
        }
        return null;
    }

    public List<SkipListMemTable.Entry> readAllEntries() throws IOException {
        List<SkipListMemTable.Entry> all = new ArrayList<>(entryCount);
        for (IndexEntry blk : index) {
            ByteBuffer buf = ByteBuffer.allocate(blk.length());
            readFullyAt(channel, buf, blk.offset());
            buf.flip();
            while (buf.hasRemaining()) {
                boolean tomb = buf.get() != 0;
                long seq = buf.getLong();
                long exp = buf.getLong();
                int kLen = buf.getInt();
                int vLen = buf.getInt();
                byte[] k = new byte[kLen];
                buf.get(k);
                byte[] v = new byte[vLen];
                buf.get(v);
                all.add(new SkipListMemTable.Entry(k, new ValueEntry(tomb ? null : v, tomb, exp, seq)));
            }
        }
        return all;
    }

    private static ByteBuffer serializeIndex(List<IndexEntry> index, byte[] minKey, byte[] maxKey, int entryCount) {
        int cap = 16 + minKey.length + maxKey.length;
        for (IndexEntry ie : index) cap += 16 + ie.firstKey().length;
        ByteBuffer buf = ByteBuffer.allocate(cap);
        buf.putInt(entryCount);
        buf.putInt(minKey.length);
        buf.put(minKey);
        buf.putInt(maxKey.length);
        buf.put(maxKey);
        buf.putInt(index.size());
        for (IndexEntry ie : index) {
            buf.putInt(ie.firstKey().length);
            buf.put(ie.firstKey());
            buf.putLong(ie.offset());
            buf.putInt(ie.length());
        }
        buf.flip();
        return buf;
    }

    private static int flushBuffer(FileChannel ch, ByteBuffer buf) throws IOException {
        buf.flip();
        return writeFully(ch, buf);
    }

    private static int writeFully(FileChannel ch, ByteBuffer buf) throws IOException {
        int len = buf.remaining();
        while (buf.hasRemaining()) ch.write(buf);
        return len;
    }

    private static ByteBuffer growBuffer(ByteBuffer oldBuf, int minCap) {
        int newCap = Math.max(oldBuf.capacity() * 2, minCap);
        ByteBuffer bigger = ByteBuffer.allocate(newCap);
        oldBuf.flip();
        bigger.put(oldBuf);
        return bigger;
    }

    private static void readFullyAt(FileChannel ch, ByteBuffer dst, long position) throws IOException {
        int total = 0;
        while (dst.hasRemaining()) {
            int n = ch.read(dst, position + total);
            if (n < 0) throw new IOException("Unexpected EOF reading SSTable at offset " + (position + total));
            total += n;
        }
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }
}
