package com.yunmmal.nanogate.kv.storage;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Full persistent LSM-Tree storage engine:
 * - CRC32 Write-Ahead Log (WAL) with torn-tail crash recovery
 * - Hand-written SkipList MemTable
 * - Automatic flush to immutable L0 SSTables (4 KB Data Blocks + Sparse Index + Bloom Filter)
 * - K-Way PriorityQueue Merge Compaction (version deduplication, TTL & tombstone GC)
 */
public final class LsmEngine implements Closeable {
    public static final class Config {
        public final long memTableFlushBytes;
        public final int l0CompactionThreshold;
        public final boolean syncWalOnWrite;

        public Config(long memTableFlushBytes, int l0CompactionThreshold, boolean syncWalOnWrite) {
            this.memTableFlushBytes = Math.max(4096, memTableFlushBytes);
            this.l0CompactionThreshold = Math.max(2, l0CompactionThreshold);
            this.syncWalOnWrite = syncWalOnWrite;
        }

        public static Config defaults() {
            return new Config(512 * 1024, 4, false);
        }
    }

    public record EngineStats(
            long puts,
            long gets,
            long deletes,
            long memFlushes,
            long compactions,
            long memEntries,
            long memBytes,
            int l0Count,
            int l1Count,
            long totalSstBytes,
            long bloomSkips,
            long diskBlockReads,
            int walRecoveredRecords,
            long walTruncatedBytes) {}

    private static final Pattern SST_PATTERN = Pattern.compile("^sst-L(\\d+)-(\\d+)\\.sst$");
    private static final Pattern WAL_PATTERN = Pattern.compile("^wal-(\\d+)\\.log$");

    private final Path dataDir;
    private final Config config;
    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();

    private SkipListMemTable activeMemTable;
    private WriteAheadLog activeWal;
    private final List<SsTable> l0Tables = new ArrayList<>();
    private final List<SsTable> l1Tables = new ArrayList<>();

    private final AtomicLong seqGen = new AtomicLong(0);
    private final AtomicLong fileIdGen = new AtomicLong(1);
    private final AtomicLong statPuts = new AtomicLong();
    private final AtomicLong statGets = new AtomicLong();
    private final AtomicLong statDeletes = new AtomicLong();
    private final AtomicLong statFlushes = new AtomicLong();
    private final AtomicLong statCompactions = new AtomicLong();

    private int walRecoveredRecords = 0;
    private long walTruncatedBytes = 0;
    private volatile boolean closed = false;

    public LsmEngine(Path dataDir, Config config) throws IOException {
        this.dataDir = dataDir;
        this.config = config != null ? config : Config.defaults();
        Files.createDirectories(dataDir);
        this.activeMemTable = new SkipListMemTable();
        recoverExistingData();
    }

    private void recoverExistingData() throws IOException {
        List<Path> sstPaths = new ArrayList<>();
        List<Path> walPaths = new ArrayList<>();

        try (Stream<Path> s = Files.list(dataDir)) {
            s.forEach(p -> {
                String name = p.getFileName().toString();
                if (SST_PATTERN.matcher(name).matches()) sstPaths.add(p);
                else if (WAL_PATTERN.matcher(name).matches()) walPaths.add(p);
            });
        }

        long maxFileId = 0;
        for (Path p : sstPaths) {
            Matcher m = SST_PATTERN.matcher(p.getFileName().toString());
            if (m.matches()) {
                int level = Integer.parseInt(m.group(1));
                long id = Long.parseLong(m.group(2));
                if (id > maxFileId) maxFileId = id;
                SsTable sst = SsTable.open(p, level, id);
                if (level == 0) l0Tables.add(sst);
                else l1Tables.add(sst);
            }
        }
        // Newest SSTable first for L0 search priority
        l0Tables.sort(Comparator.comparingLong(SsTable::id).reversed());
        l1Tables.sort(Comparator.comparingLong(SsTable::id).reversed());

        // Replay surviving WALs in ascending ID order
        walPaths.sort(Comparator.comparingLong(p -> {
            Matcher m = WAL_PATTERN.matcher(p.getFileName().toString());
            return m.matches() ? Long.parseLong(m.group(1)) : 0L;
        }));

        long maxSeq = 0;
        for (Path wp : walPaths) {
            Matcher m = WAL_PATTERN.matcher(wp.getFileName().toString());
            if (m.matches()) {
                long id = Long.parseLong(m.group(1));
                if (id > maxFileId) maxFileId = id;
            }
            long[] localMax = new long[] { maxSeq };
            WriteAheadLog.RecoveryReport rep = WriteAheadLog.recover(wp, (k, v) -> {
                activeMemTable.put(k, v);
                if (v.seqNo() > localMax[0]) localMax[0] = v.seqNo();
            });
            maxSeq = localMax[0];
            walRecoveredRecords += rep.recoveredRecords();
            walTruncatedBytes += rep.truncatedTailBytes();
        }

        seqGen.set(maxSeq);
        fileIdGen.set(maxFileId + 1);

        // Consolidate into a single fresh active WAL if multiple existed, or open the latest
        if (walPaths.size() == 1) {
            activeWal = new WriteAheadLog(walPaths.get(0), config.syncWalOnWrite);
        } else {
            long walId = fileIdGen.getAndIncrement();
            activeWal = new WriteAheadLog(dataDir.resolve("wal-" + walId + ".log"), config.syncWalOnWrite);
            for (SkipListMemTable.Entry e : activeMemTable.orderedEntries()) {
                activeWal.append(e.key(), e.value());
            }
            activeWal.flush();
            for (Path oldWal : walPaths) {
                try { Files.deleteIfExists(oldWal); } catch (IOException ignored) {}
            }
        }
    }

    public void put(byte[] key, byte[] value) throws IOException {
        put(key, value, ValueEntry.NO_EXPIRE);
    }

    public void put(byte[] key, byte[] value, long ttlMillis) throws IOException {
        if (key == null || key.length == 0) throw new IllegalArgumentException("Key cannot be empty");
        long expireAt = ttlMillis > 0 ? (System.currentTimeMillis() + ttlMillis) : ValueEntry.NO_EXPIRE;
        rwLock.writeLock().lock();
        try {
            ensureOpen();
            long seq = seqGen.incrementAndGet();
            ValueEntry entry = new ValueEntry(value != null ? value.clone() : new byte[0], false, expireAt, seq);
            activeWal.append(key, entry);
            activeMemTable.put(key, entry);
            statPuts.incrementAndGet();
            maybeFlushLocked();
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public void delete(byte[] key) throws IOException {
        if (key == null || key.length == 0) throw new IllegalArgumentException("Key cannot be empty");
        rwLock.writeLock().lock();
        try {
            ensureOpen();
            long seq = seqGen.incrementAndGet();
            ValueEntry tomb = new ValueEntry(null, true, ValueEntry.NO_EXPIRE, seq);
            activeWal.append(key, tomb);
            activeMemTable.put(key, tomb);
            statDeletes.incrementAndGet();
            maybeFlushLocked();
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public byte[] get(byte[] key) throws IOException {
        if (key == null || key.length == 0) return null;
        long now = System.currentTimeMillis();
        rwLock.readLock().lock();
        try {
            ensureOpen();
            statGets.incrementAndGet();

            ValueEntry e = activeMemTable.get(key);
            if (e != null) {
                return e.isVisible(now) ? e.value() : null;
            }

            for (SsTable sst : l0Tables) {
                e = sst.get(key);
                if (e != null) {
                    return e.isVisible(now) ? e.value() : null;
                }
            }

            for (SsTable sst : l1Tables) {
                e = sst.get(key);
                if (e != null) {
                    return e.isVisible(now) ? e.value() : null;
                }
            }
            return null;
        } finally {
            rwLock.readLock().unlock();
        }
    }

    public Map<byte[], byte[]> scanPrefix(byte[] prefix, int limit) throws IOException {
        int max = limit <= 0 ? 100 : limit;
        long now = System.currentTimeMillis();
        rwLock.readLock().lock();
        try {
            ensureOpen();
            List<Iterator<SkipListMemTable.Entry>> streams = new ArrayList<>();
            streams.add(activeMemTable.scanPrefix(prefix).iterator());
            for (SsTable sst : l0Tables) {
                streams.add(filterPrefix(sst.readAllEntries(), prefix).iterator());
            }
            for (SsTable sst : l1Tables) {
                streams.add(filterPrefix(sst.readAllEntries(), prefix).iterator());
            }

            List<SkipListMemTable.Entry> merged = kWayMerge(streams, true, now);
            Map<byte[], byte[]> result = new LinkedHashMap<>();
            for (SkipListMemTable.Entry e : merged) {
                if (result.size() >= max) break;
                if (e.value().isVisible(now)) {
                    result.put(e.key(), e.value().value());
                }
            }
            return result;
        } finally {
            rwLock.readLock().unlock();
        }
    }

    public void flushMemTable() throws IOException {
        rwLock.writeLock().lock();
        try {
            ensureOpen();
            flushMemTableLocked();
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public void compact() throws IOException {
        rwLock.writeLock().lock();
        try {
            ensureOpen();
            if (activeMemTable.size() > 0) {
                flushMemTableLocked();
            }
            compactLocked();
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public EngineStats stats() {
        rwLock.readLock().lock();
        try {
            long totalBytes = 0;
            long skips = 0;
            long diskReads = 0;
            for (SsTable t : l0Tables) {
                totalBytes += t.fileSize();
                skips += t.bloomSkips();
                diskReads += t.diskBlockReads();
            }
            for (SsTable t : l1Tables) {
                totalBytes += t.fileSize();
                skips += t.bloomSkips();
                diskReads += t.diskBlockReads();
            }
            return new EngineStats(
                    statPuts.get(),
                    statGets.get(),
                    statDeletes.get(),
                    statFlushes.get(),
                    statCompactions.get(),
                    activeMemTable.size(),
                    activeMemTable.approximateBytes(),
                    l0Tables.size(),
                    l1Tables.size(),
                    totalBytes,
                    skips,
                    diskReads,
                    walRecoveredRecords,
                    walTruncatedBytes);
        } finally {
            rwLock.readLock().unlock();
        }
    }

    private void maybeFlushLocked() throws IOException {
        if (activeMemTable.approximateBytes() >= config.memTableFlushBytes) {
            flushMemTableLocked();
            if (l0Tables.size() >= config.l0CompactionThreshold) {
                compactLocked();
            }
        }
    }

    private void flushMemTableLocked() throws IOException {
        if (activeMemTable.size() == 0) return;

        long sstId = fileIdGen.getAndIncrement();
        Path sstPath = dataDir.resolve("sst-L0-" + sstId + ".sst");
        SsTable sst = SsTable.writeFromSortedEntries(sstPath, 0, sstId, activeMemTable.orderedEntries());
        l0Tables.add(0, sst);

        // Rotate WAL cleanly after SSTable is durable on disk
        Path oldWalPath = activeWal.path();
        activeWal.close();
        long newWalId = fileIdGen.getAndIncrement();
        activeWal = new WriteAheadLog(dataDir.resolve("wal-" + newWalId + ".log"), config.syncWalOnWrite);
        activeMemTable = new SkipListMemTable();
        try { Files.deleteIfExists(oldWalPath); } catch (IOException ignored) {}

        statFlushes.incrementAndGet();
    }

    private void compactLocked() throws IOException {
        if (l0Tables.isEmpty() && l1Tables.size() <= 1) return;

        long now = System.currentTimeMillis();
        List<SsTable> allOld = new ArrayList<>();
        allOld.addAll(l0Tables);
        allOld.addAll(l1Tables);

        List<Iterator<SkipListMemTable.Entry>> iterators = new ArrayList<>(allOld.size());
        for (SsTable sst : allOld) {
            iterators.add(sst.readAllEntries().iterator());
        }

        // Full compaction drops tombstones and expired entries since all levels are merged together
        List<SkipListMemTable.Entry> merged = kWayMerge(iterators, true, now);

        SsTable newL1 = null;
        if (!merged.isEmpty()) {
            long newId = fileIdGen.getAndIncrement();
            Path newPath = dataDir.resolve("sst-L1-" + newId + ".sst");
            newL1 = SsTable.writeFromSortedEntries(newPath, 1, newId, merged);
        }

        l0Tables.clear();
        l1Tables.clear();
        if (newL1 != null) {
            l1Tables.add(newL1);
        }

        for (SsTable old : allOld) {
            try { old.close(); } catch (IOException ignored) {}
            try { Files.deleteIfExists(old.path()); } catch (IOException ignored) {}
        }

        statCompactions.incrementAndGet();
    }

    private record MergeCursor(SkipListMemTable.Entry entry, int streamIdx, Iterator<SkipListMemTable.Entry> it) {}

    private static List<SkipListMemTable.Entry> kWayMerge(
            List<Iterator<SkipListMemTable.Entry>> streams,
            boolean purgeTombstonesAndExpired,
            long nowMillis) {
        PriorityQueue<MergeCursor> pq = new PriorityQueue<>((a, b) -> {
            int cmp = SkipListMemTable.compareKeys(a.entry().key(), b.entry().key());
            if (cmp != 0) return cmp;
            // Newest sequence number wins; fall back to lower streamIdx (more recent table)
            int seqCmp = Long.compare(b.entry().value().seqNo(), a.entry().value().seqNo());
            return seqCmp != 0 ? seqCmp : Integer.compare(a.streamIdx(), b.streamIdx());
        });

        for (int i = 0; i < streams.size(); i++) {
            Iterator<SkipListMemTable.Entry> it = streams.get(i);
            if (it.hasNext()) {
                pq.add(new MergeCursor(it.next(), i, it));
            }
        }

        List<SkipListMemTable.Entry> output = new ArrayList<>();
        byte[] lastKey = null;

        while (!pq.isEmpty()) {
            MergeCursor top = pq.poll();
            if (top.it().hasNext()) {
                pq.add(new MergeCursor(top.it().next(), top.streamIdx(), top.it()));
            }

            if (lastKey != null && SkipListMemTable.compareKeys(lastKey, top.entry().key()) == 0) {
                continue; // Older version superseded by higher seqNo
            }
            lastKey = top.entry().key();

            if (purgeTombstonesAndExpired && !top.entry().value().isVisible(nowMillis)) {
                continue;
            }
            output.add(top.entry());
        }
        return output;
    }

    private static List<SkipListMemTable.Entry> filterPrefix(List<SkipListMemTable.Entry> entries, byte[] prefix) {
        if (prefix == null || prefix.length == 0) return entries;
        List<SkipListMemTable.Entry> out = new ArrayList<>();
        for (SkipListMemTable.Entry e : entries) {
            if (SkipListMemTable.startsWith(e.key(), prefix)) out.add(e);
        }
        return out;
    }

    private void ensureOpen() {
        if (closed) throw new IllegalStateException("LsmEngine is closed");
    }

    @Override
    public void close() throws IOException {
        rwLock.writeLock().lock();
        try {
            if (closed) return;
            closed = true;
            if (activeWal != null) {
                try { activeWal.flush(); } catch (IOException ignored) {}
                activeWal.close();
            }
            for (SsTable t : l0Tables) { try { t.close(); } catch (IOException ignored) {} }
            for (SsTable t : l1Tables) { try { t.close(); } catch (IOException ignored) {} }
        } finally {
            rwLock.writeLock().unlock();
        }
    }
}
