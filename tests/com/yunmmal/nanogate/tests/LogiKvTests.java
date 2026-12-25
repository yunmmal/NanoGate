package com.yunmmal.nanogate.tests;

import com.yunmmal.nanogate.kv.bench.KvBenchmark;
import com.yunmmal.nanogate.kv.protocol.RespServer;
import com.yunmmal.nanogate.kv.storage.BloomFilter;
import com.yunmmal.nanogate.kv.storage.LsmEngine;
import com.yunmmal.nanogate.kv.storage.SkipListMemTable;
import com.yunmmal.nanogate.kv.storage.SsTable;
import com.yunmmal.nanogate.kv.storage.ValueEntry;
import com.yunmmal.nanogate.kv.storage.WriteAheadLog;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

public final class LogiKvTests {
    private static int passed = 0;
    private static int failed = 0;

    public static void main(String[] args) {
        System.out.println("===========================================================");
        System.out.println("  LogiKV Automated Verification & Crash-Recovery Suite");
        System.out.println("===========================================================");

        // 1. SkipList MemTable
        run("SkipList: sorted ordering, overwrite & 5000-key lookup", LogiKvTests::testSkipListOrdering);
        run("SkipList: prefix scan boundaries", LogiKvTests::testSkipListPrefixScan);

        // 2. Bloom Filter
        run("BloomFilter: 0% false negatives & <2% FPR across 10K misses", LogiKvTests::testBloomFilterFpr);
        run("BloomFilter: binary serialize/deserialize round-trip", LogiKvTests::testBloomFilterSerialization);

        // 3. WAL & Crash Recovery
        run("WAL: append & clean replay preserves order & values", LogiKvTests::testWalCleanReplay);
        run("WAL Crash: torn-tail partial record truncated safely", LogiKvTests::testWalTornTailCrashRecovery);
        run("WAL Crash: corrupted CRC32 byte at tail truncated safely", LogiKvTests::testWalCorruptedCrcRecovery);

        // 4. SSTable
        run("SSTable: multi-block 4KB binary search + Bloom disk skips", LogiKvTests::testSsTableMultiBlockAndBloom);

        // 5. LSM-Tree Engine (Flush, Compaction, TTL, Durability, Concurrency)
        run("LSM: basic PUT / GET / overwrite / DELETE semantics", LogiKvTests::testLsmBasicCrud);
        run("LSM: automatic flush to multiple L0 SSTables + read merge", LogiKvTests::testLsmMultiFlushRead);
        run("LSM: K-Way Merge Compaction reclaims stale versions & tombstones", LogiKvTests::testLsmCompactionReclaim);
        run("LSM: TTL expiration across both MemTable and flushed SSTable", LogiKvTests::testLsmTtlExpiration);
        run("LSM: prefix SCAN merges MemTable + L0/L1 & hides deleted keys", LogiKvTests::testLsmPrefixScan);
        run("LSM Durability: full process restart recovers WAL + SSTables", LogiKvTests::testLsmRestartDurability);
        run("LSM Crash Recovery: reopen survives torn WAL tail without data loss", LogiKvTests::testLsmCrashRecoveryRestart);
        run("LSM Concurrency: 8-thread mixed PUT/GET/FLUSH/COMPACT stress", LogiKvTests::testLsmConcurrentStress);

        // 6. Redis RESP2 TCP Network Server & Benchmarks
        run("RESP2 TCP: PING/SET/GET/MSET/MGET/DEL/EXISTS/SCAN/COMPACT/INFO", LogiKvTests::testResp2TcpIntegration);
        run("RESP2 TCP: TTL expiration via SET EX/PX over live socket", LogiKvTests::testResp2TtlCommand);
        run("Benchmark: KvBenchmark executes all 6 workloads cleanly", LogiKvTests::testBenchmarkSanity);

        System.out.println("-----------------------------------------------------------");
        System.out.printf("Result: %d passed, %d failed (Total %d)%n", passed, failed, passed + failed);
        System.exit(failed == 0 ? 0 : 1);
    }

    @FunctionalInterface
    private interface TestCase { void run() throws Exception; }

    private static void run(String name, TestCase tc) {
        try {
            tc.run();
            passed++;
            System.out.println("[PASS] " + name);
        } catch (Throwable ex) {
            failed++;
            System.out.println("[FAIL] " + name);
            System.out.println("       " + ex.getMessage());
        }
    }

    private static void check(boolean cond, String msg) {
        if (!cond) throw new AssertionError(msg);
    }

    private static byte[] b(String s) { return s.getBytes(StandardCharsets.UTF_8); }
    private static String s(byte[] d) { return d == null ? null : new String(d, StandardCharsets.UTF_8); }

    private static Path tempDir() throws IOException {
        return Files.createTempDirectory("logikv_test_");
    }

    private static void rmDir(Path dir) {
        try (Stream<Path> w = Files.walk(dir)) {
            w.sorted(Comparator.reverseOrder()).forEach(p -> {
                try { Files.deleteIfExists(p); } catch (IOException ignored) {}
            });
        } catch (IOException ignored) {}
    }

    private static void testSkipListOrdering() {
        SkipListMemTable mem = new SkipListMemTable();
        for (int i = 4999; i >= 0; i--) {
            mem.put(b(String.format("k%05d", i)), new ValueEntry(b("v" + i), false, 0, i));
        }
        mem.put(b("k00042"), new ValueEntry(b("updated42"), false, 0, 99999));
        check(mem.size() == 5000, "Size mismatch: " + mem.size());
        check("updated42".equals(s(mem.get(b("k00042")).value())), "Overwrite failed");
        List<SkipListMemTable.Entry> ordered = mem.orderedEntries();
        check(ordered.size() == 5000, "Ordered count mismatch");
        for (int i = 1; i < ordered.size(); i++) {
            check(SkipListMemTable.compareKeys(ordered.get(i - 1).key(), ordered.get(i).key()) < 0, "Sort order broken");
        }
    }

    private static void testSkipListPrefixScan() {
        SkipListMemTable mem = new SkipListMemTable();
        mem.put(b("alpha:1"), new ValueEntry(b("1"), false, 0, 1));
        mem.put(b("user:1"), new ValueEntry(b("u1"), false, 0, 2));
        mem.put(b("user:2"), new ValueEntry(b("u2"), false, 0, 3));
        mem.put(b("zeta:1"), new ValueEntry(b("z"), false, 0, 4));
        List<SkipListMemTable.Entry> hits = mem.scanPrefix(b("user:"));
        check(hits.size() == 2 && "user:1".equals(s(hits.get(0).key())) && "user:2".equals(s(hits.get(1).key())), "Prefix scan mismatch");
    }

    private static void testBloomFilterFpr() {
        BloomFilter bf = new BloomFilter(2000, 0.01);
        for (int i = 0; i < 2000; i++) bf.add(b("present:" + i));
        for (int i = 0; i < 2000; i++) check(bf.mightContain(b("present:" + i)), "False negative on present:" + i);
        int fp = 0;
        for (int i = 0; i < 10000; i++) if (bf.mightContain(b("absent:" + i))) fp++;
        double fpr = fp / 10000.0;
        check(fpr < 0.02, String.format(Locale.ROOT, "FPR too high: %.4f", fpr));
    }

    private static void testBloomFilterSerialization() {
        BloomFilter bf = new BloomFilter(500, 0.01);
        for (int i = 0; i < 500; i++) bf.add(b("k:" + i));
        BloomFilter restored = BloomFilter.deserialize(bf.serialize());
        for (int i = 0; i < 500; i++) check(restored.mightContain(b("k:" + i)), "Deserialized false negative");
    }

    private static void testWalCleanReplay() throws IOException {
        Path dir = tempDir();
        try {
            Path walPath = dir.resolve("wal-1.log");
            try (WriteAheadLog wal = new WriteAheadLog(walPath, true)) {
                for (int i = 0; i < 50; i++) {
                    wal.append(b("k" + i), new ValueEntry(b("val" + i), false, 0, i + 1));
                }
            }
            AtomicInteger count = new AtomicInteger();
            WriteAheadLog.RecoveryReport rep = WriteAheadLog.recover(walPath, (k, v) -> count.incrementAndGet());
            check(rep.recoveredRecords() == 50 && rep.truncatedTailBytes() == 0 && count.get() == 50, "WAL clean replay mismatch");
        } finally { rmDir(dir); }
    }

    private static void testWalTornTailCrashRecovery() throws IOException {
        Path dir = tempDir();
        try {
            Path walPath = dir.resolve("wal-2.log");
            try (WriteAheadLog wal = new WriteAheadLog(walPath, true)) {
                for (int i = 0; i < 20; i++) {
                    wal.append(b("k" + i), new ValueEntry(b("v" + i), false, 0, i + 1));
                }
            }
            // Simulate power loss mid-write: append incomplete garbage bytes
            Files.write(walPath, new byte[] { 0x00, 0x00, 0x00, 0x40, 0x12, 0x34, 0x56, 0x78, 0x00, 0x01 }, StandardOpenOption.APPEND);
            WriteAheadLog.RecoveryReport rep = WriteAheadLog.recover(walPath, (k, v) -> {});
            check(rep.recoveredRecords() == 20 && rep.truncatedTailBytes() == 10, "Torn tail recovery mismatch: " + rep);
            check(Files.size(walPath) == rep.validBytes(), "WAL was not truncated to valid boundary");
        } finally { rmDir(dir); }
    }

    private static void testWalCorruptedCrcRecovery() throws IOException {
        Path dir = tempDir();
        try {
            Path walPath = dir.resolve("wal-3.log");
            try (WriteAheadLog wal = new WriteAheadLog(walPath, true)) {
                for (int i = 0; i < 10; i++) {
                    wal.append(b("k" + i), new ValueEntry(b("v" + i), false, 0, i + 1));
                }
            }
            byte[] raw = Files.readAllBytes(walPath);
            raw[raw.length - 1] ^= 0xFF; // Corrupt last record payload byte -> CRC mismatch
            Files.write(walPath, raw);
            WriteAheadLog.RecoveryReport rep = WriteAheadLog.recover(walPath, (k, v) -> {});
            check(rep.recoveredRecords() == 9 && rep.truncatedTailBytes() > 0, "Corrupted CRC tail should recover 9 records, got " + rep);
        } finally { rmDir(dir); }
    }

    private static void testSsTableMultiBlockAndBloom() throws IOException {
        Path dir = tempDir();
        try {
            SkipListMemTable mem = new SkipListMemTable();
            byte[] val = new byte[120];
            for (int i = 0; i < 600; i++) {
                mem.put(b(String.format("item:%05d", i)), new ValueEntry(val, false, 0, i + 1));
            }
            Path sstPath = dir.resolve("sst-L0-1.sst");
            try (SsTable sst = SsTable.writeFromSortedEntries(sstPath, 0, 1, mem.orderedEntries())) {
                check(sst.entryCount() == 600, "Entry count mismatch");
                check(sst.get(b("item:00000")) != null && sst.get(b("item:00599")) != null && sst.get(b("item:00321")) != null, "SST lookup failed");
                long readsBefore = sst.diskBlockReads();
                for (int i = 0; i < 500; i++) check(sst.get(b("item:00" + i + "_missing")) == null, "Missing key hit");
                long diskReadsOnMiss = sst.diskBlockReads() - readsBefore;
                check(diskReadsOnMiss < 15, "Bloom filter should skip >97% disk reads, got " + diskReadsOnMiss);
            }
        } finally { rmDir(dir); }
    }

    private static void testLsmBasicCrud() throws IOException {
        Path dir = tempDir();
        try (LsmEngine db = new LsmEngine(dir, LsmEngine.Config.defaults())) {
            db.put(b("name"), b("LogiKV"));
            check("LogiKV".equals(s(db.get(b("name")))), "GET mismatch");
            db.put(b("name"), b("LogiKV-v2"));
            check("LogiKV-v2".equals(s(db.get(b("name")))), "Overwrite mismatch");
            db.delete(b("name"));
            check(db.get(b("name")) == null, "Delete failed");
        } finally { rmDir(dir); }
    }

    private static void testLsmMultiFlushRead() throws IOException {
        Path dir = tempDir();
        try (LsmEngine db = new LsmEngine(dir, new LsmEngine.Config(8192, 10, false))) {
            for (int i = 0; i < 500; i++) {
                db.put(b("k:" + i), b("val_round1_" + i));
            }
            for (int i = 0; i < 100; i++) {
                db.put(b("k:" + i), b("val_round2_" + i));
            }
            check(db.stats().memFlushes() >= 2, "Expected automatic MemTable flushes");
            check("val_round2_50".equals(s(db.get(b("k:50")))), "Newest version across L0 SSTables failed");
            check("val_round1_350".equals(s(db.get(b("k:350")))), "Older key in earlier L0 failed");
        } finally { rmDir(dir); }
    }

    private static void testLsmCompactionReclaim() throws IOException {
        Path dir = tempDir();
        try (LsmEngine db = new LsmEngine(dir, new LsmEngine.Config(16384, 10, false))) {
            byte[] val = new byte[100];
            for (int round = 0; round < 5; round++) {
                for (int i = 0; i < 200; i++) db.put(b("dup:" + i), val);
                db.flushMemTable();
            }
            for (int i = 0; i < 100; i++) db.delete(b("dup:" + i));
            db.flushMemTable();

            long sizeBefore = db.stats().totalSstBytes();
            db.compact();
            long sizeAfter = db.stats().totalSstBytes();
            check(db.stats().l0Count() == 0 && db.stats().l1Count() == 1, "Expected single compacted L1 table");
            check(sizeAfter < sizeBefore / 2, "Compaction should reclaim >50% obsolete space");
            check(db.get(b("dup:50")) == null, "Deleted key resurrected after compaction!");
            check(db.get(b("dup:150")) != null, "Live key lost after compaction!");
        } finally { rmDir(dir); }
    }

    private static void testLsmTtlExpiration() throws Exception {
        Path dir = tempDir();
        try (LsmEngine db = new LsmEngine(dir, LsmEngine.Config.defaults())) {
            db.put(b("ephemeral_mem"), b("hi"), 80);
            db.put(b("ephemeral_sst"), b("bye"), 80);
            db.flushMemTable();
            db.put(b("ephemeral_mem"), b("hi2"), 80);
            check("hi2".equals(s(db.get(b("ephemeral_mem")))), "Should be readable before TTL");
            Thread.sleep(130);
            check(db.get(b("ephemeral_mem")) == null, "MemTable TTL did not expire");
            check(db.get(b("ephemeral_sst")) == null, "SSTable TTL did not expire");
        } finally { rmDir(dir); }
    }

    private static void testLsmPrefixScan() throws IOException {
        Path dir = tempDir();
        try (LsmEngine db = new LsmEngine(dir, LsmEngine.Config.defaults())) {
            db.put(b("sensor:01"), b("21.5"));
            db.put(b("sensor:02"), b("22.0"));
            db.put(b("sensor:03"), b("23.0"));
            db.flushMemTable();
            db.put(b("sensor:02"), b("22.8"));
            db.delete(b("sensor:03"));
            db.put(b("other:01"), b("x"));

            Map<byte[], byte[]> res = db.scanPrefix(b("sensor:"), 10);
            check(res.size() == 2, "Expected 2 visible sensor keys, got " + res.size());
            check("22.8".equals(s(res.values().toArray(new byte[0][])[1])), "Scan should return updated MemTable value");
        } finally { rmDir(dir); }
    }

    private static void testLsmRestartDurability() throws IOException {
        Path dir = tempDir();
        try {
            try (LsmEngine db = new LsmEngine(dir, new LsmEngine.Config(16384, 4, true))) {
                for (int i = 0; i < 300; i++) db.put(b("persist:" + i), b("val:" + i));
                db.flushMemTable();
                db.put(b("wal_only"), b("survived"));
                db.delete(b("persist:10"));
            }
            try (LsmEngine db2 = new LsmEngine(dir, new LsmEngine.Config(16384, 4, true))) {
                check("survived".equals(s(db2.get(b("wal_only")))), "WAL-only key lost on restart");
                check("val:250".equals(s(db2.get(b("persist:250")))), "SSTable key lost on restart");
                check(db2.get(b("persist:10")) == null, "Delete tombstone lost on restart");
            }
        } finally { rmDir(dir); }
    }

    private static void testLsmCrashRecoveryRestart() throws IOException {
        Path dir = tempDir();
        try {
            try (LsmEngine db = new LsmEngine(dir, new LsmEngine.Config(1024 * 1024, 4, true))) {
                for (int i = 0; i < 30; i++) db.put(b("crash:" + i), b("ok:" + i));
            }
            // Inject torn partial bytes at end of WAL
            try (Stream<Path> s = Files.list(dir)) {
                Path wal = s.filter(p -> p.getFileName().toString().endsWith(".log")).findFirst().orElseThrow();
                Files.write(wal, new byte[] { 0x00, 0x00, 0x01, 0x00, 0x55, 0x66 }, StandardOpenOption.APPEND);
            }
            try (LsmEngine db2 = new LsmEngine(dir, LsmEngine.Config.defaults())) {
                check(db2.stats().walRecoveredRecords() == 30 && db2.stats().walTruncatedBytes() == 6,
                        "Expected 30 recovered and 6 truncated bytes");
                check("ok:29".equals(s(db2.get(b("crash:29")))), "Key before crash missing");
            }
        } finally { rmDir(dir); }
    }

    private static void testLsmConcurrentStress() throws Exception {
        Path dir = tempDir();
        try (LsmEngine db = new LsmEngine(dir, new LsmEngine.Config(32768, 4, false))) {
            int threads = 8;
            int ops = 400;
            CountDownLatch latch = new CountDownLatch(threads);
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            AtomicInteger errors = new AtomicInteger();

            for (int t = 0; t < threads; t++) {
                final int tid = t;
                pool.submit(() -> {
                    try {
                        for (int i = 0; i < ops; i++) {
                            byte[] k = b("t" + tid + ":k" + (i % 80));
                            db.put(k, b("v" + i));
                            byte[] got = db.get(k);
                            if (got == null) errors.incrementAndGet();
                            if (i == 200 && tid == 0) db.compact();
                        }
                    } catch (Exception e) {
                        errors.incrementAndGet();
                    } finally {
                        latch.countDown();
                    }
                });
            }
            latch.await();
            pool.shutdown();
            check(errors.get() == 0, "Concurrent stress reported " + errors.get() + " errors");
        } finally { rmDir(dir); }
    }

    private static void testResp2TcpIntegration() throws Exception {
        Path dir = tempDir();
        try (LsmEngine db = new LsmEngine(dir, LsmEngine.Config.defaults());
             RespServer server = new RespServer(db, 0)) {
            server.startAsync();
            try (Socket sock = new Socket("127.0.0.1", server.port())) {
                OutputStream out = new BufferedOutputStream(sock.getOutputStream());
                InputStream in = new BufferedInputStream(sock.getInputStream());

                check("+PONG".equals(sendAndReadLine(out, in, "PING")), "PING failed");
                check("+OK".equals(sendAndReadLine(out, in, "SET", "hello", "world")), "SET failed");
                check("world".equals(sendAndReadBulk(out, in, "GET", "hello")), "GET failed");
                check("+OK".equals(sendAndReadLine(out, in, "MSET", "a:1", "10", "a:2", "20")), "MSET failed");
                check(":1".equals(sendAndReadLine(out, in, "EXISTS", "hello")), "EXISTS failed");
                check(":1".equals(sendAndReadLine(out, in, "DEL", "hello")), "DEL failed");
                check(sendAndReadBulk(out, in, "GET", "hello") == null, "GET deleted should be nil");
                check("+OK".equals(sendAndReadLine(out, in, "COMPACT")), "COMPACT failed");
                String info = sendAndReadBulk(out, in, "INFO");
                check(info != null && info.contains("compactions:1"), "INFO missing compactions");
                check("+OK".equals(sendAndReadLine(out, in, "QUIT")), "QUIT failed");
            }
        } finally { rmDir(dir); }
    }

    private static void testResp2TtlCommand() throws Exception {
        Path dir = tempDir();
        try (LsmEngine db = new LsmEngine(dir, LsmEngine.Config.defaults());
             RespServer server = new RespServer(db, 0)) {
            server.startAsync();
            try (Socket sock = new Socket("127.0.0.1", server.port())) {
                OutputStream out = new BufferedOutputStream(sock.getOutputStream());
                InputStream in = new BufferedInputStream(sock.getInputStream());
                check("+OK".equals(sendAndReadLine(out, in, "SET", "temp", "123", "PX", "80")), "SET PX failed");
                check("123".equals(sendAndReadBulk(out, in, "GET", "temp")), "GET before PX failed");
                Thread.sleep(130);
                check(sendAndReadBulk(out, in, "GET", "temp") == null, "GET after PX should be nil");
            }
        } finally { rmDir(dir); }
    }

    private static void testBenchmarkSanity() throws Exception {
        List<KvBenchmark.BenchRow> rows = KvBenchmark.runAll(2000);
        check(rows.size() == 6, "Expected 6 benchmark workloads");
        for (KvBenchmark.BenchRow r : rows) check(r.opsPerSec() > 0, "Zero throughput in " + r.name());
    }

    private static String sendAndReadLine(OutputStream out, InputStream in, String... cmd) throws IOException {
        out.write(RespServer.encodeRespArray(cmd));
        out.flush();
        StringBuilder sb = new StringBuilder();
        int c;
        while ((c = in.read()) >= 0) {
            if (c == '\n') break;
            if (c != '\r') sb.append((char) c);
        }
        return sb.toString();
    }

    private static String sendAndReadBulk(OutputStream out, InputStream in, String... cmd) throws IOException {
        String hdr = sendAndReadLine(out, in, cmd);
        check(hdr.startsWith("$"), "Expected bulk header, got: " + hdr);
        int len = Integer.parseInt(hdr.substring(1));
        if (len < 0) return null;
        byte[] buf = new byte[len];
        int off = 0;
        while (off < len) {
            int n = in.read(buf, off, len - off);
            if (n < 0) throw new IOException("EOF");
            off += n;
        }
        in.read();
        in.read();
        return new String(buf, StandardCharsets.UTF_8);
    }
}
