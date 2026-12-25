package com.yunmmal.nanogate.kv.bench;

import com.yunmmal.nanogate.kv.protocol.RespServer;
import com.yunmmal.nanogate.kv.storage.LsmEngine;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.SplittableRandom;
import java.util.stream.Stream;

/**
 * YCSB-style reproducible benchmark suite measuring LSM-Tree throughput,
 * P50/P95/P99 latency, Bloom Filter negative lookup skip rate, compaction space savings,
 * and live TCP RESP2 throughput over Java 21 Virtual Threads.
 */
public final class KvBenchmark {
    public record BenchRow(
            String name,
            int ops,
            double opsPerSec,
            double p50Us,
            double p95Us,
            double p99Us,
            String notes) {}

    public static List<BenchRow> runAll(int baseOps) throws Exception {
        int ops = Math.max(2000, baseOps);
        List<BenchRow> rows = new ArrayList<>();
        Path dir = Files.createTempDirectory("logikv_bench_");

        try {
            LsmEngine.Config cfg = new LsmEngine.Config(256 * 1024, 4, false);
            byte[] payload = new byte[128];
            Arrays.fill(payload, (byte) 'V');

            try (LsmEngine engine = new LsmEngine(dir, cfg)) {
                // 1. Sequential Put (WAL + SkipList + Auto-Flush + Compaction)
                long[] latPut = new long[ops];
                long t0 = System.nanoTime();
                for (int i = 0; i < ops; i++) {
                    byte[] k = String.format(Locale.ROOT, "key:%08d", i).getBytes(StandardCharsets.UTF_8);
                    long s = System.nanoTime();
                    engine.put(k, payload);
                    latPut[i] = System.nanoTime() - s;
                }
                long dtPut = System.nanoTime() - t0;
                engine.flushMemTable();
                rows.add(buildRow("Sequential PUT (128B + WAL)", ops, dtPut, latPut,
                        "flushes=" + engine.stats().memFlushes() + ", compactions=" + engine.stats().compactions()));

                // 2. Point GET (Existing Keys across SSTables)
                long[] latGet = new long[ops];
                SplittableRandom rng = new SplittableRandom(42);
                t0 = System.nanoTime();
                for (int i = 0; i < ops; i++) {
                    int idx = rng.nextInt(ops);
                    byte[] k = String.format(Locale.ROOT, "key:%08d", idx).getBytes(StandardCharsets.UTF_8);
                    long s = System.nanoTime();
                    byte[] v = engine.get(k);
                    latGet[i] = System.nanoTime() - s;
                    if (v == null || v.length != 128) throw new AssertionError("Missing key during benchmark");
                }
                long dtGet = System.nanoTime() - t0;
                rows.add(buildRow("Random GET (Existing SSTable)", ops, dtGet, latGet,
                        "4KB block binary search"));

                // 3. Missing-Key GET (Bloom Filter Acceleration!)
                LsmEngine.EngineStats beforeMiss = engine.stats();
                long[] latMiss = new long[ops];
                t0 = System.nanoTime();
                for (int i = 0; i < ops; i++) {
                    byte[] k = String.format(Locale.ROOT, "key:%08d_miss", i).getBytes(StandardCharsets.UTF_8);
                    long s = System.nanoTime();
                    byte[] v = engine.get(k);
                    latMiss[i] = System.nanoTime() - s;
                    if (v != null) throw new AssertionError("Unexpected hit on missing key");
                }
                long dtMiss = System.nanoTime() - t0;
                LsmEngine.EngineStats afterMiss = engine.stats();
                long dSkips = afterMiss.bloomSkips() - beforeMiss.bloomSkips();
                long dReads = afterMiss.diskBlockReads() - beforeMiss.diskBlockReads();
                double skipPct = (dSkips + dReads) > 0 ? (dSkips * 100.0 / (dSkips + dReads)) : 100.0;
                rows.add(buildRow("Missing-Key GET (Bloom Filter)", ops, dtMiss, latMiss,
                        String.format(Locale.ROOT, "Bloom skip=%.2f%% (diskReads=%d)", skipPct, dReads)));

                // 4. Concurrent Mixed 50/50 Workload (8 Threads)
                int threads = 8;
                int perThread = ops / threads;
                long[] latMix = new long[threads * perThread];
                CountDownLatch latch = new CountDownLatch(threads);
                ExecutorService pool = Executors.newFixedThreadPool(threads);
                t0 = System.nanoTime();
                for (int th = 0; th < threads; th++) {
                    final int tid = th;
                    pool.submit(() -> {
                        try {
                            SplittableRandom tr = new SplittableRandom(100 + tid);
                            for (int j = 0; j < perThread; j++) {
                                byte[] k = String.format(Locale.ROOT, "key:%08d", tr.nextInt(ops)).getBytes(StandardCharsets.UTF_8);
                                long s = System.nanoTime();
                                if ((j & 1) == 0) engine.get(k);
                                else engine.put(k, payload);
                                latMix[tid * perThread + j] = System.nanoTime() - s;
                            }
                        } catch (IOException e) {
                            throw new RuntimeException(e);
                        } finally {
                            latch.countDown();
                        }
                    });
                }
                latch.await();
                long dtMix = System.nanoTime() - t0;
                pool.shutdown();
                rows.add(buildRow("Mixed 50/50 Concurrent (8 threads)", threads * perThread, dtMix, latMix,
                        "ReadWriteLock + positional FileChannel"));

                // 5. Compaction Space Reclamation (overwrite 2000 keys 4x then compact)
                for (int round = 0; round < 4; round++) {
                    for (int i = 0; i < 2000; i++) {
                        byte[] k = String.format(Locale.ROOT, "hot:%05d", i).getBytes(StandardCharsets.UTF_8);
                        engine.put(k, payload);
                    }
                    engine.flushMemTable();
                }
                long bytesBefore = engine.stats().totalSstBytes();
                long tc0 = System.nanoTime();
                engine.compact();
                long dtComp = System.nanoTime() - tc0;
                long bytesAfter = engine.stats().totalSstBytes();
                double savedPct = bytesBefore > 0 ? ((bytesBefore - bytesAfter) * 100.0 / bytesBefore) : 0.0;
                rows.add(new BenchRow(
                        "K-Way Merge Compaction",
                        1,
                        1e9 / Math.max(1, dtComp),
                        dtComp / 1000.0,
                        dtComp / 1000.0,
                        dtComp / 1000.0,
                        String.format(Locale.ROOT, "%.1f KB -> %.1f KB (-%.1f%% space)",
                                bytesBefore / 1024.0, bytesAfter / 1024.0, savedPct)));

                // 6. Live TCP RESP2 Throughput over Java 21 Virtual Threads
                int netOps = Math.min(ops, 8000);
                int clients = 4;
                int perClient = netOps / clients;
                long[] latTcp = new long[clients * perClient];
                try (RespServer server = new RespServer(engine, 0)) {
                    server.startAsync();
                    int port = server.port();
                    CountDownLatch cLatch = new CountDownLatch(clients);
                    ExecutorService vExec = Executors.newVirtualThreadPerTaskExecutor();
                    t0 = System.nanoTime();
                    for (int c = 0; c < clients; c++) {
                        final int cid = c;
                        vExec.submit(() -> {
                            try (Socket sock = new Socket("127.0.0.1", port)) {
                                sock.setTcpNoDelay(true);
                                OutputStream out = new BufferedOutputStream(sock.getOutputStream());
                                InputStream in = new BufferedInputStream(sock.getInputStream());
                                for (int j = 0; j < perClient; j++) {
                                    String key = "net:" + cid + ":" + (j % 500);
                                    byte[] req = (j & 1) == 0
                                            ? RespServer.encodeRespArray("SET", key, "val_" + j)
                                            : RespServer.encodeRespArray("GET", key);
                                    long s = System.nanoTime();
                                    out.write(req);
                                    out.flush();
                                    skipRespReply(in);
                                    latTcp[cid * perClient + j] = System.nanoTime() - s;
                                }
                            } catch (IOException e) {
                                throw new RuntimeException(e);
                            } finally {
                                cLatch.countDown();
                            }
                        });
                    }
                    cLatch.await();
                    long dtTcp = System.nanoTime() - t0;
                    vExec.shutdown();
                    rows.add(buildRow("TCP RESP2 Server (4 vThreads)", clients * perClient, dtTcp, latTcp,
                            "Redis wire protocol over loopback"));
                }
            }
        } finally {
            deleteRecursively(dir);
        }

        return rows;
    }

    public static String formatTable(List<BenchRow> rows) {
        StringBuilder sb = new StringBuilder();
        sb.append(String.format(Locale.ROOT, "LogiKV Storage & RESP2 Benchmark (Java %s, %d cores)%n",
                System.getProperty("java.version"), Runtime.getRuntime().availableProcessors()));
        sb.append("-".repeat(118)).append('\n');
        sb.append(String.format(Locale.ROOT, "%-36s | %7s | %11s | %8s | %8s | %8s | %s%n",
                "Workload", "Ops", "Ops/sec", "P50(us)", "P95(us)", "P99(us)", "Notes"));
        sb.append("-".repeat(118)).append('\n');
        for (BenchRow r : rows) {
            sb.append(String.format(Locale.ROOT, "%-36s | %7d | %11.0f | %8.1f | %8.1f | %8.1f | %s%n",
                    r.name(), r.ops(), r.opsPerSec(), r.p50Us(), r.p95Us(), r.p99Us(), r.notes()));
        }
        sb.append("-".repeat(118)).append('\n');
        return sb.toString();
    }

    private static BenchRow buildRow(String name, int ops, long totalNs, long[] latenciesNs, String notes) {
        Arrays.sort(latenciesNs);
        double opsPerSec = ops * 1e9 / Math.max(1L, totalNs);
        return new BenchRow(
                name,
                ops,
                opsPerSec,
                percentileUs(latenciesNs, 0.50),
                percentileUs(latenciesNs, 0.95),
                percentileUs(latenciesNs, 0.99),
                notes);
    }

    private static double percentileUs(long[] sortedNs, double q) {
        if (sortedNs.length == 0) return 0.0;
        int idx = Math.min(sortedNs.length - 1, (int) Math.floor(sortedNs.length * q));
        return sortedNs[idx] / 1000.0;
    }

    private static void skipRespReply(InputStream in) throws IOException {
        int prefix = in.read();
        if (prefix < 0) throw new IOException("EOF");
        String line = readLine(in);
        if (prefix == '$') {
            int len = Integer.parseInt(line.trim());
            if (len >= 0) {
                int toSkip = len + 2;
                while (toSkip > 0) {
                    int n = in.read();
                    if (n < 0) throw new IOException("EOF");
                    toSkip--;
                }
            }
        }
    }

    private static String readLine(InputStream in) throws IOException {
        StringBuilder sb = new StringBuilder();
        int b;
        while ((b = in.read()) >= 0) {
            if (b == '\n') break;
            if (b != '\r') sb.append((char) b);
        }
        return sb.toString();
    }

    private static void deleteRecursively(Path dir) {
        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try { Files.deleteIfExists(p); } catch (IOException ignored) {}
            });
        } catch (IOException ignored) {}
    }
}
