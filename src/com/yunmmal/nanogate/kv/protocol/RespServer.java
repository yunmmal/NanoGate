package com.yunmmal.nanogate.kv.protocol;

import com.yunmmal.nanogate.kv.storage.LsmEngine;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Redis RESP2-compatible TCP network server powered by Java 21 Virtual Threads.
 * Real `redis-cli -p 6379` or raw TCP RESP clients can connect directly.
 */
public final class RespServer implements Closeable {
    private final LsmEngine engine;
    private final ServerSocket serverSocket;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicLong totalConnections = new AtomicLong();
    private final AtomicLong totalCommands = new AtomicLong();
    private volatile boolean running = true;
    private Thread acceptThread;

    public RespServer(LsmEngine engine, int port) throws IOException {
        this.engine = engine;
        this.serverSocket = new ServerSocket();
        this.serverSocket.setReuseAddress(true);
        this.serverSocket.bind(new InetSocketAddress("127.0.0.1", port));
    }

    public int port() {
        return serverSocket.getLocalPort();
    }

    public long totalConnections() { return totalConnections.get(); }
    public long totalCommands() { return totalCommands.get(); }

    public void startAsync() {
        acceptThread = Thread.ofVirtual().name("logikv-accept").start(this::acceptLoop);
    }

    public void startBlocking() {
        acceptLoop();
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket client = serverSocket.accept();
                client.setTcpNoDelay(true);
                totalConnections.incrementAndGet();
                executor.submit(() -> handleClient(client));
            } catch (SocketException se) {
                if (!running) break;
            } catch (IOException ignored) {
            }
        }
    }

    private void handleClient(Socket socket) {
        try (Socket s = socket;
             InputStream in = new BufferedInputStream(s.getInputStream(), 16384);
             OutputStream out = new BufferedOutputStream(s.getOutputStream(), 16384)) {

            while (running) {
                List<byte[]> args = readCommand(in);
                if (args == null) break;
                if (args.isEmpty()) continue;

                totalCommands.incrementAndGet();
                String cmd = new String(args.get(0), StandardCharsets.UTF_8).toUpperCase(Locale.ROOT);
                boolean keepAlive = executeCommand(cmd, args, out);
                out.flush();
                if (!keepAlive) break;
            }
        } catch (IOException ignored) {
        }
    }

    private boolean executeCommand(String cmd, List<byte[]> args, OutputStream out) throws IOException {
        try {
            switch (cmd) {
                case "PING" -> {
                    if (args.size() >= 2) writeBulk(out, args.get(1));
                    else writeSimple(out, "PONG");
                }
                case "ECHO" -> {
                    if (args.size() < 2) writeError(out, "ERR wrong number of arguments for 'echo'");
                    else writeBulk(out, args.get(1));
                }
                case "SET" -> {
                    if (args.size() < 3) {
                        writeError(out, "ERR wrong number of arguments for 'set'");
                        break;
                    }
                    long ttlMs = 0;
                    if (args.size() >= 5) {
                        String opt = new String(args.get(3), StandardCharsets.UTF_8).toUpperCase(Locale.ROOT);
                        long n = Long.parseLong(new String(args.get(4), StandardCharsets.UTF_8));
                        if ("EX".equals(opt)) ttlMs = n * 1000L;
                        else if ("PX".equals(opt)) ttlMs = n;
                        else {
                            writeError(out, "ERR syntax error: expected EX or PX");
                            break;
                        }
                    }
                    engine.put(args.get(1), args.get(2), ttlMs);
                    writeSimple(out, "OK");
                }
                case "GET" -> {
                    if (args.size() < 2) {
                        writeError(out, "ERR wrong number of arguments for 'get'");
                        break;
                    }
                    byte[] v = engine.get(args.get(1));
                    writeBulk(out, v);
                }
                case "DEL" -> {
                    if (args.size() < 2) {
                        writeError(out, "ERR wrong number of arguments for 'del'");
                        break;
                    }
                    long removed = 0;
                    for (int i = 1; i < args.size(); i++) {
                        if (engine.get(args.get(i)) != null) removed++;
                        engine.delete(args.get(i));
                    }
                    writeInteger(out, removed);
                }
                case "EXISTS" -> {
                    if (args.size() < 2) {
                        writeError(out, "ERR wrong number of arguments for 'exists'");
                        break;
                    }
                    long exists = 0;
                    for (int i = 1; i < args.size(); i++) {
                        if (engine.get(args.get(i)) != null) exists++;
                    }
                    writeInteger(out, exists);
                }
                case "MSET" -> {
                    if (args.size() < 3 || (args.size() - 1) % 2 != 0) {
                        writeError(out, "ERR wrong number of arguments for 'mset'");
                        break;
                    }
                    for (int i = 1; i < args.size(); i += 2) {
                        engine.put(args.get(i), args.get(i + 1));
                    }
                    writeSimple(out, "OK");
                }
                case "MGET" -> {
                    if (args.size() < 2) {
                        writeError(out, "ERR wrong number of arguments for 'mget'");
                        break;
                    }
                    writeArrayHeader(out, args.size() - 1);
                    for (int i = 1; i < args.size(); i++) {
                        writeBulk(out, engine.get(args.get(i)));
                    }
                }
                case "SCAN" -> {
                    byte[] prefix = args.size() >= 2 ? args.get(1) : new byte[0];
                    if ("*".equals(new String(prefix, StandardCharsets.UTF_8))) prefix = new byte[0];
                    int limit = 100;
                    if (args.size() >= 3) {
                        limit = Integer.parseInt(new String(args.get(2), StandardCharsets.UTF_8));
                    }
                    Map<byte[], byte[]> res = engine.scanPrefix(prefix, limit);
                    writeArrayHeader(out, res.size() * 2);
                    for (Map.Entry<byte[], byte[]> e : res.entrySet()) {
                        writeBulk(out, e.getKey());
                        writeBulk(out, e.getValue());
                    }
                }
                case "FLUSHMEM" -> {
                    engine.flushMemTable();
                    writeSimple(out, "OK");
                }
                case "COMPACT" -> {
                    engine.compact();
                    writeSimple(out, "OK");
                }
                case "INFO", "STATS" -> {
                    LsmEngine.EngineStats st = engine.stats();
                    String info = String.format(Locale.ROOT,
                            "# LogiKV Storage Engine\r\n" +
                            "puts:%d\r\ngets:%d\r\ndeletes:%d\r\nmem_entries:%d\r\nmem_bytes:%d\r\n" +
                            "mem_flushes:%d\r\ncompactions:%d\r\nl0_sstables:%d\r\nl1_sstables:%d\r\n" +
                            "sst_total_bytes:%d\r\nbloom_skips:%d\r\ndisk_block_reads:%d\r\n" +
                            "wal_recovered:%d\r\nwal_truncated_bytes:%d\r\n",
                            st.puts(), st.gets(), st.deletes(), st.memEntries(), st.memBytes(),
                            st.memFlushes(), st.compactions(), st.l0Count(), st.l1Count(),
                            st.totalSstBytes(), st.bloomSkips(), st.diskBlockReads(),
                            st.walRecoveredRecords(), st.walTruncatedBytes());
                    writeBulk(out, info.getBytes(StandardCharsets.UTF_8));
                }
                case "QUIT" -> {
                    writeSimple(out, "OK");
                    return false;
                }
                default -> writeError(out, "ERR unknown command '" + cmd + "'");
            }
        } catch (Exception ex) {
            writeError(out, "ERR " + ex.getMessage());
        }
        return true;
    }

    public static List<byte[]> readCommand(InputStream in) throws IOException {
        int first = in.read();
        if (first < 0) return null;

        if (first == '*') {
            String countLine = readLine(in);
            if (countLine == null) return null;
            int count = Integer.parseInt(countLine.trim());
            List<byte[]> args = new ArrayList<>(Math.max(0, count));
            for (int i = 0; i < count; i++) {
                int marker = in.read();
                if (marker != '$') throw new IOException("Expected '$' bulk string marker");
                String lenLine = readLine(in);
                if (lenLine == null) return null;
                int len = Integer.parseInt(lenLine.trim());
                if (len < 0) {
                    args.add(new byte[0]);
                    continue;
                }
                byte[] buf = readExact(in, len);
                int cr = in.read();
                int lf = in.read();
                if (cr != '\r' || lf != '\n') throw new IOException("Expected CRLF after bulk string");
                args.add(buf);
            }
            return args;
        }

        // Inline command fallback (e.g., telnet/nc)
        ByteArrayOutputStream line = new ByteArrayOutputStream();
        if (first != '\r' && first != '\n') line.write(first);
        if (first != '\n') {
            String rest = readLine(in);
            if (rest != null) line.write(rest.getBytes(StandardCharsets.UTF_8));
        }
        String text = line.toString(StandardCharsets.UTF_8).trim();
        List<byte[]> args = new ArrayList<>();
        if (!text.isEmpty()) {
            for (String tok : text.split("\\s+")) {
                args.add(tok.getBytes(StandardCharsets.UTF_8));
            }
        }
        return args;
    }

    private static String readLine(InputStream in) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream(64);
        int b;
        while ((b = in.read()) >= 0) {
            if (b == '\n') break;
            if (b != '\r') baos.write(b);
        }
        if (b < 0 && baos.size() == 0) return null;
        return baos.toString(StandardCharsets.UTF_8);
    }

    private static byte[] readExact(InputStream in, int len) throws IOException {
        byte[] buf = new byte[len];
        int off = 0;
        while (off < len) {
            int n = in.read(buf, off, len - off);
            if (n < 0) throw new IOException("Unexpected EOF");
            off += n;
        }
        return buf;
    }

    public static void writeSimple(OutputStream out, String msg) throws IOException {
        out.write(('+' + msg + "\r\n").getBytes(StandardCharsets.UTF_8));
    }

    public static void writeError(OutputStream out, String msg) throws IOException {
        out.write(('-' + msg + "\r\n").getBytes(StandardCharsets.UTF_8));
    }

    public static void writeInteger(OutputStream out, long val) throws IOException {
        out.write((':' + Long.toString(val) + "\r\n").getBytes(StandardCharsets.UTF_8));
    }

    public static void writeArrayHeader(OutputStream out, int len) throws IOException {
        out.write(('*' + Integer.toString(len) + "\r\n").getBytes(StandardCharsets.UTF_8));
    }

    public static void writeBulk(OutputStream out, byte[] data) throws IOException {
        if (data == null) {
            out.write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
            return;
        }
        out.write(('$' + Integer.toString(data.length) + "\r\n").getBytes(StandardCharsets.UTF_8));
        out.write(data);
        out.write("\r\n".getBytes(StandardCharsets.UTF_8));
    }

    public static byte[] encodeRespArray(String... tokens) {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try {
            writeArrayHeader(baos, tokens.length);
            for (String t : tokens) {
                writeBulk(baos, t.getBytes(StandardCharsets.UTF_8));
            }
        } catch (IOException ignored) {
        }
        return baos.toByteArray();
    }

    @Override
    public void close() throws IOException {
        running = false;
        try { serverSocket.close(); } catch (IOException ignored) {}
        executor.shutdownNow();
    }
}
