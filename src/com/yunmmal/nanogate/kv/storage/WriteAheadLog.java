package com.yunmmal.nanogate.kv.storage;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.function.BiConsumer;
import java.util.zip.CRC32;

/**
 * Append-only Write-Ahead Log (WAL) with per-record CRC32 integrity protection.
 * On crash recovery, detects partial/torn tail writes and truncates cleanly to the last valid record boundary.
 */
public final class WriteAheadLog implements Closeable {
    public record RecoveryReport(int recoveredRecords, long validBytes, long truncatedTailBytes) {}

    private final Path path;
    private final FileChannel channel;
    private final boolean syncOnWrite;

    public WriteAheadLog(Path path, boolean syncOnWrite) throws IOException {
        this.path = path;
        this.syncOnWrite = syncOnWrite;
        this.channel = FileChannel.open(
                path,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.APPEND);
    }

    public Path path() {
        return path;
    }

    public synchronized void append(byte[] key, ValueEntry entry) throws IOException {
        byte[] val = entry.value() != null ? entry.value() : new byte[0];
        int payloadLen = 1 + 8 + 8 + 4 + 4 + key.length + val.length;
        ByteBuffer payload = ByteBuffer.allocate(payloadLen);
        payload.put((byte) (entry.tombstone() ? 1 : 0));
        payload.putLong(entry.seqNo());
        payload.putLong(entry.expireAtMillis());
        payload.putInt(key.length);
        payload.putInt(val.length);
        payload.put(key);
        payload.put(val);

        CRC32 crc = new CRC32();
        crc.update(payload.array());
        int crcVal = (int) crc.getValue();

        ByteBuffer frame = ByteBuffer.allocate(8 + payloadLen);
        frame.putInt(payloadLen);
        frame.putInt(crcVal);
        frame.put(payload.array());
        frame.flip();

        while (frame.hasRemaining()) {
            channel.write(frame);
        }
        if (syncOnWrite) {
            channel.force(false);
        }
    }

    public synchronized void flush() throws IOException {
        channel.force(false);
    }

    public static RecoveryReport recover(Path walPath, BiConsumer<byte[], ValueEntry> consumer) throws IOException {
        if (!Files.exists(walPath)) {
            return new RecoveryReport(0, 0, 0);
        }

        long fileSize = Files.size(walPath);
        int recovered = 0;
        long validOffset = 0;

        try (FileChannel ch = FileChannel.open(walPath, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            ByteBuffer header = ByteBuffer.allocate(8);
            while (validOffset + 8 <= fileSize) {
                header.clear();
                int hr = readFullyAt(ch, header, validOffset);
                if (hr < 8) break;
                header.flip();
                int payloadLen = header.getInt();
                int expectedCrc = header.getInt();

                if (payloadLen < 25 || payloadLen > 64 * 1024 * 1024 || validOffset + 8L + payloadLen > fileSize) {
                    break; // Torn header or truncated record at tail
                }

                ByteBuffer payload = ByteBuffer.allocate(payloadLen);
                int pr = readFullyAt(ch, payload, validOffset + 8);
                if (pr < payloadLen) break;

                CRC32 crc = new CRC32();
                crc.update(payload.array());
                if ((int) crc.getValue() != expectedCrc) {
                    break; // Corrupted tail record
                }

                payload.flip();
                boolean tombstone = payload.get() != 0;
                long seqNo = payload.getLong();
                long expireAt = payload.getLong();
                int keyLen = payload.getInt();
                int valLen = payload.getInt();
                if (keyLen < 0 || valLen < 0 || 25 + keyLen + valLen != payloadLen) {
                    break;
                }
                byte[] key = new byte[keyLen];
                byte[] val = new byte[valLen];
                payload.get(key);
                payload.get(val);

                consumer.accept(key, new ValueEntry(tombstone ? null : val, tombstone, expireAt, seqNo));
                validOffset += 8L + payloadLen;
                recovered++;
            }

            long truncated = fileSize - validOffset;
            if (truncated > 0) {
                ch.truncate(validOffset);
                ch.force(true);
            }
            return new RecoveryReport(recovered, validOffset, truncated);
        }
    }

    private static int readFullyAt(FileChannel ch, ByteBuffer dst, long position) throws IOException {
        int total = 0;
        while (dst.hasRemaining()) {
            int n = ch.read(dst, position + total);
            if (n < 0) break;
            total += n;
        }
        return total;
    }

    @Override
    public synchronized void close() throws IOException {
        channel.close();
    }
}
