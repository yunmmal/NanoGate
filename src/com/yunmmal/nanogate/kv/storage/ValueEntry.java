package com.yunmmal.nanogate.kv.storage;

public record ValueEntry(byte[] value, boolean tombstone, long expireAtMillis, long seqNo) {
    public static final long NO_EXPIRE = 0L;

    public boolean isExpired(long nowMillis) {
        return expireAtMillis > 0L && nowMillis >= expireAtMillis;
    }

    public boolean isVisible(long nowMillis) {
        return !tombstone && !isExpired(nowMillis);
    }

    public int estimatedMemoryBytes(int keyLen) {
        return 48 + keyLen + (value != null ? value.length : 0);
    }
}
