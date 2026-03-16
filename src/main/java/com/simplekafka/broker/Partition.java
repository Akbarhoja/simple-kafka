package com.simplekafka.broker;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.*;

public class Partition {

    private static final long SEGMENT_SIZE = 1024 * 1024; // 1MB

    private final int id;
    private final String baseDir;

    private final AtomicLong nextOffset = new AtomicLong(0);

    private final ReadWriteLock lock = new ReentrantReadWriteLock();

    private RandomAccessFile activeLogFile;
    private FileChannel activeLogChannel;

    private final List<SegmentInfo> segments = new ArrayList<>();

    public Partition(int id, String baseDir) throws IOException {
        this.id = id;
        this.baseDir = baseDir;

        initialize();
    }

    private void initialize() throws IOException {

        File dir = new File(baseDir);

        if (!dir.exists()) {
            dir.mkdirs();
        }

        File[] files = dir.listFiles((d, name) -> name.endsWith(".log"));

        if (files != null) {
            for (File f : files) {

                long baseOffset = Long.parseLong(f.getName().replace(".log", ""));

                segments.add(new SegmentInfo(baseOffset, f));
            }
        }

        segments.sort(Comparator.comparingLong(s -> s.baseOffset));

        if (segments.isEmpty()) {

            createNewSegment(0);

        } else {

            SegmentInfo last = segments.get(segments.size() - 1);

            openSegmentForAppend(last);

            nextOffset.set(last.baseOffset);
        }
    }

    public long append(byte[] message) throws IOException {

        lock.writeLock().lock();

        try {

            long offset = nextOffset.getAndIncrement();

            ByteBuffer buffer = ByteBuffer.allocate(4 + message.length);

            buffer.putInt(message.length);
            buffer.put(message);

            buffer.flip();

            activeLogChannel.write(buffer);

            activeLogChannel.force(true);

            return offset;

        } finally {

            lock.writeLock().unlock();
        }
    }

    public List<byte[]> readMessages(long offset, int maxBytes) throws IOException {

        lock.readLock().lock();

        try {

            List<byte[]> messages = new ArrayList<>();

            for (SegmentInfo seg : segments) {

                try (RandomAccessFile file = new RandomAccessFile(seg.file, "r")) {

                    FileChannel channel = file.getChannel();

                    long pos = 0;

                    while (pos < channel.size()) {

                        ByteBuffer sizeBuf = ByteBuffer.allocate(4);

                        channel.read(sizeBuf, pos);

                        sizeBuf.flip();

                        int size = sizeBuf.getInt();

                        ByteBuffer msgBuf = ByteBuffer.allocate(size);

                        channel.read(msgBuf, pos + 4);

                        msgBuf.flip();

                        byte[] msg = new byte[size];

                        msgBuf.get(msg);

                        messages.add(msg);

                        pos += 4 + size;

                        if (pos >= maxBytes) break;
                    }
                }
            }

            return messages;

        } finally {

            lock.readLock().unlock();
        }
    }

    private void createNewSegment(long baseOffset) throws IOException {

        String name = String.format("%020d.log", baseOffset);

        File file = new File(baseDir, name);

        file.createNewFile();

        SegmentInfo seg = new SegmentInfo(baseOffset, file);

        segments.add(seg);

        openSegmentForAppend(seg);
    }

    private void openSegmentForAppend(SegmentInfo segment) throws IOException {

        if (activeLogChannel != null) {
            activeLogChannel.close();
        }

        if (activeLogFile != null) {
            activeLogFile.close();
        }

        activeLogFile = new RandomAccessFile(segment.file, "rw");

        activeLogChannel = activeLogFile.getChannel();

        activeLogChannel.position(activeLogChannel.size());
    }

    private static class SegmentInfo {

        long baseOffset;

        File file;

        SegmentInfo(long baseOffset, File file) {
            this.baseOffset = baseOffset;
            this.file = file;
        }
    }
}