/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.store.kahadb.disk.page;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.RandomAccessFile;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Properties;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.Adler32;
import java.util.zip.Checksum;

import org.apache.activemq.store.kahadb.disk.util.Sequence;
import org.apache.activemq.store.kahadb.disk.util.SequenceSet;
import org.apache.activemq.util.DataByteArrayOutputStream;
import org.apache.activemq.util.IOExceptionSupport;
import org.apache.activemq.util.IOHelper;
import org.apache.activemq.util.IntrospectionSupport;
import org.apache.activemq.util.LFUCache;
import org.apache.activemq.util.LRUCache;
import org.apache.activemq.util.RecoverableRandomAccessFile;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A PageFile provides you random access to fixed sized disk pages. This object is not thread safe and therefore access to it should
 * be externally synchronized.
 * <p/>
 * The file has 3 parts:
 * Metadata Space: 4k : Reserved metadata area. Used to store persistent config about the file.
 * Recovery Buffer Space: Page Size * 1000 : This is a redo log used to prevent partial page writes from making the file inconsistent
 * Page Space: The pages in the page file.
 */
public class PageFile {

    private static final String PAGEFILE_SUFFIX = ".data";
    private static final String RECOVERY_FILE_SUFFIX = ".redo";
    private static final String FREE_FILE_SUFFIX = ".free";

    // 4k Default page size.
    public static final int DEFAULT_PAGE_SIZE = Integer.getInteger("defaultPageSize", 1024*4);
    public static final int DEFAULT_WRITE_BATCH_SIZE = Integer.getInteger("defaultWriteBatchSize", 1000);
    public static final int DEFAULT_PAGE_CACHE_SIZE = Integer.getInteger("defaultPageCacheSize", 100);;

    private static final int RECOVERY_FILE_HEADER_SIZE = 1024 * 4;
    private static final int PAGE_FILE_HEADER_SIZE = 1024 * 4;

    // Recovery header is (long offset)
    private static final Logger LOG = LoggerFactory.getLogger(PageFile.class);

    // A PageFile will use a couple of files in this directory
    private final File directory;
    // And the file names in that directory will be based on this name.
    private final String name;

    // File handle used for reading pages..
    private RecoverableRandomAccessFile readFile;
    // File handle used for writing pages..
    private RecoverableRandomAccessFile writeFile;
    // File handle used for writing pages..
    private RecoverableRandomAccessFile recoveryFile;

    // The size of pages
    private int pageSize = DEFAULT_PAGE_SIZE;

    // The minimum number of space allocated to the recovery file in number of pages.
    private int recoveryFileMinPageCount = 1000;
    // The max size that we let the recovery file grow to.. ma exceed the max, but the file will get resize
    // to this max size as soon as  possible.
    private int recoveryFileMaxPageCount = 10000;
    // The number of pages in the current recovery buffer
    private int recoveryPageCount;

    private final AtomicBoolean loaded = new AtomicBoolean();
    // The number of pages we are aiming to write every time we
    // write to disk.
    int writeBatchSize = DEFAULT_WRITE_BATCH_SIZE;

    // We keep a cache of pages recently used?
    private Map<Long, Page> pageCache;
    // The cache of recently used pages.
    private boolean enablePageCaching = true;
    // How many pages will we keep in the cache?
    private int pageCacheSize = DEFAULT_PAGE_CACHE_SIZE;

    // Should first log the page write to the recovery buffer? Avoids partial
    // page write failures..
    private boolean enableRecoveryFile = true;
    // Will we sync writes to disk. Ensures that data will not be lost after a checkpoint()
    private boolean enableDiskSyncs = true;
    // Will writes be done in an async thread?
    private boolean enabledWriteThread = false;

    // These are used if enableAsyncWrites==true
    private final AtomicBoolean stopWriter = new AtomicBoolean();
    private Thread writerThread;
    private CountDownLatch checkpointLatch;

    // Keeps track of writes that are being written to disk.
    private final TreeMap<Long, PageWrite> writes = new TreeMap<Long, PageWrite>();

    // Keeps track of free pages.
    private final AtomicLong nextFreePageId = new AtomicLong();
    private SequenceSet freeList = new SequenceSet();

    // package visibility for testing
    final AtomicReference<SequenceSet> recoveredFreeList = new AtomicReference<>();
    private final AtomicReference<SequenceSet> trackingFreeDuringRecovery = new AtomicReference<>();

    private final AtomicLong nextTxid = new AtomicLong();

    // Persistent settings stored in the page file.
    private MetaData metaData;

    private final HashMap<File, RandomAccessFile> tmpFilesForRemoval = new HashMap<>();

    private boolean useLFRUEviction = false;
    private float LFUEvictionFactor = 0.2f;

    // Compaction config
    private PageFileCompactionStrategy compactionStrategy = PageFileCompactionStrategy.NEVER;

    // The ratio of the minimum amount of free pages to keep
    // The default will keep a minimum of 10% of free pages, relative to the
    // current size of the file when compaction is started.
    // For example, if the file has 1000 pages and 500 are free at the end of the file,
    // 400 would be removed and 100 would be kept (100 is 10% of 1000). This would leave
    // a file with 500 pages used + 100 free
    private float minFreePageCompactionRatio = .1F;

    // The ratio of the maximum amount of free pages to allow before triggering compaction.
    // The default will trigger a compaction attempt if the percentage of free pages
    // hits 30% of the total file size.
    // For example, if the file has 1000 pages and 350 are free at the end of the file, this
    // is greater than 30% so we'd truncate the file. If minFreePageCompactionRatio is kept
    // as the default of 10%, 250 pages would be removed leaving 100.
    private float maxFreePageCompactionRatio = .3F;

    public enum PageFileCompactionStrategy {
        TRUNCATION, NEVER;

        public boolean isNever() {
            return this == NEVER;
        }
    }

    /**
     * Use to keep track of updated pages which have not yet been committed.
     */
    static class PageWrite {
        Page page;
        byte[] current;
        byte[] diskBound;
        long currentLocation = -1;
        long diskBoundLocation = -1;
        File tmpFile;
        int length;

        public PageWrite(Page page, byte[] data) {
            this.page = page;
            current = data;
        }

        public PageWrite(Page page, long currentLocation, int length, File tmpFile) {
            this.page = page;
            this.currentLocation = currentLocation;
            this.tmpFile = tmpFile;
            this.length = length;
        }

        public void setCurrent(Page page, byte[] data) {
            this.page = page;
            current = data;
            currentLocation = -1;
        }

        public void setCurrentLocation(Page page, long location, int length) {
            this.page = page;
            this.currentLocation = location;
            this.length = length;
            this.current = null;
        }

        @Override
        public String toString() {
            return "[PageWrite:" + page.getPageId() + "-" + page.getType() + "]";
        }

        @SuppressWarnings("unchecked")
        public Page getPage() {
            return page;
        }

        public byte[] getDiskBound(HashMap<File, RandomAccessFile> tmpFiles) throws IOException {
            if (diskBound == null && diskBoundLocation != -1) {
                diskBound = new byte[length];
                if (tmpFiles.containsKey(tmpFile) && tmpFiles.get(tmpFile).getChannel().isOpen()) {
                    RandomAccessFile file = tmpFiles.get(tmpFile);
                    file.seek(diskBoundLocation);
                    file.read(diskBound);
                } else {
                    try (RandomAccessFile file = new RandomAccessFile(tmpFile, "r")) {
                        file.seek(diskBoundLocation);
                        file.read(diskBound);
                    }
                }
                diskBoundLocation = -1;
            }
            return diskBound;
        }

        void begin() {
            if (currentLocation != -1) {
                diskBoundLocation = currentLocation;
            } else {
                diskBound = current;
            }
            current = null;
            currentLocation = -1;
        }

        /**
         * @return true if there is no pending writes to do.
         */
        boolean done() {
            diskBoundLocation = -1;
            diskBound = null;
            return current == null || currentLocation == -1;
        }

        boolean isDone() {
            return diskBound == null && diskBoundLocation == -1 && current == null && currentLocation == -1;
        }
    }

    /**
     * The MetaData object hold the persistent data associated with a PageFile object.
     */
    public static class MetaData {

        String fileType;
        String fileTypeVersion;

        long metaDataTxId = -1;
        int pageSize;
        boolean cleanShutdown;
        long lastTxId;
        long freePages;

        public String getFileType() {
            return fileType;
        }

        public void setFileType(String fileType) {
            this.fileType = fileType;
        }

        public String getFileTypeVersion() {
            return fileTypeVersion;
        }

        public void setFileTypeVersion(String version) {
            this.fileTypeVersion = version;
        }

        public long getMetaDataTxId() {
            return metaDataTxId;
        }

        public void setMetaDataTxId(long metaDataTxId) {
            this.metaDataTxId = metaDataTxId;
        }

        public int getPageSize() {
            return pageSize;
        }

        public void setPageSize(int pageSize) {
            this.pageSize = pageSize;
        }

        public boolean isCleanShutdown() {
            return cleanShutdown;
        }

        public void setCleanShutdown(boolean cleanShutdown) {
            this.cleanShutdown = cleanShutdown;
        }

        public long getLastTxId() {
            return lastTxId;
        }

        public void setLastTxId(long lastTxId) {
            this.lastTxId = lastTxId;
        }

        public long getFreePages() {
            return freePages;
        }

        public void setFreePages(long value) {
            this.freePages = value;
        }
    }

    public Transaction tx() {
        assertLoaded();
        return new Transaction(this);
    }

    /**
     * Creates a PageFile in the specified directory who's data files are named by name.
     */
    public PageFile(File directory, String name) {
        this.directory = directory;
        this.name = name;
    }

    /**
     * Deletes the files used by the PageFile object.  This method can only be used when this object is not loaded.
     *
     * @throws IOException           if the files cannot be deleted.
     * @throws IllegalStateException if this PageFile is loaded
     */
    public void delete() throws IOException {
        if (loaded.get()) {
            throw new IllegalStateException("Cannot delete page file data when the page file is loaded");
        }
        delete(getMainPageFile());
        delete(getFreeFile());
        delete(getRecoveryFile());
    }

    public void archive() throws IOException {
        if (loaded.get()) {
            throw new IllegalStateException("Cannot delete page file data when the page file is loaded");
        }
        long timestamp = System.currentTimeMillis();
        archive(getMainPageFile(), String.valueOf(timestamp));
        archive(getFreeFile(), String.valueOf(timestamp));
        archive(getRecoveryFile(), String.valueOf(timestamp));
    }

    /**
     * @param file
     */
    private void delete(File file) {
        IOHelper.deleteFileNonBlocking(file);
    }

    private void archive(File file, String suffix) throws IOException {
        if (file.exists()) {
            final File archiveFile = new File(file.getPath() + "-" + suffix);
            IOHelper.renameFile(file, archiveFile);
        }
    }

    /**
     * Loads the page file so that it can be accessed for read/write purposes.  This allocates OS resources.  If this is the
     * first time the page file is loaded, then this creates the page file in the file system.
     *
     * @throws IOException           If the page file cannot be loaded. This could be cause the existing page file is corrupt is a bad version or if
     *                               there was a disk error.
     * @throws IllegalStateException If the page file was already loaded.
     */
    public void load() throws IOException, IllegalStateException {
        if (loaded.compareAndSet(false, true)) {
            if (maxFreePageCompactionRatio < minFreePageCompactionRatio) {
                throw new IllegalStateException("minFreePageCompactionRatio is greater than maxFreePageCompactionRatio");
            }

            if (enablePageCaching) {
                if (isUseLFRUEviction()) {
                    pageCache = Collections.synchronizedMap(new LFUCache<Long, Page>(pageCacheSize, getLFUEvictionFactor()));
                } else {
                    pageCache = Collections.synchronizedMap(new LRUCache<Long, Page>(pageCacheSize, pageCacheSize, 0.75f, true));
                }
            }

            File file = getMainPageFile();
            IOHelper.mkdirs(file.getParentFile());
            writeFile = new RecoverableRandomAccessFile(file, "rw", false);
            readFile = new RecoverableRandomAccessFile(file, "r");

            if (readFile.length() > 0) {
                // Load the page size setting cause that can't change once the file is created.
                loadMetaData();
                pageSize = metaData.getPageSize();
            } else {
                // Store the page size setting cause that can't change once the file is created.
                metaData = new MetaData();
                metaData.setFileType(PageFile.class.getName());
                metaData.setFileTypeVersion("1");
                metaData.setPageSize(getPageSize());
                metaData.setCleanShutdown(true);
                metaData.setFreePages(-1);
                metaData.setLastTxId(0);
                storeMetaData();
            }

            if (enableRecoveryFile) {
                recoveryFile = new RecoverableRandomAccessFile(getRecoveryFile(), "rw");
            }

            if (metaData.isCleanShutdown()) {
                nextTxid.set(metaData.getLastTxId() + 1);
                if (metaData.getFreePages() > 0) {
                    loadFreeList();
                }
            } else {
                LOG.debug(toString() + ", Recovering page file...");
                nextTxid.set(redoRecoveryUpdates());
                trackingFreeDuringRecovery.set(new SequenceSet());
            }

            if (writeFile.length() < PAGE_FILE_HEADER_SIZE) {
                throw new IllegalStateException("File " + file + " is corrupt, length of "
                    + writeFile.length() + " is less than page file header size of " + PAGE_FILE_HEADER_SIZE);
            }
            nextFreePageId.set((writeFile.length() - PAGE_FILE_HEADER_SIZE) / pageSize);

            metaData.setCleanShutdown(false);
            storeMetaData();
            getFreeFile().delete();
            startWriter();
            if (trackingFreeDuringRecovery.get() != null) {
                asyncFreePageRecovery(nextFreePageId.get());
            }
        } else {
            throw new IllegalStateException("Cannot load the page file when it is already loaded.");
        }
    }

    private void asyncFreePageRecovery(final long lastRecoveryPage) {
        Thread thread = new Thread("KahaDB Index Free Page Recovery") {
            @Override
            public void run() {
                try {
                    recoverFreePages(lastRecoveryPage);
                } catch (Throwable e) {
                    if (loaded.get()) {
                        LOG.warn("Error recovering index free page list", e);
                    }
                }
            }
        };
        thread.setPriority(Thread.NORM_PRIORITY);
        thread.setDaemon(true);
        thread.start();
    }

    private void recoverFreePages(final long lastRecoveryPage) throws Exception {
        LOG.info(toString() + ". Recovering pageFile free list due to prior unclean shutdown..");
        SequenceSet newFreePages = new SequenceSet();
        // need new pageFile instance to get unshared readFile
        PageFile recoveryPageFile = new PageFile(directory, name);
        recoveryPageFile.loadForRecovery(nextFreePageId.get());
        try {
            for (Iterator<Page> i = new Transaction(recoveryPageFile).iterator(true); i.hasNext(); ) {
                Page page = i.next();

                if (page.getPageId() >= lastRecoveryPage) {
                    break;
                }

                if (page.getType() == Page.PAGE_FREE_TYPE) {
                    newFreePages.add(page.getPageId());
                }
            }
        } finally {
            recoveryPageFile.readFile.close();
        }

        LOG.info(toString() + ". Recovered pageFile free list of size: " + newFreePages.rangeSize());
        if (!newFreePages.isEmpty()) {

            // allow flush (with index lock held) to merge eventually
            recoveredFreeList.lazySet(newFreePages);
        } else {
            // If there is no free pages, set trackingFreeDuringRecovery to allow the broker to have a clean shutdown
            trackingFreeDuringRecovery.set(null);
        }
    }

    private void loadForRecovery(long nextFreePageIdSnap) throws Exception {
        loaded.set(true);
        enablePageCaching = false;
        File file = getMainPageFile();
        readFile = new RecoverableRandomAccessFile(file, "r");
        loadMetaData();
        pageSize = metaData.getPageSize();
        enableRecoveryFile = false;
        nextFreePageId.set(nextFreePageIdSnap);
    }


    /**
     * Unloads a previously loaded PageFile.  This deallocates OS related resources like file handles.
     * once unloaded, you can no longer use the page file to read or write Pages.
     *
     * @throws IOException           if there was a disk error occurred while closing the down the page file.
     * @throws IllegalStateException if the PageFile is not loaded
     */
    public void unload() throws IOException {
        if (loaded.compareAndSet(true, false)) {
            try {
                flush();
                try {
                    stopWriter();
                } catch (InterruptedException e) {
                    throw new InterruptedIOException();
                }

                if (freeList.isEmpty()) {
                    metaData.setFreePages(0);
                } else {
                    storeFreeList();
                    metaData.setFreePages(freeList.size());
                }

                metaData.setLastTxId(nextTxid.get() - 1);
                if (trackingFreeDuringRecovery.get() != null) {
                    // async recovery incomplete, will have to try again
                    metaData.setCleanShutdown(false);
                } else {
                    metaData.setCleanShutdown(true);
                }
                storeMetaData();
            } finally {
                // flush() can be interrupted before the writer thread has drained its
                // queue, so make sure it has exited: the handles below must not be
                // closed while it is still writing through them. stopWriter() is
                // idempotent, so repeating it on the normal path is harmless.
                try {
                    stopWriter();
                } catch (InterruptedException ignored) {
                    // already failing, the handles are still released below
                }
                // the page file is unusable once loaded is false, so the handles are
                // released even when one of the steps above failed
                if (readFile != null) {
                    readFile.close();
                    readFile = null;
                    writeFile.close();
                    writeFile = null;
                    if (enableRecoveryFile) {
                        recoveryFile.close();
                        recoveryFile = null;
                    }
                    freeList.clear();
                    if (pageCache != null) {
                        pageCache = null;
                    }
                    synchronized (writes) {
                        writes.clear();
                    }
                }
            }
        } else {
            throw new IllegalStateException("Cannot unload the page file when it is not loaded");
        }
    }

    public boolean isLoaded() {
        return loaded.get();
    }

    public boolean isCleanShutdown() {
        return metaData != null && metaData.isCleanShutdown();
    }

    public void allowIOResumption() {
        loaded.set(true);
    }

    /**
     * Flush and sync all write buffers to disk.
     *
     * @throws IOException If an disk error occurred.
     */
    public void flush() throws IOException {

        if (enabledWriteThread && stopWriter.get()) {
            throw new IOException("Page file already stopped: checkpointing is not allowed");
        }

        SequenceSet recovered = recoveredFreeList.get();
        if (recovered != null) {
            recoveredFreeList.lazySet(null);
            SequenceSet inUse = trackingFreeDuringRecovery.get();
            recovered.remove(inUse);
            freeList.merge(recovered);

            // all set for clean shutdown
            trackingFreeDuringRecovery.set(null);
            inUse.clear();
        }

        // Setup a latch that gets notified when all buffered writes hits the disk.
        CountDownLatch checkpointLatch;
        synchronized (writes) {
            if (writes.isEmpty()) {
                return;
            }
            if (enabledWriteThread) {
                if (this.checkpointLatch == null) {
                    this.checkpointLatch = new CountDownLatch(1);
                }
                checkpointLatch = this.checkpointLatch;
                writes.notify();
            } else {
                writeBatch();
                return;
            }
        }
        try {
            checkpointLatch.await();
        } catch (InterruptedException e) {
            InterruptedIOException ioe = new InterruptedIOException();
            ioe.initCause(e);
            throw ioe;
        }
    }

    /**
     * Compact the PageFile if needed. The only supported strategy is truncation,
     * but future strategies may be added.
     * <p>
     * PageFile is a contiguous block of pages and new pages get allocated
     * as space is needed. If pages are no longer needed anymore, they are
     * marked as free so they can be re-used. This normally works well
     * for workflows that are consistent.
     * <p>
     * However, sometimes it's possible to end up with a large number of free
     * pages and wasted space. An example is an unusual backlog of data on
     * a destination. This can cause a huge increase in the PageFile size to
     * track the messages. Once the backlog is gone, the PageFile has a lot
     * of free pages and is huge and will never shrink.
     * <p>
     * Truncation helps in this scenario by simply truncating the file and
     * removing the excess free pages. This works well because all we need
     * to do is remove the free pages from the tracking and then simply
     * set the length of the file to the new size which is nearly instant time,
     * so there is no noticeable performance impact.
     * <p>
     * One major limitation to note is that this strategy only works if the free pages are
     * at the end of the file. If the free pages are in the middle of the file
     * his won't work so we can't shrink the file. This could happen, for example, if a new
     * destination was created while thre was a big backlog and it was written
     * to the index. This situation will hopefully be addressed in a future
     * compaction update as it is a more complex to handle and will likely require
     * a different compaction strategy such as defragging first or rewriting the file.
     *
     * @throws IOException
     */
    public void compact() throws IOException {
        if (compactionStrategy.isNever()) {
            LOG.debug("Skipping PageFile compaction check, compaction is disabled.");
            return;
        }

        LOG.debug("Beginning PageFile compaction check.");

        // Don't compact if we have not finished free page recovery
        if (trackingFreeDuringRecovery.get() != null) {
            LOG.debug("Skipping compaction, async recovery not finished");
            return;
        }

        // diskSize computed by checking nextFreePageId
        long diskSize = getDiskSize();

        // Disk size of the free pages in the page file
        long freePageCount = getFreePageCount();
        long totalPageCount = getPageCount();
        long maxFreePages = Math.round(totalPageCount * maxFreePageCompactionRatio);

        // Only attempt to compact if we have reached the maximum ratio of free pages
        // that is configured.
        if (freePageCount < maxFreePages) {
            double freePageRatio = Math.round((double)freePageCount / totalPageCount * 100d) / 100d;
            LOG.debug("Skipping compaction, page file freePageRatio {} is less than "
              + "configured maxFreePageCompactionRatio {}", String.format("%,.2f", freePageRatio), maxFreePageCompactionRatio);
            return;
        }

        // Get the last sequence of contiguous set of free pages in the file
        // This block could be either in the middle of the file somewhere or
        // at the end of the file
        final Sequence lastFreeSeq = freeList.getTail();

        // Sanity check, should not happen if we have a free page ratio
        if (lastFreeSeq == null) {
            LOG.warn("Skipping compaction, no free pages");
            return;
        }

        // If we have a block of free pages then check if it is
        // at the end of the file.
        //
        // If the offset of the last free page + the size of a page
        // (to account for the nextFreePage that was allocated already)
        // equals the disk size then there are no in use pages after this block.
        if (toOffset(lastFreeSeq.getLast()) + pageSize != diskSize) {
            LOG.debug("Unable to compact, last free page block is not at the end of the file");
            return;
        }

        long minFreePages = Math.round(totalPageCount * minFreePageCompactionRatio);

        // we must keep a minimum number of free pages so find the point
        // where we can truncate without removing too many pages
        long maxPagesToTruncate = freePageCount - minFreePages;
        if (maxPagesToTruncate <= 0) {
            LOG.debug("Unable to compact, maxPagesToTruncate is {}", maxPagesToTruncate);
            return;
        }

        final Sequence freePagesToDelete;
        // If the block of free pages is larger than the max we need to truncate
        // then we can split the sequence to only delete the max
        if (lastFreeSeq.range() > maxPagesToTruncate) {
            var last = lastFreeSeq.getLast();
            var updatedFirst = (last - maxPagesToTruncate) + 1;
            freePagesToDelete = new Sequence(updatedFirst, last);
        } else {
            freePagesToDelete = lastFreeSeq;
        }

        // sync on writes to block the async thread from trying to write while
        // we are updating the file and truncating
        synchronized (writes) {
            // Generally this should be empty but need to verify
            if (!writes.isEmpty()) {
                LOG.warn("Skipping compaction, writes are in flight.");
                return;
            }

            LOG.debug("Free pages to be deleted, Count:{}, Size:{}",
                    freePagesToDelete.range(), pageSize * freePagesToDelete.range());

            if (enablePageCaching) {
                pageCache.keySet().removeIf(freePagesToDelete::contains);
            }

            long newDiskSize = toOffset(freePagesToDelete.getFirst());
            LOG.debug("Truncating page file to length: {}", newDiskSize);

            // Remove the free pages from the freeList tracking
            if (freePagesToDelete == lastFreeSeq) {
                freeList.removeLastSequence();
            } else {
                freeList.remove(freePagesToDelete);
            }
            nextFreePageId.getAndAdd(-freePagesToDelete.range());

            // Now that metadata is all updated, we can truncate the file
            // This should be the last step to make sure there is no issue
            // updating any of the metadata/tracking before truncation
            writeFile.getRaf().setLength(newDiskSize);
            if (enableDiskSyncs) {
                writeFile.sync();
            }

            LOG.debug("Page file was compacted, page count:{}, free page count:{}, length:{}",
                    getPageCount(), getFreePageCount(), getPageCount() * pageSize);
        }
    }


    @Override
    public String toString() {
        return "Page File: " + getMainPageFile();
    }

    ///////////////////////////////////////////////////////////////////
    // Private Implementation Methods
    ///////////////////////////////////////////////////////////////////
    private File getMainPageFile() {
        return new File(directory, IOHelper.toFileSystemSafeName(name) + PAGEFILE_SUFFIX);
    }

    public File getFreeFile() {
        return new File(directory, IOHelper.toFileSystemSafeName(name) + FREE_FILE_SUFFIX);
    }

    public File getRecoveryFile() {
        return new File(directory, IOHelper.toFileSystemSafeName(name) + RECOVERY_FILE_SUFFIX);
    }

    public long toOffset(long pageId) {
        return PAGE_FILE_HEADER_SIZE + (pageId * pageSize);
    }

    private void loadMetaData() throws IOException {

        ByteArrayInputStream is;
        MetaData v1 = new MetaData();
        MetaData v2 = new MetaData();
        try {
            Properties p = new Properties();
            byte[] d = new byte[PAGE_FILE_HEADER_SIZE / 2];
            readFile.seek(0);
            readFile.readFully(d);
            is = new ByteArrayInputStream(d);
            p.load(is);
            IntrospectionSupport.setProperties(v1, p);
        } catch (IOException e) {
            v1 = null;
        }

        try {
            Properties p = new Properties();
            byte[] d = new byte[PAGE_FILE_HEADER_SIZE / 2];
            readFile.seek(PAGE_FILE_HEADER_SIZE / 2);
            readFile.readFully(d);
            is = new ByteArrayInputStream(d);
            p.load(is);
            IntrospectionSupport.setProperties(v2, p);
        } catch (IOException e) {
            v2 = null;
        }

        if (v1 == null && v2 == null) {
            throw new IOException("Could not load page file meta data");
        }

        if (v1 == null || v1.metaDataTxId < 0) {
            metaData = v2;
        } else if (v2 == null || v1.metaDataTxId < 0) {
            metaData = v1;
        } else if (v1.metaDataTxId == v2.metaDataTxId) {
            metaData = v1; // use the first since the 2nd could be a partial..
        } else {
            metaData = v2; // use the second cause the first is probably a partial.
        }
    }

    private void storeMetaData() throws IOException {
        // Convert the metadata into a property format
        metaData.metaDataTxId++;
        Properties p = new Properties();
        IntrospectionSupport.getProperties(metaData, p, null);

        ByteArrayOutputStream os = new ByteArrayOutputStream(PAGE_FILE_HEADER_SIZE);
        p.store(os, "");
        if (os.size() > PAGE_FILE_HEADER_SIZE / 2) {
            throw new IOException("Configuation is larger than: " + PAGE_FILE_HEADER_SIZE / 2);
        }
        // Fill the rest with space...
        byte[] filler = new byte[(PAGE_FILE_HEADER_SIZE / 2) - os.size()];
        Arrays.fill(filler, (byte) ' ');
        os.write(filler);
        os.flush();

        byte[] d = os.toByteArray();

        // So we don't loose it.. write it 2 times...
        writeFile.seek(0);
        writeFile.write(d);
        writeFile.sync();
        writeFile.seek(PAGE_FILE_HEADER_SIZE / 2);
        writeFile.write(d);
        writeFile.sync();
    }

    private void storeFreeList() throws IOException {
        try (FileOutputStream os = new FileOutputStream(getFreeFile());
             DataOutputStream dos = new DataOutputStream(os)) {
            SequenceSet.Marshaller.INSTANCE.writePayload(freeList, dos);
        }
    }

    private void loadFreeList() throws IOException {
        freeList.clear();
        try (FileInputStream is = new FileInputStream(getFreeFile());
             DataInputStream dis = new DataInputStream(is)) {
            freeList = SequenceSet.Marshaller.INSTANCE.readPayload(dis);
        }
    }

    ///////////////////////////////////////////////////////////////////
    // Property Accessors
    ///////////////////////////////////////////////////////////////////

    /**
     * Is the recovery buffer used to double buffer page writes.  Enabled by default.
     *
     * @return is the recovery buffer enabled.
     */
    public boolean isEnableRecoveryFile() {
        return enableRecoveryFile;
    }

    /**
     * Sets if the recovery buffer uses to double buffer page writes.  Enabled by default.  Disabling this
     * may potentially cause partial page writes which can lead to page file corruption.
     */
    public void setEnableRecoveryFile(boolean doubleBuffer) {
        assertNotLoaded();
        this.enableRecoveryFile = doubleBuffer;
    }

    /**
     * @return Are page writes synced to disk?
     */
    public boolean isEnableDiskSyncs() {
        return enableDiskSyncs;
    }

    /**
     * Allows you enable syncing writes to disk.
     */
    public void setEnableDiskSyncs(boolean syncWrites) {
        assertNotLoaded();
        this.enableDiskSyncs = syncWrites;
    }

    /**
     * @return the page size
     */
    public int getPageSize() {
        return this.pageSize;
    }

    /**
     * @return the amount of content data that a page can hold.
     */
    public int getPageContentSize() {
        return this.pageSize - Page.PAGE_HEADER_SIZE;
    }

    /**
     * Configures the page size used by the page file.  By default it is 4k.  Once a page file is created on disk,
     * subsequent loads of that file will use the original pageSize.  Once the PageFile is loaded, this setting
     * can no longer be changed.
     *
     * @param pageSize the pageSize to set
     * @throws IllegalStateException once the page file is loaded.
     */
    public void setPageSize(int pageSize) throws IllegalStateException {
        assertNotLoaded();
        this.pageSize = pageSize;
    }

    /**
     * @return true if read page caching is enabled
     */
    public boolean isEnablePageCaching() {
        return this.enablePageCaching;
    }

    /**
     * @param enablePageCaching allows you to enable read page caching
     */
    public void setEnablePageCaching(boolean enablePageCaching) {
        assertNotLoaded();
        this.enablePageCaching = enablePageCaching;
    }

    /**
     * @return the maximum number of pages that will get stored in the read page cache.
     */
    public int getPageCacheSize() {
        return this.pageCacheSize;
    }

    /**
     * @param pageCacheSize Sets the maximum number of pages that will get stored in the read page cache.
     */
    public void setPageCacheSize(int pageCacheSize) {
        assertNotLoaded();
        this.pageCacheSize = pageCacheSize;
    }

    public boolean isEnabledWriteThread() {
        return enabledWriteThread;
    }

    public void setEnableWriteThread(boolean enableAsyncWrites) {
        assertNotLoaded();
        this.enabledWriteThread = enableAsyncWrites;
    }

    public long getDiskSize() throws IOException {
        return toOffset(nextFreePageId.get());
    }

    public boolean isFreePage(long pageId) {
        return freeList.contains(pageId);
    }
    /**
     * @return the number of pages allocated in the PageFile
     */
    public long getPageCount() {
        return nextFreePageId.get();
    }

    public int getRecoveryFileMinPageCount() {
        return recoveryFileMinPageCount;
    }

    public long getFreePageCount() {
        assertLoaded();
        return freeList.rangeSize();
    }

    public void setRecoveryFileMinPageCount(int recoveryFileMinPageCount) {
        assertNotLoaded();
        this.recoveryFileMinPageCount = recoveryFileMinPageCount;
    }

    public int getRecoveryFileMaxPageCount() {
        return recoveryFileMaxPageCount;
    }

    public void setRecoveryFileMaxPageCount(int recoveryFileMaxPageCount) {
        assertNotLoaded();
        this.recoveryFileMaxPageCount = recoveryFileMaxPageCount;
    }

    public int getWriteBatchSize() {
        return writeBatchSize;
    }

    public void setWriteBatchSize(int writeBatchSize) {
        this.writeBatchSize = writeBatchSize;
    }

    public float getLFUEvictionFactor() {
        return LFUEvictionFactor;
    }

    public void setLFUEvictionFactor(float LFUEvictionFactor) {
        this.LFUEvictionFactor = LFUEvictionFactor;
    }

    public boolean isUseLFRUEviction() {
        return useLFRUEviction;
    }

    public void setUseLFRUEviction(boolean useLFRUEviction) {
        this.useLFRUEviction = useLFRUEviction;
    }

    public PageFileCompactionStrategy getCompactionStrategy() {
        return compactionStrategy;
    }

    public void setCompactionStrategy(PageFileCompactionStrategy compactionStrategy) {
        assertNotLoaded();
        this.compactionStrategy = Objects.requireNonNull(compactionStrategy);
    }

    public float getMinFreePageCompactionRatio() {
        return minFreePageCompactionRatio;
    }

    /**
     * The ratio of the minimum amount of free pages to keep.
     * The default will keep a minimum of 10% of free pages, relative to the
     * current size of the file when compaction is started.
     *
     * @param minFreePageCompactionRatio
     */
    public void setMinFreePageCompactionRatio(float minFreePageCompactionRatio) {
        validateCompactionRatio(minFreePageCompactionRatio, "minFreePageCompactionRatio");
        this.minFreePageCompactionRatio = minFreePageCompactionRatio;
    }

    public float getMaxFreePageCompactionRatio() {
        return maxFreePageCompactionRatio;
    }

    /**
     * The ratio of the maximum amount of free pages to allow before triggering compaction.
     * The default will trigger a compaction attempt if the percentage of free pages
     * hits 30% of the total file size.
     *
     * @param maxFreePageCompactionRatio
     */
    public void setMaxFreePageCompactionRatio(float maxFreePageCompactionRatio) {
        validateCompactionRatio(maxFreePageCompactionRatio, "maxFreePageCompactionRatio");
        this.maxFreePageCompactionRatio = maxFreePageCompactionRatio;
    }

    private void validateCompactionRatio(float ratio, String name) {
        assertNotLoaded();
        if (ratio < 0) {
            throw new IllegalArgumentException(name + " must not be negative");
        }
        if  (ratio > 1) {
            throw new IllegalArgumentException(name + " must not be greater than 1");
        }
    }

    ///////////////////////////////////////////////////////////////////
    // Package Protected Methods exposed to Transaction
    ///////////////////////////////////////////////////////////////////

    /**
     * @throws IllegalStateException if the page file is not loaded.
     */
    void assertLoaded() throws IllegalStateException {
        if (!loaded.get()) {
            throw new IllegalStateException("PageFile is not loaded");
        }
    }

    void assertNotLoaded() throws IllegalStateException {
        if (loaded.get()) {
            throw new IllegalStateException("PageFile is loaded");
        }
    }

    /**
     * Allocates a block of free pages that you can write data to.
     *
     * @param count the number of sequential pages to allocate
     * @return the first page of the sequential set.
     * @throws IOException           If an disk error occurred.
     * @throws IllegalStateException if the PageFile is not loaded
     */
    <T> Page<T> allocate(int count) throws IOException {
        assertLoaded();
        if (count <= 0) {
            throw new IllegalArgumentException("The allocation count must be larger than zero");
        }

        Sequence seq = freeList.removeFirstSequence(count);

        // We may need to create new free pages...
        if (seq == null) {

            Page<T> first = null;
            int c = count;

            // Perform the id's only once....
            long pageId = nextFreePageId.getAndAdd(count);
            long writeTxnId = nextTxid.getAndAdd(count);

            while (c-- > 0) {
                Page<T> page = new Page<T>(pageId++);
                page.makeFree(writeTxnId++);

                if (first == null) {
                    first = page;
                }

                addToCache(page);
                DataByteArrayOutputStream out = new DataByteArrayOutputStream(pageSize);
                page.write(out);
                write(page, out.getData());

                // LOG.debug("allocate writing: "+page.getPageId());
            }

            return first;
        }

        Page<T> page = new Page<T>(seq.getFirst());
        page.makeFree(0);
        // LOG.debug("allocated: "+page.getPageId());
        return page;
    }

    long getNextWriteTransactionId() {
        return nextTxid.incrementAndGet();
    }

    synchronized void readPage(long pageId, byte[] data) throws IOException {
        readFile.seek(toOffset(pageId));
        readFile.readFully(data);
    }

    public void freePage(long pageId) {
        freeList.add(pageId);
        removeFromCache(pageId);

        SequenceSet trackFreeDuringRecovery = trackingFreeDuringRecovery.get();
        if (trackFreeDuringRecovery != null) {
            trackFreeDuringRecovery.add(pageId);
        }
    }

    @SuppressWarnings("unchecked")
    private <T> void write(Page<T> page, byte[] data) throws IOException {
        final PageWrite write = new PageWrite(page, data);
        Entry<Long, PageWrite> entry = new Entry<Long, PageWrite>() {
            @Override
            public Long getKey() {
                return write.getPage().getPageId();
            }

            @Override
            public PageWrite getValue() {
                return write;
            }

            @Override
            public PageWrite setValue(PageWrite value) {
                return null;
            }
        };
        Entry<Long, PageWrite>[] entries = new Map.Entry[]{entry};
        write(Arrays.asList(entries));
    }

    void write(Collection<Map.Entry<Long, PageWrite>> updates) throws IOException {
        synchronized (writes) {
            if (enabledWriteThread) {
                while (writes.size() >= writeBatchSize && !stopWriter.get()) {
                    try {
                        writes.wait();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new InterruptedIOException();
                    }
                }
            }

            boolean longTx = false;

            for (Map.Entry<Long, PageWrite> entry : updates) {
                Long key = entry.getKey();
                PageWrite value = entry.getValue();
                PageWrite write = writes.get(key);
                if (write == null) {
                    writes.put(key, value);
                } else {
                    if (value.currentLocation != -1) {
                        write.setCurrentLocation(value.page, value.currentLocation, value.length);
                        write.tmpFile = value.tmpFile;
                        longTx = true;
                    } else {
                        write.setCurrent(value.page, value.current);
                    }
                }
            }

            // Once we start approaching capacity, notify the writer to start writing
            // sync immediately for long txs
            if (longTx || canStartWriteBatch()) {

                if (enabledWriteThread) {
                    writes.notify();
                } else {
                    writeBatch();
                }
            }
        }
    }

    private boolean canStartWriteBatch() {
        int capacityUsed = ((writes.size() * 100) / writeBatchSize);
        if (enabledWriteThread) {
            // The constant 10 here controls how soon write batches start going to disk..
            // would be nice to figure out how to auto tune that value.  Make to small and
            // we reduce through put because we are locking the write mutex too often doing writes
            return capacityUsed >= 10 || checkpointLatch != null;
        } else {
            return capacityUsed >= 80 || checkpointLatch != null;
        }
    }

    ///////////////////////////////////////////////////////////////////
    // Cache Related operations
    ///////////////////////////////////////////////////////////////////
    @SuppressWarnings("unchecked")
    <T> Page<T> getFromCache(long pageId) {
        synchronized (writes) {
            PageWrite pageWrite = writes.get(pageId);
            if (pageWrite != null) {
                return pageWrite.page;
            }
        }

        Page<T> result = null;
        if (enablePageCaching) {
            result = pageCache.get(pageId);
        }
        return result;
    }

    void addToCache(Page page) {
        if (enablePageCaching) {
            pageCache.put(page.getPageId(), page);
        }
    }

    void removeFromCache(long pageId) {
        if (enablePageCaching) {
            pageCache.remove(pageId);
        }
    }

    ///////////////////////////////////////////////////////////////////
    // Internal Double write implementation follows...
    ///////////////////////////////////////////////////////////////////

    private void pollWrites() {
        try {
            while (!stopWriter.get()) {
                // Wait for a notification...
                synchronized (writes) {
                    writes.notifyAll();

                    // If there is not enough to write, wait for a notification...
                    while (writes.isEmpty() && checkpointLatch == null && !stopWriter.get()) {
                        writes.wait(100);
                    }

                    if (writes.isEmpty()) {
                        releaseCheckpointWaiter();
                    }
                }
                writeBatch();
            }
        } catch (Throwable e) {
            LOG.info("An exception was raised while performing poll writes", e);
        } finally {
            releaseCheckpointWaiter();
        }
    }

    private void writeBatch() throws IOException {

        CountDownLatch checkpointLatch;
        ArrayList<PageWrite> batch;
        synchronized (writes) {
            // If there is not enough to write, wait for a notification...

            batch = new ArrayList<PageWrite>(writes.size());
            // build a write batch from the current write cache.
            for (PageWrite write : writes.values()) {
                batch.add(write);
                // Move the current write to the diskBound write, this lets folks update the
                // page again without blocking for this write.
                write.begin();
                if (write.diskBound == null && write.diskBoundLocation == -1) {
                    batch.remove(write);
                }
            }

            // Grab on to the existing checkpoint latch cause once we do this write we can
            // release the folks that were waiting for those writes to hit disk.
            checkpointLatch = this.checkpointLatch;
            this.checkpointLatch = null;
        }

        try {

            // First land the writes in the recovery file
            if (enableRecoveryFile) {
                Checksum checksum = new Adler32();

                recoveryFile.seek(RECOVERY_FILE_HEADER_SIZE);

                for (PageWrite w : batch) {
                    try {
                        checksum.update(w.getDiskBound(tmpFilesForRemoval), 0, pageSize);
                    } catch (Throwable t) {
                        throw IOExceptionSupport.create("Cannot create recovery file. Reason: " + t, t);
                    }
                    recoveryFile.writeLong(w.page.getPageId());
                    recoveryFile.write(w.getDiskBound(tmpFilesForRemoval), 0, pageSize);
                }

                // Record the page writes in the recovery buffer.
                recoveryFile.seek(0);
                // Store the next tx id...
                recoveryFile.writeLong(nextTxid.get());
                // Store the checksum for thw write batch so that on recovery we
                // know if we have a consistent
                // write batch on disk.
                recoveryFile.writeLong(checksum.getValue());
                // Write the # of pages that will follow
                recoveryFile.writeInt(batch.size());

                if (enableDiskSyncs) {
                    recoveryFile.sync();
                }
            }

            for (PageWrite w : batch) {
                writeFile.seek(toOffset(w.page.getPageId()));
                writeFile.write(w.getDiskBound(tmpFilesForRemoval), 0, pageSize);
                w.done();
            }

            if (enableDiskSyncs) {
                writeFile.sync();
            }

        } catch (IOException ioError) {
            LOG.info("Unexpected io error on pagefile write of " + batch.size() + " pages.", ioError);
            // any subsequent write needs to be prefaced with a considered call to redoRecoveryUpdates
            // to ensure disk image is self consistent
            loaded.set(false);
            throw  ioError;
        } finally {
            synchronized (writes) {
                for (PageWrite w : batch) {
                    // If there are no more pending writes, then remove it from
                    // the write cache.
                    if (w.isDone()) {
                        writes.remove(w.page.getPageId());
                        if (w.tmpFile != null && tmpFilesForRemoval.containsKey(w.tmpFile)) {
                            tmpFilesForRemoval.get(w.tmpFile).close();
                            if (!w.tmpFile.delete()) {
                                throw new IOException("Can't delete temporary KahaDB transaction file:" + w.tmpFile);
                            }
                            tmpFilesForRemoval.remove(w.tmpFile);
                        }
                    }
                }
            }

            if (checkpointLatch != null) {
                checkpointLatch.countDown();
            }
        }
    }

    public void removeTmpFile(File file, RandomAccessFile randomAccessFile) throws IOException {
        if (!tmpFilesForRemoval.containsKey(file)) {
            tmpFilesForRemoval.put(file, randomAccessFile);
        } else {
            randomAccessFile.close();
        }
    }

    private long recoveryFileSizeForPages(int pageCount) {
        return RECOVERY_FILE_HEADER_SIZE + ((pageSize + 8L) * pageCount);
    }

    private void releaseCheckpointWaiter() {
        if (checkpointLatch != null) {
            checkpointLatch.countDown();
            checkpointLatch = null;
        }
    }

    /**
     * Inspects the recovery buffer and re-applies any
     * partially applied page writes.
     *
     * @return the next transaction id that can be used.
     */
    private long redoRecoveryUpdates() throws IOException {
        if (!enableRecoveryFile) {
            return 0;
        }
        recoveryPageCount = 0;

        // Are we initializing the recovery file?
        if (recoveryFile.length() == 0) {
            // Write an empty header..
            recoveryFile.write(new byte[RECOVERY_FILE_HEADER_SIZE]);
            return 0;
        }

        // How many recovery pages do we have in the recovery buffer?
        recoveryFile.seek(0);
        long nextTxId = recoveryFile.readLong();
        long expectedChecksum = recoveryFile.readLong();
        int pageCounter = recoveryFile.readInt();

        recoveryFile.seek(RECOVERY_FILE_HEADER_SIZE);
        Checksum checksum = new Adler32();
        LinkedHashMap<Long, byte[]> batch = new LinkedHashMap<Long, byte[]>();
        try {
            for (int i = 0; i < pageCounter; i++) {
                long offset = recoveryFile.readLong();
                byte[] data = new byte[pageSize];
                if (recoveryFile.read(data, 0, pageSize) != pageSize) {
                    // Invalid recovery record, Could not fully read the data". Probably due to a partial write to the recovery buffer
                    return nextTxId;
                }
                checksum.update(data, 0, pageSize);
                batch.put(offset, data);
            }
        } catch (Exception e) {
            // If an error occurred it was cause the redo buffer was not full written out correctly.. so don't redo it.
            // as the pages should still be consistent.
            LOG.debug("Redo buffer was not fully intact: ", e);
            return nextTxId;
        }

        recoveryPageCount = pageCounter;

        // If the checksum is not valid then the recovery buffer was partially written to disk.
        if (checksum.getValue() != expectedChecksum) {
            return nextTxId;
        }

        // Re-apply all the writes in the recovery buffer.
        for (Map.Entry<Long, byte[]> e : batch.entrySet()) {
            writeFile.seek(toOffset(e.getKey()));
            writeFile.write(e.getValue());
        }

        // And sync it to disk
        writeFile.sync();
        return nextTxId;
    }

    private void startWriter() {
        synchronized (writes) {
            if (enabledWriteThread) {
                stopWriter.set(false);
                writerThread = new Thread("KahaDB Page Writer") {
                    @Override
                    public void run() {
                        pollWrites();
                    }
                };
                writerThread.setPriority(Thread.MAX_PRIORITY);
                writerThread.setDaemon(true);
                writerThread.start();
            }
        }
    }

    private void stopWriter() throws InterruptedException {
        if (enabledWriteThread && writerThread != null) {
            stopWriter.set(true);
            writerThread.join();
        }
    }

    public File getFile() {
        return getMainPageFile();
    }

    public File getDirectory() {
        return directory;
    }
}
