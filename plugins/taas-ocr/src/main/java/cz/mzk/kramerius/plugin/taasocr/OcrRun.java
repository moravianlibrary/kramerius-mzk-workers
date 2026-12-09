package cz.mzk.kramerius.plugin.taasocr;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * OCRs pages one by one and replaces their ALTO and TEXT_OCR as the results arrive.
 *
 * <p>At most {@code inFlight} pages are submitted and not yet written, so the downloads, the OCR and the writes
 * overlap while the temporary images and the queued results stay bounded. A page that fails is recorded and the run
 * goes on with the next one.</p>
 *
 * <p>Written pages are reindexed in batches as the run goes, so a run that dies still reindexes what it wrote.</p>
 *
 * <p>If no result arrives for {@code resultTimeout} while pages are waiting, they are failed: the OCR service has
 * lost them, and waiting longer would only hold up the rest.</p>
 */
final class OcrRun {

    public static final Logger LOGGER = Logger.getLogger(OcrRun.class.getName());

    static final int REINDEX_BATCH_SIZE = 500;
    private static final int WRITERS = 4;

    /**
     * Where a page's image comes from.
     */
    interface Images {
        /**
         * @return a file in {@code dir} with an extension the OCR service accepts
         * @throws IOException if the page has no usable image, which fails only this page
         */
        Path fetch(String pid, Path dir) throws IOException;
    }

    /**
     * An OCR service that answers asynchronously.
     */
    interface Ocr {
        Connection open(Listener listener);
    }

    interface Connection extends AutoCloseable {
        /**
         * The image can be deleted when this returns.
         */
        void submit(Path image, String pid) throws IOException;

        @Override
        void close();
    }

    /**
     * Called from the service's threads.
     */
    interface Listener {
        void done(String pid, byte[] alto, byte[] txt);

        void failed(String pid, String error);
    }

    /**
     * Where the results go.
     */
    interface Store {
        void write(String pid, byte[] alto, byte[] txt) throws IOException;
    }

    interface Reindexer {
        void reindex(List<String> pids);
    }

    record Summary(long written, Map<String, String> failed) {
    }

    private final Images images;
    private final Ocr ocr;
    private final Store store;
    private final Reindexer reindexer;
    private final int inFlight;
    private final Duration resultTimeout;
    private final LongSupplier clock;

    private final Semaphore window;
    private final Set<String> pending = ConcurrentHashMap.newKeySet();
    private final Map<String, String> failed = Collections.synchronizedMap(new LinkedHashMap<>());
    private final LinkedBlockingQueue<String> toReindex = new LinkedBlockingQueue<>();
    private final AtomicLong written = new AtomicLong();
    private final AtomicLong lastProgress = new AtomicLong();
    private ExecutorService writers;

    /**
     * @param reindexer null to leave the search index alone
     */
    OcrRun(Images images, Ocr ocr, Store store, Reindexer reindexer, int inFlight, Duration resultTimeout) {
        this(images, ocr, store, reindexer, inFlight, resultTimeout, System::nanoTime);
    }

    OcrRun(Images images, Ocr ocr, Store store, Reindexer reindexer, int inFlight, Duration resultTimeout, LongSupplier clock) {
        this.images = images;
        this.ocr = ocr;
        this.store = store;
        this.reindexer = reindexer;
        this.inFlight = inFlight;
        this.resultTimeout = resultTimeout;
        this.clock = clock;
        this.window = new Semaphore(inFlight);
    }

    Summary run(List<String> pids) throws IOException, InterruptedException {
        Path dir = Files.createTempDirectory("taas-ocr-");
        writers = Executors.newFixedThreadPool(WRITERS);
        lastProgress.set(clock.getAsLong());
        try (Connection connection = ocr.open(new Listener() {
            @Override
            public void done(String pid, byte[] alto, byte[] txt) {
                if (pid == null || !pending.remove(pid)) {
                    return;
                }
                progress();
                writers.execute(() -> write(pid, alto, txt));
            }

            @Override
            public void failed(String pid, String error) {
                if (pid == null || !pending.remove(pid)) {
                    return;
                }
                progress();
                fail(pid, "OCR failed: " + error);
                window.release();
            }
        })) {
            long submitted = 0;
            for (String pid : pids) {
                awaitSlot();
                submit(connection, dir, pid);
                if (++submitted % 1000 == 0) {
                    LOGGER.info("Submitted pages: " + submitted + "/" + pids.size() + ", written: " + written.get() + ", failed: " + failed.size());
                }
                reindexFullBatches();
            }
            awaitAll();
        } finally {
            writers.shutdown();
            writers.awaitTermination(Long.MAX_VALUE, TimeUnit.NANOSECONDS);
            // Also after a failure, so that every written page gets reindexed
            reindexRest();
            deleteQuietly(dir);
        }
        return new Summary(written.get(), new LinkedHashMap<>(failed));
    }

    private void submit(Connection connection, Path dir, String pid) {
        Path image;
        try {
            image = images.fetch(pid, dir);
        } catch (IOException | RuntimeException e) {
            fail(pid, "no image: " + e.getMessage());
            window.release();
            return;
        }
        pending.add(pid);
        try {
            connection.submit(image, pid);
        } catch (IOException | RuntimeException e) {
            if (pending.remove(pid)) {
                fail(pid, "submit failed: " + e.getMessage());
                window.release();
            }
        } finally {
            deleteQuietly(image);
        }
    }

    private void write(String pid, byte[] alto, byte[] txt) {
        try {
            if (alto == null || alto.length == 0 || txt == null) {
                fail(pid, "the result has no " + (alto == null || alto.length == 0 ? "ALTO" : "text"));
                return;
            }
            store.write(pid, alto, txt);
            written.incrementAndGet();
            toReindex.add(pid);
        } catch (IOException | RuntimeException e) {
            fail(pid, "write failed: " + e.getMessage());
            LOGGER.log(Level.SEVERE, "Failed to write the OCR of " + pid, e);
        } finally {
            window.release();
        }
    }

    private void fail(String pid, String reason) {
        failed.put(pid, reason);
        LOGGER.warning("Page " + pid + " failed: " + reason);
    }

    private void progress() {
        lastProgress.set(clock.getAsLong());
    }

    private void awaitSlot() throws InterruptedException {
        while (!window.tryAcquire(1, TimeUnit.SECONDS)) {
            failStuckPages();
        }
    }

    private void awaitAll() throws InterruptedException {
        while (!window.tryAcquire(inFlight, 1, TimeUnit.SECONDS)) {
            failStuckPages();
            reindexFullBatches();
        }
        window.release(inFlight);
    }

    /**
     * Results that are lost, for example because the result could not be downloaded, never arrive.
     */
    private void failStuckPages() {
        if (pending.isEmpty() || clock.getAsLong() - lastProgress.get() < resultTimeout.toNanos()) {
            return;
        }
        for (String pid : List.copyOf(pending)) {
            if (pending.remove(pid)) {
                fail(pid, "no result within " + resultTimeout);
                window.release();
            }
        }
        progress();
    }

    private void reindexFullBatches() {
        while (reindexer != null && toReindex.size() >= REINDEX_BATCH_SIZE) {
            List<String> batch = new ArrayList<>(REINDEX_BATCH_SIZE);
            toReindex.drainTo(batch, REINDEX_BATCH_SIZE);
            reindexer.reindex(batch);
        }
    }

    private void reindexRest() {
        reindexFullBatches();
        if (reindexer != null && !toReindex.isEmpty()) {
            List<String> batch = new ArrayList<>();
            toReindex.drainTo(batch);
            reindexer.reindex(batch);
        }
    }

    private static void deleteQuietly(Path path) {
        try {
            if (Files.isDirectory(path)) {
                try (var files = Files.list(path)) {
                    for (Path file : files.toList()) {
                        Files.deleteIfExists(file);
                    }
                }
            }
            Files.deleteIfExists(path);
        } catch (IOException e) {
            LOGGER.warning("Failed to delete " + path + ": " + e);
        }
    }
}
