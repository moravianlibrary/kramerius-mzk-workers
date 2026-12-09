package cz.mzk.kramerius.plugin.taasocr;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class OcrRunTest {

    private static final byte[] ALTO = "<alto/>".getBytes(StandardCharsets.UTF_8);
    private static final byte[] TXT = "text".getBytes(StandardCharsets.UTF_8);

    private final FakeImages images = new FakeImages();
    private final FakeOcr ocr = new FakeOcr();
    private final FakeStore store = new FakeStore();
    private final List<List<String>> reindexed = Collections.synchronizedList(new ArrayList<>());

    private OcrRun run(int inFlight, Duration resultTimeout) {
        return new OcrRun(images, ocr, store, reindexed::add, inFlight, resultTimeout);
    }

    private static List<String> pids(int count) {
        return IntStream.range(0, count).mapToObj(i -> "uuid:" + i).toList();
    }

    @Test
    void writesEveryPageAndReindexesInBatches() throws Exception {
        List<String> pids = pids(1201);

        OcrRun.Summary summary = run(32, Duration.ofMinutes(1)).run(pids);

        assertEquals(1201, summary.written());
        assertEquals(Map.of(), summary.failed());
        assertEquals(Set.copyOf(pids), store.written.keySet());
        assertEquals(List.of(500, 500, 201), reindexed.stream().map(List::size).toList());
        assertEquals(Set.copyOf(pids), reindexed.stream().flatMap(List::stream).collect(java.util.stream.Collectors.toSet()));
        // Every image was deleted after its submit
        assertTrue(images.files.stream().noneMatch(Files::exists));
        assertTrue(ocr.closed);
    }

    @Test
    void keepsAtMostInFlightPagesBetweenSubmitAndWrite() throws Exception {
        ocr.async = true;

        run(4, Duration.ofMinutes(1)).run(pids(100));

        assertTrue(ocr.maxPending.get() <= 4, "max pending " + ocr.maxPending.get());
        assertEquals(100, store.written.size());
    }

    @Test
    void failedPagesDoNotStopTheRun() throws Exception {
        images.missing.add("uuid:1");
        ocr.failing.add("uuid:2");
        ocr.noText.add("uuid:3");
        store.failing.add("uuid:4");

        OcrRun.Summary summary = run(2, Duration.ofMinutes(1)).run(pids(6));

        assertEquals(2, summary.written());
        assertEquals(Set.of("uuid:0", "uuid:5"), store.written.keySet());
        assertTrue(summary.failed().get("uuid:1").startsWith("no image"));
        assertTrue(summary.failed().get("uuid:2").startsWith("OCR failed"));
        assertEquals("the result has no text", summary.failed().get("uuid:3"));
        assertTrue(summary.failed().get("uuid:4").startsWith("write failed"));
        assertEquals(List.of(List.of("uuid:0", "uuid:5")), reindexed.stream().map(b -> b.stream().sorted().toList()).toList());
    }

    @Test
    void lostResultsFailAfterTheTimeout() throws Exception {
        ocr.lost.add("uuid:1");

        OcrRun.Summary summary = run(4, Duration.ZERO).run(pids(3));

        assertEquals(Set.of("uuid:0", "uuid:2"), store.written.keySet());
        assertEquals(Set.of("uuid:1"), summary.failed().keySet());
        assertTrue(summary.failed().get("uuid:1").startsWith("no result within"));
    }

    @Test
    void lateResultOfATimedOutPageIsIgnored() throws Exception {
        ocr.lost.add("uuid:0");

        run(1, Duration.ZERO).run(pids(2));
        ocr.listener.done("uuid:0", ALTO, TXT);

        assertEquals(Set.of("uuid:1"), store.written.keySet());
    }

    @Test
    void withoutReindexerNothingIsReindexed() throws Exception {
        OcrRun.Summary summary = new OcrRun(images, ocr, store, null, 4, Duration.ofMinutes(1)).run(pids(3));

        assertEquals(3, summary.written());
        assertEquals(List.of(), reindexed);
    }

    private static class FakeImages implements OcrRun.Images {
        final Set<String> missing = ConcurrentHashMap.newKeySet();
        final List<Path> files = Collections.synchronizedList(new ArrayList<>());

        @Override
        public Path fetch(String pid, Path dir) throws IOException {
            if (missing.contains(pid)) {
                throw new IOException("no IMG_FULL");
            }
            Path file = Files.writeString(dir.resolve(pid.replace(':', '_') + ".jpg"), "image");
            files.add(file);
            return file;
        }
    }

    private static class FakeOcr implements OcrRun.Ocr {
        final Set<String> failing = ConcurrentHashMap.newKeySet();
        final Set<String> noText = ConcurrentHashMap.newKeySet();
        final Set<String> lost = ConcurrentHashMap.newKeySet();
        final AtomicInteger pending = new AtomicInteger();
        final AtomicInteger maxPending = new AtomicInteger();
        final ExecutorService answers = Executors.newSingleThreadExecutor();
        volatile boolean async;
        volatile boolean closed;
        volatile OcrRun.Listener listener;

        @Override
        public OcrRun.Connection open(OcrRun.Listener listener) {
            this.listener = listener;
            return new OcrRun.Connection() {
                @Override
                public void submit(Path image, String pid) {
                    assertTrue(Files.exists(image));
                    maxPending.accumulateAndGet(pending.incrementAndGet(), Math::max);
                    Runnable answer = () -> {
                        if (lost.contains(pid)) {
                            return;
                        }
                        // Before the answer, because the run may submit the next page as soon as it has one
                        pending.decrementAndGet();
                        if (failing.contains(pid)) {
                            listener.failed(pid, "engine error");
                        } else {
                            listener.done(pid, ALTO, noText.contains(pid) ? null : TXT);
                        }
                    };
                    if (async) {
                        answers.execute(() -> {
                            sleep();
                            answer.run();
                        });
                    } else {
                        answer.run();
                    }
                }

                @Override
                public void close() {
                    closed = true;
                    answers.shutdown();
                    try {
                        answers.awaitTermination(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            };
        }

        private static void sleep() {
            try {
                Thread.sleep(1);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static class FakeStore implements OcrRun.Store {
        final Map<String, byte[]> written = new ConcurrentHashMap<>();
        final Set<String> failing = ConcurrentHashMap.newKeySet();

        @Override
        public void write(String pid, byte[] alto, byte[] txt) throws IOException {
            if (failing.contains(pid)) {
                throw new IOException("Akubra is read-only");
            }
            written.put(pid, alto);
        }
    }
}
