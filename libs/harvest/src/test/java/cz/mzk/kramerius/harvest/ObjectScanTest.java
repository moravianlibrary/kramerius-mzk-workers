package cz.mzk.kramerius.harvest;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.w3c.dom.Document;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ObjectScanTest {

    private static final String FOXML = "<digitalObject xmlns=\"info:fedora/fedora-system:def/foxml#\"/>";

    @TempDir
    Path store;

    private void object(String uuid, String content, Instant modified) throws IOException {
        object("00/11", uuid, content, modified);
    }

    private void object(String dirPath, String uuid, String content, Instant modified) throws IOException {
        Path dir = Files.createDirectories(store.resolve(dirPath));
        Path file = Files.writeString(dir.resolve("info%3Afedora%2Fuuid%3A" + uuid), content);
        Files.setLastModifiedTime(file, FileTime.from(modified));
    }

    @Test
    void eachHarvestGetsTheObjectsModifiedSinceItsOwnRun() throws Exception {
        Instant now = Instant.now();
        object("old", FOXML, now.minus(Duration.ofDays(30)));
        object("new", FOXML, now);
        FakeHarvest all = new FakeHarvest(Instant.EPOCH);
        FakeHarvest recent = new FakeHarvest(now.minus(Duration.ofDays(1)));

        long problems = ObjectScan.run(store, new ScanThreads(2, 2), false, null, List.of(), List.of(all, recent));

        assertEquals(0, problems);
        assertEquals(List.of("uuid:new", "uuid:old"), all.sortedObjects());
        assertEquals(List.of("uuid:new"), recent.sortedObjects());
        assertEquals(List.of(true), all.ends);
        assertEquals(List.of(true), recent.ends);
    }

    @Test
    void walksEveryTopLevelDirectoryInParallel() throws Exception {
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            String dir = String.format("%02x", i);
            object(dir + "/11", "in-" + dir, FOXML, Instant.now());
            expected.add("uuid:in-" + dir);
        }
        object(".hidden/11", "hidden", FOXML, Instant.now());
        FakeHarvest harvest = new FakeHarvest(Instant.EPOCH);

        ObjectScan.run(store, new ScanThreads(4, 4), false, null, List.of(), List.of(harvest));

        assertEquals(expected, harvest.sortedObjects());
        assertEquals(List.of(true), harvest.ends);
    }

    @Test
    void corruptedFoxmlGoesToEveryHarvest() throws Exception {
        object("broken", "<digitalObject", Instant.now());
        FakeHarvest first = new FakeHarvest(Instant.EPOCH);
        FakeHarvest second = new FakeHarvest(Instant.EPOCH);

        ObjectScan.run(store, new ScanThreads(1, 1), false, null, List.of(), List.of(first, second));

        assertEquals(List.of("uuid:broken"), first.corrupted);
        assertEquals(List.of("uuid:broken"), second.corrupted);
        assertEquals(List.of(), first.objects);
    }

    @Test
    void objectDeletedDuringTheScanIsSkipped() throws Exception {
        object("a", FOXML, Instant.now());
        // The walk sees the link like any object file, reading it then finds nothing, as for a deleted file
        Files.createSymbolicLink(store.resolve("00/11/info%3Afedora%2Fuuid%3Adeleted"), store.resolve("missing"));
        FakeHarvest harvest = new FakeHarvest(Instant.EPOCH);

        long problems = ObjectScan.run(store, new ScanThreads(1, 1), false, null, List.of(), List.of(harvest));

        assertEquals(0, problems);
        assertEquals(List.of("uuid:a"), harvest.objects);
        assertEquals(List.of(), harvest.corrupted);
        assertEquals(List.of(true), harvest.ends);
    }

    @Test
    void oneFailedHarvestStillLetsTheOtherOneFinish() throws Exception {
        object("a", FOXML, Instant.now());
        FakeHarvest failing = new FakeHarvest(Instant.EPOCH);
        failing.endFailure = new IOException("Solr is down");
        FakeHarvest other = new FakeHarvest(Instant.EPOCH);

        IOException e = assertThrows(IOException.class,
                () -> ObjectScan.run(store, new ScanThreads(1, 1), false, null, List.of(), List.of(failing, other)));

        assertEquals("Solr is down", e.getMessage());
        // The walk was complete, so the other harvest records its run
        assertEquals(List.of(true), other.ends);
    }

    @Test
    void solrFailureStopsTheWalkForEveryHarvest() throws Exception {
        for (int i = 0; i < 10; i++) {
            object("a" + i, FOXML, Instant.now());
        }
        FakeHarvest failing = new FakeHarvest(Instant.EPOCH);
        failing.solrFailed = true;
        FakeHarvest other = new FakeHarvest(Instant.EPOCH);

        ObjectScan.run(store, new ScanThreads(1, 1), false, null, List.of(), List.of(failing, other));

        assertEquals(List.of(), other.objects);
        assertEquals(List.of(false), other.ends);
    }

    @Test
    void passesTheRunToEveryHarvest() throws Exception {
        object("a", FOXML, Instant.now());
        FakeHarvest harvest = new FakeHarvest(Instant.EPOCH);
        Instant since = Instant.parse("2026-01-01T00:00:00Z");

        ObjectScan.run(store, new ScanThreads(1, 1), false, since, List.of("00/"), List.of(harvest));

        assertEquals(since, harvest.modifiedSince);
        assertFalse(harvest.wholeStore);
    }

    @Test
    void rejectsPathsThatMatchNothing() {
        assertThrows(IllegalArgumentException.class,
                () -> ObjectScan.run(store, new ScanThreads(1, 1), false, null, List.of("ff"), List.of(new FakeHarvest(Instant.EPOCH))));
    }

    @Test
    void recognizesOnlyUuidObjectFiles() {
        assertEquals("uuid:1", ObjectScan.pidFromFileName("info%3Afedora%2Fuuid%3A1"));
        assertNull(ObjectScan.pidFromFileName("info%3Afedora%2Fmodel%3Apage"));
        assertNull(ObjectScan.pidFromFileName("something.txt"));
    }

    @Test
    void parsesPathPrefixes() {
        assertEquals(List.of(), ProcessSupport.parsePaths(null));
        assertEquals(List.of("00/", "0a"), ProcessSupport.parsePaths(" /00/ , 0a,"));
        assertThrows(IllegalArgumentException.class, () -> ProcessSupport.parsePaths(" , "));
    }

    @Test
    void splitsSolrUrls() {
        assertArrayEquals(new String[]{"http://solr:8983/solr", "alto"}, ProcessSupport.splitSolrUrl("http://solr:8983/solr/alto/"));
    }

    private static class FakeHarvest implements ObjectHarvest {
        final Instant since;
        final List<String> objects = Collections.synchronizedList(new ArrayList<>());
        final List<String> corrupted = Collections.synchronizedList(new ArrayList<>());
        final List<Boolean> ends = new ArrayList<>();
        volatile boolean solrFailed;
        IOException endFailure;
        Instant modifiedSince;
        boolean wholeStore;

        FakeHarvest(Instant since) {
            this.since = since;
        }

        @Override
        public Instant begin(boolean full, Instant modifiedSince, boolean wholeStore) {
            this.modifiedSince = modifiedSince;
            this.wholeStore = wholeStore;
            return since;
        }

        @Override
        public void object(String pid, Path file, Document foxml) {
            objects.add(pid);
        }

        @Override
        public void corrupted(String pid, Path file, Exception e) {
            corrupted.add(pid);
        }

        @Override
        public boolean solrFailed() {
            return solrFailed;
        }

        @Override
        public long end(boolean complete) throws IOException {
            ends.add(complete);
            if (endFailure != null) {
                throw endFailure;
            }
            return 0;
        }

        List<String> sortedObjects() {
            return objects.stream().sorted().toList();
        }
    }
}
