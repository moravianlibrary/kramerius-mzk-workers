package cz.mzk.kramerius.plugin.alto;

import cz.mzk.kramerius.harvest.ScanThreads;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrDocumentList;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.util.NamedList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class AltoHarvesterTest {

    private static final String PATTERN = "##/##";

    @TempDir
    Path objectStore;

    @TempDir
    Path datastreamStore;

    @TempDir
    Path files;

    private final FakeSolrClient solr = new FakeSolrClient();
    private final Map<String, AltoHarvester.ObjectPath> searchIndex = new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.concurrent.atomic.AtomicInteger pathLookups = new java.util.concurrent.atomic.AtomicInteger();

    private AltoHarvester harvester() {
        AltoHarvester.ObjectPaths paths = pids -> {
            pathLookups.incrementAndGet();
            Map<String, AltoHarvester.ObjectPath> found = new java.util.HashMap<>();
            pids.stream().filter(searchIndex::containsKey).forEach(pid -> found.put(pid, searchIndex.get(pid)));
            return found;
        };
        return new AltoHarvester(solr, "alto", datastreamStore, PATTERN, paths, List.of(Duration.ZERO, Duration.ZERO));
    }

    @Test
    void addsOwnParentsFromTheSearchIndexWithOneLookupPerBatch() throws Exception {
        for (int i = 0; i < 3; i++) {
            object("p" + i, foxml("p" + i, location("ALTO.0", "URL", "http://example.org/" + i)));
        }
        searchIndex.put("uuid:p0", new AltoHarvester.ObjectPath("uuid:root/uuid:volume/uuid:issue/uuid:p0",
                "periodical/periodicalvolume/periodicalitem/page"));
        searchIndex.put("uuid:p1", new AltoHarvester.ObjectPath("uuid:root/uuid:p1", "monograph/page"));

        harvester().harvest(objectStore, new ScanThreads(2, 2), false, null, List.of(), null);

        assertEquals(1, pathLookups.get());
        SolrInputDocument page = byId("uuid:p0!url!ALTO.0");
        assertEquals("uuid:root", page.getFieldValue("rootPid"));
        assertEquals(List.of("uuid:root", "uuid:volume", "uuid:issue"), page.getFieldValues("ancestors"));
        assertEquals("periodical/periodicalvolume/periodicalitem/page", page.getFieldValue("ownModelPath"));
        assertEquals(List.of("uuid:root"), byId("uuid:p1!url!ALTO.0").getFieldValues("ancestors"));
        SolrInputDocument notIndexed = byId("uuid:p2!url!ALTO.0");
        assertNull(notIndexed.getFieldValue("rootPid"));
        assertNull(notIndexed.getFieldValue("ancestors"));
        assertNull(notIndexed.getFieldValue("ownModelPath"));
    }

    @Test
    void atomicUpdatesSetOwnParentsOrRemoveThem() throws Exception {
        Path old = Files.writeString(files.resolve("old.xml"), AltoHeaderTest.ALTO_V2);
        Files.setLastModifiedTime(old, FileTime.from(Instant.now().minus(Duration.ofDays(2))));
        object("a", foxml("a", location("ALTO.0", "URL", "file:" + old)));
        object("b", foxml("b", location("ALTO.0", "URL", "file:" + old)));
        searchIndex.put("uuid:a", new AltoHarvester.ObjectPath("uuid:root/uuid:a", "monograph/page"));

        harvester().harvest(objectStore, new ScanThreads(2, 2), false, null, List.of(), Instant.now().minus(Duration.ofDays(1)));

        SolrInputDocument a = byId("uuid:a!file!ALTO.0");
        assertEquals(Map.of("set", "uuid:root"), a.getFieldValue("rootPid"));
        assertEquals(Map.of("set", List.of("uuid:root")), a.getFieldValue("ancestors"));
        assertEquals(Map.of("set", "monograph/page"), a.getFieldValue("ownModelPath"));
        SolrInputDocument b = byId("uuid:b!file!ALTO.0");
        assertEquals(Collections.singletonMap("set", null), b.getFieldValue("rootPid"));
        assertEquals(Collections.singletonMap("set", null), b.getFieldValue("ancestors"));
    }

    @Test
    void ancestorsLeaveOutTheObject() {
        assertEquals(List.of("uuid:r", "uuid:v"), AltoHarvester.ancestors("uuid:p", "uuid:r/uuid:v/uuid:p"));
        assertEquals(List.of(), AltoHarvester.ancestors("uuid:p", "uuid:p"));
    }

    private static String foxml(String uuid, String... altoVersions) {
        StringBuilder versions = new StringBuilder();
        for (String version : altoVersions) {
            versions.append(version);
        }
        return """
                <foxml:digitalObject xmlns:foxml="info:fedora/fedora-system:def/foxml#" VERSION="1.1" PID="uuid:%s">
                  <foxml:datastream ID="IMG_FULL" CONTROL_GROUP="E" STATE="A" VERSIONABLE="false">
                    <foxml:datastreamVersion ID="IMG_FULL.0" MIMETYPE="image/jpeg">
                      <foxml:contentLocation TYPE="URL" REF="http://is.example.org/%s.jpeg"/>
                    </foxml:datastreamVersion>
                  </foxml:datastream>
                  <foxml:datastream ID="ALTO" CONTROL_GROUP="M" STATE="A" VERSIONABLE="false">%s</foxml:datastream>
                </foxml:digitalObject>
                """.formatted(uuid, uuid, versions);
    }

    private static String location(String id, String type, String ref) {
        return """
                <foxml:datastreamVersion ID="%s" MIMETYPE="text/xml">
                  <foxml:contentLocation TYPE="%s" REF="%s"/>
                </foxml:datastreamVersion>""".formatted(id, type, ref);
    }

    private Path object(String uuid, String foxml) throws IOException {
        Path dir = Files.createDirectories(objectStore.resolve("00/11"));
        return Files.writeString(dir.resolve("info%3Afedora%2Fuuid%3A" + uuid), foxml);
    }

    /**
     * Where Akubra puts a blob, computed independently of HashPathIdMapper.
     */
    private Path akubraBlob(String uuid, String version, String content) throws Exception {
        String blobId = "info:fedora/uuid:" + uuid + "/ALTO/" + version;
        String hash = String.format("%032x", new BigInteger(1, MessageDigest.getInstance("MD5").digest(blobId.getBytes(StandardCharsets.UTF_8))));
        Path dir = Files.createDirectories(datastreamStore.resolve(hash.substring(0, 2) + "/" + hash.substring(2, 4)));
        String name = "info%3Afedora%2Fuuid%3A" + uuid + "%2FALTO%2F" + version;
        return Files.writeString(dir.resolve(name), content);
    }

    private SolrInputDocument only() {
        List<SolrInputDocument> docs = solr.altos();
        assertEquals(1, docs.size());
        return docs.get(0);
    }

    private SolrInputDocument byId(String id) {
        return solr.altos().stream().filter(d -> id.equals(d.getFieldValue("id"))).findFirst().orElseThrow();
    }

    @Test
    void readsEveryVersionFromTheDatastreamStore() throws Exception {
        akubraBlob("a", "ALTO.0", "<alto xmlns=\"http://www.loc.gov/standards/alto/ns-v3#\"/>");
        Path blob = akubraBlob("a", "ALTO.1", AltoHeaderTest.ALTO_V2);
        object("a", foxml("a", location("ALTO.0", "INTERNAL_ID", "uuid:a+ALTO+ALTO.0"), location("ALTO.1", "INTERNAL_ID", "uuid:a+ALTO+ALTO.1")));

        harvester().harvest(objectStore, new ScanThreads(2, 2), false, null, List.of(), null);

        assertEquals(2, solr.altos().size());
        SolrInputDocument old = byId("uuid:a!akubra!ALTO.0");
        assertEquals("ALTO.0", old.getFieldValue("version"));
        assertEquals(false, old.getFieldValue("latest"));
        assertEquals("3", old.getFieldValue("altoVersion"));

        SolrInputDocument doc = byId("uuid:a!akubra!ALTO.1");
        assertEquals("uuid:a", doc.getFieldValue("pid"));
        assertEquals("ALTO.1", doc.getFieldValue("version"));
        assertEquals(true, doc.getFieldValue("latest"));
        assertEquals(true, doc.getFieldValue("referenced"));
        assertEquals("akubra", doc.getFieldValue("storage"));
        assertEquals(datastreamStore.relativize(blob).toString(), doc.getFieldValue("path"));
        assertEquals("ok", doc.getFieldValue("status"));
        assertEquals("2", doc.getFieldValue("altoVersion"));
        assertEquals(List.of("ABBYY FineReader Engine"), doc.getFieldValues("software"));
        assertEquals(List.of("11"), doc.getFieldValues("softwareVersion"));
        assertEquals(List.of("ABBYY"), doc.getFieldValues("softwareCreator"));
        assertEquals(List.of("ABBYY ABBYY FineReader Engine 11"), doc.getFieldValues("softwareFull"));
        assertNotNull(doc.getFieldValue("fileModified"));
        assertNotNull(solr.state());
    }

    @Test
    void readsFileReferences() throws Exception {
        Path alto = Files.writeString(files.resolve("alto 1.xml"), AltoHeaderTest.ALTO_V4);
        String ref = "file:" + alto;
        object("a", foxml("a", location("ALTO.0", "URL", ref)));

        harvester().harvest(objectStore, new ScanThreads(2, 2), false, null, List.of(), null);

        SolrInputDocument doc = only();
        assertEquals("file", doc.getFieldValue("storage"));
        assertEquals(ref, doc.getFieldValue("path"));
        assertEquals("4.2", doc.getFieldValue("altoVersion"));
    }

    @Test
    void readsInlineAlto() throws Exception {
        String xmlContent = "<foxml:datastreamVersion ID=\"ALTO.0\"><foxml:xmlContent>"
                + AltoHeaderTest.ALTO_V4 + "</foxml:xmlContent></foxml:datastreamVersion>";
        String binaryContent = "<foxml:datastreamVersion ID=\"ALTO.0\"><foxml:binaryContent>"
                + Base64.getMimeEncoder().encodeToString(AltoHeaderTest.ALTO_V2.strip().getBytes(StandardCharsets.UTF_8))
                + "</foxml:binaryContent></foxml:datastreamVersion>";
        object("x", foxml("x", xmlContent));
        object("b", foxml("b", binaryContent));

        harvester().harvest(objectStore, new ScanThreads(2, 2), false, null, List.of(), null);

        for (SolrInputDocument doc : solr.altos()) {
            assertEquals("inline", doc.getFieldValue("storage"));
            assertNull(doc.getFieldValue("path"));
            assertEquals("ok", doc.getFieldValue("status"));
            assertNull(doc.getFieldValue("fileModified"));
            assertEquals(doc.getFieldValue("id").equals("uuid:x!inline!ALTO.0") ? "4.2" : "2", doc.getFieldValue("altoVersion"));
        }
        assertEquals(2, solr.altos().size());
    }

    @Test
    void doesNotDownloadOtherUrls() throws Exception {
        object("a", foxml("a", location("ALTO.0", "URL", "http://example.org/alto.xml")));

        harvester().harvest(objectStore, new ScanThreads(2, 2), false, null, List.of(), null);

        assertEquals("url", only().getFieldValue("storage"));
        assertEquals("unchecked", only().getFieldValue("status"));
    }

    @Test
    void missingAndInvalidAltosAreIndexedAndReported() throws Exception {
        object("gone", foxml("gone", location("ALTO.0", "URL", "file:" + files.resolve("gone.xml"))));
        akubraBlob("bad", "ALTO.0", "<html/>");
        object("bad", foxml("bad", location("ALTO.0", "INTERNAL_ID", "uuid:bad+ALTO+ALTO.0")));
        // Invalid UTF-8 is an invalid ALTO, not a storage failure
        Files.write(files.resolve("binary.xml"), new byte[]{'<', 'a', 'l', 't', 'o', '>', (byte) 0xC3, (byte) 0x28, '<', '/', 'a', 'l', 't', 'o', '>'});
        object("binary", foxml("binary", location("ALTO.0", "URL", "file:" + files.resolve("binary.xml"))));

        long problems = harvester().harvest(objectStore, new ScanThreads(2, 2), false, null, List.of(), null);

        assertEquals(3, problems);
        Map<Object, Object> status = new java.util.HashMap<>();
        solr.altos().forEach(doc -> status.put(doc.getFieldValue("id"), doc.getFieldValue("status")));
        assertEquals(Map.of("uuid:gone!file!ALTO.0", "missing", "uuid:bad!akubra!ALTO.0", "invalid", "uuid:binary!file!ALTO.0", "invalid"), status);
        assertNotNull(solr.state());
    }

    @Test
    void objectsWithoutAltoAndCorruptedObjects() throws Exception {
        object("noalto", "<digitalObject><datastream ID=\"IMG_FULL\" CONTROL_GROUP=\"E\"/></digitalObject>");
        object("malformed", "<not-xml");
        object("empty", foxml("empty", "<foxml:datastreamVersion ID=\"ALTO.0\"/>"));
        object("twice", "<digitalObject>"
                + "<datastream ID=\"ALTO\"><datastreamVersion ID=\"ALTO.0\"><contentLocation TYPE=\"URL\" REF=\"http://a\"/></datastreamVersion></datastream>"
                + "<datastream ID=\"ALTO\"><datastreamVersion ID=\"ALTO.0\"><contentLocation TYPE=\"URL\" REF=\"http://b\"/></datastreamVersion></datastream>"
                + "</digitalObject>");

        long problems = harvester().harvest(objectStore, new ScanThreads(2, 2), false, null, List.of(), null);

        assertEquals(3, problems);
        assertEquals(List.of(), solr.altos());
    }

    @Test
    void altoFilesOlderThanSkipOlderThanAreNotReadAgain() throws Exception {
        Path old = Files.writeString(files.resolve("old.xml"), "not even xml");
        Files.setLastModifiedTime(old, FileTime.from(Instant.now().minus(Duration.ofDays(2))));
        object("old", foxml("old", location("ALTO.0", "URL", "file:" + old)));
        Files.writeString(files.resolve("new.xml"), AltoHeaderTest.ALTO_V2);
        object("new", foxml("new", location("ALTO.0", "URL", "file:" + files.resolve("new.xml"))));

        long problems = harvester().harvest(objectStore, new ScanThreads(2, 2), false, null, List.of(), Instant.now().minus(Duration.ofDays(1)));

        assertEquals(0, problems);
        SolrInputDocument skipped = solr.altos().stream().filter(d -> d.getFieldValue("id").equals("uuid:old!file!ALTO.0")).findFirst().orElseThrow();
        assertEquals(Map.of("set", "file:" + old), skipped.getFieldValue("path"));
        assertEquals(Map.of("set", false), skipped.getFieldValue("orphaned"));
        assertNull(skipped.getFieldValue("software"));
        assertNull(skipped.getFieldValue("status"));
        assertEquals(Map.of("set", "uuid:old"), skipped.getFieldValue("pid"));
        assertEquals(Map.of("set", true), skipped.getFieldValue("latest"));
        SolrInputDocument read = solr.altos().stream().filter(d -> d.getFieldValue("id").equals("uuid:new!file!ALTO.0")).findFirst().orElseThrow();
        assertEquals("ok", read.getFieldValue("status"));
    }

    @Test
    void fullScanFlagsUnseenAltosButNotThoseOfCorruptedObjects() throws Exception {
        object("live", foxml("live", location("ALTO.0", "URL", "http://example.org/alto.xml")));
        object("broken", "<not-xml");
        solr.staleAltos.add(stale("uuid:gone"));
        solr.staleAltos.add(stale("uuid:broken"));

        harvester().harvest(objectStore, new ScanThreads(2, 2), false, null, List.of(), null);

        assertEquals(List.of("uuid:gone!akubra!ALTO.0"), solr.orphaned());
    }

    @Test
    void incrementalRunFlagsNothing() throws Exception {
        solr.existingState = Date.from(Instant.now().minus(Duration.ofDays(1)));
        solr.staleAltos.add(stale("uuid:gone"));

        harvester().harvest(objectStore, new ScanThreads(2, 2), false, null, List.of(), null);

        assertEquals(List.of(), solr.orphaned());
    }

    @Test
    void unreadableDatastreamStoreFailsTheRun() throws Exception {
        Path blob = akubraBlob("a", "ALTO.0", AltoHeaderTest.ALTO_V2);
        Files.delete(blob);
        Files.createDirectory(blob);
        object("a", foxml("a", location("ALTO.0", "INTERNAL_ID", "uuid:a+ALTO+ALTO.0")));

        assertThrows(IOException.class, () -> harvester().harvest(objectStore, new ScanThreads(2, 2), false, null, List.of(), null));

        assertNull(solr.state());
    }

    @Test
    void parsesFileReferences() {
        assertEquals(Path.of("/data/a.xml"), AltoHarvester.fileReferencePath("file:/data/a.xml"));
        assertEquals(Path.of("/data/a.xml"), AltoHarvester.fileReferencePath("file:///data/a.xml"));
        assertEquals(Path.of("/data/a b.xml"), AltoHarvester.fileReferencePath("file:/data/a b.xml"));
        assertEquals(Path.of("/data/a b.xml"), AltoHarvester.fileReferencePath("file:///data/a b.xml"));
    }

    private Path blobIn(String dir, String name) throws IOException {
        return Files.writeString(Files.createDirectories(datastreamStore.resolve(dir)).resolve(name), AltoHeaderTest.ALTO_V2);
    }

    private void indexed(String id, boolean referenced, boolean orphaned) {
        SolrDocument doc = new SolrDocument();
        doc.setField("id", id);
        doc.setField("referenced", referenced);
        doc.setField("orphaned", orphaned);
        solr.indexed.put(id, doc);
    }

    @Test
    void recognizesAltoBlobs() {
        assertArrayEquals(new String[]{"uuid:a", "ALTO.0"}, AltoHarvester.altoBlobFromFileName("info%3Afedora%2Fuuid%3Aa%2FALTO%2FALTO.0"));
        assertNull(AltoHarvester.altoBlobFromFileName("info%3Afedora%2Fuuid%3Aa%2FTEXT%5FOCR%2FTEXT%5FOCR.0"));
        assertNull(AltoHarvester.altoBlobFromFileName("info%3Afedora%2Fuuid%3Aa%2FALTO%2FALTO.0%2Fnew"));
        assertNull(AltoHarvester.altoBlobFromFileName("info%3Afedora%2Fuuid%3Aa"));
    }

    @Test
    void datastreamScanIndexesOnlyBlobsNoFoxmlLists() throws Exception {
        blobIn("00/11", "info%3Afedora%2Fuuid%3Aa%2FALTO%2FALTO.0");
        blobIn("00/12", "info%3Afedora%2Fuuid%3Aa%2FALTO%2FALTO.1");
        Path purged = blobIn("00/13", "info%3Afedora%2Fuuid%3Ab%2FALTO%2FALTO.0");
        blobIn("00/14", "info%3Afedora%2Fuuid%3Ac%2FTEXT%5FOCR%2FTEXT%5FOCR.0");
        indexed("uuid:a!akubra!ALTO.1", true, false);
        // A version the FOXML no longer lists, flagged by a full scan of the object store
        indexed("uuid:b!akubra!ALTO.0", true, true);

        long problems = harvester().harvestDatastreamStore(2, List.of(), null);

        assertEquals(0, problems);
        assertEquals(2, solr.altos().size());
        SolrInputDocument unlisted = byId("uuid:a!akubra!ALTO.0");
        assertEquals("uuid:a", unlisted.getFieldValue("pid"));
        assertEquals("ALTO.0", unlisted.getFieldValue("version"));
        assertEquals(false, unlisted.getFieldValue("referenced"));
        assertEquals(false, unlisted.getFieldValue("latest"));
        assertEquals("00/11/info%3Afedora%2Fuuid%3Aa%2FALTO%2FALTO.0", unlisted.getFieldValue("path"));
        assertEquals("ok", unlisted.getFieldValue("status"));
        assertEquals(List.of("ABBYY FineReader Engine"), unlisted.getFieldValues("software"));
        assertEquals(datastreamStore.relativize(purged).toString(), byId("uuid:b!akubra!ALTO.0").getFieldValue("path"));
        assertEquals(false, byId("uuid:b!akubra!ALTO.0").getFieldValue("referenced"));
        // A GET with 500 ids is longer than Solr accepts
        assertTrue(solr.lookupMethods.contains(SolrRequest.METHOD.POST));
    }

    @Test
    void datastreamScanDoesNotReadIndexedUnreferencedBlobsAgain() throws Exception {
        Path old = blobIn("00/11", "info%3Afedora%2Fuuid%3Aa%2FALTO%2FALTO.0");
        Files.setLastModifiedTime(old, FileTime.from(Instant.now().minus(Duration.ofDays(2))));
        Path unindexed = blobIn("00/12", "info%3Afedora%2Fuuid%3Ab%2FALTO%2FALTO.0");
        Files.setLastModifiedTime(unindexed, FileTime.from(Instant.now().minus(Duration.ofDays(2))));
        indexed("uuid:a!akubra!ALTO.0", false, false);

        harvester().harvestDatastreamStore(2, List.of(), Instant.now().minus(Duration.ofDays(1)));

        SolrInputDocument skipped = byId("uuid:a!akubra!ALTO.0");
        assertEquals(Map.of("set", false), skipped.getFieldValue("referenced"));
        assertNull(skipped.getFieldValue("software"));
        assertEquals("ok", byId("uuid:b!akubra!ALTO.0").getFieldValue("status"));
    }

    @Test
    void wholeDatastreamScanFlagsOnlyUnreferencedBlobsThatAreGone() throws Exception {
        blobIn("00/11", "info%3Afedora%2Fuuid%3Aa%2FALTO%2FALTO.0");
        solr.staleAltos.add(stale("uuid:gone"));

        harvester().harvestDatastreamStore(2, List.of(), null);

        assertEquals(List.of("uuid:gone!akubra!ALTO.0"), solr.orphaned());
        assertTrue(solr.orphanFilters.contains("referenced:false"));
        assertNull(solr.state());
    }

    @Test
    void partialDatastreamScanFlagsNothing() throws Exception {
        blobIn("00/11", "info%3Afedora%2Fuuid%3Aa%2FALTO%2FALTO.0");
        blobIn("01/11", "info%3Afedora%2Fuuid%3Ab%2FALTO%2FALTO.0");
        solr.staleAltos.add(stale("uuid:gone"));

        harvester().harvestDatastreamStore(2, List.of("00"), null);

        assertEquals(List.of("uuid:a!akubra!ALTO.0"), solr.altos().stream().map(d -> d.getFieldValue("id")).toList());
        assertEquals(List.of(), solr.orphaned());
    }

    @Test
    void objectScanFlagsOnlyReferencedVersions() throws Exception {
        solr.staleAltos.add(stale("uuid:gone"));

        harvester().harvest(objectStore, new ScanThreads(2, 2), false, null, List.of(), null);

        assertTrue(solr.orphanFilters.contains("referenced:true"));
    }

    private static SolrDocument stale(String pid) {
        SolrDocument doc = new SolrDocument();
        doc.setField("id", pid + "!akubra!ALTO.0");
        doc.setField("pid", pid);
        return doc;
    }

    private static class FakeSolrClient extends SolrClient {
        final List<SolrInputDocument> documents = Collections.synchronizedList(new ArrayList<>());
        final List<SolrDocument> staleAltos = new ArrayList<>();
        final Map<String, SolrDocument> indexed = new java.util.HashMap<>();
        final List<String> orphanFilters = Collections.synchronizedList(new ArrayList<>());
        final List<SolrRequest.METHOD> lookupMethods = Collections.synchronizedList(new ArrayList<>());
        Date existingState;

        @Override
        public NamedList<Object> request(SolrRequest request, String collection) {
            NamedList<Object> response = new NamedList<>();
            if (request instanceof UpdateRequest update) {
                if (update.getDocuments() != null) {
                    documents.addAll(update.getDocuments());
                }
                return response;
            }
            SolrDocumentList results = new SolrDocumentList();
            if ("/select".equals(((QueryRequest) request).getPath()) || request.getPath() == null) {
                if ("*".equals(request.getParams().get("cursorMark"))) {
                    results.addAll(staleAltos);
                    orphanFilters.addAll(List.of(request.getParams().getParams("fq")));
                }
                response.add("response", results);
                response.add("nextCursorMark", "done");
                return response;
            }
            lookupMethods.add(request.getMethod());
            List<String> ids = new ArrayList<>();
            for (String value : request.getParams().getParams("ids")) {
                ids.addAll(List.of(value.split(",")));
            }
            ids.stream().map(indexed::get).filter(doc -> doc != null).forEach(results::add);
            if (existingState != null && ids.contains(AltoHarvester.STATE_DOC_ID)) {
                SolrDocument state = new SolrDocument();
                state.setField("id", AltoHarvester.STATE_DOC_ID);
                state.setField("timestamp", existingState);
                results.add(state);
            }
            response.add("response", results);
            return response;
        }

        SolrInputDocument state() {
            return documents.stream()
                    .filter(d -> AltoHarvester.STATE_DOC_ID.equals(d.getFieldValue("id")))
                    .findFirst().orElse(null);
        }

        List<SolrInputDocument> altos() {
            return documents.stream()
                    .filter(d -> !AltoHarvester.STATE_DOC_ID.equals(d.getFieldValue("id")))
                    .filter(d -> !Map.of("set", true).equals(d.getFieldValue("orphaned")))
                    .toList();
        }

        List<Object> orphaned() {
            return documents.stream()
                    .filter(d -> Map.of("set", true).equals(d.getFieldValue("orphaned")))
                    .map(d -> d.getFieldValue("id"))
                    .toList();
        }

        @Override
        public void close() {
        }
    }
}
