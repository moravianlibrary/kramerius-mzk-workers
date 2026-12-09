package cz.mzk.kramerius.plugin.alto;

import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrQuery;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.client.solrj.response.QueryResponse;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.params.CursorMarkParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.fcrepo.server.storage.lowlevel.akubra.HashPathIdMapper;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.stream.XMLStreamException;
import javax.xml.transform.TransformerFactory;
import javax.xml.transform.dom.DOMSource;
import javax.xml.transform.stream.StreamResult;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.CharConversionException;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Stream;

/**
 * Harvests where every version of each object's ALTO datastream is stored, and the ALTO version and processing
 * software from its header, into Solr. One document per version, see {@link #documentId}; the version the FOXML
 * lists last has {@code latest=true}.
 *
 * <p>The FOXML is the only place that says where an ALTO is, so the object store is walked and the content is read
 * from where the FOXML points: the FOXML itself, a {@code file:} reference, or the Akubra datastream store, whose
 * path is computed from the {@code INTERNAL_ID} the same way Akubra computes it. Blobs in the
 * datastream store that no FOXML lists are found by a separate walk, see {@link #harvestDatastreamStore}.</p>
 *
 * <p>With {@code skipOlderThan}, an ALTO file modified before it is not read again: its document is updated with
 * where the ALTO is now and keeps the software from the run that read it. The FOXML is still read, so moves between
 * storages are still seen. Inline ALTO is in the FOXML anyway and is always read.</p>
 *
 * <p>The state, incremental runs, path limited runs, orphan flagging and Solr retries work as in
 * {@code ExternalRefsHarvester}. Skipped ALTO files are rewritten too, so they are not flagged as orphaned.</p>
 */
public class AltoHarvester {

    public static final Logger LOGGER = Logger.getLogger(AltoHarvester.class.getName());

    static final String STATE_DOC_ID = "__harvest_state__";
    static final String DATASTREAM_ID = "ALTO";

    static final String STORAGE_AKUBRA = "akubra";
    static final String STORAGE_FILE = "file";
    static final String STORAGE_INLINE = "inline";
    static final String STORAGE_URL = "url";

    static final String STATUS_OK = "ok";
    static final String STATUS_MISSING = "missing";
    static final String STATUS_INVALID = "invalid";
    // Content behind a non-file URL, which the harvest does not download
    static final String STATUS_UNCHECKED = "unchecked";

    private static final int BATCH_SIZE = 500;
    private static final int MAX_QUEUED_TASKS = 10000;
    // File mtimes come from the storage clock, doc timestamps from the Solr clock, the run start from the worker clock
    private static final Duration SINCE_OVERLAP = Duration.ofHours(1);
    // About 30 minutes in total, to outlast a Solr restart or a leader election
    private static final List<Duration> RETRY_DELAYS = List.of(
            Duration.ofSeconds(10), Duration.ofSeconds(30), Duration.ofMinutes(1), Duration.ofMinutes(2),
            Duration.ofMinutes(5), Duration.ofMinutes(5), Duration.ofMinutes(5), Duration.ofMinutes(5), Duration.ofMinutes(5));

    private final SolrClient solrClient;
    private final String collection;
    private final Path datastreamStoreRoot;
    private final HashPathIdMapper datastreamStoreMapper;
    private final ObjectPaths objectPaths;
    private final List<Duration> retryDelays;

    private final List<SolrInputDocument> batch = new ArrayList<>(BATCH_SIZE);
    private final AtomicLong processed = new AtomicLong();
    private final AtomicLong altos = new AtomicLong();
    private final AtomicLong skipped = new AtomicLong();
    private final AtomicLong missing = new AtomicLong();
    private final AtomicLong invalid = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private final AtomicLong referencedBlobs = new AtomicLong();
    private final Set<String> corruptedPids = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean solrFailed = new AtomicBoolean();

    public AltoHarvester(SolrClient solrClient, String collection, Path datastreamStoreRoot, String datastreamStorePattern,
                         ObjectPaths objectPaths) {
        this(solrClient, collection, datastreamStoreRoot, datastreamStorePattern, objectPaths, RETRY_DELAYS);
    }

    AltoHarvester(SolrClient solrClient, String collection, Path datastreamStoreRoot, String datastreamStorePattern,
                  ObjectPaths objectPaths, List<Duration> retryDelays) {
        this.solrClient = solrClient;
        this.collection = collection;
        this.datastreamStoreRoot = datastreamStoreRoot;
        this.datastreamStoreMapper = new HashPathIdMapper(datastreamStorePattern);
        this.objectPaths = objectPaths;
        this.retryDelays = retryDelays;
    }

    /**
     * @param pidPath like uuid:root/uuid:volume/uuid:page, null if the object is not in the search index
     * @param modelPath like periodical/periodicalvolume/page, null if the object is not in the search index
     */
    record ObjectPath(String pidPath, String modelPath) {
    }

    /**
     * Where objects are in the tree of their own parents.
     */
    interface ObjectPaths {
        /**
         * @return the path of each object that has one, objects missing from the result have none
         */
        Map<String, ObjectPath> get(Collection<String> pids) throws IOException, SolrServerException;
    }

    /**
     * @param modifiedSince overrides the last successful run, null to use it
     * @param paths path prefixes relative to the object store root to limit the run to, empty for the whole store
     * @param skipOlderThan ALTO files modified before this are not read again, null to read all of them
     * @return the number of skipped corrupted objects, missing ALTOs and invalid ALTOs
     */
    public long harvest(Path objectStoreRoot, int threads, boolean full, Instant modifiedSince, List<String> paths,
                        Instant skipOlderThan) throws IOException, SolrServerException, InterruptedException {
        requireExistingPaths(objectStoreRoot, paths);

        Instant runStart = Instant.now();
        Instant since;
        if (full) {
            since = Instant.EPOCH;
        } else if (modifiedSince != null) {
            since = modifiedSince.minus(SINCE_OVERLAP);
        } else {
            since = lastSuccessfulRun();
        }
        boolean wholeStore = paths.isEmpty();
        LOGGER.info("Harvesting " + (wholeStore ? objectStoreRoot : objectStoreRoot + " " + paths) + " modified since " + since
                + (skipOlderThan != null ? ", not reading ALTO files modified before " + skipOlderThan : "")
                + " with " + threads + " threads");

        // When the queue is full, the walking thread reads the file itself, which keeps memory usage bounded
        ThreadPoolExecutor readers = new ThreadPoolExecutor(threads, threads, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(MAX_QUEUED_TASKS), new ThreadPoolExecutor.CallerRunsPolicy());
        try {
            walk(objectStoreRoot, since, paths, skipOlderThan, readers);
        } finally {
            readers.shutdown();
            readers.awaitTermination(Long.MAX_VALUE, TimeUnit.NANOSECONDS);
        }
        flush();

        if (failed.get() > 0) {
            throw new IOException("Harvest failed: " + failed.get() + " failures after " + processed.get() + " processed objects");
        }

        if (wholeStore) {
            SolrInputDocument state = new SolrInputDocument();
            state.addField("id", STATE_DOC_ID);
            state.addField("timestamp", Date.from(runStart));
            withRetries("save the harvest state", () -> solrClient.add(collection, state));
        }
        withRetries("commit", () -> solrClient.commit(collection));
        LOGGER.info("Harvest finished, processed objects: " + processed.get() + ", ALTOs: " + altos.get()
                + ", not read again: " + skipped.get() + ", missing: " + missing.get() + ", invalid: " + invalid.get()
                + ", skipped corrupted objects: " + corruptedPids.size());

        // After saving the state: failing here must not cost another scan of the whole store
        if (wholeStore && since.equals(Instant.EPOCH)) {
            markOrphaned(runStart.minus(SINCE_OVERLAP), true);
        }
        return corruptedPids.size() + missing.get() + invalid.get();
    }

    /**
     * Indexes the ALTO blobs in the datastream store that no FOXML lists, as {@code referenced=false}.
     *
     * <p>Whether the FOXML lists a blob comes from the index: a blob whose document is referenced and not orphaned
     * was read by a scan of the object store and is left alone. Run it after a full scan of the object store, which
     * also flags versions the FOXML no longer lists, so that their blobs are indexed here as unreferenced.</p>
     *
     * <p>Every run reads the whole store, or the part in {@code paths}, because a blob becomes unreferenced when the
     * FOXML changes, not the blob. A run of the whole store flags documents of blobs that are gone.</p>
     *
     * @param paths path prefixes relative to the datastream store root to limit the run to, empty for the whole store
     * @param skipOlderThan blobs modified before this that are indexed already are not read again, null to read all
     * @return the number of invalid ALTOs
     */
    public long harvestDatastreamStore(int threads, List<String> paths, Instant skipOlderThan)
            throws IOException, SolrServerException, InterruptedException {
        requireExistingPaths(datastreamStoreRoot, paths);

        Instant runStart = Instant.now();
        boolean wholeStore = paths.isEmpty();
        LOGGER.info("Looking for unreferenced ALTO blobs in " + (wholeStore ? datastreamStoreRoot : datastreamStoreRoot + " " + paths)
                + (skipOlderThan != null ? ", not reading indexed blobs modified before " + skipOlderThan : "")
                + " with " + threads + " threads");

        ThreadPoolExecutor readers = new ThreadPoolExecutor(threads, threads, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(MAX_QUEUED_TASKS / BATCH_SIZE), new ThreadPoolExecutor.CallerRunsPolicy());
        try {
            walkDatastreamStore(paths, skipOlderThan, readers);
        } finally {
            readers.shutdown();
            readers.awaitTermination(Long.MAX_VALUE, TimeUnit.NANOSECONDS);
        }
        flush();

        if (failed.get() > 0) {
            throw new IOException("Harvest failed: " + failed.get() + " failures after " + processed.get() + " ALTO blobs");
        }
        withRetries("commit", () -> solrClient.commit(collection));
        LOGGER.info("Harvest finished, ALTO blobs: " + processed.get() + ", referenced: " + referencedBlobs.get()
                + ", unreferenced: " + altos.get() + ", not read again: " + skipped.get() + ", invalid: " + invalid.get());

        if (wholeStore) {
            markOrphaned(runStart.minus(SINCE_OVERLAP), false);
        }
        return invalid.get();
    }

    private record Blob(String pid, String version, String path, Path file) {
    }

    private void walkDatastreamStore(List<String> paths, Instant skipOlderThan, ThreadPoolExecutor readers) throws IOException {
        List<Blob> blobs = new ArrayList<>(BATCH_SIZE);
        Files.walkFileTree(datastreamStoreRoot, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) throws IOException {
                if (Files.isHidden(dir)) {
                    return FileVisitResult.SKIP_SUBTREE;
                }
                return dir.equals(datastreamStoreRoot) || dirMayContainPaths(datastreamStoreRoot.relativize(dir).toString(), paths)
                        ? FileVisitResult.CONTINUE : FileVisitResult.SKIP_SUBTREE;
            }

            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
                if (solrFailed.get()) {
                    LOGGER.severe("Stopping the walk after a Solr failure");
                    return FileVisitResult.TERMINATE;
                }
                String relative = datastreamStoreRoot.relativize(file).toString();
                boolean selected = paths.isEmpty() || paths.stream().anyMatch(relative::startsWith);
                String[] blobId = selected ? altoBlobFromFileName(file.getFileName().toString()) : null;
                if (blobId != null) {
                    blobs.add(new Blob(blobId[0], blobId[1], relative, file));
                    if (blobs.size() >= BATCH_SIZE) {
                        List<Blob> full = new ArrayList<>(blobs);
                        blobs.clear();
                        readers.execute(() -> processBlobs(full, skipOlderThan));
                    }
                }
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFileFailed(Path file, IOException e) {
                failed.incrementAndGet();
                LOGGER.log(Level.SEVERE, "Failed to visit file: " + file, e);
                return FileVisitResult.CONTINUE;
            }
        });
        if (!blobs.isEmpty() && !solrFailed.get()) {
            readers.execute(() -> processBlobs(blobs, skipOlderThan));
        }
    }

    /**
     * @return the PID and version ID of a blob named like info%3Afedora%2Fuuid%3A...%2FALTO%2FALTO.0, null for any
     *         other file, including the temporary .../new and .../old files of an Akubra overwrite
     */
    static String[] altoBlobFromFileName(String fileName) {
        String[] parts = URLDecoder.decode(fileName, StandardCharsets.UTF_8).split("/");
        if (parts.length != 4 || !parts[0].equals("info:fedora") || !parts[1].startsWith("uuid:")
                || !parts[2].equals(DATASTREAM_ID) || parts[3].isEmpty()) {
            return null;
        }
        return new String[]{parts[1], parts[3]};
    }

    private void processBlobs(List<Blob> blobs, Instant skipOlderThan) {
        Map<String, SolrDocument> existing = new HashMap<>();
        try {
            List<String> ids = blobs.stream().map(blob -> documentId(blob.pid(), blobLocation(blob))).toList();
            ModifiableSolrParams params = new ModifiableSolrParams();
            params.set("ids", String.join(",", ids));
            params.set("fl", "id,referenced,orphaned");
            // POST, because getById sends a GET and 500 ids do not fit in a URL
            QueryRequest request = new QueryRequest(params, SolrRequest.METHOD.POST);
            request.setPath("/get");
            for (SolrDocument doc : withRetries("look up " + ids.size() + " blobs", () -> request.process(solrClient, collection).getResults())) {
                existing.put((String) doc.getFieldValue("id"), doc);
            }
        } catch (Exception e) {
            failed.addAndGet(blobs.size());
            solrFailed.set(true);
            LOGGER.log(Level.SEVERE, "Failed to look up " + blobs.size() + " blobs", e);
            return;
        }

        for (Blob blob : blobs) {
            AltoLocation location = blobLocation(blob);
            SolrDocument doc = existing.get(documentId(blob.pid(), location));
            processed.incrementAndGet();
            if (doc != null && Boolean.TRUE.equals(doc.getFieldValue("referenced")) && !Boolean.TRUE.equals(doc.getFieldValue("orphaned"))) {
                referencedBlobs.incrementAndGet();
                continue;
            }
            try {
                // A blob without a document has never been read, whatever its age
                add(document(blob.pid(), location, doc != null ? skipOlderThan : null));
                altos.incrementAndGet();
            } catch (IOException e) {
                failed.incrementAndGet();
                LOGGER.log(Level.SEVERE, "Failed to read ALTO blob " + blob.file(), e);
            }
        }
        long count = processed.get();
        if (count % 100000 < blobs.size()) {
            LOGGER.info("Processed ALTO blobs: " + count);
        }
    }

    private static AltoLocation blobLocation(Blob blob) {
        return new AltoLocation(blob.version(), false, STORAGE_AKUBRA + "!" + blob.version(), STORAGE_AKUBRA, blob.path(), null, false);
    }

    /**
     * A scan of the object store flags referenced versions, a scan of the datastream store unreferenced blobs, because
     * each one writes only those. ALTOs of corrupted objects were not checked by the scan, so they stay unflagged.
     * Uses atomic updates, so the other fields stay as they are.
     */
    private void markOrphaned(Instant cutoff, boolean referenced) throws IOException, SolrServerException {
        SolrQuery query = new SolrQuery("timestamp:[* TO " + cutoff.truncatedTo(ChronoUnit.SECONDS) + "}");
        query.addFilterQuery("-id:" + STATE_DOC_ID, "-orphaned:true", "referenced:" + referenced);
        query.setFields("id", "pid");
        query.setRows(BATCH_SIZE);
        query.setSort("id", SolrQuery.ORDER.asc);

        long marked = 0;
        String cursor = CursorMarkParams.CURSOR_MARK_START;
        while (true) {
            query.set(CursorMarkParams.CURSOR_MARK_PARAM, cursor);
            QueryResponse response = withRetries("query ALTOs to flag", () -> solrClient.query(collection, query));

            List<SolrInputDocument> updates = new ArrayList<>();
            for (SolrDocument doc : response.getResults()) {
                if (corruptedPids.contains(doc.getFieldValue("pid"))) {
                    continue;
                }
                SolrInputDocument update = new SolrInputDocument();
                update.addField("id", doc.getFieldValue("id"));
                update.addField("orphaned", Map.of("set", true));
                updates.add(update);
            }
            if (!updates.isEmpty()) {
                withRetries("flag orphaned ALTOs", () -> solrClient.add(collection, updates));
                marked += updates.size();
            }

            String next = response.getNextCursorMark();
            if (next.equals(cursor)) {
                break;
            }
            cursor = next;
        }
        withRetries("commit", () -> solrClient.commit(collection));
        LOGGER.info("Orphaned ALTOs flagged: " + marked);
    }

    private Instant lastSuccessfulRun() throws IOException, SolrServerException {
        SolrDocument state = solrClient.getById(collection, STATE_DOC_ID);
        if (state == null) {
            return Instant.EPOCH;
        }
        return ((Date) state.getFieldValue("timestamp")).toInstant().minus(SINCE_OVERLAP);
    }

    /**
     * A prefix that matches nothing would otherwise end as a successful run that did no work.
     */
    private static void requireExistingPaths(Path storeRoot, List<String> paths) throws IOException {
        if (paths.isEmpty()) {
            return;
        }
        List<String> topLevel;
        try (Stream<Path> children = Files.list(storeRoot)) {
            topLevel = children.map(child -> child.getFileName().toString()).toList();
        }
        for (String path : paths) {
            if (topLevel.stream().noneMatch(name -> dirMayContainPaths(name, List.of(path)))) {
                throw new IllegalArgumentException("Path prefix '" + path + "' matches nothing in " + storeRoot);
            }
        }
    }

    /**
     * @param dir directory relative to the store root
     */
    static boolean dirMayContainPaths(String dir, List<String> paths) {
        String withSlash = dir + "/";
        return paths.isEmpty() || paths.stream().anyMatch(path -> withSlash.startsWith(path) || path.startsWith(withSlash));
    }

    private void walk(Path storeRoot, Instant since, List<String> paths, Instant skipOlderThan, ThreadPoolExecutor readers)
            throws IOException {
        Files.walkFileTree(storeRoot, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) throws IOException {
                if (Files.isHidden(dir)) {
                    return FileVisitResult.SKIP_SUBTREE;
                }
                return dir.equals(storeRoot) || dirMayContainPaths(storeRoot.relativize(dir).toString(), paths)
                        ? FileVisitResult.CONTINUE : FileVisitResult.SKIP_SUBTREE;
            }

            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
                if (solrFailed.get()) {
                    LOGGER.severe("Stopping the walk after a Solr failure");
                    return FileVisitResult.TERMINATE;
                }
                String pid = pidFromFileName(file.getFileName().toString());
                String relative = storeRoot.relativize(file).toString();
                boolean selected = paths.isEmpty() || paths.stream().anyMatch(relative::startsWith);
                if (pid != null && selected && !attrs.lastModifiedTime().toInstant().isBefore(since)) {
                    readers.execute(() -> processObject(pid, file, skipOlderThan));
                }
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFileFailed(Path file, IOException e) {
                failed.incrementAndGet();
                LOGGER.log(Level.SEVERE, "Failed to visit file: " + file, e);
                return FileVisitResult.CONTINUE;
            }
        });
    }

    /**
     * @return the PID of an object file named like info%3Afedora%2Fuuid%3A..., null for any other file
     */
    static String pidFromFileName(String fileName) {
        String[] parts = URLDecoder.decode(fileName, StandardCharsets.UTF_8).split("/");
        if (parts.length != 2 || !parts[0].equals("info:fedora") || !parts[1].startsWith("uuid:")) {
            return null;
        }
        return parts[1];
    }

    private void processObject(String pid, Path file, Instant skipOlderThan) {
        byte[] foxml;
        try {
            foxml = Files.readAllBytes(file);
        } catch (IOException e) {
            failed.incrementAndGet();
            LOGGER.log(Level.SEVERE, "Failed to read object: " + pid, e);
            return;
        }

        List<AltoLocation> locations;
        try {
            locations = locate(foxml);
        } catch (Exception e) {
            corruptedPids.add(pid);
            LOGGER.warning("Skipping corrupted object " + pid + " (" + file + "): " + e);
            return;
        }

        // All versions or none, so that a failure does not leave the object half indexed
        List<SolrInputDocument> docs = new ArrayList<>(locations.size());
        for (AltoLocation location : locations) {
            try {
                docs.add(document(pid, location, skipOlderThan));
            } catch (IOException e) {
                failed.incrementAndGet();
                LOGGER.log(Level.SEVERE, "Failed to read ALTO " + location.version() + " of " + pid + " from " + location.path(), e);
                return;
            }
        }
        docs.forEach(this::add);
        altos.addAndGet(docs.size());
        long count = processed.incrementAndGet();
        if (count % 10000 == 0) {
            LOGGER.info("Processed objects: " + count);
        }
    }

    /**
     * Where one version of the ALTO datastream is.
     *
     * @param version the datastream version ID, such as ALTO.1
     * @param latest whether this is the version the FOXML lists last, which Kramerius serves
     * @param key identifies the content within the object: the storage and the version ID, for Akubra the version
     *            in the blob id, which is what a walk of the datastream store finds
     * @param path relative to the datastream store for Akubra, the reference as written for a file or URL, null inline
     * @param inline the content of an inline ALTO, null otherwise
     * @param referenced whether the FOXML lists this version, false for a blob found only in the datastream store
     */
    record AltoLocation(String version, boolean latest, String key, String storage, String path, byte[] inline,
                        boolean referenced) {
    }

    /**
     * {@code <pid>!<storage>!<version>}, such as {@code uuid:...!akubra!ALTO.0}. The storage is part of it, because
     * a version can be a file reference while a blob with the same version is left in the datastream store.
     */
    static String documentId(String pid, AltoLocation location) {
        return pid + "!" + location.key();
    }

    /**
     * @return every version of the ALTO datastream in FOXML order, empty if the object has none
     * @throws Exception if the FOXML is not well-formed, it has more than one ALTO datastream, or a version has no
     *                   content or location
     */
    List<AltoLocation> locate(byte[] foxml) throws Exception {
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        factory.setNamespaceAware(true);
        Document document = factory.newDocumentBuilder().parse(new ByteArrayInputStream(foxml));

        Element datastream = null;
        NodeList datastreams = document.getElementsByTagNameNS("*", "datastream");
        for (int i = 0; i < datastreams.getLength(); i++) {
            Element candidate = (Element) datastreams.item(i);
            if (DATASTREAM_ID.equals(candidate.getAttribute("ID"))) {
                if (datastream != null) {
                    throw new IllegalArgumentException("More than one ALTO datastream");
                }
                datastream = candidate;
            }
        }
        if (datastream == null) {
            return List.of();
        }

        List<Element> versions = children(datastream, "datastreamVersion");
        if (versions.isEmpty()) {
            throw new IllegalArgumentException("ALTO datastream has no version");
        }
        List<AltoLocation> locations = new ArrayList<>(versions.size());
        for (int i = 0; i < versions.size(); i++) {
            locations.add(locate(versions.get(i), i == versions.size() - 1));
        }
        return locations;
    }

    private AltoLocation locate(Element datastreamVersion, boolean latest) throws Exception {
        String version = datastreamVersion.getAttribute("ID");
        if (version.isEmpty()) {
            throw new IllegalArgumentException("ALTO version without an ID");
        }
        Element xmlContent = child(datastreamVersion, "xmlContent");
        if (xmlContent != null) {
            Element alto = firstChildElement(xmlContent);
            if (alto == null) {
                throw new IllegalArgumentException("ALTO version " + version + " has an empty xmlContent");
            }
            return new AltoLocation(version, latest, STORAGE_INLINE + "!" + version, STORAGE_INLINE, null, serialize(alto), true);
        }
        Element binaryContent = child(datastreamVersion, "binaryContent");
        if (binaryContent != null) {
            byte[] content = Base64.getMimeDecoder().decode(binaryContent.getTextContent().trim());
            return new AltoLocation(version, latest, STORAGE_INLINE + "!" + version, STORAGE_INLINE, null, content, true);
        }
        Element contentLocation = child(datastreamVersion, "contentLocation");
        if (contentLocation == null) {
            throw new IllegalArgumentException("ALTO version " + version + " has no content");
        }
        String ref = contentLocation.getAttribute("REF");
        if ("INTERNAL_ID".equals(contentLocation.getAttribute("TYPE"))) {
            String[] parts = internalIdParts(ref);
            return new AltoLocation(version, latest, STORAGE_AKUBRA + "!" + parts[2], STORAGE_AKUBRA, datastreamStorePath(parts), null, true);
        }
        if (ref.isEmpty()) {
            throw new IllegalArgumentException("ALTO version " + version + " has an empty REF");
        }
        String storage = ref.startsWith("file:") ? STORAGE_FILE : STORAGE_URL;
        return new AltoLocation(version, latest, storage + "!" + version, storage, ref, null, true);
    }

    /**
     * @return the PID, datastream ID and version ID of an id like {@code uuid:...+ALTO+ALTO.0}
     */
    private static String[] internalIdParts(String internalId) {
        String[] parts = internalId.split("\\+");
        if (parts.length != 3) {
            throw new IllegalArgumentException("Malformed datastream id: " + internalId);
        }
        return parts;
    }

    /**
     * Akubra stores the content of {@code uuid:...+ALTO+ALTO.0} as the blob {@code info:fedora/uuid:.../ALTO/ALTO.0},
     * at a path that {@link HashPathIdMapper} derives from the hash of that id and the store pattern.
     *
     * @return the path relative to the datastream store root
     */
    String datastreamStorePath(String internalId) {
        return datastreamStorePath(internalIdParts(internalId));
    }

    private String datastreamStorePath(String[] parts) {
        URI blobId = URI.create("info:fedora/" + parts[0] + "/" + parts[1] + "/" + parts[2]);
        // file:<hash dirs>/<encoded id>
        return datastreamStoreMapper.getInternalId(blobId).getRawSchemeSpecificPart();
    }

    private SolrInputDocument document(String pid, AltoLocation location, Instant skipOlderThan) throws IOException {
        if (location.storage().equals(STORAGE_INLINE)) {
            SolrInputDocument doc = baseDocument(pid, location);
            readHeader(pid, doc, new ByteArrayInputStream(location.inline()));
            return doc;
        }
        if (location.storage().equals(STORAGE_URL)) {
            SolrInputDocument doc = baseDocument(pid, location);
            doc.addField("status", STATUS_UNCHECKED);
            return doc;
        }

        Path file = location.storage().equals(STORAGE_AKUBRA)
                ? datastreamStoreRoot.resolve(location.path())
                : fileReferencePath(location.path());
        Instant modified;
        try {
            modified = Files.getLastModifiedTime(file).toInstant();
        } catch (NoSuchFileException e) {
            return missing(pid, location);
        }

        if (skipOlderThan != null && modified.isBefore(skipOlderThan)) {
            skipped.incrementAndGet();
            return locationUpdate(pid, location, modified);
        }

        SolrInputDocument doc = baseDocument(pid, location);
        doc.addField("fileModified", Date.from(modified));
        try (InputStream alto = Files.newInputStream(file)) {
            readHeader(pid, doc, alto);
        } catch (NoSuchFileException e) {
            return missing(pid, location);
        }
        return doc;
    }

    private static SolrInputDocument baseDocument(String pid, AltoLocation location) {
        SolrInputDocument doc = new SolrInputDocument();
        doc.addField("id", documentId(pid, location));
        doc.addField("pid", pid);
        doc.addField("version", location.version());
        doc.addField("latest", location.latest());
        doc.addField("referenced", location.referenced());
        doc.addField("storage", location.storage());
        if (location.path() != null) {
            doc.addField("path", location.path());
        }
        return doc;
    }

    private SolrInputDocument missing(String pid, AltoLocation location) {
        missing.incrementAndGet();
        LOGGER.warning("Missing ALTO " + location.version() + " of " + pid + ": " + location.storage() + " " + location.path());
        SolrInputDocument doc = baseDocument(pid, location);
        doc.addField("status", STATUS_MISSING);
        return doc;
    }

    /**
     * Updates where the ALTO is and keeps what an earlier run read from it, without reading the document first.
     * Sets timestamp and orphaned itself, because their defaults apply only to new documents.
     */
    private static SolrInputDocument locationUpdate(String pid, AltoLocation location, Instant modified) {
        SolrInputDocument doc = new SolrInputDocument();
        doc.addField("id", documentId(pid, location));
        doc.addField("pid", Map.of("set", pid));
        doc.addField("version", Map.of("set", location.version()));
        doc.addField("latest", Map.of("set", location.latest()));
        doc.addField("referenced", Map.of("set", location.referenced()));
        doc.addField("storage", Map.of("set", location.storage()));
        doc.addField("path", Map.of("set", location.path()));
        doc.addField("fileModified", Map.of("set", Date.from(modified)));
        doc.addField("timestamp", Map.of("set", new Date()));
        doc.addField("orphaned", Map.of("set", false));
        return doc;
    }

    /**
     * An ALTO that is not well-formed is a finding, not a failure, so it is indexed with its error.
     * Storage read errors are failures and are thrown.
     */
    private void readHeader(String pid, SolrInputDocument doc, InputStream alto) throws IOException {
        AltoHeader header;
        try {
            header = AltoHeader.read(alto);
        } catch (XMLStreamException e) {
            // Bad encoding is an IOException too, but an invalid file, not a storage failure
            if (e.getNestedException() instanceof IOException io && !(io instanceof CharConversionException)) {
                throw io;
            }
            invalid.incrementAndGet();
            LOGGER.warning("Invalid ALTO " + doc.getFieldValue("id") + ": " + e.getMessage());
            doc.addField("status", STATUS_INVALID);
            doc.addField("error", e.getMessage());
            return;
        }
        doc.addField("status", STATUS_OK);
        if (header.version() != null) {
            doc.addField("altoVersion", header.version());
        }
        for (AltoHeader.Software software : header.software()) {
            addIfPresent(doc, "softwareCreator", software.creator());
            addIfPresent(doc, "software", software.name());
            addIfPresent(doc, "softwareVersion", software.version());
            addIfPresent(doc, "softwareFull", software.full());
        }
    }

    private static void addIfPresent(SolrInputDocument doc, String field, String value) {
        if (value != null && !value.isEmpty()) {
            doc.addField(field, value);
        }
    }

    /**
     * References are written as file:/path or file:///path, sometimes with characters a URI does not allow.
     */
    static Path fileReferencePath(String ref) {
        try {
            return Path.of(URI.create(ref));
        } catch (IllegalArgumentException e) {
            return Path.of(ref.substring("file:".length()).replaceFirst("^//(?=/)", ""));
        }
    }

    private static List<Element> children(Element parent, String localName) {
        List<Element> children = new ArrayList<>();
        for (Node child = parent.getFirstChild(); child != null; child = child.getNextSibling()) {
            if (child instanceof Element element && localName.equals(element.getLocalName())) {
                children.add(element);
            }
        }
        return children;
    }

    private static Element child(Element parent, String localName) {
        List<Element> children = children(parent, localName);
        return children.isEmpty() ? null : children.get(0);
    }

    private static Element firstChildElement(Element parent) {
        for (Node child = parent.getFirstChild(); child != null; child = child.getNextSibling()) {
            if (child instanceof Element element) {
                return element;
            }
        }
        return null;
    }

    private static byte[] serialize(Element element) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        TransformerFactory.newInstance().newTransformer().transform(new DOMSource(element), new StreamResult(out));
        return out.toByteArray();
    }

    private void add(SolrInputDocument doc) {
        List<SolrInputDocument> full = null;
        synchronized (batch) {
            batch.add(doc);
            if (batch.size() >= BATCH_SIZE) {
                full = new ArrayList<>(batch);
                batch.clear();
            }
        }
        if (full != null) {
            send(full);
        }
    }

    private void flush() {
        List<SolrInputDocument> rest;
        synchronized (batch) {
            rest = new ArrayList<>(batch);
            batch.clear();
        }
        if (!rest.isEmpty()) {
            send(rest);
        }
    }

    private void send(List<SolrInputDocument> docs) {
        try {
            addObjectPaths(docs);
            withRetries("send a batch of " + docs.size() + " documents", () -> solrClient.add(collection, docs));
        } catch (Exception e) {
            failed.addAndGet(docs.size());
            solrFailed.set(true);
            LOGGER.log(Level.SEVERE, "Failed to send a batch of " + docs.size() + " documents", e);
        }
    }

    /**
     * Adds {@code rootPid}, {@code ancestors} (the own parents from the root down) and {@code ownModelPath}, with one
     * lookup for the whole batch. An object missing from the search index, such as a deleted one, gets none of them,
     * and an atomic update removes what an earlier run set.
     */
    private void addObjectPaths(List<SolrInputDocument> docs) throws IOException, SolrServerException {
        Set<String> pids = new HashSet<>();
        for (SolrInputDocument doc : docs) {
            pids.add(pidOf(doc));
        }
        Map<String, ObjectPath> paths = withRetries("look up the paths of " + pids.size() + " objects", () -> objectPaths.get(pids));

        for (SolrInputDocument doc : docs) {
            String pid = pidOf(doc);
            ObjectPath path = paths.get(pid);
            List<String> ancestors = path != null && path.pidPath() != null ? ancestors(pid, path.pidPath()) : List.of();
            String rootPid = ancestors.isEmpty() ? null : ancestors.get(0);
            String modelPath = path != null ? path.modelPath() : null;
            if (doc.getFieldValue("pid") instanceof Map) {
                doc.addField("rootPid", Collections.singletonMap("set", rootPid));
                doc.addField("ancestors", Collections.singletonMap("set", ancestors.isEmpty() ? null : ancestors));
                doc.addField("ownModelPath", Collections.singletonMap("set", modelPath));
            } else {
                if (rootPid != null) {
                    doc.addField("rootPid", rootPid);
                    doc.addField("ancestors", ancestors);
                }
                if (modelPath != null) {
                    doc.addField("ownModelPath", modelPath);
                }
            }
        }
    }

    /**
     * @return the PIDs of the path without the object itself, from the root down
     */
    static List<String> ancestors(String pid, String pidPath) {
        List<String> ancestors = new ArrayList<>(List.of(pidPath.split("/")));
        ancestors.removeIf(ancestor -> ancestor.isEmpty() || ancestor.equals(pid));
        return ancestors;
    }

    /**
     * @return the PID of a full document or of an atomic update
     */
    private static String pidOf(SolrInputDocument doc) {
        Object pid = doc.getFieldValue("pid");
        return (String) (pid instanceof Map<?, ?> update ? update.get("set") : pid);
    }

    /**
     * A waiting thread holds up its reader, which slows the walk down instead of piling up work while Solr is away.
     */
    private <T> T withRetries(String action, SolrCall<T> call) throws IOException, SolrServerException {
        for (int attempt = 0; ; attempt++) {
            try {
                return call.run();
            } catch (IOException | SolrServerException | SolrException e) {
                if (attempt >= retryDelays.size() || solrFailed.get() || !isTransient(e)) {
                    throw e;
                }
                Duration delay = retryDelays.get(attempt);
                LOGGER.warning("Failed to " + action + ", retry " + (attempt + 1) + "/" + retryDelays.size() + " in " + delay + ": " + e);
                try {
                    Thread.sleep(delay.toMillis());
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted while waiting to retry", interrupted);
                }
            }
        }
    }

    /**
     * A request Solr rejects, such as an invalid document, fails the same way every time.
     */
    private static boolean isTransient(Exception e) {
        return !(e instanceof SolrException) || ((SolrException) e).code() >= 500;
    }

    @FunctionalInterface
    private interface SolrCall<T> {
        T run() throws IOException, SolrServerException;
    }
}
