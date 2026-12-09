package cz.mzk.kramerius.harvest;

import org.apache.solr.client.solrj.SolrServerException;
import org.w3c.dom.Document;

import javax.xml.parsers.DocumentBuilderFactory;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Stream;

/**
 * Walks the object store once and hands each FOXML, read and parsed once, to every harvest that needs it.
 *
 * <p>Each harvest keeps its own state, so the walk starts from the earliest one, and a harvest gets only the objects
 * modified since its own last successful run. When one harvest fails, the others still finish and record their run,
 * unless the walk itself stopped early or could not read an object.</p>
 */
public final class ObjectScan {

    public static final Logger LOGGER = Logger.getLogger(ObjectScan.class.getName());

    public static final int MAX_QUEUED_TASKS = 10000;

    private final List<? extends ObjectHarvest> harvests;
    private final List<Instant> since = new ArrayList<>();
    private final AtomicLong processed = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private final AtomicBoolean stopped = new AtomicBoolean();

    private ObjectScan(List<? extends ObjectHarvest> harvests) {
        this.harvests = harvests;
    }

    /**
     * @param modifiedSince overrides the last successful run of every harvest, null to use their own
     * @param paths path prefixes relative to the store root to limit the run to, empty for the whole store
     * @return the sum of the problems the harvests report
     */
    public static long run(Path storeRoot, int threads, boolean full, Instant modifiedSince, List<String> paths,
                           List<? extends ObjectHarvest> harvests) throws IOException, SolrServerException, InterruptedException {
        return new ObjectScan(harvests).run(storeRoot, threads, full, modifiedSince, paths);
    }

    private long run(Path storeRoot, int threads, boolean full, Instant modifiedSince, List<String> paths)
            throws IOException, SolrServerException, InterruptedException {
        requireExistingPaths(storeRoot, paths);

        boolean wholeStore = paths.isEmpty();
        for (ObjectHarvest harvest : harvests) {
            since.add(harvest.begin(full, modifiedSince, wholeStore));
        }
        Instant walkSince = since.stream().min(Instant::compareTo).orElseThrow();
        LOGGER.info("Scanning " + (wholeStore ? storeRoot : storeRoot + " " + paths) + " modified since " + walkSince
                + " with " + threads + " threads");

        // When the queue is full, the walking thread reads the file itself, which keeps memory usage bounded
        ThreadPoolExecutor readers = new ThreadPoolExecutor(threads, threads, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(MAX_QUEUED_TASKS), new ThreadPoolExecutor.CallerRunsPolicy());
        try {
            walk(storeRoot, walkSince, paths, readers);
        } finally {
            readers.shutdown();
            readers.awaitTermination(Long.MAX_VALUE, TimeUnit.NANOSECONDS);
        }
        LOGGER.info("Scan finished, read objects: " + processed.get());

        // Every harvest sends what it has, also when another one failed
        boolean complete = failed.get() == 0 && !stopped.get();
        long problems = 0;
        Exception failure = null;
        for (ObjectHarvest harvest : harvests) {
            try {
                problems += harvest.end(complete);
            } catch (IOException | SolrServerException | RuntimeException e) {
                LOGGER.log(Level.SEVERE, "Harvest failed", e);
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failed.get() > 0) {
            IOException e = new IOException("Scan failed: " + failed.get() + " objects could not be read");
            if (failure != null) {
                e.addSuppressed(failure);
            }
            throw e;
        }
        if (failure instanceof IOException e) {
            throw e;
        }
        if (failure instanceof SolrServerException e) {
            throw e;
        }
        if (failure instanceof RuntimeException e) {
            throw e;
        }
        return problems;
    }

    /**
     * A prefix that matches nothing would otherwise end as a successful run that did no work.
     */
    public static void requireExistingPaths(Path storeRoot, List<String> paths) throws IOException {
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
    public static boolean dirMayContainPaths(String dir, List<String> paths) {
        String withSlash = dir + "/";
        return paths.isEmpty() || paths.stream().anyMatch(path -> withSlash.startsWith(path) || path.startsWith(withSlash));
    }

    /**
     * @return the PID of an object file named like info%3Afedora%2Fuuid%3A..., null for any other file
     */
    public static String pidFromFileName(String fileName) {
        String[] parts = URLDecoder.decode(fileName, StandardCharsets.UTF_8).split("/");
        if (parts.length != 2 || !parts[0].equals("info:fedora") || !parts[1].startsWith("uuid:")) {
            return null;
        }
        return parts[1];
    }

    private void walk(Path storeRoot, Instant walkSince, List<String> paths, ThreadPoolExecutor readers) throws IOException {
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
                if (harvests.stream().anyMatch(ObjectHarvest::solrFailed)) {
                    LOGGER.severe("Stopping the walk after a Solr failure");
                    stopped.set(true);
                    return FileVisitResult.TERMINATE;
                }
                String pid = pidFromFileName(file.getFileName().toString());
                String relative = storeRoot.relativize(file).toString();
                boolean selected = paths.isEmpty() || paths.stream().anyMatch(relative::startsWith);
                Instant modified = attrs.lastModifiedTime().toInstant();
                if (pid != null && selected && !modified.isBefore(walkSince)) {
                    readers.execute(() -> processObject(pid, file, modified));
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

    private void processObject(String pid, Path file, Instant modified) {
        List<ObjectHarvest> due = new ArrayList<>(harvests.size());
        for (int i = 0; i < harvests.size(); i++) {
            if (!modified.isBefore(since.get(i))) {
                due.add(harvests.get(i));
            }
        }

        byte[] bytes;
        try {
            bytes = Files.readAllBytes(file);
        } catch (IOException e) {
            failed.incrementAndGet();
            LOGGER.log(Level.SEVERE, "Failed to read object: " + pid, e);
            return;
        }

        Document foxml;
        try {
            DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
            factory.setNamespaceAware(true);
            foxml = factory.newDocumentBuilder().parse(new ByteArrayInputStream(bytes));
        } catch (Exception e) {
            due.forEach(harvest -> harvest.corrupted(pid, file, e));
            return;
        }
        due.forEach(harvest -> harvest.object(pid, file, foxml));

        long count = processed.incrementAndGet();
        if (count % 10000 == 0) {
            LOGGER.info("Read objects: " + count);
        }
    }
}
